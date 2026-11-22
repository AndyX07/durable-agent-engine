package broker

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"sync"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/rabbitmq/amqp091-go"
)

const (
	Exchange       = "dae"
	DeadExchange   = "dae.dlx"
	ResultsQueue   = "results"
	TasksDeadQueue = "tasks.dead"
	ResultsDead    = "results.dead"
)

// ErrConfirmLost means the connection dropped after a publish was sent but
// before the broker confirmed it, so whether it arrived is unknown. Callers
// that publish again may deliver it twice; every consumer tolerates that.
var ErrConfirmLost = errors.New("connection lost before the broker confirmed the publish")

// Client is a RabbitMQ connection that heals itself. amqp091 never
// reconnects: when a connection drops, every channel on it is dead for good.
// Client dials again with backoff, re-declares the topology, and resumes the
// consumers it handed out, so callers see a pause instead of a permanent
// failure. Publishing waits for the connection to come back.
type Client struct {
	url  string
	done chan struct{}

	mu        sync.Mutex
	session   *session
	ready     chan struct{} // closed while connected; replaced when the connection drops
	closed    bool
	publishMu sync.Mutex // one publish at a time, so each confirmation is ours
}

type session struct {
	conn      *amqp091.Connection
	publisher *amqp091.Channel
	confirms  <-chan amqp091.Confirmation
	lost      chan *amqp091.Error // the connection, or the publishing channel, closed
}

// Delivery adapts an AMQP delivery to the small acknowledgement interface used
// by workers and the result applier.
type Delivery struct{ amqp091.Delivery }

func (d Delivery) Body() []byte { return d.Delivery.Body }

// Open connects, failing fast if the broker is unreachable at startup; after
// that, the client reconnects on its own.
func Open(url string) (*Client, error) {
	session, err := dial(url)
	if err != nil {
		return nil, err
	}
	client := &Client{url: url, done: make(chan struct{}), session: session, ready: make(chan struct{})}
	close(client.ready)
	go client.maintain()
	return client, nil
}

func dial(url string) (*session, error) {
	conn, err := amqp091.Dial(url)
	if err != nil {
		return nil, err
	}
	if err := declareTopology(conn); err != nil {
		conn.Close()
		return nil, err
	}
	publisher, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := publisher.Confirm(false); err != nil {
		conn.Close()
		return nil, err
	}
	lost := make(chan *amqp091.Error, 2)
	conn.NotifyClose(forward(lost))
	publisher.NotifyClose(forward(lost))
	return &session{
		conn: conn, publisher: publisher, lost: lost,
		confirms: publisher.NotifyPublish(make(chan amqp091.Confirmation, 1)),
	}, nil
}

// forward relays one close notification into lost without blocking.
func forward(lost chan *amqp091.Error) chan *amqp091.Error {
	notify := make(chan *amqp091.Error, 1)
	go func() {
		err, ok := <-notify
		if !ok {
			err = nil
		}
		select {
		case lost <- err:
		default:
		}
	}()
	return notify
}

// maintain waits for the session to break, then dials until it gets a new one.
func (c *Client) maintain() {
	for {
		c.mu.Lock()
		current := c.session
		c.mu.Unlock()
		var cause *amqp091.Error
		select {
		case <-c.done:
			return
		case cause = <-current.lost:
		}
		_ = current.conn.Close() // a dead publishing channel takes the connection with it

		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return
		}
		c.ready = make(chan struct{})
		c.mu.Unlock()
		log.Printf("broker: connection lost (%v); reconnecting", cause)

		for backoff := 100 * time.Millisecond; ; backoff = min(2*backoff, 2*time.Second) {
			next, err := dial(c.url)
			if err == nil {
				c.mu.Lock()
				c.session = next
				close(c.ready)
				c.mu.Unlock()
				log.Printf("broker: reconnected")
				break
			}
			select {
			case <-c.done:
				return
			case <-time.After(backoff):
			}
		}
	}
}

// current waits until the client is connected and returns its session. A
// caller that just found a session dead passes it as stale: for an instant
// after a drop the client has not noticed yet, and must not hand it back.
func (c *Client) current(ctx context.Context, stale *session) (*session, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, amqp091.ErrClosed
		}
		ready, session := c.ready, c.session
		c.mu.Unlock()
		select {
		case <-ready:
			if session != stale {
				return session, nil
			}
		default:
		}
		select {
		case <-ready:
			if session == stale {
				// maintain has not swapped the session out yet; look again shortly.
				select {
				case <-time.After(20 * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.done:
			return nil, amqp091.ErrClosed
		}
	}
}

func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	close(c.done)
	session := c.session
	c.mu.Unlock()
	return session.conn.Close()
}

func declareTopology(conn *amqp091.Connection) error {
	channel, err := conn.Channel()
	if err != nil {
		return err
	}
	defer channel.Close()
	if err := channel.ExchangeDeclare(Exchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if err := channel.ExchangeDeclare(DeadExchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	// Keep InspectedQueues in step with the queues declared here.
	for _, queue := range []struct{ name, deadKey string }{
		{"tasks.flash", TasksDeadQueue},
		{"tasks.pro", TasksDeadQueue},
		{ResultsQueue, ResultsDead},
	} {
		args := amqp091.Table{"x-dead-letter-exchange": DeadExchange, "x-dead-letter-routing-key": queue.deadKey}
		if _, err := channel.QueueDeclare(queue.name, true, false, false, false, args); err != nil {
			return err
		}
		if err := channel.QueueBind(queue.name, queue.name, Exchange, false, nil); err != nil {
			return err
		}
	}
	for _, queue := range []string{TasksDeadQueue, ResultsDead} {
		if _, err := channel.QueueDeclare(queue, true, false, false, false, nil); err != nil {
			return err
		}
		if err := channel.QueueBind(queue, queue, DeadExchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

// PublishConfirmed publishes and waits for the broker's confirmation. If the
// broker is unreachable it waits for the connection to return, for as long
// as ctx allows.
func (c *Client) PublishConfirmed(ctx context.Context, routingKey string, payload []byte) error {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	var session *session
	for {
		var err error
		if session, err = c.current(ctx, session); err != nil {
			return err
		}
		err = session.publisher.PublishWithContext(ctx, Exchange, routingKey, false, false, amqp091.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp091.Persistent,
			Body:         payload,
		})
		if connectionBroke(err) {
			continue // the message never fully left: wait for the next connection and send it there
		}
		if err != nil {
			return err
		}
		break
	}
	select {
	case confirmation, ok := <-session.confirms:
		if !ok {
			return ErrConfirmLost
		}
		if !confirmation.Ack {
			return errors.New("broker rejected publish")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// connectionBroke reports whether a publish failed because the connection
// was gone. amqp091 returns ErrClosed when it already knew. When it finds out
// from the write itself, it returns the socket's error and only then starts
// closing the connection, on another goroutine, so for a moment the dead
// session still looks connected. Either way the write did not finish: the
// broker routes a message only once all of it has arrived, so sending it again
// cannot make a second copy.
func connectionBroke(err error) bool {
	var socket *net.OpError
	return errors.Is(err, amqp091.ErrClosed) || errors.As(err, &socket)
}

func (c *Client) PublishJSON(ctx context.Context, routingKey string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return c.PublishConfirmed(ctx, routingKey, payload)
}

// Consume returns a stream of deliveries from queue that survives reconnects:
// when the connection drops, the client subscribes again once it is back. A
// delivery taken before the drop can no longer be acknowledged; the broker
// redelivers it, and consumers already treat repeats as duplicates. The
// stream closes only when the client does.
func (c *Client) Consume(queue string) (<-chan amqp091.Delivery, error) {
	session, err := c.current(context.Background(), nil)
	if err != nil {
		return nil, err
	}
	deliveries, err := subscribe(session, queue)
	if err != nil {
		return nil, err // a missing queue at startup is a real error
	}
	out := make(chan amqp091.Delivery)
	go func() {
		defer close(out)
		for {
			for delivery := range deliveries {
				select {
				case out <- delivery:
				case <-c.done:
					return
				}
			}
			// The channel closed: resubscribe on the next session.
			for {
				next, err := c.current(context.Background(), session)
				if err != nil {
					return // the client was closed
				}
				session = next
				if deliveries, err = subscribe(session, queue); err == nil {
					break
				}
				select {
				case <-c.done:
					return
				case <-time.After(200 * time.Millisecond):
				}
			}
		}
	}()
	return out, nil
}

func subscribe(session *session, queue string) (<-chan amqp091.Delivery, error) {
	channel, err := session.conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := channel.Qos(1, 0, false); err != nil {
		channel.Close()
		return nil, err
	}
	deliveries, err := channel.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		channel.Close()
		return nil, err
	}
	return deliveries, nil
}

// ErrReconnecting means the client is between connections, so it has nothing
// to read from.
var ErrReconnecting = errors.New("broker connection is down; reconnecting")

// InspectedQueues are the queues QueueDepths reports, in topology order.
var InspectedQueues = []string{"tasks.flash", "tasks.pro", ResultsQueue, TasksDeadQueue, ResultsDead}

// QueueDepths reads each queue's waiting messages and consumers with passive
// declares, which change nothing. Unlike publishing, it does not wait for an
// outage to end: an observer wants "down" now, not an answer later.
func (c *Client) QueueDepths(ctx context.Context) (map[string]model.QueueDepth, error) {
	c.mu.Lock()
	ready, session, closed := c.ready, c.session, c.closed
	c.mu.Unlock()
	if closed {
		return nil, amqp091.ErrClosed
	}
	select {
	case <-ready:
	default:
		return nil, ErrReconnecting
	}
	// amqp091 calls take no context, and on a connection that is dead but not
	// yet noticed one can block until the heartbeat gives up. Read in the
	// background so ctx bounds the wait; the read ends when the connection does.
	type answer struct {
		depths map[string]model.QueueDepth
		err    error
	}
	answered := make(chan answer, 1)
	go func() {
		depths, err := inspect(session.conn)
		answered <- answer{depths, err}
	}()
	select {
	case got := <-answered:
		return got.depths, got.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func inspect(conn *amqp091.Connection) (map[string]model.QueueDepth, error) {
	channel, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	defer channel.Close()
	depths := make(map[string]model.QueueDepth, len(InspectedQueues))
	for _, name := range InspectedQueues {
		queue, err := channel.QueueDeclarePassive(name, true, false, false, false, nil)
		if err != nil {
			return nil, err // a passive declare of a missing queue also closes the channel
		}
		depths[name] = model.QueueDepth{Ready: queue.Messages, Consumers: queue.Consumers}
	}
	return depths, nil
}

func IsConnectionError(err error) bool {
	var amqpErr *amqp091.Error
	return errors.Is(err, amqp091.ErrClosed) || errors.Is(err, ErrConfirmLost) ||
		errors.As(err, &amqpErr) || errors.Is(err, context.DeadlineExceeded)
}
