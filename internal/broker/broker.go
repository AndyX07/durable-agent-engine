package broker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/rabbitmq/amqp091-go"
)

const (
	Exchange       = "dae"
	DeadExchange   = "dae.dlx"
	ResultsQueue   = "results"
	TasksDeadQueue = "tasks.dead"
	ResultsDead    = "results.dead"
)

type Client struct {
	conn      *amqp091.Connection
	publisher *amqp091.Channel
	confirms  <-chan amqp091.Confirmation
	mu        sync.Mutex
}

// Delivery adapts an AMQP delivery to the small acknowledgement interface used
// by workers and the result applier.
type Delivery struct{ amqp091.Delivery }

func (d Delivery) Body() []byte { return d.Delivery.Body }

func Open(url string) (*Client, error) {
	conn, err := amqp091.Dial(url)
	if err != nil {
		return nil, err
	}
	publisher, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := publisher.Confirm(false); err != nil {
		publisher.Close()
		conn.Close()
		return nil, err
	}
	client := &Client{conn: conn, publisher: publisher, confirms: publisher.NotifyPublish(make(chan amqp091.Confirmation, 1))}
	if err := client.DeclareTopology(); err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}

func (c *Client) Close() error {
	var err error
	if c.publisher != nil {
		err = c.publisher.Close()
	}
	if c.conn != nil {
		if closeErr := c.conn.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}

func (c *Client) DeclareTopology() error {
	channel, err := c.conn.Channel()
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

func (c *Client) PublishConfirmed(ctx context.Context, routingKey string, payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.publisher.PublishWithContext(ctx, Exchange, routingKey, false, false, amqp091.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp091.Persistent,
		Body:         payload,
	}); err != nil {
		return err
	}
	select {
	case confirmation := <-c.confirms:
		if !confirmation.Ack {
			return errors.New("broker rejected publish")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) PublishJSON(ctx context.Context, routingKey string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return c.PublishConfirmed(ctx, routingKey, payload)
}

func (c *Client) Consume(queue string) (<-chan amqp091.Delivery, error) {
	channel, err := c.conn.Channel()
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

func IsConnectionError(err error) bool {
	var amqpErr *amqp091.Error
	return errors.Is(err, amqp091.ErrClosed) || errors.As(err, &amqpErr) || errors.Is(err, context.DeadlineExceeded)
}
