package broker

import (
	"context"
	"io"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// cuttable is a TCP proxy that can drop every connection through it at once.
type cuttable struct {
	listener net.Listener
	upstream string
	mu       sync.Mutex
	down     bool
	conns    []net.Conn
}

func newCuttable(t *testing.T, upstream string) *cuttable {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := &cuttable{listener: listener, upstream: upstream}
	t.Cleanup(func() { _ = listener.Close(); proxy.cut() })
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			proxy.mu.Lock()
			down := proxy.down
			proxy.mu.Unlock()
			server, err := net.Dial("tcp", upstream)
			if down || err != nil {
				_ = client.Close()
				if server != nil {
					_ = server.Close()
				}
				continue
			}
			proxy.mu.Lock()
			proxy.conns = append(proxy.conns, client, server)
			proxy.mu.Unlock()
			go func() { _, _ = io.Copy(server, client); _ = server.Close() }()
			go func() { _, _ = io.Copy(client, server); _ = client.Close() }()
		}
	}()
	return proxy
}

func (p *cuttable) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = nil
}

func (p *cuttable) restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = false
}

// A dropped connection is a pause, not the end: a publish made during the
// outage waits and goes through once the broker is back, and the consumer
// stream handed out before the outage keeps delivering after it.
func TestClientHealsAfterTheConnectionDrops(t *testing.T) {
	rawURL := os.Getenv("RABBITMQ_URL")
	if rawURL == "" {
		t.Skip("RABBITMQ_URL is required for the RabbitMQ integration test")
	}
	parsed, err := url.Parse(rawURL)
	require.NoError(t, err)
	proxy := newCuttable(t, parsed.Host)
	viaProxy := *parsed
	viaProxy.Host = proxy.listener.Addr().String()

	client, err := Open(viaProxy.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	// A queue of the test's own, declared on a direct connection so it
	// outlives the proxied one.
	direct, err := amqp091.Dial(rawURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = direct.Close() })
	admin, err := direct.Channel()
	require.NoError(t, err)
	queue, key := "broker-test-"+uuid.NewString(), "broker-test-"+uuid.NewString()
	_, err = admin.QueueDeclare(queue, false, false, false, false, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = admin.QueueDelete(queue, false, false, false) })
	require.NoError(t, admin.QueueBind(queue, key, Exchange, false, nil))

	deliveries, err := client.Consume(queue)
	require.NoError(t, err)
	receive := func() string {
		t.Helper()
		select {
		case delivery := <-deliveries:
			_ = delivery.Ack(false)
			return string(delivery.Body)
		case <-time.After(15 * time.Second):
			t.Fatal("nothing delivered")
			return ""
		}
	}

	ctx := context.Background()
	require.NoError(t, client.PublishConfirmed(ctx, key, []byte("before")))
	require.Equal(t, "before", receive())

	proxy.cut()
	published := make(chan error, 1)
	go func() { published <- client.PublishConfirmed(ctx, key, []byte("during")) }()
	time.Sleep(time.Second)
	select {
	case err := <-published:
		t.Fatalf("publish returned during the outage: %v", err)
	default: // still waiting for the broker, as it should be
	}
	proxy.restore()

	require.NoError(t, <-published)
	require.Equal(t, "during", receive(), "the same stream delivers after the reconnect")
}
