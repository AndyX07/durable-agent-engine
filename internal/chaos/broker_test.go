//go:build chaos

package chaos

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/broker"
	"github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// The harness talks to RabbitMQ directly to play parts the system never plays
// itself: delivering a duplicate, a stale outcome, or garbage.

// inject publishes a message as if one of the system's components had.
func (h *harness) inject(routingKey string, body []byte) {
	h.t.Helper()
	client, err := broker.Open(h.rabbitURL)
	require.NoError(h.t, err)
	defer client.Close()
	require.NoError(h.t, client.PublishConfirmed(h.ctx, routingKey, body))
}

func (h *harness) injectJSON(routingKey string, value any) {
	h.t.Helper()
	body, err := json.Marshal(value)
	require.NoError(h.t, err)
	h.inject(routingKey, body)
}

// channel opens a fresh channel; a failed passive declare closes its channel,
// so each inspection gets its own.
func (h *harness) channel() (*amqp091.Channel, func()) {
	h.t.Helper()
	connection, err := amqp091.Dial(h.rabbitURL)
	require.NoError(h.t, err)
	channel, err := connection.Channel()
	require.NoError(h.t, err)
	return channel, func() { _ = channel.Close(); _ = connection.Close() }
}

// queueDepth counts the messages waiting in a queue (not those a consumer
// holds unacknowledged). Dead-letter queues have no consumers, so for them it
// is every message that ever arrived.
func (h *harness) queueDepth(name string) int {
	h.t.Helper()
	channel, done := h.channel()
	defer done()
	queue, err := channel.QueueDeclarePassive(name, true, false, false, false, nil)
	require.NoError(h.t, err)
	return queue.Messages
}

func (h *harness) purge(names ...string) {
	h.t.Helper()
	channel, done := h.channel()
	defer done()
	for _, name := range names {
		_, err := channel.QueuePurge(name, false)
		require.NoError(h.t, err)
	}
}

// awaitDrained waits until a queue has nothing waiting, then a moment more so
// a message just taken has time to be handled.
func (h *harness) awaitDrained(name string) {
	h.t.Helper()
	h.eventually(15*time.Second, name+" to drain", func() bool { return h.queueDepth(name) == 0 })
	time.Sleep(time.Second)
}

func (p *process) logCount(text string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Count(p.logs.String(), text)
}
