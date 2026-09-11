package coord

import (
	"context"
	"errors"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeCompletionApplier struct {
	applied bool
	err     error
}

func (f fakeCompletionApplier) ApplyCompleted(context.Context, model.Outcome) (bool, error) {
	return f.applied, f.err
}

type fakeResultDelivery struct {
	body        []byte
	acked       bool
	nacked      bool
	nackRequeue bool
}

func (d *fakeResultDelivery) Ack(bool) error { d.acked = true; return nil }
func (d *fakeResultDelivery) Nack(_ bool, requeue bool) error {
	d.nacked, d.nackRequeue = true, requeue
	return nil
}
func (d *fakeResultDelivery) Body() []byte { return d.body }

func TestResultApplierAcknowledgesFencedOutcome(t *testing.T) {
	delivery := &fakeResultDelivery{body: []byte(`{"task_id":"task-1","kind":"completed"}`)}
	ResultApplier{Store: fakeCompletionApplier{applied: false}}.Apply(context.Background(), delivery)
	require.True(t, delivery.acked)
	require.False(t, delivery.nacked)
}

func TestResultApplierDeadLettersPoisonOutcome(t *testing.T) {
	delivery := &fakeResultDelivery{body: []byte(`{"task_id":"missing","kind":"completed"}`)}
	ResultApplier{Store: fakeCompletionApplier{err: store.ErrTaskNotFound}}.Apply(context.Background(), delivery)
	require.True(t, delivery.nacked)
	require.False(t, delivery.nackRequeue)

	malformed := &fakeResultDelivery{body: []byte(`not json`)}
	ResultApplier{Store: fakeCompletionApplier{err: errors.New("unused")}}.Apply(context.Background(), malformed)
	require.True(t, malformed.nacked)
}
