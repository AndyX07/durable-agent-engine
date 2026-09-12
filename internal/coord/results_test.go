package coord

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeOutcomeApplier struct {
	applied bool
	err     error
	kind    model.OutcomeKind
}

func (f *fakeOutcomeApplier) ApplyCompleted(context.Context, model.Outcome, int) (bool, error) {
	f.kind = model.OutcomeCompleted
	return f.applied, f.err
}
func (f *fakeOutcomeApplier) ApplySpawned(context.Context, model.Outcome, int, int, int) (bool, error) {
	f.kind = model.OutcomeSpawned
	return f.applied, f.err
}
func (f *fakeOutcomeApplier) ApplyFailed(context.Context, model.Outcome, int, int) (bool, error) {
	f.kind = model.OutcomeFailed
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
	applier := &fakeOutcomeApplier{applied: false}
	ResultApplier{Store: applier}.Apply(context.Background(), delivery)
	require.True(t, delivery.acked)
	require.False(t, delivery.nacked)
	require.Equal(t, model.OutcomeCompleted, applier.kind)
}

func TestResultApplierDeadLettersPoisonOutcome(t *testing.T) {
	delivery := &fakeResultDelivery{body: []byte(`{"task_id":"missing","kind":"completed"}`)}
	ResultApplier{Store: &fakeOutcomeApplier{err: store.ErrTaskNotFound}}.Apply(context.Background(), delivery)
	require.True(t, delivery.nacked)
	require.False(t, delivery.nackRequeue)

	malformed := &fakeResultDelivery{body: []byte(`not json`)}
	ResultApplier{Store: &fakeOutcomeApplier{err: errors.New("unused")}}.Apply(context.Background(), malformed)
	require.True(t, malformed.nacked)
}

func TestResultApplierRoutesSpawnedAndFailedOutcomes(t *testing.T) {
	for _, outcome := range []model.Outcome{
		{TaskID: "task-1", Kind: model.OutcomeSpawned, Children: []model.ChildSpec{{Prompt: "child", ModelTier: "flash"}}},
		{TaskID: "task-1", Kind: model.OutcomeFailed, Error: "temporary"},
	} {
		body, err := json.Marshal(outcome)
		require.NoError(t, err)
		delivery := &fakeResultDelivery{body: body}
		applier := &fakeOutcomeApplier{applied: true}
		ResultApplier{Store: applier}.Apply(context.Background(), delivery)
		require.True(t, delivery.acked)
		require.Equal(t, outcome.Kind, applier.kind)
	}
}
