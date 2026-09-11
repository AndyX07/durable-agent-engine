package worker

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

type fakeTaskStore struct{ task *model.Task }

func (s fakeTaskStore) ClaimTask(context.Context, string, string, time.Duration) (*model.Task, error) {
	return s.task, nil
}
func (fakeTaskStore) TaskStatus(context.Context, string) (model.TaskStatus, error) {
	return model.StatusRunning, nil
}
func (fakeTaskStore) HeartbeatTask(context.Context, string, string, int, time.Duration) error {
	return nil
}

type fakePublisher struct{ outcome model.Outcome }

func (p *fakePublisher) PublishJSON(_ context.Context, key string, value any) error {
	if key == "results" {
		p.outcome = value.(model.Outcome)
	}
	return nil
}

type fakeTaskDelivery struct {
	body  []byte
	acked bool
}

func (d *fakeTaskDelivery) Ack(bool) error      { d.acked = true; return nil }
func (*fakeTaskDelivery) Nack(bool, bool) error { return nil }
func (d *fakeTaskDelivery) Body() []byte        { return d.body }

func TestProcessorPublishesOutcomeBeforeAck(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	delivery := &fakeTaskDelivery{body: dispatch}
	publisher := new(fakePublisher)
	var inFlight atomic.Int32
	processor := Processor{
		Store:     fakeTaskStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "hello", ModelTier: "pro"}},
		Publisher: publisher, Model: llm.NewScripted([]llm.Step{{Result: "answer"}}, nil), WorkerID: "worker-1",
		Lease: time.Minute, HeartbeatInterval: time.Hour, InFlight: &inFlight,
	}

	processor.Handle(context.Background(), delivery)
	require.True(t, delivery.acked)
	require.Equal(t, model.OutcomeCompleted, publisher.outcome.Kind)
	require.Equal(t, "answer", publisher.outcome.Result)
	require.Zero(t, inFlight.Load())
}
