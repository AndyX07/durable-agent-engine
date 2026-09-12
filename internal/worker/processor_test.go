package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

type fakeTaskStore struct {
	task   *model.Task
	status model.TaskStatus
}

func (s fakeTaskStore) ClaimTask(context.Context, string, string, time.Duration) (*model.Task, error) {
	return s.task, nil
}
func (s fakeTaskStore) TaskStatus(context.Context, string) (model.TaskStatus, error) {
	if s.status == "" {
		return model.StatusRunning, nil
	}
	return s.status, nil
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
	body        []byte
	acked       bool
	nacked      bool
	nackRequeue bool
}

func (d *fakeTaskDelivery) Ack(bool) error { d.acked = true; return nil }
func (d *fakeTaskDelivery) Nack(_ bool, requeue bool) error {
	d.nacked, d.nackRequeue = true, requeue
	return nil
}
func (d *fakeTaskDelivery) Body() []byte { return d.body }

type recordingModel struct {
	messages []llm.Message
	tools    []llm.ToolSpec
}

func (m *recordingModel) Step(_ context.Context, _, _ string, messages []llm.Message, tools []llm.ToolSpec, _ func(string)) (llm.Step, error) {
	m.messages = append([]llm.Message(nil), messages...)
	m.tools = append([]llm.ToolSpec(nil), tools...)
	return llm.Step{Result: "answer"}, nil
}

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

func TestProcessorPublishesSpawnedOutcome(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	delivery := &fakeTaskDelivery{body: dispatch}
	publisher := new(fakePublisher)
	var inFlight atomic.Int32
	processor := Processor{
		Store:     fakeTaskStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "plan", ModelTier: "pro"}},
		Publisher: publisher,
		Model:     llm.NewScripted([]llm.Step{{Children: []llm.ChildSpec{{Prompt: "first", ModelTier: "flash"}, {Prompt: "second", ModelTier: "pro"}}}}, nil),
		WorkerID:  "worker-1", Lease: time.Minute, HeartbeatInterval: time.Hour, InFlight: &inFlight,
	}

	processor.Handle(context.Background(), delivery)
	require.True(t, delivery.acked)
	require.Equal(t, model.OutcomeSpawned, publisher.outcome.Kind)
	require.Equal(t, []model.ChildSpec{{Prompt: "first", ModelTier: "flash"}, {Prompt: "second", ModelTier: "pro"}}, publisher.outcome.Children)
}

func TestProcessorPublishesFailedOutcome(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	delivery := &fakeTaskDelivery{body: dispatch}
	publisher := new(fakePublisher)
	var inFlight atomic.Int32
	processor := Processor{
		Store:     fakeTaskStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "fail", ModelTier: "pro"}},
		Publisher: publisher, Model: llm.NewScripted(nil, errors.New("model unavailable")), WorkerID: "worker-1",
		Lease: time.Minute, HeartbeatInterval: time.Hour, InFlight: &inFlight,
	}

	processor.Handle(context.Background(), delivery)
	require.True(t, delivery.acked)
	require.Equal(t, model.OutcomeFailed, publisher.outcome.Kind)
	require.Equal(t, "model unavailable", publisher.outcome.Error)
}

func TestProcessorOnlyOffersSpawnBelowDepthLimit(t *testing.T) {
	for _, test := range []struct {
		name      string
		depth     int
		wantTools int
	}{
		{name: "below limit", depth: 2, wantTools: 1},
		{name: "at limit", depth: 3, wantTools: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
			require.NoError(t, err)
			modelClient := new(recordingModel)
			publisher := new(fakePublisher)
			var inFlight atomic.Int32
			processor := Processor{
				Store:     fakeTaskStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "plan", ModelTier: "pro", Depth: test.depth}},
				Publisher: publisher, Model: modelClient, WorkerID: "worker-1", Lease: time.Minute, HeartbeatInterval: time.Hour,
				MaxChildren: 2, MaxDepth: 3, InFlight: &inFlight,
			}

			processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
			require.Len(t, modelClient.tools, test.wantTools)
			if test.wantTools == 1 {
				require.Contains(t, modelClient.messages[0].Content, "between 1 and 2 children")
			}
		})
	}
}

func TestProcessorDeadLettersTerminalDuplicate(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	delivery := &fakeTaskDelivery{body: dispatch}
	processor := Processor{Store: fakeTaskStore{status: model.StatusCompleted}, WorkerID: "worker-1"}

	processor.Handle(context.Background(), delivery)
	require.True(t, delivery.nacked)
	require.False(t, delivery.nackRequeue)
	require.False(t, delivery.acked)
}

func TestProcessorAcknowledgesNonterminalDuplicate(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	delivery := &fakeTaskDelivery{body: dispatch}
	processor := Processor{Store: fakeTaskStore{status: model.StatusRunning}, WorkerID: "worker-1"}

	processor.Handle(context.Background(), delivery)
	require.True(t, delivery.acked)
	require.False(t, delivery.nacked)
}
