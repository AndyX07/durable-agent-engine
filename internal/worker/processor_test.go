package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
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
func (fakeTaskStore) LoadJournal(context.Context, string) ([]journal.Entry, error) { return nil, nil }
func (fakeTaskStore) AppendJournalIntent(context.Context, string, int, model.Kind, string, json.RawMessage) error {
	return nil
}
func (fakeTaskStore) AppendJournalResult(context.Context, string, int, json.RawMessage) error {
	return nil
}
func (fakeTaskStore) TruncateJournalFrom(context.Context, string, int) error { return nil }

type fakePublisher struct {
	outcome  model.Outcome
	outcomes []model.Outcome
}

func (p *fakePublisher) PublishJSON(_ context.Context, key string, value any) error {
	if key == "results" {
		p.outcome = value.(model.Outcome)
		p.outcomes = append(p.outcomes, p.outcome)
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

type countingSemaphore struct{ holderIDs []string }

func (s *countingSemaphore) Acquire(_ context.Context, _ string, holderID string) (func(), error) {
	s.holderIDs = append(s.holderIDs, holderID)
	return func() {}, nil
}

type persistentJournalStore struct {
	task    *model.Task
	entries map[int]journal.Entry
}

func (s *persistentJournalStore) ClaimTask(context.Context, string, string, time.Duration) (*model.Task, error) {
	return s.task, nil
}
func (persistentJournalStore) TaskStatus(context.Context, string) (model.TaskStatus, error) {
	return model.StatusRunning, nil
}
func (persistentJournalStore) HeartbeatTask(context.Context, string, string, int, time.Duration) error {
	return nil
}
func (s *persistentJournalStore) LoadJournal(context.Context, string) ([]journal.Entry, error) {
	entries := make([]journal.Entry, 0, len(s.entries))
	for sequence := 0; ; sequence++ {
		entry, ok := s.entries[sequence]
		if !ok {
			if sequence > 10 {
				break
			}
			continue
		}
		entries = append(entries, entry)
	}
	return entries, nil
}
func (s *persistentJournalStore) AppendJournalIntent(_ context.Context, _ string, sequence int, kind model.Kind, hash string, request json.RawMessage) error {
	s.entries[sequence] = journal.Entry{Seq: sequence, Kind: kind, RequestHash: hash, Request: request}
	return nil
}
func (s *persistentJournalStore) AppendJournalResult(_ context.Context, _ string, sequence int, result json.RawMessage) error {
	entry := s.entries[sequence]
	entry.Result = append(json.RawMessage(nil), result...)
	s.entries[sequence] = entry
	return nil
}
func (s *persistentJournalStore) TruncateJournalFrom(_ context.Context, _ string, sequence int) error {
	for index := range s.entries {
		if index >= sequence {
			delete(s.entries, index)
		}
	}
	return nil
}

type sequenceModel struct {
	steps    []llm.Step
	calls    int
	messages [][]llm.Message
}

func (m *sequenceModel) Step(_ context.Context, _, _ string, messages []llm.Message, _ []llm.ToolSpec, _ func(string)) (llm.Step, error) {
	if m.calls >= len(m.steps) {
		return llm.Step{}, fmt.Errorf("unexpected model call")
	}
	m.messages = append(m.messages, append([]llm.Message(nil), messages...))
	step := m.steps[m.calls]
	m.calls++
	return step, nil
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

func TestProcessorMakesNonDeterminismPermanent(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	delivery := &fakeTaskDelivery{body: dispatch}
	publisher := new(fakePublisher)
	var inFlight atomic.Int32
	processor := Processor{
		Store:     fakeTaskStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "fail", ModelTier: "pro"}},
		Publisher: publisher, Model: llm.NewScripted(nil, model.ErrNonDeterministic), WorkerID: "worker-1",
		Lease: time.Minute, HeartbeatInterval: time.Hour, InFlight: &inFlight,
	}

	processor.Handle(context.Background(), delivery)
	require.Equal(t, model.OutcomeFailed, publisher.outcome.Kind)
	require.True(t, publisher.outcome.Permanent)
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

func TestProcessorResumesAfterFanInWithoutRespawning(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := &persistentJournalStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "plan", ModelTier: "pro"}, entries: make(map[int]journal.Entry)}
	modelClient := &sequenceModel{steps: []llm.Step{
		{Children: []llm.ChildSpec{{Prompt: "research", ModelTier: "flash"}}},
		{Result: "final answer"},
	}}
	publisher := new(fakePublisher)
	semaphore := new(countingSemaphore)
	var inFlight atomic.Int32
	processor := Processor{
		Store: store, Publisher: publisher, Model: modelClient, Semaphore: semaphore, WorkerID: "worker-1", Lease: time.Minute,
		HeartbeatInterval: time.Hour, MaxChildren: 5, MaxDepth: 3, MaxTurns: 3, InFlight: &inFlight,
	}

	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
	require.Equal(t, model.OutcomeSpawned, publisher.outcome.Kind)
	require.Equal(t, 1, publisher.outcome.SpawnSeq)
	require.Equal(t, model.KindModelCall, store.entries[0].Kind)
	require.Equal(t, model.KindSpawn, store.entries[1].Kind)
	require.Nil(t, store.entries[1].Result)

	store.entries[1] = journal.Entry{Seq: 1, Kind: model.KindSpawn, RequestHash: store.entries[1].RequestHash, Request: store.entries[1].Request, Result: json.RawMessage(`[{"prompt":"research","result":"notes","failed":false}]`)}
	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})

	require.Equal(t, model.OutcomeCompleted, publisher.outcome.Kind)
	require.Equal(t, "final answer", publisher.outcome.Result)
	require.Equal(t, 2, modelClient.calls, "the first model result was replayed, not generated again")
	require.Len(t, modelClient.messages[1], 3)
	require.Contains(t, modelClient.messages[1][2].Content, "Child task results")
	require.Contains(t, modelClient.messages[1][2].Content, "notes")
	require.Equal(t, model.KindModelCall, store.entries[2].Kind)
	require.Len(t, semaphore.holderIDs, 2, "replayed model results do not consume permits")
	require.NotEqual(t, semaphore.holderIDs[0], semaphore.holderIDs[1], "each live model call gets a fresh holder ID")
}

func TestProcessorReplaysTwoSpawnRoundsWithoutRespawning(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := &persistentJournalStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "plan", ModelTier: "pro"}, entries: make(map[int]journal.Entry)}
	modelClient := &sequenceModel{steps: []llm.Step{
		{Children: []llm.ChildSpec{{Prompt: "first research", ModelTier: "flash"}}},
		{Children: []llm.ChildSpec{{Prompt: "second research", ModelTier: "pro"}}},
		{Result: "final answer"},
	}}
	publisher := new(fakePublisher)
	var inFlight atomic.Int32
	processor := Processor{
		Store: store, Publisher: publisher, Model: modelClient, WorkerID: "worker-1", Lease: time.Minute,
		HeartbeatInterval: time.Hour, MaxChildren: 5, MaxDepth: 3, MaxTurns: 4, InFlight: &inFlight,
	}

	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
	require.Equal(t, model.OutcomeSpawned, publisher.outcome.Kind)
	require.Equal(t, 1, publisher.outcome.SpawnSeq)
	store.entries[1] = journal.Entry{Seq: 1, Kind: model.KindSpawn, RequestHash: store.entries[1].RequestHash, Request: store.entries[1].Request, Result: json.RawMessage(`[{"prompt":"first research","result":"first notes","failed":false}]`)}

	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
	require.Equal(t, model.OutcomeSpawned, publisher.outcome.Kind)
	require.Equal(t, 3, publisher.outcome.SpawnSeq)
	require.Equal(t, 2, modelClient.calls, "the first model call was replayed")
	store.entries[3] = journal.Entry{Seq: 3, Kind: model.KindSpawn, RequestHash: store.entries[3].RequestHash, Request: store.entries[3].Request, Result: json.RawMessage(`[{"prompt":"second research","result":"second notes","failed":false}]`)}

	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
	require.Equal(t, model.OutcomeCompleted, publisher.outcome.Kind)
	require.Equal(t, "final answer", publisher.outcome.Result)
	require.Equal(t, 3, modelClient.calls, "each model decision executed exactly once")
	require.Len(t, modelClient.messages[2], 4)
	require.Contains(t, modelClient.messages[2][2].Content, "first notes")
	require.Contains(t, modelClient.messages[2][3].Content, "second notes")

	for sequence, kind := range map[int]model.Kind{
		0: model.KindModelCall,
		1: model.KindSpawn,
		2: model.KindModelCall,
		3: model.KindSpawn,
		4: model.KindModelCall,
	} {
		require.Equal(t, kind, store.entries[sequence].Kind)
	}
	for _, outcome := range publisher.outcomes {
		require.Zero(t, outcome.Attempt, "normal fan-in continuations are not retries")
	}
}
