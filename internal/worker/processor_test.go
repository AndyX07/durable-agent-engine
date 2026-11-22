package worker

import (
	"bytes"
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
func (fakeTaskStore) AppendJournalResult(_ context.Context, _ string, _ int, result json.RawMessage) (json.RawMessage, error) {
	return result, nil
}
func (fakeTaskStore) TruncateJournalFrom(context.Context, string, int) error { return nil }

type fakePublisher struct {
	outcome  model.Outcome
	outcomes []model.Outcome
	failures int // fail this many publishes first, as a broker outage would
}

func (p *fakePublisher) PublishJSON(_ context.Context, key string, value any) error {
	if p.failures > 0 {
		p.failures--
		return errors.New("channel/connection is not open")
	}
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
	fenced  bool // HeartbeatTask reports that a newer attempt owns the task
	// replacedAt makes the intent at that step collide with a replacement's
	// entry, as if this worker froze just after passing the journal guard.
	replacedAt int
}

func (s *persistentJournalStore) ClaimTask(context.Context, string, string, time.Duration) (*model.Task, error) {
	return s.task, nil
}
func (persistentJournalStore) TaskStatus(context.Context, string) (model.TaskStatus, error) {
	return model.StatusRunning, nil
}
func (s *persistentJournalStore) HeartbeatTask(context.Context, string, string, int, time.Duration) error {
	if s.fenced {
		return model.ErrFenced
	}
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
	if s.replacedAt > 0 && sequence == s.replacedAt {
		s.fenced = true
		return errors.New("duplicate key value violates unique constraint \"task_events_pkey\"")
	}
	s.entries[sequence] = journal.Entry{Seq: sequence, Kind: kind, RequestHash: hash, Request: request}
	return nil
}

// AppendJournalResult rewrites the JSON the way Postgres JSONB does (here:
// different spacing), so tests see what a replay sees rather than exec's bytes.
func (s *persistentJournalStore) AppendJournalResult(_ context.Context, _ string, sequence int, result json.RawMessage) (json.RawMessage, error) {
	var stored bytes.Buffer
	if err := json.Indent(&stored, result, "", " "); err != nil {
		return nil, err
	}
	entry := s.entries[sequence]
	entry.Result = append(json.RawMessage(nil), stored.Bytes()...)
	s.entries[sequence] = entry
	return append(json.RawMessage(nil), stored.Bytes()...), nil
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

// A run's dispatches can still be in the queue when it is cancelled. They are
// expected, not a fault, so they are dropped rather than dead-lettered.
func TestProcessorAcknowledgesDispatchForCancelledTask(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	delivery := &fakeTaskDelivery{body: dispatch}
	processor := Processor{Store: fakeTaskStore{status: model.StatusCancelled}, WorkerID: "worker-1"}

	processor.Handle(context.Background(), delivery)
	require.True(t, delivery.acked)
	require.False(t, delivery.nacked)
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

type fakeTools struct {
	calls []llm.ToolCall
	err   error
}

func (f *fakeTools) Specs() []llm.ToolSpec {
	return []llm.ToolSpec{{Name: "echo", Description: "echo", Schema: json.RawMessage(`{"type":"object"}`)}}
}
func (f *fakeTools) Run(_ context.Context, _ *model.Task, _ int, call llm.ToolCall) (json.RawMessage, error) {
	f.calls = append(f.calls, call)
	if f.err != nil {
		return nil, f.err
	}
	return json.Marshal(map[string]string{"echo": call.Arguments})
}

func toolProcessor(store TaskStore, modelClient llm.Model, tools ToolRunner, publisher *fakePublisher) Processor {
	var inFlight atomic.Int32
	return Processor{
		Store: store, Publisher: publisher, Model: modelClient, Tools: tools, WorkerID: "worker-1", Lease: time.Minute,
		HeartbeatInterval: time.Hour, MaxChildren: 5, MaxDepth: 3, MaxTurns: 5, InFlight: &inFlight,
	}
}

func journalStore() *persistentJournalStore {
	return &persistentJournalStore{task: &model.Task{ID: "task-1", RunID: "run-1", Prompt: "save a note", ModelTier: "flash"}, entries: make(map[int]journal.Entry)}
}

func TestProcessorRunsToolCallAndContinues(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := journalStore()
	modelClient := &sequenceModel{steps: []llm.Step{
		{Result: "Saving.", ToolCalls: []llm.ToolCall{{ID: "call_1", Name: "echo", Arguments: `{"text":"hi"}`}}},
		{Result: "saved"},
	}}
	tools := new(fakeTools)
	publisher := new(fakePublisher)

	toolProcessor(store, modelClient, tools, publisher).Handle(context.Background(), &fakeTaskDelivery{body: dispatch})

	require.Equal(t, model.OutcomeCompleted, publisher.outcome.Kind, "a tool call is not a final answer")
	require.Equal(t, "saved", publisher.outcome.Result)
	require.Len(t, tools.calls, 1)
	second := modelClient.messages[1]
	require.Len(t, second, 4)
	require.Equal(t, llm.Message{Role: llm.RoleAssistant, Content: "Saving.", ToolCalls: []llm.ToolCall{{ID: "call_1", Name: "echo", Arguments: `{"text":"hi"}`}}}, second[2])
	require.Equal(t, llm.RoleTool, second[3].Role)
	require.Equal(t, "call_1", second[3].ToolCallID)
	require.JSONEq(t, `{"echo":"{\"text\":\"hi\"}"}`, second[3].Content)
	for sequence, kind := range map[int]model.Kind{0: model.KindModelCall, 1: model.KindToolCall, 2: model.KindModelCall} {
		require.Equal(t, kind, store.entries[sequence].Kind)
	}
}

func TestProcessorReplaysCompletedToolStepWithoutRunningItAgain(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := journalStore()
	// The second model call fails, as if the worker died after the tool ran.
	modelClient := &sequenceModel{steps: []llm.Step{
		{ToolCalls: []llm.ToolCall{{ID: "call_1", Name: "echo", Arguments: `{"text":"hi"}`}}},
	}}
	tools := new(fakeTools)
	publisher := new(fakePublisher)
	processor := toolProcessor(store, modelClient, tools, publisher)

	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
	require.Equal(t, model.OutcomeFailed, publisher.outcome.Kind)
	require.False(t, publisher.outcome.Permanent)
	require.Len(t, tools.calls, 1)

	modelClient.steps = append(modelClient.steps, llm.Step{Result: "saved"})
	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})

	require.Equal(t, model.OutcomeCompleted, publisher.outcome.Kind)
	require.Len(t, tools.calls, 1, "the recorded tool result was replayed, not executed again")
	require.Equal(t, 2, modelClient.calls, "the first model call was replayed, not generated again")
	require.JSONEq(t, `{"echo":"{\"text\":\"hi\"}"}`, modelClient.messages[1][3].Content)
}

func TestProcessorJournalsEachToolCallInATurnInOrder(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := journalStore()
	modelClient := &sequenceModel{steps: []llm.Step{
		{ToolCalls: []llm.ToolCall{
			{ID: "call_1", Name: "echo", Arguments: `{"text":"one"}`},
			{ID: "call_2", Name: "echo", Arguments: `{"text":"two"}`},
		}},
		{Children: []llm.ChildSpec{{Prompt: "research", ModelTier: "flash"}}},
	}}
	tools := new(fakeTools)
	publisher := new(fakePublisher)

	toolProcessor(store, modelClient, tools, publisher).Handle(context.Background(), &fakeTaskDelivery{body: dispatch})

	require.Equal(t, []string{"call_1", "call_2"}, []string{tools.calls[0].ID, tools.calls[1].ID})
	replies := modelClient.messages[1][3:]
	require.Equal(t, "call_1", replies[0].ToolCallID)
	require.Equal(t, "call_2", replies[1].ToolCallID)
	require.Equal(t, model.OutcomeSpawned, publisher.outcome.Kind)
	require.Equal(t, 4, publisher.outcome.SpawnSeq, "model 0, tools 1-2, model 3, spawn 4")
	for sequence, kind := range map[int]model.Kind{0: model.KindModelCall, 1: model.KindToolCall, 2: model.KindToolCall, 3: model.KindModelCall, 4: model.KindSpawn} {
		require.Equal(t, kind, store.entries[sequence].Kind)
	}
}

func TestProcessorFailsTaskOnToolInfrastructureError(t *testing.T) {
	for _, test := range []struct {
		name      string
		err       error
		permanent bool
	}{
		{name: "transient", err: errors.New("disk unavailable"), permanent: false},
		{name: "permanent", err: fmt.Errorf("claim abandoned: %w", model.ErrPermanent), permanent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
			require.NoError(t, err)
			modelClient := &sequenceModel{steps: []llm.Step{{ToolCalls: []llm.ToolCall{{ID: "call_1", Name: "echo"}}}}}
			publisher := new(fakePublisher)

			toolProcessor(journalStore(), modelClient, &fakeTools{err: test.err}, publisher).Handle(context.Background(), &fakeTaskDelivery{body: dispatch})

			require.Equal(t, model.OutcomeFailed, publisher.outcome.Kind)
			require.Equal(t, test.permanent, publisher.outcome.Permanent)
			require.Contains(t, publisher.outcome.Error, test.err.Error())
		})
	}
}

func TestProcessorDoesNotCompleteOnToolCallWithoutTools(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	modelClient := &sequenceModel{steps: []llm.Step{{Result: "", ToolCalls: []llm.ToolCall{{ID: "call_1", Name: "echo"}}}}}
	publisher := new(fakePublisher)

	toolProcessor(journalStore(), modelClient, nil, publisher).Handle(context.Background(), &fakeTaskDelivery{body: dispatch})

	require.Equal(t, model.OutcomeFailed, publisher.outcome.Kind, "previously this silently completed with an empty result")
	require.Contains(t, publisher.outcome.Error, "no tools are configured")
}

// Found by the chaos harness: a task that runs a tool, spawns, and resumes
// after fan-in rebuilds its conversation from the journal. If the first run
// put the tool's raw output in the conversation but the replay reads the
// stored (rewritten) form, the next model request no longer matches its
// journal entry and the task fails with a false determinism error.
func TestProcessorResumesAfterToolThenSpawnWithStoredResults(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := journalStore()
	modelClient := &sequenceModel{steps: []llm.Step{
		{ToolCalls: []llm.ToolCall{{ID: "call_1", Name: "echo", Arguments: `{"text":"plan"}`}}},
		{Children: []llm.ChildSpec{{Prompt: "research", ModelTier: "flash"}}},
		{Result: "final answer"},
	}}
	publisher := new(fakePublisher)
	processor := toolProcessor(store, modelClient, new(fakeTools), publisher)

	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
	require.Equal(t, model.OutcomeSpawned, publisher.outcome.Kind)
	store.entries[3] = journal.Entry{Seq: 3, Kind: model.KindSpawn, RequestHash: store.entries[3].RequestHash, Request: store.entries[3].Request, Result: json.RawMessage(`[{"prompt":"research","result":"notes","failed":false}]`)}

	processor.Handle(context.Background(), &fakeTaskDelivery{body: dispatch})
	require.Equal(t, model.OutcomeCompleted, publisher.outcome.Kind, "resumed without a determinism error: %s", publisher.outcome.Error)
	require.Equal(t, "final answer", publisher.outcome.Result)
}

// A worker that lost its task — frozen past its lease, then woken up — finds
// out before its next journal write, and stops without calling the model or
// reporting anything: the task belongs to the attempt that replaced it.
func TestProcessorStopsQuietlyWhenANewerAttemptOwnsTheTask(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := journalStore()
	store.fenced = true
	modelClient := &sequenceModel{steps: []llm.Step{{Result: "should not be asked"}}}
	publisher := new(fakePublisher)
	delivery := &fakeTaskDelivery{body: dispatch}

	toolProcessor(store, modelClient, new(fakeTools), publisher).Handle(context.Background(), delivery)

	require.Zero(t, modelClient.calls, "no model call after losing the task")
	require.Empty(t, publisher.outcomes, "nothing to report: the outcome belongs to the newer attempt")
	require.Empty(t, store.entries, "the journal was not touched")
	require.True(t, delivery.acked, "the stale dispatch is let go")
}

// The same loss of ownership can surface as a different error: a worker that
// froze just after passing the journal guard wakes to find its replacement's
// entry at that step. It must still stop quietly, not report a failure.
func TestProcessorStopsQuietlyWhenItFindsItsReplacementsJournalEntry(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	store := journalStore()
	store.replacedAt = 1 // the tool step
	modelClient := &sequenceModel{steps: []llm.Step{{ToolCalls: []llm.ToolCall{{ID: "call_1", Name: "echo"}}}}}
	tools := new(fakeTools)
	publisher := new(fakePublisher)
	delivery := &fakeTaskDelivery{body: dispatch}

	toolProcessor(store, modelClient, tools, publisher).Handle(context.Background(), delivery)

	require.Empty(t, tools.calls, "the tool did not run")
	require.Empty(t, publisher.outcomes, "no failure reported for an attempt that was replaced")
	require.True(t, delivery.acked)
}

// While the broker is unreachable the finished outcome is not thrown away:
// the worker keeps trying until it gets through, then acknowledges.
func TestProcessorRetriesPublishingAnOutcomeUntilTheBrokerIsBack(t *testing.T) {
	dispatch, err := json.Marshal(model.Dispatch{TaskID: "task-1"})
	require.NoError(t, err)
	publisher := &fakePublisher{failures: 2}
	delivery := &fakeTaskDelivery{body: dispatch}
	modelClient := &sequenceModel{steps: []llm.Step{{Result: "answer"}}}

	toolProcessor(journalStore(), modelClient, nil, publisher).Handle(context.Background(), delivery)

	require.Len(t, publisher.outcomes, 1, "published once it could be")
	require.Equal(t, "answer", publisher.outcome.Result)
	require.True(t, delivery.acked)
	require.False(t, delivery.nacked)
	require.Equal(t, 1, modelClient.calls, "the work was not redone")
}
