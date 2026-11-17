package journal

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

type fakeStore struct {
	entries    []Entry
	truncation []int
	// rewrite, when set, changes results on the way in, as JSONB does.
	rewrite func(json.RawMessage) json.RawMessage
}

func (s *fakeStore) LoadJournal(context.Context, string) ([]Entry, error) {
	return append([]Entry(nil), s.entries...), nil
}
func (s *fakeStore) AppendJournalIntent(_ context.Context, _ string, seq int, kind model.Kind, hash string, request json.RawMessage) error {
	s.entries = append(s.entries, Entry{Seq: seq, Kind: kind, RequestHash: hash, Request: request})
	return nil
}
func (s *fakeStore) AppendJournalResult(_ context.Context, _ string, seq int, result json.RawMessage) (json.RawMessage, error) {
	stored := append(json.RawMessage(nil), result...)
	if s.rewrite != nil {
		stored = s.rewrite(stored)
	}
	for index := range s.entries {
		if s.entries[index].Seq == seq {
			s.entries[index].Result = stored
		}
	}
	return append(json.RawMessage(nil), stored...), nil
}
func (s *fakeStore) TruncateJournalFrom(_ context.Context, _ string, seq int) error {
	s.truncation = append(s.truncation, seq)
	kept := s.entries[:0]
	for _, entry := range s.entries {
		if entry.Seq < seq {
			kept = append(kept, entry)
		}
	}
	s.entries = kept
	return nil
}

func TestStepReturnsRecordedResultWithoutExecuting(t *testing.T) {
	request := map[string]any{"prompt": "hello"}
	canonical, err := CanonicalBytes(request)
	require.NoError(t, err)
	store := &fakeStore{entries: []Entry{{Seq: 0, Kind: model.KindModelCall, RequestHash: Hash(canonical), Request: canonical, Result: json.RawMessage(`{"result":"cached"}`)}}}
	journal, err := Open(context.Background(), store, "task-1")
	require.NoError(t, err)
	executed := false
	result, replayed, err := journal.Step(context.Background(), 0, model.KindModelCall, request, func() (json.RawMessage, error) {
		executed = true
		return json.RawMessage(`{}`), nil
	})
	require.NoError(t, err)
	require.True(t, replayed)
	require.False(t, executed)
	require.JSONEq(t, `{"result":"cached"}`, string(result))
}

func TestOpenDerivesMissingRequestHash(t *testing.T) {
	request := map[string]any{"prompt": "hello"}
	canonical, err := CanonicalBytes(request)
	require.NoError(t, err)
	store := &fakeStore{entries: []Entry{{Seq: 0, Kind: model.KindModelCall, Request: canonical, Result: json.RawMessage(`{"result":"cached"}`)}}}
	journal, err := Open(context.Background(), store, "task-1")
	require.NoError(t, err)

	_, replayed, err := journal.Step(context.Background(), 0, model.KindModelCall, request, func() (json.RawMessage, error) {
		return nil, errors.New("replayed step must not execute")
	})
	require.NoError(t, err)
	require.True(t, replayed)
}

func TestStepRejectsNonDeterministicRequest(t *testing.T) {
	canonical, err := CanonicalBytes(map[string]any{"prompt": "old"})
	require.NoError(t, err)
	store := &fakeStore{entries: []Entry{{Seq: 0, Kind: model.KindModelCall, RequestHash: Hash(canonical), Request: canonical, Result: json.RawMessage(`{}`)}}}
	journal, err := Open(context.Background(), store, "task-1")
	require.NoError(t, err)
	_, _, err = journal.Step(context.Background(), 0, model.KindModelCall, map[string]any{"prompt": "new"}, func() (json.RawMessage, error) { return nil, nil })
	require.ErrorIs(t, err, model.ErrNonDeterministic)
}

func TestStepTruncatesUnknownOutcomeAndClearsMemory(t *testing.T) {
	request := map[string]any{"prompt": "hello"}
	canonical, err := CanonicalBytes(request)
	require.NoError(t, err)
	store := &fakeStore{entries: []Entry{
		{Seq: 0, Kind: model.KindModelCall, RequestHash: Hash(canonical), Request: canonical, Result: json.RawMessage(`{"result":"known"}`)},
		{Seq: 1, Kind: model.KindSpawn, RequestHash: Hash(canonical), Request: canonical},
		{Seq: 2, Kind: model.KindModelCall, RequestHash: Hash(canonical), Request: canonical, Result: json.RawMessage(`{"result":"ghost"}`)},
	}}
	journal, err := Open(context.Background(), store, "task-1")
	require.NoError(t, err)
	result, replayed, err := journal.Step(context.Background(), 1, model.KindSpawn, request, func() (json.RawMessage, error) { return json.RawMessage(`{"result":"new"}`), nil })
	require.NoError(t, err)
	require.False(t, replayed)
	require.JSONEq(t, `{"result":"new"}`, string(result))
	require.Equal(t, []int{1}, store.truncation)
	_, exists := journal.entries[2]
	require.False(t, exists)
}

func TestCanonicalBytesIsStableAcrossMapOrderAndRoundTrip(t *testing.T) {
	first, err := CanonicalBytes(map[string]any{"b": []any{2, 1}, "a": map[string]any{"z": true, "x": "value"}})
	require.NoError(t, err)
	second, err := CanonicalBytes(map[string]any{"a": map[string]any{"x": "value", "z": true}, "b": []any{2, 1}})
	require.NoError(t, err)
	require.Equal(t, first, second)
	var roundTrip map[string]any
	require.NoError(t, json.Unmarshal(first, &roundTrip))
	third, err := CanonicalBytes(roundTrip)
	require.NoError(t, err)
	require.Equal(t, first, third)
}

func TestReplayOfFiveStepsDoesNotExecute(t *testing.T) {
	requests := []map[string]int{
		{"step": 0},
		{"step": 1},
		{"step": 2},
		{"step": 3},
		{"step": 4},
	}
	kinds := []model.Kind{
		model.KindModelCall,
		model.KindSpawn,
		model.KindModelCall,
		model.KindSpawn,
		model.KindModelCall,
	}
	store := new(fakeStore)
	for sequence, request := range requests {
		canonical, err := CanonicalBytes(request)
		require.NoError(t, err)
		store.entries = append(store.entries, Entry{
			Seq: sequence, Kind: kinds[sequence], RequestHash: Hash(canonical), Request: canonical,
			Result: json.RawMessage(`{"cached":true}`),
		})
	}

	journal, err := Open(context.Background(), store, "task-1")
	require.NoError(t, err)
	executions := 0
	for sequence, request := range requests {
		_, replayed, err := journal.Step(context.Background(), sequence, kinds[sequence], request, func() (json.RawMessage, error) {
			executions++
			return json.RawMessage(`{"live":true}`), nil
		})
		require.NoError(t, err)
		require.True(t, replayed)
	}
	require.Zero(t, executions)
}

func TestStepReturnsTheStoredFormOnFirstRunAndReplay(t *testing.T) {
	store := &fakeStore{rewrite: func(result json.RawMessage) json.RawMessage {
		return json.RawMessage(`{"b": 2, "a": 1}`) // what JSONB might hand back
	}}
	ctx := context.Background()
	first, err := Open(ctx, store, "task")
	require.NoError(t, err)
	live, replayed, err := first.Step(ctx, 0, model.KindToolCall, "request", func() (json.RawMessage, error) {
		return json.RawMessage(`{"a":1,"b":2}`), nil
	})
	require.NoError(t, err)
	require.False(t, replayed)

	second, err := Open(ctx, store, "task")
	require.NoError(t, err)
	again, replayed, err := second.Step(ctx, 0, model.KindToolCall, "request", nil)
	require.NoError(t, err)
	require.True(t, replayed)
	require.Equal(t, string(again), string(live), "first run and replay see the same bytes")
}

func TestGuardProtectsWritesButNotReplays(t *testing.T) {
	ctx := context.Background()
	store := &fakeStore{}
	owner, err := Open(ctx, store, "task")
	require.NoError(t, err)
	checks := 0
	owner.Guard = func(context.Context) error { checks++; return nil }
	_, _, err = owner.Step(ctx, 0, model.KindToolCall, "done", func() (json.RawMessage, error) { return json.RawMessage(`{}`), nil })
	require.NoError(t, err)
	_, _, _ = owner.Step(ctx, 1, model.KindToolCall, "unfinished", func() (json.RawMessage, error) { return nil, errors.New("crashed") })
	require.Equal(t, 2, checks, "every write is checked")

	// A worker that lost the task can still read, but can no longer write:
	// not a new step, and not a truncation of an unfinished one.
	zombie, err := Open(ctx, store, "task")
	require.NoError(t, err)
	zombie.Guard = func(context.Context) error { return model.ErrFenced }
	_, replayed, err := zombie.Step(ctx, 0, model.KindToolCall, "done", nil)
	require.NoError(t, err)
	require.True(t, replayed)
	_, _, err = zombie.Step(ctx, 1, model.KindToolCall, "unfinished", func() (json.RawMessage, error) {
		t.Fatal("a fenced worker must not run the step")
		return nil, nil
	})
	require.ErrorIs(t, err, model.ErrFenced)
	require.Empty(t, store.truncation, "the replacement's journal was left alone")
	require.Len(t, store.entries, 2)
}
