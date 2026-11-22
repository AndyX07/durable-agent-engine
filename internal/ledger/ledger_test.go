package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
	"github.com/stretchr/testify/require"
)

// memoryStore applies the same rules as the tool_calls SQL. Staleness is a
// flag here rather than a clock, so a test can say "this claim is abandoned".
type memoryStore struct {
	mu        sync.Mutex
	rows      map[string]*claimRow
	stored    []storedResult
	onState   func(*claimRow) // runs on each state read, to simulate another owner
	loseRace  bool            // another worker wins the next reclaim
	stateRead int
}

type claimRow struct {
	owner  string
	result json.RawMessage
	stale  bool
}

type storedResult struct {
	key       string
	reclaimed bool
}

func newMemoryStore() *memoryStore {
	return &memoryStore{rows: make(map[string]*claimRow)}
}

func (s *memoryStore) ClaimToolCall(_ context.Context, claim model.ToolClaim) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.rows[claim.Key]; exists {
		return false, nil
	}
	s.rows[claim.Key] = &claimRow{owner: claim.Owner}
	return true, nil
}

func (s *memoryStore) ToolCallState(_ context.Context, key string, _ time.Duration) (json.RawMessage, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.rows[key]
	s.stateRead++
	if s.onState != nil {
		s.onState(row)
	}
	return row.result, row.stale, nil
}

func (s *memoryStore) ReclaimToolCall(_ context.Context, key, owner string, _ time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.rows[key]
	if s.loseRace {
		row.owner, row.stale, row.result = "winner", false, json.RawMessage(`{"by":"winner"}`)
		return false, nil
	}
	if row.result != nil || !row.stale {
		return false, nil
	}
	row.owner, row.stale = owner, false
	return true, nil
}

func (s *memoryStore) StoreToolResult(_ context.Context, key, owner string, result json.RawMessage, reclaimed bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.rows[key]
	if row.owner != owner || row.result != nil {
		return store.ErrClaimLost
	}
	row.result = result
	s.stored = append(s.stored, storedResult{key: key, reclaimed: reclaimed})
	return nil
}

func (s *memoryStore) ReleaseToolCall(_ context.Context, key, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if row, ok := s.rows[key]; ok && row.owner == owner && row.result == nil {
		delete(s.rows, key)
	}
	return nil
}

// countingTool records how many times its effect happened.
type countingTool struct {
	idempotent bool
	runs       int
	err        error
	block      bool
}

func (c *countingTool) Spec() llm.ToolSpec {
	return llm.ToolSpec{Name: "effect", Description: "has a side effect", Schema: json.RawMessage(`{"type":"object"}`)}
}
func (c *countingTool) Idempotent() bool { return c.idempotent }
func (c *countingTool) Execute(ctx context.Context, _ *model.Task, _ string) (json.RawMessage, error) {
	if c.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	c.runs++
	if c.err != nil {
		return nil, c.err
	}
	return json.RawMessage(`{"done":true}`), nil
}

var task = &model.Task{ID: "task-1", RunID: "run-1"}

func runner(t *testing.T, ledgerStore Store, tool tools.Tool) Runner {
	t.Helper()
	registry, err := tools.NewRegistry(tool)
	require.NoError(t, err)
	return Runner{Store: ledgerStore, Tools: registry, WorkerID: "worker-1", ReclaimAfter: time.Minute, PollInterval: time.Millisecond}
}

func effectCall() llm.ToolCall {
	return llm.ToolCall{ID: "call_1", Name: "effect", Arguments: `{"to":"ops"}`}
}

func keyFor(seq int, call llm.ToolCall) string {
	return Key(task.RunID, task.ID, seq, call.Name, journal.CanonicalArguments(call.Arguments))
}

func TestRunExecutesOnceAndRecordsTheResult(t *testing.T) {
	ledgerStore := newMemoryStore()
	tool := &countingTool{}
	result, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())

	require.NoError(t, err)
	require.JSONEq(t, `{"done":true}`, string(result))
	require.Equal(t, 1, tool.runs)
	require.Equal(t, []storedResult{{key: keyFor(3, effectCall()), reclaimed: false}}, ledgerStore.stored)
}

func TestRunReusesAResolvedClaimWithoutRunningTheTool(t *testing.T) {
	ledgerStore := newMemoryStore()
	ledgerStore.rows[keyFor(3, effectCall())] = &claimRow{owner: "earlier-attempt", result: json.RawMessage(`{"done":"earlier"}`)}
	tool := &countingTool{}

	result, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())
	require.NoError(t, err)
	require.JSONEq(t, `{"done":"earlier"}`, string(result))
	require.Zero(t, tool.runs, "the effect already happened in an earlier attempt")
}

func TestRunWaitsForALiveOwnerAndReusesItsResult(t *testing.T) {
	ledgerStore := newMemoryStore()
	ledgerStore.rows[keyFor(3, effectCall())] = &claimRow{owner: "still-running"}
	ledgerStore.onState = func(row *claimRow) {
		if ledgerStore.stateRead == 3 {
			row.result = json.RawMessage(`{"done":"by owner"}`)
		}
	}
	tool := &countingTool{idempotent: true}

	result, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())
	require.NoError(t, err)
	require.JSONEq(t, `{"done":"by owner"}`, string(result))
	require.Zero(t, tool.runs, "a recent claim is waited on, not taken over")
}

func TestRunTakesOverAnAbandonedClaimForAnIdempotentTool(t *testing.T) {
	ledgerStore := newMemoryStore()
	ledgerStore.rows[keyFor(3, effectCall())] = &claimRow{owner: "dead-worker", stale: true}
	tool := &countingTool{idempotent: true}

	result, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())
	require.NoError(t, err)
	require.JSONEq(t, `{"done":true}`, string(result))
	require.Equal(t, 1, tool.runs)
	require.Equal(t, []storedResult{{key: keyFor(3, effectCall()), reclaimed: true}}, ledgerStore.stored,
		"a reclaimed call is labelled, not hidden")
}

func TestRunRefusesAnAbandonedClaimForANonIdempotentTool(t *testing.T) {
	ledgerStore := newMemoryStore()
	ledgerStore.rows[keyFor(3, effectCall())] = &claimRow{owner: "dead-worker", stale: true}
	tool := &countingTool{idempotent: false}

	_, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())
	require.ErrorIs(t, err, model.ErrPermanent)
	require.Zero(t, tool.runs, "it may already have happened, so it never runs again")
	require.Equal(t, "dead-worker", ledgerStore.rows[keyFor(3, effectCall())].owner, "the claim is left as evidence")
}

func TestRunUsesTheWinnersResultAfterLosingAReclaimRace(t *testing.T) {
	ledgerStore := newMemoryStore()
	ledgerStore.rows[keyFor(3, effectCall())] = &claimRow{owner: "dead-worker", stale: true}
	ledgerStore.loseRace = true
	tool := &countingTool{idempotent: true}

	result, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())
	require.NoError(t, err)
	require.JSONEq(t, `{"by":"winner"}`, string(result))
	require.Zero(t, tool.runs)
}

func TestRunReleasesTheClaimOnlyWhenRepeatingIsSafe(t *testing.T) {
	for _, test := range []struct {
		name       string
		idempotent bool
		released   bool
	}{
		{name: "idempotent tool", idempotent: true, released: true},
		{name: "non-idempotent tool", idempotent: false, released: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ledgerStore := newMemoryStore()
			tool := &countingTool{idempotent: test.idempotent, err: errors.New("disk unavailable")}

			_, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())
			require.ErrorContains(t, err, "disk unavailable")
			_, stillClaimed := ledgerStore.rows[keyFor(3, effectCall())]
			require.Equal(t, !test.released, stillClaimed,
				"a failed non-idempotent call may have had its effect, so its claim must stay")
		})
	}
}

func TestRunAnswersAnUnknownToolWithoutClaiming(t *testing.T) {
	ledgerStore := newMemoryStore()
	result, err := runner(t, ledgerStore, &countingTool{}).Run(context.Background(), task, 3, llm.ToolCall{Name: "missing"})
	require.NoError(t, err, "an unknown tool is the model's mistake, not a task failure")
	require.JSONEq(t, `{"error":"unknown tool \"missing\""}`, string(result))
	require.Empty(t, ledgerStore.rows)
}

func TestRunBoundsAToolWithItsTimeout(t *testing.T) {
	r := runner(t, newMemoryStore(), &countingTool{block: true, idempotent: true})
	r.ToolTimeout = 20 * time.Millisecond
	_, err := r.Run(context.Background(), task, 3, effectCall())
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestRunStopsWaitingWhenTheTaskIsCancelled(t *testing.T) {
	ledgerStore := newMemoryStore()
	ledgerStore.rows[keyFor(3, effectCall())] = &claimRow{owner: "still-running"}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := runner(t, ledgerStore, &countingTool{}).Run(ctx, task, 3, effectCall())
	require.ErrorIs(t, err, context.DeadlineExceeded, "a fenced task stops waiting")
}

func TestKeyCoversPositionAndContent(t *testing.T) {
	base := Key("run", "task", 3, "write_file", journal.CanonicalArguments(`{"path":"a.md","content":"x"}`))
	require.Equal(t, base, Key("run", "task", 3, "write_file", journal.CanonicalArguments(`{ "content": "x", "path": "a.md" }`)),
		"formatting and key order do not change the key")
	require.NotEqual(t, base, Key("run", "task", 4, "write_file", journal.CanonicalArguments(`{"path":"a.md","content":"x"}`)))
	require.NotEqual(t, base, Key("run", "task", 3, "write_file", journal.CanonicalArguments(`{"path":"b.md","content":"x"}`)),
		"after truncation the same step can hold a different call")
	require.NotEqual(t, base, Key("run", "task", 3, "read_file", journal.CanonicalArguments(`{"path":"a.md","content":"x"}`)))
	require.NotEqual(t, base, Key("run", "other", 3, "write_file", journal.CanonicalArguments(`{"path":"a.md","content":"x"}`)))
	require.Equal(t, []byte(`{"path":`), journal.CanonicalArguments(`{"path":`), "invalid JSON is used as written")
	require.Equal(t, journal.Hash(journal.CanonicalArguments(`{"b":1,"a":2}`)), journal.Hash([]byte(`{"a":2,"b":1}`)))
}

func TestRunReleasesANonIdempotentClaimWhenNothingWasSent(t *testing.T) {
	ledgerStore := newMemoryStore()
	tool := &countingTool{idempotent: false, err: fmt.Errorf("%w: connection refused", tools.ErrNotPerformed)}

	_, err := runner(t, ledgerStore, tool).Run(context.Background(), task, 3, effectCall())
	require.ErrorIs(t, err, tools.ErrNotPerformed)
	require.Empty(t, ledgerStore.rows, "the effect certainly did not happen, so the retry may run it")
}
