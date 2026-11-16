package store_test

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/ledger"
	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// effectTool counts how many times its side effect actually happened. That
// count — not anything the database says — is what the scenarios assert on.
type effectTool struct {
	idempotent bool
	effects    atomic.Int32
	delay      time.Duration
}

func (e *effectTool) Spec() llm.ToolSpec {
	return llm.ToolSpec{Name: "effect", Description: "has a side effect", Schema: json.RawMessage(`{"type":"object"}`)}
}
func (e *effectTool) Idempotent() bool { return e.idempotent }
func (e *effectTool) Execute(context.Context, *model.Task, string) (json.RawMessage, error) {
	time.Sleep(e.delay)
	e.effects.Add(1)
	return json.RawMessage(`{"sent":true}`), nil
}

type ledgerFixture struct {
	db   *store.Store
	pool *pgxpool.Pool
	ctx  context.Context
	task *model.Task
	call llm.ToolCall
	seq  int
}

func newLedgerFixture(t *testing.T) ledgerFixture {
	t.Helper()
	db, pool, ctx := openRecoveryStore(t)
	run, taskID := recoveryRun(t, db, pool, ctx)
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DELETE FROM tool_calls WHERE run_id = $1`, run.ID) })
	task, err := db.ClaimTask(ctx, taskID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, task)
	return ledgerFixture{db: db, pool: pool, ctx: ctx, task: task, seq: 1,
		call: llm.ToolCall{ID: "call_1", Name: "effect", Arguments: `{"message":"report ready"}`}}
}

func (f ledgerFixture) runner(t *testing.T, tool tools.Tool, worker string, reclaimAfter time.Duration) ledger.Runner {
	t.Helper()
	registry, err := tools.NewRegistry(tool)
	require.NoError(t, err)
	return ledger.Runner{Store: f.db, Tools: registry, WorkerID: worker, ReclaimAfter: reclaimAfter, PollInterval: 50 * time.Millisecond}
}

// step runs the call the way the worker does: the ledger inside a journal step.
func (f ledgerFixture) step(runner ledger.Runner) (json.RawMessage, error) {
	j, err := journal.Open(f.ctx, f.db, f.task.ID)
	if err != nil {
		return nil, err
	}
	result, _, err := j.Step(f.ctx, f.seq, model.KindToolCall, f.call, func() (json.RawMessage, error) {
		return runner.Run(f.ctx, f.task, f.seq, f.call)
	})
	return result, err
}

// crashAfterIntent leaves exactly what a worker leaves when it dies right after
// journaling the step's intent.
func (f ledgerFixture) crashAfterIntent(t *testing.T) {
	t.Helper()
	request, err := journal.CanonicalBytes(f.call)
	require.NoError(t, err)
	require.NoError(t, f.db.AppendJournalIntent(f.ctx, f.task.ID, f.seq, model.KindToolCall, journal.Hash(request), request))
}

// abandonClaim leaves a claim from a worker that died before the tool ran, or
// while it ran — the two are indistinguishable, which is the whole problem.
func (f ledgerFixture) abandonClaim(t *testing.T, age time.Duration) {
	t.Helper()
	canonical, err := journal.CanonicalBytes(json.RawMessage(f.call.Arguments))
	require.NoError(t, err)
	owned, err := f.db.ClaimToolCall(f.ctx, model.ToolClaim{
		Key:   ledger.Key(f.task.RunID, f.task.ID, f.seq, f.call.Name, canonical),
		RunID: f.task.RunID, TaskID: f.task.ID, StepSeq: f.seq, ToolName: f.call.Name,
		ArgsHash: journal.Hash(canonical), Owner: "dead-worker/claim",
	})
	require.NoError(t, err)
	require.True(t, owned)
	_, err = f.pool.Exec(f.ctx, `UPDATE tool_calls SET claimed_at = now() - $2 * interval '1 second' WHERE task_id = $1`, f.task.ID, age.Seconds())
	require.NoError(t, err)
}

func (f ledgerFixture) toolEvents(t *testing.T) []bool {
	t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT (payload->>'reclaimed')::bool FROM events WHERE run_id = $1 AND type = 'tool_called' ORDER BY seq`, f.task.RunID)
	require.NoError(t, err)
	defer rows.Close()
	var reclaimed []bool
	for rows.Next() {
		var flag bool
		require.NoError(t, rows.Scan(&flag))
		reclaimed = append(reclaimed, flag)
	}
	return reclaimed
}

// S2: the worker dies after the tool's effect landed and the ledger recorded
// it, but before the journal recorded the result. The journal alone would
// re-execute; the ledger returns the recorded result instead.
func TestS2CrashAfterEffectBeforeJournalResultDoesNotRepeatIt(t *testing.T) {
	f := newLedgerFixture(t)
	tool := &effectTool{idempotent: false}
	first := f.runner(t, tool, "worker-a", time.Minute)

	f.crashAfterIntent(t)
	_, err := first.Run(f.ctx, f.task, f.seq, f.call) // the effect happens, then the worker dies
	require.NoError(t, err)

	result, err := f.step(f.runner(t, tool, "worker-b", time.Minute))
	require.NoError(t, err)
	require.JSONEq(t, `{"sent":true}`, string(result))
	require.EqualValues(t, 1, tool.effects.Load(), "even a non-idempotent effect happened exactly once")
	require.Equal(t, []bool{false}, f.toolEvents(t))
}

// S3, first window: the worker dies after journaling the intent but before
// claiming. Nothing ran, and the retry runs it once.
func TestS3CrashBeforeClaimRunsTheToolOnce(t *testing.T) {
	f := newLedgerFixture(t)
	tool := &effectTool{idempotent: false}
	f.crashAfterIntent(t)

	_, err := f.step(f.runner(t, tool, "worker-b", time.Minute))
	require.NoError(t, err)
	require.EqualValues(t, 1, tool.effects.Load())
}

// S19 (and S3's second window for an idempotent tool): a claim with no result,
// abandoned by a dead worker. Re-running is harmless, so the retry takes the
// claim over, and the takeover is recorded rather than hidden.
func TestS19AbandonedIdempotentClaimIsReclaimedAndCompletes(t *testing.T) {
	f := newLedgerFixture(t)
	tool := &effectTool{idempotent: true}
	f.crashAfterIntent(t)
	f.abandonClaim(t, 10*time.Minute)

	result, err := f.step(f.runner(t, tool, "worker-b", time.Minute))
	require.NoError(t, err)
	require.JSONEq(t, `{"sent":true}`, string(result))
	require.EqualValues(t, 1, tool.effects.Load())
	require.Equal(t, []bool{true}, f.toolEvents(t), "tool_called says this call was reclaimed")
}

// S19 on the real clock: a fresh claim is waited on until it goes stale by
// the database's own clock, then taken over.
func TestS19FreshClaimIsWaitedOnUntilStaleThenReclaimed(t *testing.T) {
	f := newLedgerFixture(t)
	tool := &effectTool{idempotent: true}
	f.abandonClaim(t, 0)

	started := time.Now()
	_, err := f.runner(t, tool, "worker-b", time.Second).Run(f.ctx, f.task, f.seq, f.call)
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(started), 900*time.Millisecond, "it waited for the claim to go stale")
	require.EqualValues(t, 1, tool.effects.Load())
}

// S20 (and S3's second window for a non-idempotent tool): the same abandoned
// claim, but repeating the effect is not safe. The task fails permanently and
// the effect is never attempted again.
func TestS20AbandonedNonIdempotentClaimFailsPermanentlyAndNeverReruns(t *testing.T) {
	f := newLedgerFixture(t)
	tool := &effectTool{idempotent: false}
	f.crashAfterIntent(t)
	f.abandonClaim(t, 10*time.Minute)

	_, err := f.step(f.runner(t, tool, "worker-b", time.Minute))
	require.ErrorIs(t, err, model.ErrPermanent)
	require.Zero(t, tool.effects.Load())
	var owner string
	var result *string
	require.NoError(t, f.pool.QueryRow(f.ctx, `SELECT claimed_by, result::text FROM tool_calls WHERE task_id = $1`, f.task.ID).Scan(&owner, &result))
	require.Equal(t, "dead-worker/claim", owner, "the unresolved claim stays as evidence for explicit replay")
	require.Nil(t, result)
	require.Empty(t, f.toolEvents(t))
}

// Two attempts reaching the same call at once — a zombie and its replacement —
// run the effect once between them.
func TestConcurrentRunnersOnOneCallRunTheEffectOnce(t *testing.T) {
	f := newLedgerFixture(t)
	tool := &effectTool{idempotent: false, delay: 200 * time.Millisecond}
	var wg sync.WaitGroup
	results := make([]json.RawMessage, 2)
	errs := make([]error, 2)
	for i, worker := range []string{"zombie", "replacement"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = f.runner(t, tool, worker, time.Minute).Run(f.ctx, f.task, f.seq, f.call)
		}()
	}
	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.JSONEq(t, string(results[0]), string(results[1]))
	require.EqualValues(t, 1, tool.effects.Load())
}

// An owner whose claim was taken over cannot overwrite the new owner's result.
func TestStoreToolResultRejectsAStaleOwner(t *testing.T) {
	f := newLedgerFixture(t)
	f.abandonClaim(t, 10*time.Minute)
	canonical, err := journal.CanonicalBytes(json.RawMessage(f.call.Arguments))
	require.NoError(t, err)
	key := ledger.Key(f.task.RunID, f.task.ID, f.seq, f.call.Name, canonical)

	reclaimed, err := f.db.ReclaimToolCall(f.ctx, key, "new-owner/claim", time.Minute)
	require.NoError(t, err)
	require.True(t, reclaimed)
	again, err := f.db.ReclaimToolCall(f.ctx, key, "third/claim", time.Minute)
	require.NoError(t, err)
	require.False(t, again, "a just-reclaimed claim is fresh again")

	err = f.db.StoreToolResult(f.ctx, key, "dead-worker/claim", json.RawMessage(`{"late":true}`), false)
	require.ErrorIs(t, err, store.ErrClaimLost)
	require.NoError(t, f.db.StoreToolResult(f.ctx, key, "new-owner/claim", json.RawMessage(`{"sent":true}`), true))
}
