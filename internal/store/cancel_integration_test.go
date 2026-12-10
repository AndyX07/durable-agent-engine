package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// spawnTwo claims the root and applies a spawn of two children, the way a
// worker and the applier would, and returns the children's IDs.
func spawnTwo(t *testing.T, ctx context.Context, db *store.Store, pool *pgxpool.Pool, runID, rootID string) (string, string) {
	t.Helper()
	root, err := db.ClaimTask(ctx, rootID, "worker-root", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, root, "claimed by someone else: is a live stack running against this database?")
	applied, err := db.ApplySpawned(ctx, model.Outcome{
		TaskID: rootID, RunID: runID, Attempt: root.Attempt, WorkerID: "worker-root", Kind: model.OutcomeSpawned,
		Children: []model.ChildSpec{{Prompt: "first", ModelTier: "flash"}, {Prompt: "second", ModelTier: "flash"}},
	}, 3, 5, 100)
	require.NoError(t, err)
	require.True(t, applied)
	var first, second string
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT min(id::text) FILTER (WHERE child_index = 0), min(id::text) FILTER (WHERE child_index = 1)
		FROM tasks WHERE parent_id = $1`, rootID).Scan(&first, &second))
	return first, second
}

func TestCancelRunStopsEveryUnfinishedTask(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	runningID, queuedID := spawnTwo(t, ctx, db, pool, run.ID, rootID)
	running, err := db.ClaimTask(ctx, runningID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, running)

	cancelled, err := db.CancelRun(ctx, run.ID, 100)
	require.NoError(t, err)
	require.Equal(t, 3, cancelled, "the blocked root, the running child and the queued child")

	var runStatus model.RunStatus
	var finished bool
	var remaining, total, used int
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT status, completed_at IS NOT NULL, token_budget_remaining, token_budget_total, tokens_used
		FROM runs WHERE id = $1`, run.ID).Scan(&runStatus, &finished, &remaining, &total, &used))
	require.Equal(t, model.RunCancelled, runStatus)
	require.True(t, finished)
	require.Equal(t, total-used, remaining, "the children's reserved estimates were handed back")

	var unfinished, outbox int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM tasks WHERE run_id = $1 AND status <> 'cancelled'`, run.ID).Scan(&unfinished))
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE task_id IN (SELECT id FROM tasks WHERE run_id = $1)`, run.ID).Scan(&outbox))
	require.Zero(t, unfinished)
	require.Zero(t, outbox, "dispatches not yet published are withdrawn")

	// The worker running a child finds out at its next heartbeat, and its
	// outcome, if it sends one anyway, is not applied.
	require.ErrorIs(t, db.HeartbeatTask(ctx, runningID, "worker-a", running.Attempt, time.Minute), model.ErrFenced)
	applied, err := db.ApplyCompleted(ctx, model.Outcome{TaskID: runningID, Attempt: running.Attempt, Kind: model.OutcomeCompleted, Result: "too late"}, 100)
	require.NoError(t, err)
	require.False(t, applied)

	// A dispatch for the queued child that was already in the broker finds
	// nothing to claim.
	claimed, err := db.ClaimTask(ctx, queuedID, "worker-b", time.Minute)
	require.NoError(t, err)
	require.Nil(t, claimed)
	status, err := db.TaskStatus(ctx, queuedID)
	require.NoError(t, err)
	require.Equal(t, model.StatusCancelled, status)

	rows, err := pool.Query(ctx, `SELECT type FROM events WHERE run_id = $1 ORDER BY seq DESC LIMIT 4`, run.ID)
	require.NoError(t, err)
	var types []string
	for rows.Next() {
		var kind string
		require.NoError(t, rows.Scan(&kind))
		types = append(types, kind)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"run_cancelled", "task_cancelled", "task_cancelled", "task_cancelled"}, types,
		"nothing happened after the cancel")

	_, err = db.CancelRun(ctx, run.ID, 100)
	require.ErrorIs(t, err, store.ErrRunFinished, "cancelling twice is refused")
}

func TestCancelRunRefusesRunsThatAreOverOrUnknown(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	root, err := db.ClaimTask(ctx, rootID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, root, "claimed by someone else: is a live stack running against this database?")
	applied, err := db.ApplyCompleted(ctx, model.Outcome{TaskID: rootID, Attempt: root.Attempt, Kind: model.OutcomeCompleted, Result: "done"}, 100)
	require.NoError(t, err)
	require.True(t, applied)

	_, err = db.CancelRun(ctx, run.ID, 100)
	require.ErrorIs(t, err, store.ErrRunFinished)
	_, err = db.CancelRun(ctx, uuid.NewString(), 100)
	require.ErrorIs(t, err, store.ErrRunNotFound)
	_, err = db.CancelRun(ctx, "not-a-run", 100)
	require.ErrorIs(t, err, store.ErrRunNotFound)
}

// A spawn can commit while the cancel is waiting for the parent's lock. The
// cancel's first pass cannot see children created after it began, so without
// a second pass they would stay pending, be dispatched, and run in a
// cancelled run.
func TestCancelRunCatchesChildrenSpawnedWhileItWaits(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	root, err := db.ClaimTask(ctx, rootID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, root, "claimed by someone else: is a live stack running against this database?")

	// An applier partway through a spawn: the parent is locked and blocked,
	// its child inserted, nothing committed yet.
	spawn, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer spawn.Rollback(ctx)
	_, err = spawn.Exec(ctx, `UPDATE tasks SET status = 'blocked', pending_children = 1 WHERE id = $1`, rootID)
	require.NoError(t, err)
	childID := uuid.NewString()
	_, err = spawn.Exec(ctx, `
		INSERT INTO tasks (id, run_id, parent_id, spawn_seq, child_index, prompt, status, depth, model_tier)
		VALUES ($1, $2, $3, 1, 0, 'late child', 'pending', 1, 'flash')`, childID, run.ID, rootID)
	require.NoError(t, err)

	type result struct {
		cancelled int
		err       error
	}
	done := make(chan result, 1)
	go func() {
		cancelled, err := db.CancelRun(ctx, run.ID, 100)
		done <- result{cancelled, err}
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '%doomed%')`).Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 20*time.Millisecond, "the cancel never waited for the parent's lock")
	require.NoError(t, spawn.Commit(ctx))

	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.Equal(t, 2, got.cancelled, "the parent and the child it spawned meanwhile")
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not finish after the spawn committed")
	}
	status, err := db.TaskStatus(ctx, childID)
	require.NoError(t, err)
	require.Equal(t, model.StatusCancelled, status)
}

func TestReplayRefusesATaskInACancelledRun(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	deadID, _ := spawnTwo(t, ctx, db, pool, run.ID, rootID)
	_, err := pool.Exec(ctx, `UPDATE tasks SET status = 'dead', error = 'gave up' WHERE id = $1`, deadID)
	require.NoError(t, err)

	_, err = db.CancelRun(ctx, run.ID, 100)
	require.NoError(t, err)

	require.ErrorIs(t, db.ReplayTask(ctx, deadID, 100), store.ErrReplayConflict)
	status, err := db.TaskStatus(ctx, deadID)
	require.NoError(t, err)
	require.Equal(t, model.StatusDead, status, "a task that died before the cancel keeps its own ending")
}

// The applier finishing a child holds the child's lock and then takes the
// parent's. The cancel must take them in that same order, children first, or
// each would hold what the other needs: a deadlock, which Postgres breaks by
// aborting one of them.
func TestCancelRunLocksChildrenBeforeTheirParent(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	finishingID, _ := spawnTwo(t, ctx, db, pool, run.ID, rootID)

	// An applier partway through completing a child: the child is locked,
	// the parent not yet.
	applier, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer applier.Rollback(ctx)
	_, err = applier.Exec(ctx, `UPDATE tasks SET status = 'completed', result = 'done' WHERE id = $1`, finishingID)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := db.CancelRun(ctx, run.ID, 100)
		done <- err
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '%doomed%')`).Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 20*time.Millisecond, "the cancel never waited for the child's lock")

	// The applier's fan-in now takes the parent. The cancel must not hold it.
	_, err = applier.Exec(ctx, `SET LOCAL lock_timeout = '3s'`)
	require.NoError(t, err)
	_, err = applier.Exec(ctx, `UPDATE tasks SET pending_children = pending_children - 1 WHERE id = $1`, rootID)
	require.NoError(t, err, "the cancel took the parent before the child")
	require.NoError(t, applier.Commit(ctx))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not finish after the applier committed")
	}
	status, err := db.TaskStatus(ctx, finishingID)
	require.NoError(t, err)
	require.Equal(t, model.StatusCompleted, status, "a child that finished first keeps its ending")
}
