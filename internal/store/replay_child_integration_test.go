package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

const childEstimate = 100 // what spawnTwo reserves for each child

// finish claims a task and applies an outcome for it, as a worker and the
// applier would.
func finish(t *testing.T, ctx context.Context, db *store.Store, taskID string, gaveUp bool) {
	t.Helper()
	task, err := db.ClaimTask(ctx, taskID, "worker-x", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, task, "claimed by someone else: is a live stack running against this database?")
	outcome := model.Outcome{TaskID: taskID, Attempt: task.Attempt, WorkerID: "worker-x"}
	if gaveUp {
		outcome.Kind, outcome.Permanent, outcome.Error = model.OutcomeFailed, true, "gave up"
		applied, err := db.ApplyFailed(ctx, outcome, 3, childEstimate)
		require.NoError(t, err)
		require.True(t, applied)
		return
	}
	outcome.Kind, outcome.Result = model.OutcomeCompleted, "done"
	applied, err := db.ApplyCompleted(ctx, outcome, childEstimate)
	require.NoError(t, err)
	require.True(t, applied)
}

func parentState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, parentID string) (model.TaskStatus, int) {
	t.Helper()
	var status model.TaskStatus
	var pending int
	require.NoError(t, pool.QueryRow(ctx, `SELECT status, pending_children FROM tasks WHERE id = $1`, parentID).Scan(&status, &pending))
	return status, pending
}

// A child that gave up was already counted by its parent's fan-in and had its
// token reservation returned. Replaying it while the parent still waits on
// the same round must undo both: the parent waits for it again, and its
// reservation is taken again. Otherwise the parent resumes before its last
// sibling finishes, and the budget gets the reservation back twice.
func TestReplayingAChildMakesItsParentWaitAgainAndKeepsTheBudgetBalanced(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	failedID, siblingID := spawnTwo(t, ctx, db, pool, run.ID, rootID)

	finish(t, ctx, db, failedID, true) // the first child gives up; the second is still out
	status, pending := parentState(t, ctx, pool, rootID)
	require.Equal(t, model.StatusBlocked, status)
	require.Equal(t, 1, pending)

	require.NoError(t, db.ReplayTask(ctx, failedID, childEstimate))
	_, pending = parentState(t, ctx, pool, rootID)
	require.Equal(t, 2, pending, "the parent waits for the replayed child again")

	finish(t, ctx, db, failedID, false)
	status, _ = parentState(t, ctx, pool, rootID)
	require.Equal(t, model.StatusBlocked, status, "the sibling is still out, so the parent keeps waiting")

	finish(t, ctx, db, siblingID, false)
	status, pending = parentState(t, ctx, pool, rootID)
	require.Equal(t, model.StatusPending, status, "both children are done: the parent resumes")
	require.Zero(t, pending)

	var total, remaining, used int
	require.NoError(t, pool.QueryRow(ctx, `SELECT token_budget_total, token_budget_remaining, tokens_used FROM runs WHERE id = $1`, run.ID).
		Scan(&total, &remaining, &used))
	require.Equal(t, total-used, remaining, "every reservation was returned exactly once")
}

// Once the parent has moved on, it has already used the child's result, so
// the child's new answer would have nowhere to go.
func TestReplayRefusesAChildWhoseParentHasMovedOn(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	doneID, failedID := spawnTwo(t, ctx, db, pool, run.ID, rootID)
	finish(t, ctx, db, doneID, false)
	finish(t, ctx, db, failedID, true) // the last child: fan-in resumes the parent
	status, _ := parentState(t, ctx, pool, rootID)
	require.Equal(t, model.StatusPending, status)

	require.ErrorIs(t, db.ReplayTask(ctx, failedID, childEstimate), store.ErrReplayConflict)
	childStatus, err := db.TaskStatus(ctx, failedID)
	require.NoError(t, err)
	require.Equal(t, model.StatusDead, childStatus, "refused, so the child is left as it was")
}

// A replayed child reserves its estimate again. If the run can't cover it,
// the replay is refused and nothing changes, the parent's count included.
func TestReplayRefusesAChildTheBudgetCannotCover(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	failedID, _ := spawnTwo(t, ctx, db, pool, run.ID, rootID)
	finish(t, ctx, db, failedID, true)
	_, err := pool.Exec(ctx, `UPDATE runs SET token_budget_remaining = $2 WHERE id = $1`, run.ID, childEstimate-1)
	require.NoError(t, err)

	require.ErrorIs(t, db.ReplayTask(ctx, failedID, childEstimate), store.ErrReplayConflict)
	_, pending := parentState(t, ctx, pool, rootID)
	require.Equal(t, 1, pending, "the refused replay left the parent's count as it was")
	status, err := db.TaskStatus(ctx, failedID)
	require.NoError(t, err)
	require.Equal(t, model.StatusDead, status)
}
