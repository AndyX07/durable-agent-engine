package store_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func openRecoveryStore(t *testing.T) (*store.Store, *pgxpool.Pool, context.Context) {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL is required for the Postgres integration test")
	}
	ctx := context.Background()
	db, err := store.Open(ctx, url)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	pool, err := pgxpool.New(ctx, url)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return db, pool, ctx
}

func recoveryRun(t *testing.T, db *store.Store, pool *pgxpool.Pool, ctx context.Context) (model.Run, string) {
	t.Helper()
	run, err := db.CreateRun(ctx, "recovery test", 10_000)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id IN (SELECT id FROM tasks WHERE run_id = $1)`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM events WHERE run_id = $1`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, run.ID)
	})
	var rootID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, run.ID).Scan(&rootID))
	return run, rootID
}

func TestReapExpiredFencesStaleAttemptAndRequeues(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, taskID := recoveryRun(t, db, pool, ctx)
	task, err := db.ClaimTask(ctx, taskID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, task)
	_, err = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id = $1`, taskID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, taskID)
	require.NoError(t, err)

	count, err := db.ReapExpired(ctx, 3, 100, 10)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	var status model.TaskStatus
	var attempt int
	require.NoError(t, pool.QueryRow(ctx, `SELECT status, attempt FROM tasks WHERE id = $1`, taskID).Scan(&status, &attempt))
	require.Equal(t, model.StatusPending, status)
	require.Equal(t, 1, attempt)
	var outboxCount int
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE task_id = $1`, taskID).Scan(&outboxCount))
	require.Equal(t, 1, outboxCount)

	applied, err := db.ApplyCompleted(ctx, model.Outcome{TaskID: taskID, RunID: run.ID, Attempt: task.Attempt, Kind: model.OutcomeCompleted, Result: "stale"}, 100)
	require.NoError(t, err)
	require.False(t, applied)
}

// A retry says why it happened: the attempt reported a failure, or its worker
// went silent and the lease ran out. Viewers show the two differently.
func TestRetriedEventsSayWhy(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, taskID := recoveryRun(t, db, pool, ctx)

	first, err := db.ClaimTask(ctx, taskID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, first, "claimed by someone else: is a live stack running against this database?")
	applied, err := db.ApplyFailed(ctx, model.Outcome{
		TaskID: taskID, RunID: run.ID, Attempt: first.Attempt, Kind: model.OutcomeFailed, Error: "model timed out",
	}, 3, 100)
	require.NoError(t, err)
	require.True(t, applied)

	_, err = db.ClaimTask(ctx, taskID, "worker-b", time.Minute)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, taskID)
	require.NoError(t, err)
	_, err = db.ReapExpired(ctx, 3, 100, 10)
	require.NoError(t, err)

	rows, err := pool.Query(ctx, `
		SELECT payload->>'reason', coalesce(payload->>'error', ''), (payload->>'attempt')::int
		FROM events WHERE run_id = $1 AND type = 'task_retried' ORDER BY seq`, run.ID)
	require.NoError(t, err)
	defer rows.Close()
	var retries [][]any
	for rows.Next() {
		var reason, message string
		var attempt int
		require.NoError(t, rows.Scan(&reason, &message, &attempt))
		retries = append(retries, []any{reason, message, attempt})
	}
	require.NoError(t, rows.Err())
	require.Equal(t, [][]any{
		{"attempt_failed", "model timed out", 0},
		{"lease_expired", "", 1},
	}, retries)
}

func TestReapStuckPendingRestoresMissingDispatch(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	_, taskID := recoveryRun(t, db, pool, ctx)
	_, err := pool.Exec(ctx, `DELETE FROM outbox WHERE task_id = $1`, taskID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE tasks SET updated_at = now() - interval '10 minutes' WHERE id = $1`, taskID)
	require.NoError(t, err)

	count, err := db.ReapStuckPending(ctx, time.Second, 10)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	var outboxCount int
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE task_id = $1`, taskID).Scan(&outboxCount))
	require.Equal(t, 1, outboxCount)
}

func TestReapOrphanedParentUnblocksAndRequeues(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	root, err := db.ClaimTask(ctx, rootID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, root)
	_, err = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id = $1`, rootID)
	require.NoError(t, err)
	applied, err := db.ApplySpawned(ctx, model.Outcome{
		TaskID: rootID, RunID: run.ID, Attempt: root.Attempt, Kind: model.OutcomeSpawned,
		Children: []model.ChildSpec{{Prompt: "child", ModelTier: "flash"}},
	}, 3, 5, 100)
	require.NoError(t, err)
	require.True(t, applied)

	var childID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE parent_id = $1`, rootID).Scan(&childID))
	_, err = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id = $1`, childID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE tasks SET status = 'completed', result = 'done' WHERE id = $1`, childID)
	require.NoError(t, err)

	count, err := db.ReapOrphanedParents(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	var status model.TaskStatus
	var pendingChildren int
	require.NoError(t, pool.QueryRow(ctx, `SELECT status, pending_children FROM tasks WHERE id = $1`, rootID).Scan(&status, &pendingChildren))
	require.Equal(t, model.StatusPending, status)
	require.Zero(t, pendingChildren)
	var outboxCount int
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE task_id = $1`, rootID).Scan(&outboxCount))
	require.Equal(t, 1, outboxCount)
}
