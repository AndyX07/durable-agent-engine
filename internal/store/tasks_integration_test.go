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

func TestThreeChildSpawnFanIn(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL is required for the Postgres integration test")
	}
	ctx := context.Background()
	db, err := store.Open(ctx, url)
	require.NoError(t, err)
	t.Cleanup(db.Close)

	run, err := db.CreateRun(ctx, "integration root", 10_000)
	require.NoError(t, err)
	pool, err := pgxpool.New(ctx, url)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id IN (SELECT id FROM tasks WHERE run_id = $1)`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM events WHERE run_id = $1`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, run.ID)
		pool.Close()
	})

	var rootID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, run.ID).Scan(&rootID))
	root, err := db.ClaimTask(ctx, rootID, "test-worker", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, root)
	_, err = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id = $1`, rootID)
	require.NoError(t, err)

	applied, err := db.ApplySpawned(ctx, model.Outcome{
		TaskID: root.ID, RunID: run.ID, Attempt: root.Attempt, WorkerID: "test-worker", Kind: model.OutcomeSpawned,
		Children: []model.ChildSpec{
			{Prompt: "first child", ModelTier: "flash"},
			{Prompt: "second child", ModelTier: "pro"},
			{Prompt: "third child", ModelTier: "flash"},
		},
	}, 3, 5, 100)
	require.NoError(t, err)
	require.True(t, applied)

	var pendingChildren int
	var rootStatus model.TaskStatus
	require.NoError(t, pool.QueryRow(ctx, `SELECT status, pending_children FROM tasks WHERE id = $1`, rootID).Scan(&rootStatus, &pendingChildren))
	require.Equal(t, model.StatusBlocked, rootStatus)
	require.Equal(t, 3, pendingChildren)

	rows, err := pool.Query(ctx, `SELECT id::text FROM tasks WHERE parent_id = $1 ORDER BY child_index`, rootID)
	require.NoError(t, err)
	defer rows.Close()
	var childIDs []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		childIDs = append(childIDs, id)
	}
	require.NoError(t, rows.Err())
	require.Len(t, childIDs, 3)

	for _, childID := range childIDs {
		child, err := db.ClaimTask(ctx, childID, "test-worker", time.Minute)
		require.NoError(t, err)
		require.NotNil(t, child)
		applied, err := db.ApplyCompleted(ctx, model.Outcome{
			TaskID: child.ID, RunID: run.ID, Attempt: child.Attempt, WorkerID: "test-worker", Kind: model.OutcomeCompleted,
			Result: child.ID + " complete", Usage: model.Usage{PromptTokens: 2, CompletionTokens: 3},
		}, 100)
		require.NoError(t, err)
		require.True(t, applied)
	}

	require.NoError(t, pool.QueryRow(ctx, `SELECT status, pending_children FROM tasks WHERE id = $1`, rootID).Scan(&rootStatus, &pendingChildren))
	require.Equal(t, model.StatusPending, rootStatus)
	require.Zero(t, pendingChildren)
	var parentOutbox int
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE task_id = $1`, rootID).Scan(&parentOutbox))
	require.Equal(t, 1, parentOutbox)

	root, err = db.ClaimTask(ctx, rootID, "test-worker", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, root)
	applied, err = db.ApplyCompleted(ctx, model.Outcome{
		TaskID: root.ID, RunID: run.ID, Attempt: root.Attempt, WorkerID: "test-worker", Kind: model.OutcomeCompleted,
		Result: "parent complete", Usage: model.Usage{PromptTokens: 3, CompletionTokens: 5},
	}, 100)
	require.NoError(t, err)
	require.True(t, applied)

	view, err := db.RunStatus(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunCompleted, view.Status)
	require.Equal(t, model.StatusCompleted, view.TaskStatus)
	require.Equal(t, "parent complete", view.Result)
}
