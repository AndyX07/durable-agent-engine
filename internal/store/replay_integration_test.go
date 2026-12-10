package store_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestReplayTaskResetsDeadRootAndQueuesFreshDispatch(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	_, err := pool.Exec(ctx, `DELETE FROM outbox WHERE task_id = $1`, rootID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		UPDATE tasks
		SET status = 'dead', attempt = 2, error = 'permanent failure', pending_children = 1,
			assigned_worker = 'old-worker', lease_expires_at = now()
		WHERE id = $1`, rootID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE runs SET status = 'failed', completed_at = now() WHERE id = $1`, run.ID)
	require.NoError(t, err)

	request, err := journal.CanonicalBytes(map[string]string{"prompt": "old path"})
	require.NoError(t, err)
	require.NoError(t, db.AppendJournalIntent(ctx, rootID, 0, model.KindModelCall, journal.Hash(request), request))

	childID := uuid.NewString()
	grandchildID := uuid.NewString()
	_, err = pool.Exec(ctx, `
		INSERT INTO tasks (id, run_id, parent_id, spawn_seq, child_index, prompt, status, depth, model_tier)
		VALUES ($1, $2, $3, 1, 0, 'old child', 'completed', 1, 'flash'),
			   ($4, $2, $1, 1, 0, 'old grandchild', 'completed', 2, 'flash')`,
		childID, run.ID, rootID, grandchildID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		INSERT INTO outbox (routing_key, task_id, payload)
		VALUES ('tasks.flash', $1, $2), ('tasks.flash', $3, $2)`,
		childID, json.RawMessage(`{}`), grandchildID)
	require.NoError(t, err)

	unresolvedKey := "unresolved-" + uuid.NewString()
	resolvedKey := "resolved-" + uuid.NewString()
	_, err = pool.Exec(ctx, `
		INSERT INTO tool_calls (idem_key, run_id, task_id, step_seq, tool_name, args_hash, claimed_by, result)
		VALUES ($1, $2, $3, 0, 'old_tool', 'hash', 'worker-a', NULL),
			   ($4, $2, $3, 1, 'old_tool', 'hash', 'worker-a', '{"ok":true}')`,
		unresolvedKey, run.ID, rootID, resolvedKey)
	require.NoError(t, err)

	require.NoError(t, db.ReplayTask(ctx, rootID, 100))

	var status model.TaskStatus
	var attempt, pendingChildren int
	var errorCleared, resultCleared, workerCleared, leaseCleared bool
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT status, attempt, pending_children, error IS NULL, result IS NULL,
			assigned_worker IS NULL, lease_expires_at IS NULL
		FROM tasks WHERE id = $1`, rootID).
		Scan(&status, &attempt, &pendingChildren, &errorCleared, &resultCleared, &workerCleared, &leaseCleared))
	require.Equal(t, model.StatusPending, status)
	require.Zero(t, attempt)
	require.Zero(t, pendingChildren)
	require.True(t, errorCleared)
	require.True(t, resultCleared)
	require.True(t, workerCleared)
	require.True(t, leaseCleared)

	var runStatus model.RunStatus
	require.NoError(t, pool.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1`, run.ID).Scan(&runStatus))
	require.Equal(t, model.RunActive, runStatus)
	var descendants int
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM tasks WHERE id = $1 OR id = $2`, childID, grandchildID).Scan(&descendants))
	require.Zero(t, descendants)
	var journalEntries, outboxRows, descendantOutboxRows int
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM task_events WHERE task_id = $1`, rootID).Scan(&journalEntries))
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE task_id = $1`, rootID).Scan(&outboxRows))
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE task_id = $1 OR task_id = $2`, childID, grandchildID).Scan(&descendantOutboxRows))
	require.Zero(t, journalEntries)
	require.Equal(t, 1, outboxRows)
	require.Zero(t, descendantOutboxRows)

	var unresolvedExists, resolvedExists bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tool_calls WHERE idem_key = $1)`, unresolvedKey).Scan(&unresolvedExists))
	require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tool_calls WHERE idem_key = $1)`, resolvedKey).Scan(&resolvedExists))
	require.False(t, unresolvedExists)
	require.True(t, resolvedExists)
}

func TestReplayTaskRejectsBlockedParentWithRunningChild(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	_, err := pool.Exec(ctx, `UPDATE tasks SET status = 'blocked', pending_children = 1 WHERE id = $1`, rootID)
	require.NoError(t, err)
	childID := uuid.NewString()
	_, err = pool.Exec(ctx, `
		INSERT INTO tasks (id, run_id, parent_id, spawn_seq, child_index, prompt, status, depth, model_tier)
		VALUES ($1, $2, $3, 1, 0, 'running child', 'running', 1, 'flash')`, childID, run.ID, rootID)
	require.NoError(t, err)

	err = db.ReplayTask(context.Background(), rootID, 100)
	require.ErrorIs(t, err, store.ErrReplayConflict)
	var status model.TaskStatus
	require.NoError(t, pool.QueryRow(ctx, `SELECT status FROM tasks WHERE id = $1`, rootID).Scan(&status))
	require.Equal(t, model.StatusBlocked, status)
	var childCount int
	require.NoError(t, pool.QueryRow(ctx, `SELECT COUNT(*) FROM tasks WHERE id = $1`, childID).Scan(&childCount))
	require.Equal(t, 1, childCount)
}
