package store_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestJournalStoreRoundTripAndTruncation(t *testing.T) {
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

	run, err := db.CreateRun(ctx, "journal integration", 10_000)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id IN (SELECT id FROM tasks WHERE run_id = $1)`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM events WHERE run_id = $1`, run.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, run.ID)
	})
	var taskID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE run_id = $1`, run.ID).Scan(&taskID))

	request, err := journal.CanonicalBytes(map[string]any{"prompt": "hello"})
	require.NoError(t, err)
	require.NoError(t, db.AppendJournalIntent(ctx, taskID, 0, model.KindModelCall, journal.Hash(request), request))
	_, err = db.AppendJournalResult(ctx, taskID, 0, json.RawMessage(`{"result":"cached"}`))
	require.NoError(t, err)
	require.NoError(t, db.AppendJournalIntent(ctx, taskID, 1, model.KindSpawn, journal.Hash([]byte(`[]`)), json.RawMessage(`[]`)))

	entries, err := db.LoadJournal(ctx, taskID)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.JSONEq(t, `{"result":"cached"}`, string(entries[0].Result))
	require.Nil(t, entries[1].Result)

	require.NoError(t, db.TruncateJournalFrom(ctx, taskID, 1))
	entries, err = db.LoadJournal(ctx, taskID)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestJournalRecoversIncompleteSpawnAfterLeaseExpiry(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	_, taskID := recoveryRun(t, db, pool, ctx)
	task, err := db.ClaimTask(ctx, taskID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, task)

	children := []model.ChildSpec{{Prompt: "research", ModelTier: "flash"}}
	request, err := journal.CanonicalBytes(children)
	require.NoError(t, err)
	require.NoError(t, db.AppendJournalIntent(ctx, taskID, 1, model.KindSpawn, journal.Hash(request), request))

	// This is the crash boundary: the worker recorded the spawn intent but died
	// before it could publish OutcomeSpawned to the coordinator.
	_, err = pool.Exec(ctx, `UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, taskID)
	require.NoError(t, err)
	reaped, err := db.ReapExpired(ctx, 3, 100, 10)
	require.NoError(t, err)
	require.Equal(t, 1, reaped)

	task, err = db.ClaimTask(ctx, taskID, "worker-b", time.Minute)
	require.NoError(t, err)
	require.Equal(t, 1, task.Attempt)
	replayed, err := journal.Open(ctx, db, taskID)
	require.NoError(t, err)
	executions := 0
	result, fromJournal, err := replayed.Step(ctx, 1, model.KindSpawn, children, func() (json.RawMessage, error) {
		executions++
		return json.RawMessage(`[{"prompt":"research","result":"notes","failed":false}]`), nil
	})
	require.NoError(t, err)
	require.False(t, fromJournal)
	require.Equal(t, 1, executions)
	require.JSONEq(t, `[{"prompt":"research","result":"notes","failed":false}]`, string(result))

	entries, err := db.LoadJournal(ctx, taskID)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, 1, entries[0].Seq)
	require.NotNil(t, entries[0].Result)
}

func TestJournalSeparatesTwoSpawnRoundsWithoutIncrementingAttempt(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	root, err := db.ClaimTask(ctx, rootID, "worker-a", time.Minute)
	require.NoError(t, err)
	require.Zero(t, root.Attempt)

	first := []model.ChildSpec{{Prompt: "first research", ModelTier: "flash"}}
	appendSpawnIntent(t, ctx, db, rootID, 1, first)
	applied, err := db.ApplySpawned(ctx, model.Outcome{
		TaskID: root.ID, RunID: run.ID, Attempt: root.Attempt, Kind: model.OutcomeSpawned, SpawnSeq: 1, Children: first,
	}, 3, 5, 100)
	require.NoError(t, err)
	require.True(t, applied)
	completeSpawnChild(t, ctx, db, pool, rootID, 1)

	root, err = db.ClaimTask(ctx, rootID, "worker-b", time.Minute)
	require.NoError(t, err)
	require.Zero(t, root.Attempt, "fan-in continuation is not a retry")
	second := []model.ChildSpec{{Prompt: "second research", ModelTier: "pro"}}
	appendSpawnIntent(t, ctx, db, rootID, 3, second)
	applied, err = db.ApplySpawned(ctx, model.Outcome{
		TaskID: root.ID, RunID: run.ID, Attempt: root.Attempt, Kind: model.OutcomeSpawned, SpawnSeq: 3, Children: second,
	}, 3, 5, 100)
	require.NoError(t, err)
	require.True(t, applied)
	completeSpawnChild(t, ctx, db, pool, rootID, 3)

	root, err = db.ClaimTask(ctx, rootID, "worker-c", time.Minute)
	require.NoError(t, err)
	require.Zero(t, root.Attempt, "two normal spawn rounds do not consume attempts")
	entries, err := db.LoadJournal(ctx, rootID)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, []int{1, 3}, []int{entries[0].Seq, entries[1].Seq})
	require.Equal(t, []model.Kind{model.KindSpawn, model.KindSpawn}, []model.Kind{entries[0].Kind, entries[1].Kind})
	require.Contains(t, string(entries[0].Result), "first research")
	require.NotContains(t, string(entries[0].Result), "second research")
	require.Contains(t, string(entries[1].Result), "second research")
	require.NotContains(t, string(entries[1].Result), "first research")
}

func appendSpawnIntent(t *testing.T, ctx context.Context, db *store.Store, taskID string, sequence int, children []model.ChildSpec) {
	t.Helper()
	request, err := journal.CanonicalBytes(children)
	require.NoError(t, err)
	require.NoError(t, db.AppendJournalIntent(ctx, taskID, sequence, model.KindSpawn, journal.Hash(request), request))
}

func completeSpawnChild(t *testing.T, ctx context.Context, db *store.Store, pool *pgxpool.Pool, parentID string, spawnSeq int) {
	t.Helper()
	var childID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE parent_id = $1 AND spawn_seq = $2`, parentID, spawnSeq).Scan(&childID))
	child, err := db.ClaimTask(ctx, childID, "child-worker", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, child)
	applied, err := db.ApplyCompleted(ctx, model.Outcome{
		TaskID: child.ID, RunID: child.RunID, Attempt: child.Attempt, Kind: model.OutcomeCompleted, Result: child.Prompt + " notes",
	}, 100)
	require.NoError(t, err)
	require.True(t, applied)
}
