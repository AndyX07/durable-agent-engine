package store_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// The web UI draws a run from its events alone, so the events must carry what
// it shows: each task's prompt and tier, and whether a claim resumes from the
// journal rather than starting fresh.
func TestEventsCarryWhatTheRunViewDraws(t *testing.T) {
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

	older, err := db.CreateRun(ctx, "run view: older", 10_000)
	require.NoError(t, err)
	run, err := db.CreateRun(ctx, "run view: newer", 10_000)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, id := range []string{older.ID, run.ID} {
			_, _ = pool.Exec(ctx, `DELETE FROM outbox WHERE task_id IN (SELECT id FROM tasks WHERE run_id = $1)`, id)
			_, _ = pool.Exec(ctx, `DELETE FROM events WHERE run_id = $1`, id)
			_, _ = pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, id)
		}
		pool.Close()
	})

	recent, err := db.RecentRuns(ctx, 100)
	require.NoError(t, err)
	position := map[string]int{}
	for i, summary := range recent {
		position[summary.ID] = i
		if summary.ID == run.ID {
			require.Equal(t, "run view: newer", summary.Goal)
			require.Equal(t, model.RunActive, summary.Status)
			require.Nil(t, summary.CompletedAt)
		}
	}
	require.Contains(t, position, older.ID)
	require.Contains(t, position, run.ID)
	require.Less(t, position[run.ID], position[older.ID], "newest first")

	var rootID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, run.ID).Scan(&rootID))
	root, err := db.ClaimTask(ctx, rootID, "worker-a", time.Minute)
	require.NoError(t, err)

	// The root's first pass: a model call with a result, then a spawn whose
	// result fan-in will fill in.
	require.NoError(t, db.AppendJournalIntent(ctx, rootID, 0, model.KindModelCall, "h0", json.RawMessage(`{"turn":0}`)))
	_, err = db.AppendJournalResult(ctx, rootID, 0, json.RawMessage(`{"spawn":true}`))
	require.NoError(t, err)
	require.NoError(t, db.AppendJournalIntent(ctx, rootID, 1, model.KindSpawn, "h1", json.RawMessage(`{"children":1}`)))
	applied, err := db.ApplySpawned(ctx, model.Outcome{
		TaskID: rootID, RunID: run.ID, Attempt: root.Attempt, WorkerID: "worker-a", Kind: model.OutcomeSpawned,
		SpawnSeq: 1, Children: []model.ChildSpec{{Prompt: "summarise the notes", ModelTier: "flash"}},
	}, 3, 5, 100)
	require.NoError(t, err)
	require.True(t, applied)

	var childID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE parent_id = $1`, rootID).Scan(&childID))
	child, err := db.ClaimTask(ctx, childID, "worker-b", time.Minute)
	require.NoError(t, err)
	applied, err = db.ApplyCompleted(ctx, model.Outcome{
		TaskID: childID, RunID: run.ID, Attempt: child.Attempt, WorkerID: "worker-b", Kind: model.OutcomeCompleted, Result: "done",
	}, 100)
	require.NoError(t, err)
	require.True(t, applied)
	_, err = db.ClaimTask(ctx, rootID, "worker-c", time.Minute) // resumes after fan-in
	require.NoError(t, err)

	events, err := db.EventsSince(ctx, run.ID, 0)
	require.NoError(t, err)
	payloads := map[string][]map[string]any{}
	for _, event := range events {
		var payload map[string]any
		require.NoError(t, json.Unmarshal(event.Payload, &payload))
		payloads[event.Type] = append(payloads[event.Type], payload)
	}

	require.Equal(t, "pro", payloads["run_submitted"][0]["model_tier"])
	require.Equal(t, "run view: newer", payloads["run_submitted"][0]["goal"])

	created := payloads["task_created"]
	require.Len(t, created, 1)
	require.Equal(t, childID, created[0]["task_id"])
	require.Equal(t, rootID, created[0]["parent_id"])
	require.Equal(t, "summarise the notes", created[0]["prompt"])
	require.Equal(t, "flash", created[0]["model_tier"])

	started := payloads["task_started"]
	require.Len(t, started, 3)
	require.Equal(t, []any{rootID, "worker-a", 0.0}, []any{started[0]["task_id"], started[0]["worker_id"], started[0]["journaled_steps"]}, "a fresh task")
	require.Equal(t, []any{childID, 0.0}, []any{started[1]["task_id"], started[1]["journaled_steps"]})
	require.Equal(t, []any{rootID, "worker-c", 2.0}, []any{started[2]["task_id"], started[2]["worker_id"], started[2]["journaled_steps"]},
		"the parent resumes with its model call and the filled-in spawn")

	completed := payloads["task_completed"]
	require.Len(t, completed, 1)
	require.Equal(t, []any{childID, "done"}, []any{completed[0]["task_id"], completed[0]["result"]},
		"a child's answer is in the log, so a page rebuilt from it can show it")
}
