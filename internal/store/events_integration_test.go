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

func TestCommittedEventsNotifyListenerAndFeedMetrics(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL is required for the Postgres integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := store.Open(ctx, url)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	pool, err := pgxpool.New(ctx, url)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	ready := make(chan struct{})
	notified := make(chan string, 16)
	listenCtx, stopListening := context.WithCancel(ctx)
	defer stopListening()
	go func() {
		_ = db.ListenRunEvents(listenCtx, func() { close(ready) }, func(runID string) { notified <- runID })
	}()
	<-ready

	run, err := db.CreateRun(ctx, "notify integration", 10_000)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup := context.Background()
		_, _ = pool.Exec(cleanup, `DELETE FROM outbox WHERE task_id IN (SELECT id FROM tasks WHERE run_id = $1)`, run.ID)
		_, _ = pool.Exec(cleanup, `DELETE FROM events WHERE run_id = $1`, run.ID)
		_, _ = pool.Exec(cleanup, `DELETE FROM runs WHERE id = $1`, run.ID)
	})
	requireNotified(t, notified, run.ID)

	var rootID string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id::text FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, run.ID).Scan(&rootID))
	root, err := db.ClaimTask(ctx, rootID, "test-worker", time.Minute)
	require.NoError(t, err)
	requireNotified(t, notified, run.ID)

	// task_completed and run_completed commit together: one notification.
	applied, err := db.ApplyCompleted(ctx, model.Outcome{
		TaskID: root.ID, RunID: run.ID, Attempt: root.Attempt, Kind: model.OutcomeCompleted,
		Result: "done", Usage: model.Usage{PromptTokens: 30, CompletionTokens: 12},
	}, 8000)
	require.NoError(t, err)
	require.True(t, applied)
	requireNotified(t, notified, run.ID)
	select {
	case extra := <-notified:
		t.Fatalf("one transaction produced a second notification for %s", extra)
	case <-time.After(200 * time.Millisecond):
	}

	events, err := db.EventsSince(ctx, run.ID, 0)
	require.NoError(t, err)
	var types []string
	for _, event := range events {
		types = append(types, event.Type)
	}
	require.Equal(t, []string{"run_submitted", "task_started", "task_completed", "run_completed"}, types)

	runs, err := db.RunTokens(ctx)
	require.NoError(t, err)
	require.Contains(t, runs, model.RunTokens{RunID: run.ID, Tokens: 42})
	latencies, err := db.TaskLatencies(ctx)
	require.NoError(t, err)
	found := false
	for _, latency := range latencies {
		if latency.TaskID == root.ID {
			found = true
			require.GreaterOrEqual(t, latency.Seconds, 0.0)
		}
	}
	require.True(t, found, "root task latency was not reported")
}

func requireNotified(t *testing.T, notified <-chan string, runID string) {
	t.Helper()
	select {
	case got := <-notified:
		require.Equal(t, runID, got)
	case <-time.After(2 * time.Second):
		t.Fatalf("no notification for run %s", runID)
	}
}
