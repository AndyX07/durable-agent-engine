package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The cluster view lists each worker with the tasks it holds a lease on.
func TestWorkersListTheTasksTheyAreRunning(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, rootID := recoveryRun(t, db, pool, ctx)
	busy, idle := "busy-"+uuid.NewString(), "idle-"+uuid.NewString()
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DELETE FROM workers WHERE id IN ($1, $2)`, busy, idle) })
	require.NoError(t, db.UpsertWorker(ctx, busy, []string{"pro"}, 1))
	require.NoError(t, db.UpsertWorker(ctx, idle, []string{"flash"}, 0))
	claimed, err := db.ClaimTask(ctx, rootID, busy, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed, "claimed by someone else: is a live stack running against this database?")

	workers, err := db.Workers(ctx)
	require.NoError(t, err)
	byID := map[string]model.Worker{}
	for _, worker := range workers {
		byID[worker.ID] = worker
	}
	require.Equal(t, []model.WorkerTask{{TaskID: rootID, RunID: run.ID, Attempt: 0}}, byID[busy].Tasks)
	require.Equal(t, []model.WorkerTask{}, byID[idle].Tasks, "an idle worker has an empty list, not null")
}

// A command reaches every listener; acting on it is up to the one named.
func TestWorkerCommandsReachListeners(t *testing.T) {
	db, _, ctx := openRecoveryStore(t)
	listenCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	ready := make(chan struct{})
	received := make(chan model.WorkerCommand, 1)
	go func() {
		_ = db.ListenWorkerCommands(listenCtx, func() { close(ready) }, func(command model.WorkerCommand) { received <- command })
	}()
	<-ready

	want := model.WorkerCommand{WorkerID: "worker-" + uuid.NewString(), Action: model.CommandKill}
	require.NoError(t, db.SendWorkerCommand(ctx, want))
	select {
	case got := <-received:
		require.Equal(t, want, got)
	case <-time.After(5 * time.Second):
		t.Fatal("the command never arrived")
	}
}
