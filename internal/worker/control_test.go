package worker

import (
	"bytes"
	"context"
	"errors"
	"log"
	"sync"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

// scriptedCommands delivers commands once per listen, then fails the
// connection, so the test also covers listening again.
type scriptedCommands struct {
	mu       sync.Mutex
	commands []model.WorkerCommand
	listens  int
}

func (s *scriptedCommands) ListenWorkerCommands(ctx context.Context, ready func(), handle func(model.WorkerCommand)) error {
	s.mu.Lock()
	s.listens++
	first := s.listens == 1
	s.mu.Unlock()
	ready()
	if !first {
		<-ctx.Done()
		return ctx.Err()
	}
	for _, command := range s.commands {
		handle(command)
	}
	return errors.New("connection reset")
}

func TestObeyCommandsKillsOnlyTheNamedWorker(t *testing.T) {
	listener := &scriptedCommands{commands: []model.WorkerCommand{
		{WorkerID: "worker-2", Action: model.CommandKill}, // someone else
		{WorkerID: "worker-1", Action: "dance"},           // unknown action
		{WorkerID: "worker-1", Action: model.CommandKill}, // us
	}}
	exited := make(chan int, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var logs bytes.Buffer
	go ObeyCommands(ctx, listener, "worker-1", func(code int) { exited <- code }, log.New(&logs, "", 0))

	select {
	case code := <-exited:
		require.Equal(t, 137, code, "the same exit code as SIGKILL")
	case <-time.After(time.Second):
		t.Fatal("the worker was not killed")
	}
	require.Eventually(t, func() bool {
		listener.mu.Lock()
		defer listener.mu.Unlock()
		return listener.listens == 2
	}, 3*time.Second, 10*time.Millisecond, "listens again after the connection drops")
	require.Contains(t, logs.String(), "control: killed on request")
}
