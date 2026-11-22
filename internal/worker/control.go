package worker

import (
	"context"
	"log"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/crashpoint"
	"github.com/AndyX07/durable-agent-engine/internal/model"
)

// CommandListener delivers dev-only commands sent to worker processes.
type CommandListener interface {
	ListenWorkerCommands(ctx context.Context, ready func(), handle func(model.WorkerCommand)) error
}

// ObeyCommands carries out commands addressed to this worker until ctx ends.
// It is only started when DEV_CONTROLS is on.
//
// Kill exits on the spot without cleaning up: no deferred calls, no final
// heartbeat, no outcome published, leases left to expire. To the rest of the
// system that is indistinguishable from a SIGKILL, which is what the web UI's
// kill button is for: showing the recovery path, not a polite shutdown.
func ObeyCommands(ctx context.Context, listener CommandListener, workerID string, exit func(int), logger *log.Logger) {
	handle := func(command model.WorkerCommand) {
		if command.WorkerID != workerID {
			return
		}
		if command.Action == model.CommandKill {
			logger.Printf("control: killed on request")
			exit(crashpoint.ExitCode) // 137, as SIGKILL: a supervisor restarts it as a crash
		}
	}
	for {
		err := listener.ListenWorkerCommands(ctx, func() {}, handle)
		if ctx.Err() != nil {
			return
		}
		logger.Printf("control: listen for commands: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}
