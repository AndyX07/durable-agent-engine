package worker

import (
	"context"
	"fmt"
	"time"
)

// Registry is the worker-liveness persistence contract.
type Registry interface {
	UpsertWorker(ctx context.Context, id string, tiers []string, inFlight int) error
}

// RunHeartbeats registers the worker immediately, then refreshes its liveness
// record until the process context is cancelled.
func RunHeartbeats(ctx context.Context, registry Registry, id string, tiers []string, inFlight func() int, interval time.Duration) error {
	if id == "" {
		return fmt.Errorf("WORKER_ID is required")
	}
	if interval <= 0 {
		return fmt.Errorf("heartbeat interval must be positive")
	}

	beat := func() error {
		return registry.UpsertWorker(ctx, id, tiers, inFlight())
	}
	if err := beat(); err != nil {
		return err
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := beat(); err != nil {
				return err
			}
		}
	}
}
