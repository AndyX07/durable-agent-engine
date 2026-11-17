package coord

import (
	"context"
	"log"
	"time"
)

const defaultReaperInterval = 5 * time.Second

type RecoveryStore interface {
	ReapExpired(context.Context, int, int, int) (int, error)
	ReapStuckPending(context.Context, time.Duration, int) (int, error)
	ReapOrphanedParents(context.Context, int) (int, error)
}

// Reapers repair the three ways durable tasks can lose their next dispatch:
// an expired lease, a missing pending dispatch, or a lost fan-in transition.
type Reapers struct {
	Store            RecoveryStore
	MaxAttempts      int
	EstTokensPerTask int
	StuckPending     time.Duration
	Interval         time.Duration
	BatchSize        int
	Logger           *log.Logger
}

func (r Reapers) Drain(ctx context.Context) {
	batchSize := r.BatchSize
	if batchSize < 1 {
		batchSize = 100
	}
	if _, err := r.Store.ReapExpired(ctx, r.MaxAttempts, r.EstTokensPerTask, batchSize); err != nil {
		r.logf("reap expired leases: %v", err)
	}
	if _, err := r.Store.ReapStuckPending(ctx, r.StuckPending, batchSize); err != nil {
		r.logf("reap stuck pending tasks: %v", err)
	}
	if _, err := r.Store.ReapOrphanedParents(ctx, batchSize); err != nil {
		r.logf("reap orphaned parents: %v", err)
	}
}

func (r Reapers) Run(ctx context.Context) {
	r.Drain(ctx)
	interval := r.Interval
	if interval <= 0 {
		interval = defaultReaperInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.Drain(ctx)
		}
	}
}

func (r Reapers) logf(format string, args ...any) {
	if r.Logger != nil {
		r.Logger.Printf(format, args...)
	}
}
