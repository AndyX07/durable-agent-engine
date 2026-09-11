package coord

import (
	"context"
	"log"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

type OutboxStore interface {
	DueOutbox(context.Context, int) ([]model.OutboxRow, error)
	DeleteOutbox(context.Context, int64) error
}

type Publisher interface {
	PublishConfirmed(context.Context, string, []byte) error
}

type OutboxRelay struct {
	Store             OutboxStore
	Publisher         Publisher
	IsConnectionError func(error) bool
	Logger            *log.Logger
}

func (r OutboxRelay) Drain(ctx context.Context) {
	rows, err := r.Store.DueOutbox(ctx, 100)
	if err != nil {
		r.logf("read outbox: %v", err)
		return
	}
	for _, row := range rows {
		if err := r.Publisher.PublishConfirmed(ctx, row.RoutingKey, row.Payload); err != nil {
			if r.IsConnectionError != nil && r.IsConnectionError(err) {
				r.logf("publish outbox: %v", err)
				break
			}
			r.logf("publish poison outbox row %d: %v", row.ID, err)
			continue
		}
		if err := r.Store.DeleteOutbox(ctx, row.ID); err != nil {
			r.logf("delete outbox row %d: %v", row.ID, err)
		}
	}
}

func (r OutboxRelay) Run(ctx context.Context) {
	r.Drain(ctx)
	ticker := time.NewTicker(100 * time.Millisecond)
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

func (r OutboxRelay) logf(format string, args ...any) {
	if r.Logger != nil {
		r.Logger.Printf(format, args...)
	}
}
