package coord

import (
	"context"
	"encoding/json"
	"errors"
	"log"

	"github.com/AndyX07/durable-agent-engine/internal/crashpoint"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
)

type OutcomeApplier interface {
	ApplyCompleted(context.Context, model.Outcome, int) (bool, error)
	ApplySpawned(context.Context, model.Outcome, int, int, int) (bool, error)
	ApplyFailed(context.Context, model.Outcome, int, int) (bool, error)
}

type Delivery interface {
	Ack(bool) error
	Nack(bool, bool) error
	Body() []byte
}

type ResultApplier struct {
	Store            OutcomeApplier
	MaxAttempts      int
	MaxChildren      int
	MaxDepth         int
	EstTokensPerTask int
	Logger           *log.Logger
}

func (a ResultApplier) Apply(ctx context.Context, delivery Delivery) {
	var outcome model.Outcome
	if err := json.Unmarshal(delivery.Body(), &outcome); err != nil || outcome.TaskID == "" {
		_ = delivery.Nack(false, false)
		return
	}
	var (
		applied bool
		err     error
	)
	switch outcome.Kind {
	case model.OutcomeCompleted:
		applied, err = a.Store.ApplyCompleted(ctx, outcome, a.EstTokensPerTask)
	case model.OutcomeSpawned:
		if len(outcome.Children) == 0 {
			_ = delivery.Nack(false, false)
			return
		}
		applied, err = a.Store.ApplySpawned(ctx, outcome, a.MaxDepth, a.MaxChildren, a.EstTokensPerTask)
	case model.OutcomeFailed:
		applied, err = a.Store.ApplyFailed(ctx, outcome, a.MaxAttempts, a.EstTokensPerTask)
	default:
		_ = delivery.Nack(false, false)
		return
	}
	if errors.Is(err, store.ErrTaskNotFound) {
		_ = delivery.Nack(false, false)
		return
	}
	if err != nil {
		a.logf("apply outcome for task %s: %v", outcome.TaskID, err)
		_ = delivery.Nack(false, true)
		return
	}
	if !applied {
		a.logf("fenced outcome for task %s", outcome.TaskID)
	}
	// Applied (or fenced) but not yet acknowledged: a crash here redelivers
	// the outcome, which the fence must then reject as a duplicate.
	crashpoint.Hit("applier.after_commit")
	_ = delivery.Ack(false)
}

func (a ResultApplier) logf(format string, args ...any) {
	if a.Logger != nil {
		a.Logger.Printf(format, args...)
	}
}
