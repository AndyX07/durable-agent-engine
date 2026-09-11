package coord

import (
	"context"
	"encoding/json"
	"errors"
	"log"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
)

type CompletionApplier interface {
	ApplyCompleted(context.Context, model.Outcome) (bool, error)
}

type Delivery interface {
	Ack(bool) error
	Nack(bool, bool) error
	Body() []byte
}

type ResultApplier struct {
	Store  CompletionApplier
	Logger *log.Logger
}

func (a ResultApplier) Apply(ctx context.Context, delivery Delivery) {
	var outcome model.Outcome
	if err := json.Unmarshal(delivery.Body(), &outcome); err != nil || outcome.Kind != model.OutcomeCompleted || outcome.TaskID == "" {
		_ = delivery.Nack(false, false)
		return
	}
	applied, err := a.Store.ApplyCompleted(ctx, outcome)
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
	_ = delivery.Ack(false)
}

func (a ResultApplier) logf(format string, args ...any) {
	if a.Logger != nil {
		a.Logger.Printf(format, args...)
	}
}
