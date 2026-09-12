package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync/atomic"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
)

type TaskStore interface {
	ClaimTask(context.Context, string, string, time.Duration) (*model.Task, error)
	TaskStatus(context.Context, string) (model.TaskStatus, error)
	HeartbeatTask(context.Context, string, string, int, time.Duration) error
}

type ResultPublisher interface {
	PublishJSON(context.Context, string, any) error
}

type TaskDelivery interface {
	Ack(bool) error
	Nack(bool, bool) error
	Body() []byte
}

type Processor struct {
	Store             TaskStore
	Publisher         ResultPublisher
	Model             llm.Model
	WorkerID          string
	Lease             time.Duration
	HeartbeatInterval time.Duration
	InFlight          *atomic.Int32
	Slot              chan struct{}
	Logger            *log.Logger
}

// Handle is intentionally scoped to one delivery so the lease heartbeat lives
// through result publication and acknowledgement.
func (p Processor) Handle(ctx context.Context, delivery TaskDelivery) {
	if p.Slot != nil {
		select {
		case p.Slot <- struct{}{}:
			defer func() { <-p.Slot }()
		case <-ctx.Done():
			return
		}
	}
	var dispatch model.Dispatch
	if err := json.Unmarshal(delivery.Body(), &dispatch); err != nil || dispatch.TaskID == "" {
		_ = delivery.Nack(false, false)
		return
	}
	task, err := p.Store.ClaimTask(ctx, dispatch.TaskID, p.WorkerID, p.Lease)
	if err != nil {
		p.logf("claim task %s: %v", dispatch.TaskID, err)
		_ = delivery.Nack(false, true)
		return
	}
	if task == nil {
		status, statusErr := p.Store.TaskStatus(ctx, dispatch.TaskID)
		if statusErr == nil && status.IsTerminal() {
			_ = delivery.Nack(false, false)
		} else {
			_ = delivery.Ack(false)
		}
		return
	}

	p.InFlight.Add(1)
	defer p.InFlight.Add(-1)
	agentCtx, abandon := context.WithCancel(ctx)
	defer abandon()
	hbCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	go p.heartbeat(hbCtx, abandon, task)

	messages := []llm.Message{
		{Role: llm.RoleSystem, Content: "Answer the user's request directly. Do not delegate work unless the task explicitly requires decomposition."},
		{Role: llm.RoleUser, Content: task.Prompt},
	}
	step, err := p.Model.Step(agentCtx, task.ModelTier, task.RunID, messages, []llm.ToolSpec{llm.SpawnTool()}, nil)
	if err != nil {
		p.logf("model task %s: %v", task.ID, err)
		_ = delivery.Nack(false, true)
		return
	}
	outcome := model.Outcome{
		TaskID: task.ID, RunID: task.RunID, Attempt: task.Attempt, WorkerID: p.WorkerID,
		Kind: model.OutcomeCompleted, Result: step.Result,
		Usage: model.Usage{PromptTokens: step.Usage.PromptTokens, CompletionTokens: step.Usage.CompletionTokens, CachedTokens: step.Usage.CachedTokens},
	}
	if err := p.Publisher.PublishJSON(ctx, "results", outcome); err != nil {
		p.logf("publish result for task %s: %v", task.ID, err)
		_ = delivery.Nack(false, true)
		return
	}
	_ = delivery.Ack(false)
}

func (p Processor) heartbeat(ctx context.Context, abandon context.CancelFunc, task *model.Task) {
	ticker := time.NewTicker(p.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.Store.HeartbeatTask(ctx, task.ID, p.WorkerID, task.Attempt, p.Lease); errors.Is(err, model.ErrFenced) {
				abandon()
				return
			} else if err != nil {
				p.logf("heartbeat task %s: %v", task.ID, err)
			}
		}
	}
}

func (p Processor) logf(format string, args ...any) {
	if p.Logger != nil {
		p.Logger.Printf(format, args...)
	}
}
