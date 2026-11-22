package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/crashpoint"
	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
)

type TaskStore interface {
	journal.Store
	ClaimTask(context.Context, string, string, time.Duration) (*model.Task, error)
	TaskStatus(context.Context, string) (model.TaskStatus, error)
	HeartbeatTask(context.Context, string, string, int, time.Duration) error
}

type ResultPublisher interface {
	PublishJSON(context.Context, string, any) error
}

type ModelSemaphore interface {
	Acquire(context.Context, string, string) (func(), error)
}

type TokenPublisher interface {
	PublishToken(context.Context, model.Token) error
}

// ToolRunner executes the model's tool calls. seq is the call's journal step,
// which is part of how the side-effect ledger identifies the call. Run's error
// fails the task; a problem the model should handle comes back in the result.
type ToolRunner interface {
	Specs() []llm.ToolSpec
	Run(ctx context.Context, task *model.Task, seq int, call llm.ToolCall) (json.RawMessage, error)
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
	Semaphore         ModelSemaphore
	Tokens            TokenPublisher
	Tools             ToolRunner
	WorkerID          string
	Lease             time.Duration
	HeartbeatInterval time.Duration
	MaxChildren       int
	MaxDepth          int
	MaxTurns          int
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
		// Nothing to claim. A dispatch for a task that finished should not
		// exist, so it is dead-lettered to be looked at. Any other is a benign
		// duplicate: the task is running or blocked elsewhere, or its run was
		// cancelled after this dispatch was published.
		status, statusErr := p.Store.TaskStatus(ctx, dispatch.TaskID)
		if statusErr == nil && status.IsTerminal() && status != model.StatusCancelled {
			_ = delivery.Nack(false, false)
		} else {
			_ = delivery.Ack(false)
		}
		return
	}

	crashpoint.Hit("worker.after_claim")
	p.InFlight.Add(1)
	defer p.InFlight.Add(-1)
	// abandon is called with ErrFenced when this attempt is no longer the owner.
	agentCtx, abandon := context.WithCancelCause(ctx)
	defer abandon(nil)
	hbCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	go p.heartbeat(hbCtx, abandon, task)

	system := "Answer directly when sufficient."
	tools := []llm.ToolSpec(nil)
	if task.Depth < p.MaxDepth {
		system += fmt.Sprintf(" You are at task depth %d of %d. You may use spawn only for independent subtasks, with between 1 and %d children.", task.Depth, p.MaxDepth, p.MaxChildren)
		tools = []llm.ToolSpec{llm.SpawnTool(p.MaxChildren)}
	} else {
		system += fmt.Sprintf(" You are at the maximum task depth (%d), so do not delegate or call spawn.", p.MaxDepth)
	}
	if p.Tools != nil {
		tools = append(tools, p.Tools.Specs()...)
	}
	messages := []llm.Message{
		{Role: llm.RoleSystem, Content: system},
		{Role: llm.RoleUser, Content: task.Prompt},
	}
	journal, err := journal.Open(agentCtx, p.Store, task.ID)
	if err != nil {
		p.fail(ctx, agentCtx, delivery, task, err, model.Usage{})
		return
	}
	// Before every journal write, confirm this attempt still owns the task (and
	// extend its lease). A worker that was frozen past its lease finds out here,
	// before it can touch the journal of the attempt that replaced it.
	journal.Guard = func(ctx context.Context) error {
		return p.Store.HeartbeatTask(ctx, task.ID, p.WorkerID, task.Attempt, p.Lease)
	}
	maxTurns := p.MaxTurns
	if maxTurns < 1 {
		maxTurns = 1
	}
	var usage model.Usage
	// seq numbers journal steps and only ever increases. A turn takes one step
	// for the model call plus one per tool call or spawn that follows it, so
	// the same decision lands at the same seq on every replay.
	seq := 0
	for turn := 0; turn < maxTurns; turn++ {
		request := modelRequest{Tier: task.ModelTier, Messages: messages, Tools: tools}
		modelSeq := seq
		seq++
		raw, replayed, err := journal.Step(agentCtx, modelSeq, model.KindModelCall, request, func() (json.RawMessage, error) {
			if p.Semaphore != nil {
				release, err := p.Semaphore.Acquire(agentCtx, task.ModelTier, uuid.NewString())
				if err != nil {
					return nil, err
				}
				defer release()
				crashpoint.Hit("worker.after_permit") // holding a permit, model not yet called
			}
			step, err := p.Model.Step(agentCtx, task.ModelTier, task.RunID, messages, tools, func(chunk string) {
				if p.Tokens == nil {
					return
				}
				if err := p.Tokens.PublishToken(agentCtx, model.Token{RunID: task.RunID, TaskID: task.ID, Chunk: chunk}); err != nil {
					p.logf("publish token for task %s: %v", task.ID, err)
				}
			})
			if err != nil {
				return nil, err
			}
			return json.Marshal(step)
		})
		if err != nil {
			p.fail(ctx, agentCtx, delivery, task, err, usage)
			return
		}
		var step llm.Step
		if err := json.Unmarshal(raw, &step); err != nil {
			p.fail(ctx, agentCtx, delivery, task, fmt.Errorf("decode journaled model step: %w", err), usage)
			return
		}
		crashpoint.Hit("worker.after_model_call")
		if !replayed {
			usage.PromptTokens += step.Usage.PromptTokens
			usage.CompletionTokens += step.Usage.CompletionTokens
			usage.CachedTokens += step.Usage.CachedTokens
		}
		if len(step.ToolCalls) > 0 {
			messages = append(messages, llm.Message{Role: llm.RoleAssistant, Content: step.Result, ToolCalls: step.ToolCalls})
			for _, call := range step.ToolCalls {
				callSeq := seq
				seq++
				result, err := p.runTool(agentCtx, journal, callSeq, task, call)
				if err != nil {
					p.fail(ctx, agentCtx, delivery, task, err, usage)
					return
				}
				messages = append(messages, llm.Message{Role: llm.RoleTool, ToolCallID: call.ID, Content: string(result)})
			}
			continue
		}
		if len(step.Children) == 0 {
			p.publishOutcome(ctx, delivery, model.Outcome{
				TaskID: task.ID, RunID: task.RunID, Attempt: task.Attempt, WorkerID: p.WorkerID,
				Kind: model.OutcomeCompleted, Result: step.Result, Usage: usage,
			})
			return
		}

		spawnSeq := seq
		seq++
		children, _, err := journal.Step(agentCtx, spawnSeq, model.KindSpawn, step.Children, func() (json.RawMessage, error) {
			return nil, model.ErrSuspend
		})
		if errors.Is(err, model.ErrSuspend) {
			p.publishOutcome(ctx, delivery, model.Outcome{
				TaskID: task.ID, RunID: task.RunID, Attempt: task.Attempt, WorkerID: p.WorkerID,
				Kind: model.OutcomeSpawned, Children: step.Children, SpawnSeq: spawnSeq, Usage: usage,
			})
			return
		}
		if err != nil {
			p.fail(ctx, agentCtx, delivery, task, err, usage)
			return
		}
		messages = append(messages, llm.Message{Role: llm.RoleUser, Content: "Child task results:\n" + string(children)})
	}
	p.fail(ctx, agentCtx, delivery, task, fmt.Errorf("maximum turns (%d) exceeded", maxTurns), usage)
}

// runTool journals one tool call, with the ledger inside the journal step: the
// journal replays calls a completed step already made, and the ledger covers
// the window the journal cannot, a crash after the tool ran but before its
// result was journaled.
func (p Processor) runTool(ctx context.Context, journal *journal.Journal, seq int, task *model.Task, call llm.ToolCall) (json.RawMessage, error) {
	result, _, err := journal.Step(ctx, seq, model.KindToolCall, call, func() (json.RawMessage, error) {
		if p.Tools == nil {
			return nil, fmt.Errorf("model called tool %q but no tools are configured", call.Name)
		}
		result, err := p.Tools.Run(ctx, task, seq, call)
		if err != nil {
			return nil, err
		}
		if !json.Valid(result) {
			return nil, fmt.Errorf("tool %s returned invalid JSON", call.Name)
		}
		return result, nil
	})
	return result, err
}

type modelRequest struct {
	Tier     string         `json:"tier"`
	Messages []llm.Message  `json:"messages"`
	Tools    []llm.ToolSpec `json:"tools"`
}

// fail reports a failed attempt — unless this attempt has been fenced. Then the
// task belongs to a newer attempt or its run was cancelled, there is nothing to
// report, and the delivery is a stale copy, so the worker just lets go.
//
// Losing the task can surface as many errors, not only ErrFenced: a worker
// that froze between passing the journal guard and writing finds its
// replacement's entry already there (a duplicate key). So before reporting
// anything, ask directly whether this attempt still owns the task.
func (p Processor) fail(ctx, agentCtx context.Context, delivery TaskDelivery, task *model.Task, err error, usage model.Usage) {
	fenced := errors.Is(err, model.ErrFenced) || errors.Is(context.Cause(agentCtx), model.ErrFenced)
	if !fenced {
		fenced = errors.Is(p.Store.HeartbeatTask(ctx, task.ID, p.WorkerID, task.Attempt, p.Lease), model.ErrFenced)
	}
	if fenced {
		if status, err := p.Store.TaskStatus(ctx, task.ID); err == nil && status == model.StatusCancelled {
			p.logf("task %s attempt %d: its run was cancelled, stopping", task.ID, task.Attempt)
		} else {
			p.logf("task %s attempt %d: replaced by a newer attempt, stopping", task.ID, task.Attempt)
		}
		_ = delivery.Ack(false)
		return
	}
	p.publishFailure(ctx, delivery, task, err, usage)
}

func (p Processor) publishFailure(ctx context.Context, delivery TaskDelivery, task *model.Task, err error, usage model.Usage) {
	p.logf("task %s: %v", task.ID, err)
	p.publishOutcome(ctx, delivery, model.Outcome{
		TaskID: task.ID, RunID: task.RunID, Attempt: task.Attempt, WorkerID: p.WorkerID,
		Kind: model.OutcomeFailed, Permanent: errors.Is(err, model.ErrPermanent) || errors.Is(err, model.ErrNonDeterministic), Error: err.Error(), Usage: usage,
	})
}

// publishPatience bounds how long a worker keeps retrying an outcome it could
// not publish. Its heartbeat holds the lease meanwhile; after this long it
// lets the lease lapse and the task is retried elsewhere, from the journal.
const publishPatience = 2 * time.Minute

// publishOutcome retries until the outcome is published. Publishing twice is
// safe — the coordinator applies an attempt's outcome at most once — while
// giving up would throw away finished work.
func (p Processor) publishOutcome(ctx context.Context, delivery TaskDelivery, outcome model.Outcome) {
	crashpoint.Hit("worker.before_publish") // a stalled broker would hold the worker here
	deadline := time.Now().Add(publishPatience)
	for backoff := 100 * time.Millisecond; ; backoff = min(2*backoff, 2*time.Second) {
		err := p.Publisher.PublishJSON(ctx, "results", outcome)
		if err == nil {
			break
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			p.logf("publish %s outcome for task %s: giving up: %v", outcome.Kind, outcome.TaskID, err)
			_ = delivery.Nack(false, true)
			return
		}
		p.logf("publish %s outcome for task %s: %v; retrying", outcome.Kind, outcome.TaskID, err)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
	}
	crashpoint.Hit("worker.before_ack") // outcome published, dispatch not yet acknowledged
	_ = delivery.Ack(false)
}

func (p Processor) heartbeat(ctx context.Context, abandon context.CancelCauseFunc, task *model.Task) {
	ticker := time.NewTicker(p.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.Store.HeartbeatTask(ctx, task.ID, p.WorkerID, task.Attempt, p.Lease); errors.Is(err, model.ErrFenced) {
				abandon(model.ErrFenced)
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
