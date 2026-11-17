package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/crashpoint"
	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
	"github.com/google/uuid"
)

type Store interface {
	ClaimToolCall(context.Context, model.ToolClaim) (bool, error)
	ToolCallState(ctx context.Context, key string, reclaimAfter time.Duration) (result json.RawMessage, stale bool, err error)
	ReclaimToolCall(ctx context.Context, key, owner string, reclaimAfter time.Duration) (bool, error)
	StoreToolResult(ctx context.Context, key, owner string, result json.RawMessage, reclaimed bool) error
	ReleaseToolCall(ctx context.Context, key, owner string) error
}

type Runner struct {
	Store    Store
	Tools    *tools.Registry
	WorkerID string
	// ReclaimAfter is how old an unresolved claim must be before its owner is
	// presumed dead. It must exceed ToolTimeout, so a claim that old cannot
	// belong to a call that is still running normally.
	ReclaimAfter time.Duration
	ToolTimeout  time.Duration
	PollInterval time.Duration
	Logger       *log.Logger
}

func (r Runner) Specs() []llm.ToolSpec {
	return r.Tools.Specs()
}

// Run executes one tool call at most once across every attempt of the task.
// seq is the call's journal step, part of what identifies it.
func (r Runner) Run(ctx context.Context, task *model.Task, seq int, call llm.ToolCall) (json.RawMessage, error) {
	tool, ok := r.Tools.Lookup(call.Name)
	if !ok {
		// Nothing runs, so there is no effect to protect and no claim.
		return tools.ErrorResult(fmt.Sprintf("unknown tool %q", call.Name)), nil
	}
	canonical := canonicalArguments(call.Arguments)
	claim := model.ToolClaim{
		Key:      Key(task.RunID, task.ID, seq, call.Name, canonical),
		RunID:    task.RunID,
		TaskID:   task.ID,
		StepSeq:  seq,
		ToolName: call.Name,
		ArgsHash: journal.Hash(canonical),
		// Unique per claim, not per worker: a restarted worker keeps its ID,
		// and a stale owner must never be mistaken for the current one.
		Owner: r.WorkerID + "/" + uuid.NewString(),
	}

	owned, err := r.Store.ClaimToolCall(ctx, claim)
	if err != nil {
		return nil, err
	}
	reclaimed := false
	for !owned {
		result, stale, err := r.Store.ToolCallState(ctx, claim.Key, r.ReclaimAfter)
		if err != nil {
			return nil, err
		}
		if result != nil {
			return result, nil // an earlier attempt already ran it
		}
		if stale {
			if !tool.Idempotent() {
				return nil, fmt.Errorf("%w: %s at step %d was claimed but never resolved, so it may or may not have run, and it is not safe to repeat",
					model.ErrPermanent, call.Name, seq)
			}
			owned, err = r.Store.ReclaimToolCall(ctx, claim.Key, claim.Owner, r.ReclaimAfter)
			if err != nil {
				return nil, err
			}
			reclaimed = owned // lost the race: loop and look again
			if owned {
				r.logf("task %s: reclaimed abandoned %s call at step %d", task.ID, call.Name, seq)
			}
			continue
		}
		if err := wait(ctx, r.pollInterval()); err != nil {
			return nil, err
		}
	}

	crashpoint.Hit("ledger.after_claim") // the call is claimed but has not run
	result, err := r.execute(ctx, tool, task, call.Arguments)
	if err != nil {
		// Normally the claim stays unresolved and a retry treats the effect as
		// unknown. Release it — so the retry runs straight away instead of
		// waiting for staleness — only when running again is known to be safe:
		// the tool is idempotent, or the effect certainly did not happen.
		if tool.Idempotent() || errors.Is(err, tools.ErrNotPerformed) {
			if releaseErr := r.Store.ReleaseToolCall(context.WithoutCancel(ctx), claim.Key, claim.Owner); releaseErr != nil {
				r.logf("task %s: release %s claim: %v", task.ID, call.Name, releaseErr)
			}
		}
		return nil, err
	}
	if err := r.Store.StoreToolResult(ctx, claim.Key, claim.Owner, result, reclaimed); err != nil {
		return nil, err
	}
	return result, nil
}

func (r Runner) execute(ctx context.Context, tool tools.Tool, task *model.Task, arguments string) (json.RawMessage, error) {
	if r.ToolTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.ToolTimeout)
		defer cancel()
	}
	result, err := tool.Execute(ctx, task, arguments)
	if err != nil {
		return nil, fmt.Errorf("tool %s: %w", tool.Spec().Name, err)
	}
	if !json.Valid(result) {
		return nil, fmt.Errorf("tool %s returned invalid JSON", tool.Spec().Name)
	}
	return result, nil
}

// Key identifies one tool call. Position (run, task, seq) alone is not
// enough: if the journal is truncated and the model asked again, the same seq
// can hold a different call, so the key also covers what is being called.
func Key(runID, taskID string, seq int, name string, canonicalArguments []byte) string {
	sum := sha256.New()
	fmt.Fprintf(sum, "%s|%s|%d|%s|", runID, taskID, seq, name)
	sum.Write(canonicalArguments)
	return hex.EncodeToString(sum.Sum(nil))
}

// canonicalArguments normalises JSON arguments so formatting differences do
// not change the key. Arguments that are not valid JSON are used as written.
func canonicalArguments(arguments string) []byte {
	if json.Valid([]byte(arguments)) {
		if canonical, err := journal.CanonicalBytes(json.RawMessage(arguments)); err == nil {
			return canonical
		}
	}
	return []byte(arguments)
}

func (r Runner) pollInterval() time.Duration {
	if r.PollInterval > 0 {
		return r.PollInterval
	}
	return time.Second
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (r Runner) logf(format string, args ...any) {
	if r.Logger != nil {
		r.Logger.Printf(format, args...)
	}
}
