package tools

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
)

// Tool is one executable capability.
//
// Execute's two return channels mean different things. A returned error is an
// infrastructure failure (disk, network) and fails the task, which then
// retries. A problem the model can act on — a bad path, a missing file,
// malformed arguments — is a normal result built with ErrorResult, so the
// model sees it and can try something else.
type Tool interface {
	Spec() llm.ToolSpec
	// Idempotent reports whether running the same call twice is harmless.
	// It decides what happens when a worker dies mid-call (see the ledger).
	Idempotent() bool
	Execute(ctx context.Context, task *model.Task, arguments string) (json.RawMessage, error)
}

type Registry struct {
	tools  []Tool
	byName map[string]Tool
}

// NewRegistry keeps tools in the given order, because their specs are part of
// every journaled model request and the order must not vary between runs.
func NewRegistry(tools ...Tool) (*Registry, error) {
	registry := &Registry{byName: make(map[string]Tool, len(tools))}
	for _, tool := range tools {
		name := tool.Spec().Name
		if name == "" || name == llm.SpawnName {
			return nil, fmt.Errorf("invalid tool name %q", name)
		}
		if _, exists := registry.byName[name]; exists {
			return nil, fmt.Errorf("duplicate tool %q", name)
		}
		registry.tools = append(registry.tools, tool)
		registry.byName[name] = tool
	}
	return registry, nil
}

func (r *Registry) Specs() []llm.ToolSpec {
	specs := make([]llm.ToolSpec, 0, len(r.tools))
	for _, tool := range r.tools {
		specs = append(specs, tool.Spec())
	}
	return specs
}

// Run executes one call. An unknown name is the model's mistake, so it comes
// back as a result rather than failing the task.
func (r *Registry) Run(ctx context.Context, task *model.Task, call llm.ToolCall) (json.RawMessage, error) {
	tool, ok := r.byName[call.Name]
	if !ok {
		return ErrorResult(fmt.Sprintf("unknown tool %q", call.Name)), nil
	}
	return tool.Execute(ctx, task, call.Arguments)
}

// ErrorResult is the result shape for a problem the model should see and
// handle, as opposed to a returned error, which fails the task.
func ErrorResult(message string) json.RawMessage {
	encoded, _ := json.Marshal(map[string]string{"error": message})
	return encoded
}

// DecodeArguments parses a call's raw argument string. Models sometimes emit
// an empty string for a call with no arguments, which is treated as {}.
func DecodeArguments(arguments string, into any) error {
	if arguments == "" {
		arguments = "{}"
	}
	return json.Unmarshal([]byte(arguments), into)
}
