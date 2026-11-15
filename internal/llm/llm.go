package llm

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

type Role string

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

// Message is one conversation entry. An assistant message that calls tools
// carries ToolCalls; each call is answered by a RoleTool message whose
// ToolCallID matches the call's ID.
type Message struct {
	Role       Role       `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Schema      json.RawMessage `json:"parameters"`
}

// SpawnName is the delegation pseudo-tool. It is offered like a tool but is
// never executed: the client turns it into Step.Children.
const SpawnName = "spawn"

func SpawnTool(maxChildren int) ToolSpec {
	if maxChildren < 1 {
		maxChildren = 1
	}
	return ToolSpec{
		Name:        SpawnName,
		Description: fmt.Sprintf("Delegate 1 to %d independent subtasks to child agents. Call spawn on its own, never alongside other tools.", maxChildren),
		Schema: json.RawMessage(fmt.Sprintf(`{
			"type":"object",
			"properties":{"children":{"type":"array","minItems":1,"maxItems":%d,"items":{"type":"object","properties":{"prompt":{"type":"string","minLength":1},"model_tier":{"type":"string","enum":["flash","pro"]}},"required":["prompt","model_tier"]}}},
			"required":["children"]
		}`, maxChildren)),
	}
}

// Usage mirrors the provider's report. CachedTokens (DeepSeek's
// prompt_cache_hit_tokens) is the cached part of PromptTokens, not an addition
// to it.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	CachedTokens     int `json:"cached_tokens"`
}

// Step is one model response, and it is what the journal records, so it must
// stay plain data. Exactly one of these drives the next move: Children (spawn),
// ToolCalls (execute and continue), or neither (Result is the final answer).
type Step struct {
	Result    string      `json:"result,omitempty"`
	ToolCalls []ToolCall  `json:"tool_calls,omitempty"`
	Children  []ChildSpec `json:"children,omitempty"`
	Usage     Usage       `json:"usage"`
}

// ToolCall keeps Arguments as the exact string the model produced. It may not
// be valid JSON; the tool reports that back to the model instead of the task
// failing on it.
type ToolCall struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type ChildSpec = model.ChildSpec

type Model interface {
	Step(ctx context.Context, tier, runID string, messages []Message, tools []ToolSpec, onToken func(string)) (Step, error)
}
