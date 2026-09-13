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

type Message struct {
	Role       Role   `json:"role"`
	Content    string `json:"content"`
	ToolCallID string `json:"tool_call_id,omitempty"`
}

type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Schema      json.RawMessage `json:"parameters"`
}

func SpawnTool(maxChildren int) ToolSpec {
	if maxChildren < 1 {
		maxChildren = 1
	}
	return ToolSpec{
		Name:        "spawn",
		Description: fmt.Sprintf("Delegate 1 to %d independent subtasks to child agents.", maxChildren),
		Schema: json.RawMessage(fmt.Sprintf(`{
			"type":"object",
			"properties":{"children":{"type":"array","minItems":1,"maxItems":%d,"items":{"type":"object","properties":{"prompt":{"type":"string","minLength":1},"model_tier":{"type":"string","enum":["flash","pro"]}},"required":["prompt","model_tier"]}}},
			"required":["children"]
		}`, maxChildren)),
	}
}

type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	CachedTokens     int `json:"cached_tokens"`
}

type Step struct {
	Result   string      `json:"result,omitempty"`
	ToolCall *ToolCall   `json:"tool_call,omitempty"`
	Children []ChildSpec `json:"children,omitempty"`
	Usage    Usage       `json:"usage"`
}

type ToolCall struct {
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

type ChildSpec = model.ChildSpec

type Model interface {
	Step(ctx context.Context, tier, runID string, messages []Message, tools []ToolSpec, onToken func(string)) (Step, error)
}
