package llm

import (
	"context"
	"encoding/json"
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

func SpawnTool() ToolSpec {
	return ToolSpec{
		Name:        "spawn",
		Description: "Delegate independent subtasks to child agents.",
		Schema: json.RawMessage(`{
			"type":"object",
			"properties":{"children":{"type":"array","items":{"type":"object","properties":{"prompt":{"type":"string"},"model_tier":{"type":"string","enum":["flash","pro"]}},"required":["prompt","model_tier"]}}},
			"required":["children"]
		}`),
	}
}

type Usage struct {
	PromptTokens     int
	CompletionTokens int
	CachedTokens     int
}

type Step struct {
	Result   string
	ToolCall *ToolCall
	Children []ChildSpec
	Usage    Usage
}

type ToolCall struct {
	Name string
	Args json.RawMessage
}

type ChildSpec struct {
	Prompt    string `json:"prompt"`
	ModelTier string `json:"model_tier"`
}

type Model interface {
	Step(ctx context.Context, tier, runID string, messages []Message, tools []ToolSpec, onToken func(string)) (Step, error)
}
