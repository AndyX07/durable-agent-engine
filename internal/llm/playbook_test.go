package llm

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlaybookFollowsTurnsFromTheConversation(t *testing.T) {
	child := Playbook{Turns: []PlaybookTurn{{Result: "child done"}}}
	playbook := Playbook{Turns: []PlaybookTurn{
		{Tools: []PlaybookCall{{Name: "write_file", Args: json.RawMessage(`{"path":"a.md","content":"x"}`)}, {Name: "list_files"}}},
		{Spawn: []PlaybookChild{{Playbook: child, ModelTier: "flash"}}},
		{Result: "all done"},
	}}
	messages := []Message{{Role: RoleSystem, Content: "system"}, {Role: RoleUser, Content: playbook.Prompt()}}
	model := PlaybookModel{}

	first, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []ToolCall{
		{ID: "call_0_0", Name: "write_file", Arguments: `{"path":"a.md","content":"x"}`},
		{ID: "call_0_1", Name: "list_files", Arguments: "{}"},
	}, first.ToolCalls)

	messages = append(messages,
		Message{Role: RoleAssistant, ToolCalls: first.ToolCalls},
		Message{Role: RoleTool, ToolCallID: "call_0_0", Content: `{}`},
		Message{Role: RoleTool, ToolCallID: "call_0_1", Content: `{}`})
	second, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []ChildSpec{{Prompt: child.Prompt(), ModelTier: "flash"}}, second.Children)

	messages = append(messages, Message{Role: RoleUser, Content: "Child task results: ..."})
	third, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "all done", third.Result)

	again, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, third, again, "the same conversation always gets the same answer")
}

func TestPlaybookFailTurnFailsEveryTime(t *testing.T) {
	playbook := Playbook{Turns: []PlaybookTurn{{Fail: "boom"}}}
	messages := []Message{{Role: RoleUser, Content: playbook.Prompt()}}
	for range 2 {
		_, err := PlaybookModel{}.Step(context.Background(), "pro", "run", messages, nil, nil)
		require.ErrorContains(t, err, "boom")
	}
}

func TestPlaybookAnswersOrdinaryPromptsLikeTheScriptedModel(t *testing.T) {
	var streamed []string
	step, err := PlaybookModel{}.Step(context.Background(), "pro", "run", []Message{{Role: RoleUser, Content: "hello"}}, nil, func(s string) { streamed = append(streamed, s) })
	require.NoError(t, err)
	require.Equal(t, "scripted response", step.Result)
	require.Equal(t, []string{"scripted response"}, streamed)
}
