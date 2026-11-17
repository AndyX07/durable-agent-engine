package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// PlaybookPrefix marks a task prompt as a script for the Playbook model.
const PlaybookPrefix = "playbook:"

// Playbook scripts an agent turn by turn, so the chaos harness can drive tool
// calls, spawns and failures through the real system without a real model.
type Playbook struct {
	Turns []PlaybookTurn `json:"turns"`
}

// PlaybookTurn is one model response. Fail makes the call return an error,
// every time it is reached; otherwise Spawn, then Tools, then Result decide it.
type PlaybookTurn struct {
	Tools  []PlaybookCall  `json:"tools,omitempty"`
	Spawn  []PlaybookChild `json:"spawn,omitempty"`
	Fail   string          `json:"fail,omitempty"`
	Result string          `json:"result,omitempty"`
}

type PlaybookCall struct {
	Name string          `json:"name"`
	Args json.RawMessage `json:"args,omitempty"`
}

type PlaybookChild struct {
	Playbook  Playbook `json:"playbook"`
	ModelTier string   `json:"model_tier"`
}

// Prompt encodes the playbook as a task prompt.
func (p Playbook) Prompt() string {
	encoded, err := json.Marshal(p)
	if err != nil {
		panic(err) // only plain data, so this cannot fail
	}
	return PlaybookPrefix + string(encoded)
}

// PlaybookModel follows the playbook in the task's prompt. It is stateless:
// the turn number comes from the conversation itself, so a retry, a replay or
// a different worker process reaches the same turn and gets the same answer.
// A prompt that is not a playbook gets a fixed reply, as the old scripted
// model gave.
type PlaybookModel struct{}

func (PlaybookModel) Step(ctx context.Context, _, _ string, messages []Message, _ []ToolSpec, onToken func(string)) (Step, error) {
	if err := ctx.Err(); err != nil {
		return Step{}, err
	}
	prompt, turn := playbookPosition(messages)
	if !strings.HasPrefix(prompt, PlaybookPrefix) {
		return reply("scripted response", onToken), nil
	}
	var playbook Playbook
	if err := json.Unmarshal([]byte(strings.TrimPrefix(prompt, PlaybookPrefix)), &playbook); err != nil {
		return Step{}, fmt.Errorf("decode playbook: %w", err)
	}
	if turn >= len(playbook.Turns) {
		return reply("playbook finished", onToken), nil
	}

	current := playbook.Turns[turn]
	usage := Usage{PromptTokens: 10, CompletionTokens: 5}
	switch {
	case current.Fail != "":
		return Step{}, fmt.Errorf("playbook turn %d: %s", turn, current.Fail)
	case len(current.Spawn) > 0:
		children := make([]ChildSpec, 0, len(current.Spawn))
		for _, child := range current.Spawn {
			children = append(children, ChildSpec{Prompt: child.Playbook.Prompt(), ModelTier: child.ModelTier})
		}
		return Step{Children: children, Usage: usage}, nil
	case len(current.Tools) > 0:
		calls := make([]ToolCall, 0, len(current.Tools))
		for index, call := range current.Tools {
			arguments := string(call.Args)
			if arguments == "" {
				arguments = "{}"
			}
			calls = append(calls, ToolCall{ID: fmt.Sprintf("call_%d_%d", turn, index), Name: call.Name, Arguments: arguments})
		}
		return Step{ToolCalls: calls, Usage: usage}, nil
	default:
		step := reply(current.Result, onToken)
		step.Usage = usage
		return step, nil
	}
}

// playbookPosition finds the task prompt and how many turns have happened.
// Each finished turn left exactly one message after the prompt: an assistant
// message for a tool turn, or a user message carrying child results.
func playbookPosition(messages []Message) (string, int) {
	prompt, turn := "", 0
	seenPrompt := false
	for _, message := range messages {
		switch {
		case message.Role == RoleUser && !seenPrompt:
			prompt, seenPrompt = message.Content, true
		case seenPrompt && (message.Role == RoleAssistant || message.Role == RoleUser):
			turn++
		}
	}
	return prompt, turn
}

func reply(text string, onToken func(string)) Step {
	if onToken != nil && text != "" {
		onToken(text)
	}
	return Step{Result: text}
}
