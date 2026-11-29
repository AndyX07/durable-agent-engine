package llm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// PlaybookPrefix marks a task prompt as a script for the Playbook model.
const PlaybookPrefix = "playbook:"

// Playbook scripts an agent turn by turn, so the chaos harness can drive tool
// calls, spawns and failures through the real system without a real model.
type Playbook struct {
	// Label names the task for people: the web UI shows it in place of the
	// encoded playbook. The model ignores it.
	Label string         `json:"label,omitempty"`
	Turns []PlaybookTurn `json:"turns"`
}

// PlaybookTurn is one model response. Sleep makes the model take that long
// (a Go duration) before answering, as a slow call would. Along the way it
// streams Say word by word if set, or else Stream numbered filler chunks.
// Fail makes the call return an error, every time it is reached; otherwise
// Spawn, then Tools, then Result decide it.
type PlaybookTurn struct {
	Sleep  string          `json:"sleep,omitempty"`
	Say    string          `json:"say,omitempty"`
	Stream int             `json:"stream,omitempty"`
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
type PlaybookModel struct {
	// Witness, when set, is told about every call that actually reaches the
	// model, so the chaos harness can count them from outside the system: a
	// step replayed from the journal never gets here.
	Witness  string
	WorkerID string
}

// PlaybookCallReport is what the model tells its witness about one call.
// Key identifies the task by its prompt, which the model sees and the task ID
// is not part of.
type PlaybookCallReport struct {
	RunID    string `json:"run_id"`
	WorkerID string `json:"worker_id"`
	Key      string `json:"key"`
	Turn     int    `json:"turn"`
}

// PlaybookKey identifies a task by its prompt in witness reports.
func PlaybookKey(prompt string) string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:6])
}

func (m PlaybookModel) Step(ctx context.Context, _, runID string, messages []Message, _ []ToolSpec, onToken func(string)) (Step, error) {
	if err := ctx.Err(); err != nil {
		return Step{}, err
	}
	prompt, turn := playbookPosition(messages)
	if !strings.HasPrefix(prompt, PlaybookPrefix) {
		return reply("scripted response", onToken), nil
	}
	m.report(ctx, PlaybookCallReport{RunID: runID, WorkerID: m.WorkerID, Key: PlaybookKey(prompt), Turn: turn})
	var playbook Playbook
	if err := json.Unmarshal([]byte(strings.TrimPrefix(prompt, PlaybookPrefix)), &playbook); err != nil {
		return Step{}, fmt.Errorf("decode playbook: %w", err)
	}
	if turn >= len(playbook.Turns) {
		return reply("playbook finished", onToken), nil
	}

	current := playbook.Turns[turn]
	if current.Sleep != "" {
		pause, err := time.ParseDuration(current.Sleep)
		if err != nil {
			return Step{}, fmt.Errorf("playbook turn %d: sleep: %w", turn, err)
		}
		// The chunks are spread evenly over the sleep, as a model writing a
		// long answer would send them; with none, the time just passes.
		var chunks []string
		if current.Say != "" {
			for _, word := range strings.Fields(current.Say) {
				chunks = append(chunks, word+" ")
			}
		} else {
			for i := range current.Stream {
				chunks = append(chunks, fmt.Sprintf("chunk %d ", i))
			}
		}
		steps := max(len(chunks), 1)
		for i := range steps {
			select {
			case <-ctx.Done():
				return Step{}, ctx.Err()
			case <-time.After(pause / time.Duration(steps)):
			}
			if i < len(chunks) && onToken != nil {
				onToken(chunks[i])
			}
		}
	}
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

// report tells the witness about a call. It is best effort: the witness is a
// test instrument, and failing to reach it must not fail the call.
func (m PlaybookModel) report(ctx context.Context, call PlaybookCallReport) {
	if m.Witness == "" {
		return
	}
	body, err := json.Marshal(call)
	if err != nil {
		return
	}
	reportCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(reportCtx, http.MethodPost, m.Witness, bytes.NewReader(body))
	if err != nil {
		return
	}
	request.Header.Set("Content-Type", "application/json")
	if response, err := http.DefaultClient.Do(request); err == nil {
		response.Body.Close()
	}
}
