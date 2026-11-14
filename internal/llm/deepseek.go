package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const defaultTimeout = 25 * time.Minute

// DeepSeek is an OpenAI-compatible, streaming Chat Completions client.
type DeepSeek struct {
	apiKey  string
	baseURL string
	client  *http.Client
}

func NewDeepSeek(apiKey, baseURL string) *DeepSeek {
	return NewDeepSeekWithClient(apiKey, baseURL, &http.Client{Timeout: defaultTimeout})
}

func NewDeepSeekWithClient(apiKey, baseURL string, client *http.Client) *DeepSeek {
	return &DeepSeek{apiKey: apiKey, baseURL: strings.TrimRight(baseURL, "/"), client: client}
}

func (d *DeepSeek) Step(ctx context.Context, tier, runID string, messages []Message, tools []ToolSpec, onToken func(string)) (Step, error) {
	if d.apiKey == "" {
		return Step{}, fmt.Errorf("DEEPSEEK_API_KEY is required")
	}
	requestBody := chatRequest{
		Model:         modelForTier(tier),
		Messages:      apiMessages(messages),
		Tools:         apiTools(tools),
		Temperature:   0,
		Stream:        true,
		StreamOptions: streamOptions{IncludeUsage: true},
		Metadata:      map[string]string{"user_id": runID},
	}
	payload, err := json.Marshal(requestBody)
	if err != nil {
		return Step{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.baseURL+"/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return Step{}, err
	}
	request.Header.Set("Authorization", "Bearer "+d.apiKey)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "text/event-stream")

	response, err := d.client.Do(request)
	if err != nil {
		return Step{}, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		return Step{}, fmt.Errorf("deepseek response %s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	return readStream(response.Body, onToken)
}

func modelForTier(tier string) string {
	if tier == "pro" {
		return "deepseek-v4-pro"
	}
	return "deepseek-v4-flash"
}

type chatRequest struct {
	Model         string            `json:"model"`
	Messages      []apiMessage      `json:"messages"`
	Tools         []apiTool         `json:"tools,omitempty"`
	Temperature   float64           `json:"temperature"`
	Stream        bool              `json:"stream"`
	StreamOptions streamOptions     `json:"stream_options"`
	Metadata      map[string]string `json:"metadata"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// apiMessage is the OpenAI-compatible wire shape. It differs from Message
// only in how tool calls are nested; Message stays flat because it is what
// the journal hashes.
type apiMessage struct {
	Role       Role          `json:"role"`
	Content    string        `json:"content"`
	ToolCalls  []apiToolCall `json:"tool_calls,omitempty"`
	ToolCallID string        `json:"tool_call_id,omitempty"`
}

type apiToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func apiMessages(messages []Message) []apiMessage {
	result := make([]apiMessage, 0, len(messages))
	for _, message := range messages {
		api := apiMessage{Role: message.Role, Content: message.Content, ToolCallID: message.ToolCallID}
		for _, call := range message.ToolCalls {
			var wire apiToolCall
			wire.ID = call.ID
			wire.Type = "function"
			wire.Function.Name = call.Name
			wire.Function.Arguments = call.Arguments
			api.ToolCalls = append(api.ToolCalls, wire)
		}
		result = append(result, api)
	}
	return result
}

type apiTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}

func apiTools(tools []ToolSpec) []apiTool {
	result := make([]apiTool, 0, len(tools))
	for _, tool := range tools {
		var api apiTool
		api.Type = "function"
		api.Function.Name = tool.Name
		api.Function.Description = tool.Description
		api.Function.Parameters = tool.Schema
		result = append(result, api)
	}
	return result
}

type streamChunk struct {
	Choices []struct {
		Delta struct {
			Content   string `json:"content"`
			ToolCalls []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens         int `json:"prompt_tokens"`
		CompletionTokens     int `json:"completion_tokens"`
		PromptCacheHitTokens int `json:"prompt_cache_hit_tokens"`
	} `json:"usage"`
}

// readStream reassembles a streamed response. Tool calls arrive in fragments:
// the first fragment for an index carries its ID and name, and the arguments
// string is split across any number of later fragments for the same index.
func readStream(body io.Reader, onToken func(string)) (Step, error) {
	var result strings.Builder
	var usage Usage
	var calls []ToolCall
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 8<<10), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, ":") || !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			break
		}
		var chunk streamChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return Step{}, fmt.Errorf("decode deepseek stream: %w", err)
		}
		if chunk.Usage != nil {
			usage = Usage{PromptTokens: chunk.Usage.PromptTokens, CompletionTokens: chunk.Usage.CompletionTokens, CachedTokens: chunk.Usage.PromptCacheHitTokens}
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		delta := chunk.Choices[0].Delta
		if delta.Content != "" {
			result.WriteString(delta.Content)
			if onToken != nil {
				onToken(delta.Content)
			}
		}
		for _, fragment := range delta.ToolCalls {
			if fragment.Index < 0 || fragment.Index > 63 {
				return Step{}, fmt.Errorf("deepseek tool call index %d out of range", fragment.Index)
			}
			for len(calls) <= fragment.Index {
				calls = append(calls, ToolCall{})
			}
			call := &calls[fragment.Index]
			if fragment.ID != "" {
				call.ID = fragment.ID
			}
			if fragment.Function.Name != "" {
				call.Name = fragment.Function.Name
			}
			call.Arguments += fragment.Function.Arguments
		}
	}
	if err := scanner.Err(); err != nil {
		return Step{}, err
	}
	return toStep(result.String(), calls, usage)
}

// toStep turns a spawn call into Children. Spawn wins when the model mixes it
// with other calls: the turn suspends for fan-in, and the conversation never
// records those other calls, so no unanswered tool call is left behind.
func toStep(content string, calls []ToolCall, usage Usage) (Step, error) {
	step := Step{Result: content, Usage: usage}
	for _, call := range calls {
		if call.Name != SpawnName {
			continue
		}
		var request struct {
			Children []ChildSpec `json:"children"`
		}
		if err := json.Unmarshal([]byte(call.Arguments), &request); err != nil {
			return Step{}, fmt.Errorf("decode spawn arguments: %w", err)
		}
		step.Children = request.Children
		return step, nil
	}
	for _, call := range calls {
		if call.Name == "" {
			return Step{}, fmt.Errorf("deepseek tool call %q has no name", call.ID)
		}
	}
	step.ToolCalls = calls
	return step, nil
}
