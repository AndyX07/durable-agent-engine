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
		Messages:      messages,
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
	Messages      []Message         `json:"messages"`
	Tools         []apiTool         `json:"tools,omitempty"`
	Temperature   float64           `json:"temperature"`
	Stream        bool              `json:"stream"`
	StreamOptions streamOptions     `json:"stream_options"`
	Metadata      map[string]string `json:"metadata"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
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
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
	} `json:"choices"`
	Usage struct {
		PromptTokens         int `json:"prompt_tokens"`
		CompletionTokens     int `json:"completion_tokens"`
		PromptCacheHitTokens int `json:"prompt_cache_hit_tokens"`
	} `json:"usage"`
}

func readStream(body io.Reader, onToken func(string)) (Step, error) {
	var result strings.Builder
	var usage Usage
	var toolCall *ToolCall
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
		usage = Usage{PromptTokens: chunk.Usage.PromptTokens, CompletionTokens: chunk.Usage.CompletionTokens, CachedTokens: chunk.Usage.PromptCacheHitTokens}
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
		if len(delta.ToolCalls) > 0 {
			call := delta.ToolCalls[0].Function
			if toolCall == nil {
				toolCall = &ToolCall{Name: call.Name}
			}
			toolCall.Args = append(toolCall.Args, call.Arguments...)
		}
	}
	if err := scanner.Err(); err != nil {
		return Step{}, err
	}
	step := Step{Result: result.String(), ToolCall: toolCall, Usage: usage}
	if toolCall != nil && toolCall.Name == "spawn" {
		var request struct {
			Children []ChildSpec `json:"children"`
		}
		if err := json.Unmarshal(toolCall.Args, &request); err != nil {
			return Step{}, fmt.Errorf("decode spawn arguments: %w", err)
		}
		step.Children = request.Children
		step.ToolCall = nil
	}
	return step, nil
}
