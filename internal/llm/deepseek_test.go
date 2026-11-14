package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDeepSeekStreamsTokensAndUsage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/chat/completions", r.URL.Path)
		require.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
		var request chatRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		require.Equal(t, "deepseek-v4-pro", request.Model)
		require.Zero(t, request.Temperature)
		require.True(t, request.Stream)
		require.Equal(t, "run-1", request.Metadata["user_id"])
		require.Empty(t, request.Tools)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, ": keepalive\n\n")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello \"}}]}\n\n")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"world\"}}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"prompt_cache_hit_tokens\":1}}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	client := NewDeepSeekWithClient("test-key", server.URL, &http.Client{Timeout: time.Second})
	var tokens []string
	step, err := client.Step(context.Background(), "pro", "run-1", []Message{{Role: RoleUser, Content: "hi"}}, nil, func(token string) { tokens = append(tokens, token) })
	require.NoError(t, err)
	require.Equal(t, "hello world", step.Result)
	require.Equal(t, []string{"hello ", "world"}, tokens)
	require.Equal(t, Usage{PromptTokens: 3, CompletionTokens: 2, CachedTokens: 1}, step.Usage)
}

func TestDeepSeekMapsSpawnToolCallToChildren(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"name\":\"spawn\",\"arguments\":\"{\\\"children\\\":[{\\\"prompt\\\":\\\"research\\\",\\\"model_tier\\\":\\\"flash\\\"}]}\"}}]}}]}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	client := NewDeepSeekWithClient("test-key", server.URL, &http.Client{Timeout: time.Second})
	step, err := client.Step(context.Background(), "pro", "run-1", nil, []ToolSpec{SpawnTool(5)}, nil)
	require.NoError(t, err)
	require.Empty(t, step.ToolCalls)
	require.Equal(t, []ChildSpec{{Prompt: "research", ModelTier: "flash"}}, step.Children)
}

func TestDeepSeekAssemblesFragmentedToolCallsByIndex(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		// Two calls interleaved, each with its ID and name only in the first
		// fragment and its arguments split across later ones.
		for _, chunk := range []string{
			`{"choices":[{"delta":{"content":"Saving notes."}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"write_file","arguments":""}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"read_file","arguments":"{\"path\":"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"path\":\"a.md\","}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"content\":\"hi\"}"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":1,"function":{"arguments":"\"b.md\"}"}}]}}]}`,
			`{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4,"prompt_cache_hit_tokens":0}}`,
		} {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", chunk)
		}
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	client := NewDeepSeekWithClient("test-key", server.URL, &http.Client{Timeout: time.Second})
	step, err := client.Step(context.Background(), "flash", "run-1", nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "Saving notes.", step.Result)
	require.Equal(t, []ToolCall{
		{ID: "call_a", Name: "write_file", Arguments: `{"path":"a.md","content":"hi"}`},
		{ID: "call_b", Name: "read_file", Arguments: `{"path":"b.md"}`},
	}, step.ToolCalls)
	require.Equal(t, Usage{PromptTokens: 10, CompletionTokens: 4}, step.Usage)
}

func TestDeepSeekSpawnWinsOverOtherToolCalls(t *testing.T) {
	step, err := toStep("", []ToolCall{
		{ID: "call_a", Name: "write_file", Arguments: `{}`},
		{ID: "call_b", Name: SpawnName, Arguments: `{"children":[{"prompt":"research","model_tier":"flash"}]}`},
	}, Usage{})
	require.NoError(t, err)
	require.Empty(t, step.ToolCalls, "the other call is never recorded, so no call is left unanswered")
	require.Equal(t, []ChildSpec{{Prompt: "research", ModelTier: "flash"}}, step.Children)
}

func TestDeepSeekSendsToolConversationInWireFormat(t *testing.T) {
	var request map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()

	client := NewDeepSeekWithClient("test-key", server.URL, &http.Client{Timeout: time.Second})
	_, err := client.Step(context.Background(), "flash", "run-1", []Message{
		{Role: RoleUser, Content: "save a note"},
		{Role: RoleAssistant, ToolCalls: []ToolCall{{ID: "call_a", Name: "write_file", Arguments: `{"path":"a.md"}`}}},
		{Role: RoleTool, ToolCallID: "call_a", Content: `{"ok":true}`},
	}, nil, nil)
	require.NoError(t, err)

	messages := request["messages"].([]any)
	assistant := messages[1].(map[string]any)
	call := assistant["tool_calls"].([]any)[0].(map[string]any)
	require.Equal(t, "call_a", call["id"])
	require.Equal(t, "function", call["type"])
	require.Equal(t, map[string]any{"name": "write_file", "arguments": `{"path":"a.md"}`}, call["function"])
	reply := messages[2].(map[string]any)
	require.Equal(t, "tool", reply["role"])
	require.Equal(t, "call_a", reply["tool_call_id"])
}
