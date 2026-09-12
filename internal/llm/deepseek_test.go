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
	require.Nil(t, step.ToolCall)
	require.Equal(t, []ChildSpec{{Prompt: "research", ModelTier: "flash"}}, step.Children)
}
