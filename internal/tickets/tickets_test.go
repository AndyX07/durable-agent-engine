package tickets_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/AndyX07/durable-agent-engine/internal/mcptools"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/tickets"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
)

// The server is exercised through the engine's own MCP client, so these tests
// also check that its annotations give the ledger the right rules.
func TestTicketsThroughTheEnginesMCPClient(t *testing.T) {
	server := httptest.NewServer((&tickets.Server{}).Handler())
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	set, err := mcptools.Connect(ctx, []mcptools.Server{{Name: "tickets", URL: server.URL + "/mcp", TimeoutSeconds: 5}}, t.Logf)
	require.NoError(t, err)
	defer set.Close()

	byName := map[string]tools.Tool{}
	for _, tool := range set.Tools {
		byName[tool.Spec().Name] = tool
	}
	require.Len(t, byName, 3)
	require.False(t, byName["tickets__create_ticket"].Idempotent(), "a second call opens a second ticket")
	require.True(t, byName["tickets__get_ticket"].Idempotent())
	require.True(t, byName["tickets__list_tickets"].Idempotent())
	require.JSONEq(t, `{"type":"object","required":["title"],"additionalProperties":false,"properties":{
		"title":{"type":"string","description":"a one-line summary of the problem"},
		"body":{"type":"string","description":"details, if any"}}}`, string(byName["tickets__create_ticket"].Spec().Schema))

	call := func(name, arguments string) map[string]any {
		t.Helper()
		result, err := byName["tickets__"+name].Execute(ctx, &model.Task{}, arguments)
		require.NoError(t, err)
		var decoded map[string]any
		require.NoError(t, json.Unmarshal(result, &decoded))
		return decoded
	}

	created := call("create_ticket", `{"title":"  Claim 3 has no source ","body":"see notes/claims.md"}`)
	require.Equal(t, float64(1), created["id"])
	require.Equal(t, "Claim 3 has no source", created["title"])
	require.Equal(t, "open", created["status"])

	require.Equal(t, "Claim 3 has no source", call("get_ticket", `{"id":1}`)["title"])
	require.Len(t, call("list_tickets", ``)["tickets"], 1)

	require.Contains(t, call("create_ticket", `{"title":" "}`)["error"], "title is required")
	require.Contains(t, call("get_ticket", `{"id":7}`)["error"], "there is no ticket 7")
	require.Contains(t, call("create_ticket", `{}`)["error"], `missing properties: ["title"]`, "checked against the schema, so it never reaches the tool")

	response, err := http.Get(server.URL + "/tickets")
	require.NoError(t, err)
	defer response.Body.Close()
	var report struct {
		Tickets []tickets.Ticket `json:"tickets"`
		Calls   map[string]int   `json:"calls"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&report))
	require.Len(t, report.Tickets, 1)
	require.Equal(t, map[string]int{"create_ticket": 2, "get_ticket": 2, "list_tickets": 1}, report.Calls,
		"every call that reached a tool, including the one it rejected")
}
