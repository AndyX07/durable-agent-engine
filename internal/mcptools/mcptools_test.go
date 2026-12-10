package mcptools

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
)

// fixture serves an MCP server over Streamable HTTP, counting the calls that
// reach it. Its handler can be swapped for a fresh one, which forgets every
// session the way a restarted server does.
type fixture struct {
	t         *testing.T
	server    *mcp.Server
	http      *httptest.Server
	handler   atomic.Pointer[http.Handler]
	intercept atomic.Pointer[func(http.ResponseWriter, *http.Request) bool]
	release   chan struct{}

	calls   atomic.Int32 // tool calls that reached a handler
	created atomic.Int32

	mu      sync.Mutex
	headers []string // the Authorization header of every request
}

func newFixture(t *testing.T) *fixture {
	f := &fixture{t: t, server: mcp.NewServer(&mcp.Implementation{Name: "tickets", Version: "test"}, nil), release: make(chan struct{})}
	f.addTools()
	f.restart()
	f.http = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.headers = append(f.headers, r.Header.Get("Authorization"))
		f.mu.Unlock()
		if intercept := f.intercept.Load(); intercept != nil && (*intercept)(w, r) {
			return
		}
		(*f.handler.Load()).ServeHTTP(w, r)
	}))
	t.Cleanup(f.http.Close)
	t.Cleanup(func() { close(f.release) }) // runs first, so a blocked handler can return
	return f
}

func (f *fixture) restart() {
	var handler http.Handler = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return f.server }, nil)
	f.handler.Store(&handler)
}

func (f *fixture) setIntercept(intercept func(http.ResponseWriter, *http.Request) bool) {
	f.intercept.Store(&intercept)
}

func (f *fixture) addTools() {
	object := json.RawMessage(`{"type":"object","properties":{"title":{"type":"string"}}}`)
	add := func(tool *mcp.Tool, handle func(context.Context) *mcp.CallToolResult) {
		tool.InputSchema = object
		f.server.AddTool(tool, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			f.calls.Add(1)
			return handle(ctx), nil
		})
	}
	text := func(s string) *mcp.CallToolResult {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
	}
	add(&mcp.Tool{Name: "create_ticket", Description: "Open a ticket."}, func(context.Context) *mcp.CallToolResult {
		id := f.created.Add(1)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "created"}}, StructuredContent: map[string]any{"id": id}}
	})
	add(&mcp.Tool{Name: "get_ticket", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}}, func(context.Context) *mcp.CallToolResult {
		return text("ticket 1: open")
	})
	add(&mcp.Tool{Name: "close_ticket", Annotations: &mcp.ToolAnnotations{IdempotentHint: true}}, func(context.Context) *mcp.CallToolResult {
		return text("closed")
	})
	add(&mcp.Tool{Name: "tag.add"}, func(context.Context) *mcp.CallToolResult { return text("tagged") })
	add(&mcp.Tool{Name: "fail"}, func(context.Context) *mcp.CallToolResult {
		return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "the ticket system is read-only"}}}
	})
	add(&mcp.Tool{Name: "image"}, func(context.Context) *mcp.CallToolResult {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.ImageContent{MIMEType: "image/png", Data: []byte{1, 2, 3}}}}
	})
	add(&mcp.Tool{Name: "big"}, func(context.Context) *mcp.CallToolResult {
		return text(strings.Repeat("é", maxResultBytes)) // two bytes a character
	})
	add(&mcp.Tool{Name: "slow"}, func(ctx context.Context) *mcp.CallToolResult {
		select {
		case <-ctx.Done():
		case <-f.release:
		}
		return text("finally")
	})
}

func (f *fixture) config() Server {
	return Server{Name: "tickets", URL: f.http.URL, TimeoutSeconds: 5}
}

func (f *fixture) connect(config Server) *Toolset {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	set, err := Connect(ctx, []Server{config}, f.t.Logf)
	require.NoError(f.t, err)
	f.t.Cleanup(set.Close)
	return set
}

func find(t *testing.T, set *Toolset, name string) tools.Tool {
	t.Helper()
	for _, tool := range set.Tools {
		if tool.Spec().Name == name {
			return tool
		}
	}
	t.Fatalf("no tool named %s", name)
	return nil
}

func execute(t *testing.T, tool tools.Tool, arguments string) (string, error) {
	t.Helper()
	result, err := tool.Execute(context.Background(), &model.Task{ID: "task", RunID: "run"}, arguments)
	return string(result), err
}

func TestLoadConfig(t *testing.T) {
	env := map[string]string{"TICKETS_TOKEN": "s3cret"}
	lookup := func(name string) (string, bool) { value, ok := env[name]; return value, ok }
	load := func(t *testing.T, body string) ([]Server, error) {
		path := filepath.Join(t.TempDir(), "mcp.json")
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
		return LoadConfig(path, time.Minute, lookup)
	}

	servers, err := load(t, `{"servers":[
		{"name":"tickets","url":"http://tickets:8091/mcp","headers":{"Authorization":"Bearer ${TICKETS_TOKEN}"},"idempotent":["tag.add"]},
		{"name":"search-2","url":"https://search.example/mcp","timeout_seconds":20}]}`)
	require.NoError(t, err)
	require.Len(t, servers, 2)
	require.Equal(t, "Bearer s3cret", servers[0].Headers["Authorization"])
	require.Equal(t, 60, servers[0].TimeoutSeconds, "defaults to TOOL_TIMEOUT_SECONDS")
	require.Equal(t, 20, servers[1].TimeoutSeconds)

	for name, test := range map[string]struct{ body, wants string }{
		"misspelt key":     {`{"servers":[{"name":"a","url":"http://a","idempotant":["x"]}]}`, "unknown field"},
		"uppercase name":   {`{"servers":[{"name":"Tickets","url":"http://a"}]}`, "lowercase"},
		"underscore name":  {`{"servers":[{"name":"my_tickets","url":"http://a"}]}`, "lowercase"},
		"not http":         {`{"servers":[{"name":"a","url":"ftp://a"}]}`, "http or https"},
		"no host":          {`{"servers":[{"name":"a","url":"http://"}]}`, "http or https"},
		"slow":             {`{"servers":[{"name":"a","url":"http://a","timeout_seconds":61}]}`, "exceeds TOOL_TIMEOUT_SECONDS"},
		"negative timeout": {`{"servers":[{"name":"a","url":"http://a","timeout_seconds":-1}]}`, "negative"},
		"missing variable": {`{"servers":[{"name":"a","url":"http://a","headers":{"X-Key":"${NOPE}"}}]}`, "NOPE is not set"},
		"transport header": {`{"servers":[{"name":"a","url":"http://a","headers":{"mcp-session-id":"x"}}]}`, "set by the MCP transport"},
		"both lists":       {`{"servers":[{"name":"a","url":"http://a","idempotent":["x"],"not_idempotent":["x"]}]}`, "both"},
		"duplicate":        {`{"servers":[{"name":"a","url":"http://a"},{"name":"a","url":"http://b"}]}`, "used twice"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := load(t, test.body)
			require.ErrorContains(t, err, test.wants)
		})
	}
}

func TestToolsAreNamedSortedAndSafeToRepeatOnlyWhenAnnotatedOrConfigured(t *testing.T) {
	f := newFixture(t)
	config := f.config()
	config.Idempotent = []string{"tag.add"}
	config.NotIdempotent = []string{"close_ticket"} // annotated idempotent, but overridden
	set := f.connect(config)

	var names []string
	safe := map[string]bool{}
	for _, tool := range set.Tools {
		names = append(names, tool.Spec().Name)
		safe[tool.Spec().Name] = tool.Idempotent()
	}
	require.Equal(t, []string{"tickets__big", "tickets__close_ticket", "tickets__create_ticket", "tickets__fail",
		"tickets__get_ticket", "tickets__image", "tickets__slow", "tickets__tag_add"}, names)
	require.Equal(t, map[string]bool{
		"tickets__big": false, "tickets__close_ticket": false, "tickets__create_ticket": false, "tickets__fail": false,
		"tickets__get_ticket": true, "tickets__image": false, "tickets__slow": false, "tickets__tag_add": true,
	}, safe)

	create := find(t, set, "tickets__create_ticket").Spec()
	require.Equal(t, "Open a ticket.", create.Description)
	require.JSONEq(t, `{"type":"object","properties":{"title":{"type":"string"}}}`, string(create.Schema))

	// Every worker must offer byte-identical specs, or replay on another
	// worker fails the determinism check.
	again := f.connect(config)
	first, _ := json.Marshal(specs(set))
	second, _ := json.Marshal(specs(again))
	require.Equal(t, string(first), string(second))

	// The dotted name still reaches the right tool.
	result, err := execute(t, find(t, set, "tickets__tag_add"), `{}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"text":"tagged"}`, result)
}

func specs(set *Toolset) []any {
	var out []any
	for _, tool := range set.Tools {
		out = append(out, tool.Spec())
	}
	return out
}

func TestConfigNamingAMissingToolFailsWithoutWaiting(t *testing.T) {
	f := newFixture(t)
	config := f.config()
	config.Idempotent = []string{"get_tickets"}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := Connect(ctx, []Server{config}, t.Logf)
	require.ErrorContains(t, err, `"get_tickets", but the server has no such tool`)
	require.NoError(t, ctx.Err(), "a config mistake must not be retried")
}

func TestResultsBecomeJSONForTheJournal(t *testing.T) {
	f := newFixture(t)
	set := f.connect(f.config())
	run := func(name, arguments string) string {
		result, err := execute(t, find(t, set, "tickets__"+name), arguments)
		require.NoError(t, err)
		require.True(t, json.Valid([]byte(result)), result)
		return result
	}

	require.JSONEq(t, `{"id":1}`, run("create_ticket", `{"title":"printer on fire"}`), "structured content is kept as is")
	require.JSONEq(t, `{"text":"ticket 1: open"}`, run("get_ticket", ``), "an empty argument string means {}")
	require.JSONEq(t, `{"error":"the ticket system is read-only"}`, run("fail", `{}`), "a tool error goes back to the model")
	require.JSONEq(t, `{"text":"[image: image/png, 3 bytes, not shown]"}`, run("image", `{}`))

	var big struct {
		Text      string `json:"text"`
		Truncated bool   `json:"truncated"`
	}
	require.NoError(t, json.Unmarshal([]byte(run("big", `{}`)), &big))
	require.True(t, big.Truncated)
	require.Equal(t, maxResultBytes, len(big.Text), "cut at the cap, between characters")

	calls := f.calls.Load()
	require.JSONEq(t, `{"error":"arguments must be a JSON object: json: cannot unmarshal array into Go value of type map[string]json.RawMessage"}`,
		run("get_ticket", `[1]`))
	require.Equal(t, calls, f.calls.Load(), "bad arguments never reach the server")
}

func TestConfiguredHeadersGoWithEveryRequest(t *testing.T) {
	f := newFixture(t)
	config := f.config()
	config.Headers = map[string]string{"Authorization": "Bearer s3cret"}
	set := f.connect(config)
	_, err := execute(t, find(t, set, "tickets__get_ticket"), `{}`)
	require.NoError(t, err)

	f.mu.Lock()
	defer f.mu.Unlock()
	require.GreaterOrEqual(t, len(f.headers), 3, "initialize, list and call at least")
	for _, header := range f.headers {
		require.Equal(t, "Bearer s3cret", header)
	}
}

func TestACallThatNeverReachedTheServerIsNotPerformed(t *testing.T) {
	f := newFixture(t)
	set := f.connect(f.config())
	f.http.Close()
	http.DefaultTransport.(*http.Transport).CloseIdleConnections()

	_, err := execute(t, find(t, set, "tickets__create_ticket"), `{}`)
	require.ErrorIs(t, err, tools.ErrNotPerformed, "connection refused: the ledger may release the claim")
}

func TestARestartedServerGetsTheCallOnANewSession(t *testing.T) {
	f := newFixture(t)
	set := f.connect(f.config())
	f.restart() // the server forgets the session

	result, err := execute(t, find(t, set, "tickets__create_ticket"), `{}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"id":1}`, result)
	require.EqualValues(t, 1, f.created.Load())
}

func TestACallCutOffMidwayHasAnUnknownOutcome(t *testing.T) {
	f := newFixture(t)
	set := f.connect(f.config())
	var arrived atomic.Int32
	f.setIntercept(func(_ http.ResponseWriter, r *http.Request) bool {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"tools/call"`)) {
			arrived.Add(1)
			panic(http.ErrAbortHandler) // the connection drops after the request arrived
		}
		return false
	})

	_, err := execute(t, find(t, set, "tickets__create_ticket"), `{}`)
	require.Error(t, err)
	require.NotErrorIs(t, err, tools.ErrNotPerformed, "the server may have acted, so it must not be sent again")
	require.EqualValues(t, 1, arrived.Load(), "sent exactly once")
}

func TestACallThatTimesOutHasAnUnknownOutcomeAndTheNextCallWorks(t *testing.T) {
	f := newFixture(t)
	config := f.config()
	config.TimeoutSeconds = 1
	set := f.connect(config)

	_, err := execute(t, find(t, set, "tickets__slow"), `{}`)
	require.Error(t, err)
	require.NotErrorIs(t, err, tools.ErrNotPerformed)

	result, err := execute(t, find(t, set, "tickets__get_ticket"), `{}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"text":"ticket 1: open"}`, result)
}

func TestACallTheServerRefusesGoesBackToTheModel(t *testing.T) {
	f := newFixture(t)
	set := f.connect(f.config())
	f.server.RemoveTools("get_ticket")

	result, err := execute(t, find(t, set, "tickets__get_ticket"), `{}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"error":"the server refused the call: unknown tool \"get_ticket\""}`, result)
}

func TestConnectWaitsForAServerThatIsNotUpYet(t *testing.T) {
	defer func(previous time.Duration) { retryEvery = previous }(retryEvery)
	retryEvery = 20 * time.Millisecond

	f := newFixture(t)
	var down atomic.Bool
	down.Store(true)
	f.setIntercept(func(w http.ResponseWriter, _ *http.Request) bool {
		if down.Load() {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return true
		}
		return false
	})

	t.Run("gives up when the worker stops", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := Connect(ctx, []Server{f.config()}, t.Logf)
		require.ErrorContains(t, err, "never answered")
	})

	t.Run("carries on once the server is up", func(t *testing.T) {
		time.AfterFunc(200*time.Millisecond, func() { down.Store(false) })
		set := f.connect(f.config())
		require.Len(t, set.Tools, 8)
	})
}

func TestConnectStopsAtOnceWhenTheServerTurnsTheWorkerAway(t *testing.T) {
	for _, test := range []struct {
		name    string
		status  int
		headers map[string]string
		answer  string
		advice  string
	}{
		{"wrong token", http.StatusUnauthorized, map[string]string{"Authorization": "Bearer wr0ng"}, "401 Unauthorized", "check the credentials in its headers (Authorization)"},
		{"no token", http.StatusUnauthorized, nil, "401 Unauthorized", "its config sends no headers"},
		{"not allowed in", http.StatusForbidden, map[string]string{"X-Api-Key": "wr0ng"}, "403 Forbidden", "check the credentials in its headers (X-Api-Key)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			var attempts atomic.Int32
			f.setIntercept(func(w http.ResponseWriter, r *http.Request) bool {
				if body, _ := io.ReadAll(r.Body); bytes.Contains(body, []byte(`"initialize"`)) {
					attempts.Add(1)
				}
				http.Error(w, http.StatusText(test.status), test.status)
				return true
			})
			config := f.config()
			config.Headers = test.headers

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := Connect(ctx, []Server{config}, t.Logf)
			require.ErrorContains(t, err, "MCP server tickets turned the worker away ("+test.answer+")")
			require.ErrorContains(t, err, test.advice)
			require.ErrorContains(t, err, "OAuth")
			require.NotContains(t, err.Error(), "wr0ng", "a secret must never reach the log")
			require.NoError(t, ctx.Err(), "waiting cannot fix credentials, so it must not wait")
			require.EqualValues(t, 1, attempts.Load(), "tried once, not again and again")
		})
	}
}
