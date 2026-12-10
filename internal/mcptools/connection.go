package mcptools

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/AndyX07/durable-agent-engine/internal/tools"
)

// connection is a worker's session with one MCP server. A session that
// fails is dropped, and the next call opens a new one.
type connection struct {
	config Server
	client *mcp.Client
	http   *http.Client

	mu      sync.Mutex
	session *mcp.ClientSession
}

func newConnection(config Server) *connection {
	return &connection{
		config: config,
		client: mcp.NewClient(&mcp.Implementation{Name: "durable-agent-engine", Version: "1.0.0"}, nil),
		http: &http.Client{
			Transport: headerTransport{headers: config.Headers, next: http.DefaultTransport},
			// A backstop for requests the SDK sends without a deadline, such
			// as the one that ends a session. Calls end sooner, at their
			// context's deadline.
			Timeout: config.timeout() + 10*time.Second,
		},
	}
}

// current returns the open session, opening one if there is none.
func (c *connection) current(ctx context.Context) (*mcp.ClientSession, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session == nil {
		transport := &mcp.StreamableClientTransport{
			Endpoint:   c.config.URL,
			HTTPClient: c.http,
			// Only answers to our own requests are needed. Notifications such
			// as a changed tool list are ignored: tools are fixed at startup.
			DisableStandaloneSSE: true,
		}
		session, err := c.client.Connect(ctx, transport, nil)
		if err != nil {
			return nil, err
		}
		c.session = session
	}
	return c.session, nil
}

// drop discards a session that failed, so the next call starts afresh.
func (c *connection) drop(session *mcp.ClientSession) {
	c.mu.Lock()
	if c.session == session {
		c.session = nil
	}
	c.mu.Unlock()
	go session.Close() // tells the server, bounded by the HTTP client's timeout
}

func (c *connection) close() {
	c.mu.Lock()
	session := c.session
	c.session = nil
	c.mu.Unlock()
	if session != nil {
		session.Close()
	}
}

func (c *connection) listTools(ctx context.Context) ([]*mcp.Tool, error) {
	session, err := c.current(ctx)
	if err != nil {
		return nil, err
	}
	var listed []*mcp.Tool
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			c.drop(session)
			return nil, err
		}
		listed = append(listed, tool)
	}
	return listed, nil
}

// call sends one tools/call request. The transport never sends a request
// twice: it only resumes reading the answer to one already sent.
func (c *connection) call(ctx context.Context, name string, arguments any) (*mcp.CallToolResult, error) {
	for retried := false; ; retried = true {
		session, err := c.current(ctx)
		if err != nil {
			// The call itself is sent only after the session is set up.
			return nil, fmt.Errorf("%w: connect to MCP server %s: %v", tools.ErrNotPerformed, c.config.Name, err)
		}
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: arguments})
		if err == nil {
			return result, nil
		}
		if _, refused := refusal(err); !refused {
			// The session may be broken. Some servers answer a forgotten
			// session with a JSON-RPC error rather than a bare 404, so any
			// failure other than a refusal starts a new session next time.
			c.drop(session)
		}
		// A server that restarted has forgotten the session and refuses the
		// call without running it, so it is safe to send once more.
		if errors.Is(err, mcp.ErrSessionMissing) && !retried {
			continue
		}
		return nil, err
	}
}

// failure sorts a failed call by whether its effect can have happened. Only
// a call that certainly did not happen is marked ErrNotPerformed; the ledger
// treats anything else as an unknown outcome, so a call that is not safe to
// repeat is never sent again.
func failure(server string, err error) error {
	if errors.Is(err, tools.ErrNotPerformed) {
		return err
	}
	if tools.NeverSent(err) || errors.Is(err, mcp.ErrSessionMissing) {
		return fmt.Errorf("%w: MCP server %s: %v", tools.ErrNotPerformed, server, err)
	}
	return fmt.Errorf("MCP server %s: call failed and may or may not have taken effect: %w", server, err)
}

// refusal reports a JSON-RPC error by which the server turned a call down
// before running it, such as an unknown tool or arguments that do not match
// its schema. The model sees these and can correct the call.
func refusal(err error) (string, bool) {
	var refused *jsonrpc.Error
	if !errors.As(err, &refused) {
		return "", false
	}
	switch refused.Code {
	case jsonrpc.CodeParseError, jsonrpc.CodeInvalidRequest, jsonrpc.CodeMethodNotFound, jsonrpc.CodeInvalidParams:
		return refused.Message, true
	}
	return "", false // an internal error can come after the tool did something
}

// headerTransport adds the configured headers, such as a token, to every
// request to the server, and turns a server's refusal to let the worker in
// into a deniedError. The SDK reports those statuses only as text.
type headerTransport struct {
	headers map[string]string
	next    http.RoundTripper
}

func (t headerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if len(t.headers) > 0 {
		request = request.Clone(request.Context()) // a RoundTripper must not change its argument
		for name, value := range t.headers {
			request.Header.Set(name, value)
		}
	}
	response, err := t.next.RoundTrip(request)
	if err == nil && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
		response.Body.Close()
		return nil, &deniedError{status: response.StatusCode}
	}
	return response, err
}

// deniedError is a server turning the worker away: its credentials are
// missing or wrong, or not allowed in. Unlike a server that is not up yet,
// waiting will not fix it.
type deniedError struct {
	status int
}

func (e *deniedError) Error() string {
	return fmt.Sprintf("%d %s", e.status, http.StatusText(e.status))
}
