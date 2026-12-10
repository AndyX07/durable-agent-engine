// Package tickets is a small ticket tracker served over MCP. It stands in for
// a real MCP server in demos and chaos tests, as the notifier stands in for a
// notification API, and counts every call that reaches it, so duplicates are
// counted from what arrived rather than from what the engine believes.
package tickets

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxTitle = 200

type Ticket struct {
	ID        int       `json:"id"`
	Title     string    `json:"title"`
	Body      string    `json:"body,omitempty"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// Server keeps tickets in memory, so restarting it clears them.
type Server struct {
	// OnCall, when set, observes each call that reaches a tool (for logging).
	OnCall func(tool, detail string)
	// Delay holds create_ticket's reply after the ticket is recorded. It
	// widens the window in which a caller can die after its call took effect
	// but before it learned so, as the notifier's Delay does.
	Delay time.Duration

	mu      sync.Mutex
	tickets []Ticket
	calls   map[string]int
}

type createInput struct {
	Title string `json:"title" jsonschema:"a one-line summary of the problem"`
	Body  string `json:"body,omitempty" jsonschema:"details, if any"`
}

type getInput struct {
	ID int `json:"id" jsonschema:"the ticket's number"`
}

type listInput struct{}

type listOutput struct {
	Tickets []Ticket `json:"tickets"`
}

// Handler serves MCP at /mcp and, for tests and demos, every ticket and the
// number of calls each tool received at GET /tickets.
func (s *Server) Handler() http.Handler {
	server := mcp.NewServer(&mcp.Implementation{Name: "tickets", Version: "1.0.0"}, nil)
	closedWorld := false
	// The annotations are what the engine's ledger goes by: opening a ticket
	// twice leaves two tickets, so it is not idempotent; reading changes nothing.
	mcp.AddTool(server, &mcp.Tool{
		Name:        "create_ticket",
		Description: "Open a new ticket in the team's tracker. Every call opens another ticket, so call it once per problem.",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: &closedWorld, OpenWorldHint: &closedWorld},
	}, s.create)
	mcp.AddTool(server, &mcp.Tool{
		Name:        "get_ticket",
		Description: "Read one ticket by its number.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: &closedWorld},
	}, s.get)
	mcp.AddTool(server, &mcp.Tool{
		Name:        "list_tickets",
		Description: "List every ticket, oldest first.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: &closedWorld},
	}, s.list)

	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	mux.HandleFunc("GET /tickets", s.report)
	return mux
}

func (s *Server) create(_ context.Context, _ *mcp.CallToolRequest, input createInput) (*mcp.CallToolResult, Ticket, error) {
	s.count("create_ticket", input.Title)
	title := strings.TrimSpace(input.Title)
	if title == "" {
		return nil, Ticket{}, fmt.Errorf("title is required")
	}
	if length := len([]rune(title)); length > maxTitle {
		return nil, Ticket{}, fmt.Errorf("title is %d characters; the limit is %d", length, maxTitle)
	}
	s.mu.Lock()
	ticket := Ticket{ID: len(s.tickets) + 1, Title: title, Body: input.Body, Status: "open", CreatedAt: time.Now().UTC()}
	s.tickets = append(s.tickets, ticket)
	s.mu.Unlock()
	time.Sleep(s.Delay)
	return nil, ticket, nil
}

func (s *Server) get(_ context.Context, _ *mcp.CallToolRequest, input getInput) (*mcp.CallToolResult, Ticket, error) {
	s.count("get_ticket", fmt.Sprint(input.ID))
	s.mu.Lock()
	defer s.mu.Unlock()
	if input.ID < 1 || input.ID > len(s.tickets) {
		return nil, Ticket{}, fmt.Errorf("there is no ticket %d", input.ID)
	}
	return nil, s.tickets[input.ID-1], nil
}

func (s *Server) list(_ context.Context, _ *mcp.CallToolRequest, _ listInput) (*mcp.CallToolResult, listOutput, error) {
	s.count("list_tickets", "")
	s.mu.Lock()
	defer s.mu.Unlock()
	return nil, listOutput{Tickets: append([]Ticket{}, s.tickets...)}, nil
}

// count records a call as it arrives, before anything can fail, so the
// witness sees every call that reached the server.
func (s *Server) count(tool, detail string) {
	s.mu.Lock()
	if s.calls == nil {
		s.calls = map[string]int{}
	}
	s.calls[tool]++
	s.mu.Unlock()
	if s.OnCall != nil {
		s.OnCall(tool, detail)
	}
}

// Snapshot returns every ticket and how many calls each tool received.
func (s *Server) Snapshot() ([]Ticket, map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	calls := make(map[string]int, len(s.calls))
	for tool, n := range s.calls {
		calls[tool] = n
	}
	return append([]Ticket{}, s.tickets...), calls
}

func (s *Server) report(w http.ResponseWriter, _ *http.Request) {
	tickets, calls := s.Snapshot()
	body := struct {
		Tickets []Ticket       `json:"tickets"`
		Calls   map[string]int `json:"calls"`
	}{Tickets: tickets, Calls: calls}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}
