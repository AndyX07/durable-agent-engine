//go:build chaos

package chaos

import (
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/tickets"
	"github.com/stretchr/testify/require"
)

// These scenarios repeat the ledger's crash windows for tools reached over
// MCP. The tickets server counts every call that arrives, so a duplicate is
// counted where it would land, not from the engine's own records. Its
// create_ticket is annotated as not safe to repeat and list_tickets as
// read-only; the engine's rules come from those annotations alone.

// ticketsServer runs the tickets MCP server on a fixed address, so a scenario
// can stop it — connections are then refused, as for a crashed server — and
// start it again. A restart forgets every MCP session, as a real one does,
// but keeps the tickets and the call counts.
type ticketsServer struct {
	tickets *tickets.Server
	addr    string

	mu     sync.Mutex
	server *http.Server
}

func newTicketsServer(t *testing.T) *ticketsServer {
	t.Helper()
	s := &ticketsServer{tickets: &tickets.Server{}, addr: freeAddress(t)}
	s.start(t)
	t.Cleanup(s.stop)
	return s
}

func (s *ticketsServer) start(t *testing.T) {
	t.Helper()
	listener, err := net.Listen("tcp", s.addr)
	require.NoError(t, err)
	server := &http.Server{Handler: s.tickets.Handler()} // a fresh handler, so no sessions
	s.mu.Lock()
	s.server = server
	s.mu.Unlock()
	go func() { _ = server.Serve(listener) }()
}

// stop closes the listener and every connection; nothing answers until start.
func (s *ticketsServer) stop() {
	s.mu.Lock()
	server := s.server
	s.server = nil
	s.mu.Unlock()
	if server != nil {
		_ = server.Close()
	}
}

func (s *ticketsServer) url() string { return "http://" + s.addr }

func ticketPlaybook(title string) llm.Playbook {
	return llm.Playbook{Turns: []llm.PlaybookTurn{
		{Tools: []llm.PlaybookCall{call("tickets__create_ticket", map[string]string{"title": title})}},
		{Result: "done"},
	}}
}

// requireTickets checks what reached the tickets server: which tickets exist,
// and how many create_ticket calls arrived in all.
func (h *harness) requireTickets(titles []string, createCalls int) {
	h.t.Helper()
	opened, calls := h.tickets.tickets.Snapshot()
	got := []string{}
	for _, ticket := range opened {
		got = append(got, ticket.Title)
	}
	if titles == nil {
		titles = []string{}
	}
	require.Equal(h.t, titles, got, "tickets that exist")
	require.Equal(h.t, createCalls, calls["create_ticket"], "create_ticket calls that reached the server")
}

func (h *harness) requireGaveUpWithClaimUnresolved(runID string) {
	h.t.Helper()
	var taskError string
	require.NoError(h.t, h.db.QueryRow(h.ctx, `SELECT coalesce(error, '') FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, runID).Scan(&taskError))
	require.Contains(h.t, taskError, "may or may not have run")
	var resolved bool
	require.NoError(h.t, h.db.QueryRow(h.ctx, `SELECT result IS NOT NULL FROM tool_calls WHERE run_id = $1`, runID).Scan(&resolved))
	require.False(h.t, resolved, "the unresolved claim stays as evidence")
}

// S46: the worker dies after claiming create_ticket, before sending it. The
// tool is not annotated as safe to repeat, so, as with notify in S20, the
// retry refuses to guess: the task gives up and no ticket is ever opened.
func TestS46MCPClaimAbandonedBeforeSendingIsNotResent(t *testing.T) {
	h, run, status := crashOnce(t, "ledger.after_claim", ticketPlaybook("s46 ticket"))
	require.Equal(t, "failed", status)
	h.checkInvariants(run)
	h.requireTickets(nil, 0)
	h.requireGaveUpWithClaimUnresolved(run)
}

// S47: the worker dies with create_ticket in flight: the server has opened
// the ticket and is about to answer. Nothing the engine has says whether the
// call landed, so it must not send it again. The ticket exists exactly once,
// and the task gives up instead of opening a second one.
func TestS47MCPCallInFlightWhenTheWorkerDiesIsNotResent(t *testing.T) {
	h := newHarness(t)
	h.tickets.tickets.Delay = time.Second // under the 2 s tool timeout
	h.startCoordinator("")
	worker := h.startWorker("worker-1", "")
	run := h.submit(ticketPlaybook("s47 ticket").Prompt())
	h.eventually(30*time.Second, "create_ticket to reach the server", func() bool {
		_, calls := h.tickets.tickets.Snapshot()
		return calls["create_ticket"] == 1
	})
	worker.kill() // while the server holds its answer

	require.Equal(t, "failed", h.awaitFinished(run, runTimeout))
	require.Equal(t, 1, worker.crashCount())
	h.checkInvariants(run)
	h.requireTickets([]string{"s47 ticket"}, 1)
	h.requireGaveUpWithClaimUnresolved(run)
}

// S52: the other side of S47. The MCP server dies with create_ticket in
// flight, after opening the ticket, and the worker lives to see the
// connection drop. Unlike S50's refused connection, a drop says nothing about
// whether the call landed, so the worker keeps the claim, and the retry
// gives up rather than open a second ticket on the restarted server.
func TestS52MCPServerDiesMidCallIsNotResent(t *testing.T) {
	h := newHarness(t)
	h.tickets.tickets.Delay = time.Second
	h.startCoordinator("")
	worker := h.startWorker("worker-1", "")
	run := h.submit(ticketPlaybook("s52 ticket").Prompt())
	h.eventually(30*time.Second, "create_ticket to reach the server", func() bool {
		_, calls := h.tickets.tickets.Snapshot()
		return calls["create_ticket"] == 1
	})
	h.tickets.stop() // drops the connection while the server holds its answer
	h.tickets.start(t)

	require.Equal(t, "failed", h.awaitFinished(run, runTimeout))
	require.Zero(t, worker.crashCount(), "the worker survived; it judged the outcome itself")
	h.checkInvariants(run)
	h.requireTickets([]string{"s52 ticket"}, 1)
	h.requireGaveUpWithClaimUnresolved(run)
}

// S48: the same crash as S46 on list_tickets, which is annotated read-only.
// Running it again is harmless, so the retry takes the stale claim over, as
// S19 does for a file write, and the run completes.
func TestS48MCPReadOnlyClaimAbandonedIsTakenOver(t *testing.T) {
	playbook := llm.Playbook{Turns: []llm.PlaybookTurn{
		{Tools: []llm.PlaybookCall{call("tickets__list_tickets", nil)}},
		{Result: "done"},
	}}
	h, run, status := crashOnce(t, "ledger.after_claim", playbook)
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireTurnsAsked(run, nil)
	_, calls := h.tickets.tickets.Snapshot()
	require.Equal(t, 1, calls["list_tickets"], "the first claim never sent; the takeover sent once")
	var reclaimed bool
	require.NoError(t, h.db.QueryRow(h.ctx, `
		SELECT (payload->>'reclaimed')::bool FROM events WHERE run_id = $1 AND type = 'tool_called'`, run).Scan(&reclaimed))
	require.True(t, reclaimed, "the takeover is recorded, not hidden")
}

// S49: the worker dies after the ticket was opened and the ledger recorded
// the answer, but before the journal did, as in S2. The retry runs the step
// again, and the ledger hands back the recorded answer instead of calling.
func TestS49MCPCrashAfterTheLedgerRecordedTheAnswerIsNotResent(t *testing.T) {
	h, run, status := crashOnce(t, "journal.after_exec.tool_call", ticketPlaybook("s49 ticket"))
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireTurnsAsked(run, nil)
	h.requireTickets([]string{"s49 ticket"}, 1)
}

// S50: the MCP server is down when the call is made. The connection is
// refused, so the call certainly did not happen: the ledger releases the
// claim even though create_ticket is not safe to repeat, the attempt fails,
// and a retry once the server is back opens the ticket, once.
func TestS50MCPServerDownRefusedCallsAreRetried(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	h.tickets.stop()
	run := h.submit(ticketPlaybook("s50 ticket").Prompt())
	h.eventually(30*time.Second, "an attempt to fail on the refused call", func() bool { return h.rootAttempt(run) >= 1 })
	h.tickets.start(t)

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireTurnsAsked(run, nil)
	h.requireTickets([]string{"s50 ticket"}, 1)
}

// S51: the MCP server restarts between calls and forgets the worker's
// session. It refuses the next call without running it, so the worker sends
// it once more on a new session: the run loses nothing, not even an attempt.
func TestS51MCPServerRestartResendsOnANewSession(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "") // opens its session at startup
	h.tickets.stop()
	h.tickets.start(t)
	run := h.submit(ticketPlaybook("s51 ticket").Prompt())

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireTickets([]string{"s51 ticket"}, 1)
	require.Zero(t, h.rootAttempt(run), "the lost session cost no attempt")
}
