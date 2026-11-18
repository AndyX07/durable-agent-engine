//go:build chaos

package chaos

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

// requireGaplessEvents checks a run's event log is numbered 1..n with no gap
// or repeat: what a client resuming with ?from=N relies on.
func (h *harness) requireGaplessEvents(runID string) {
	h.t.Helper()
	var count, first, last, next int
	require.NoError(h.t, h.db.QueryRow(h.ctx, `
		SELECT count(*), coalesce(min(e.seq), 0), coalesce(max(e.seq), 0), r.next_seq
		FROM runs r LEFT JOIN events e ON e.run_id = r.id WHERE r.id = $1 GROUP BY r.next_seq`, runID).
		Scan(&count, &first, &last, &next))
	require.Equal(h.t, 1, first, "run %s: events start at 1", runID)
	require.Equal(h.t, count, last, "run %s: no gaps or repeats", runID)
	require.Equal(h.t, next, last, "run %s: the counter matches the log", runID)
}

func (h *harness) requireNoDeadlocks(processes ...*process) {
	h.t.Helper()
	for _, p := range processes {
		require.Zero(h.t, p.logCount("deadlock"), "%s hit a deadlock", p.name)
		require.Zero(h.t, p.logCount("40P01"), "%s hit a deadlock", p.name)
	}
}

// fiveChildren spawns MAX_CHILDREN children that each write a file and
// notify, so their completions, tool results and claims all land on one run's
// event log at the same moments.
func fiveChildren(run int) llm.Playbook {
	children := make([]llm.PlaybookChild, 0, 5)
	for i := range 5 {
		children = append(children, llm.PlaybookChild{ModelTier: "flash", Playbook: llm.Playbook{Turns: []llm.PlaybookTurn{
			{Tools: []llm.PlaybookCall{
				call("write_file", map[string]string{"path": fmt.Sprintf("child-%d.md", i), "content": "x"}),
				call("notify", map[string]string{"message": fmt.Sprintf("run %d child %d", run, i)}),
			}},
			{Result: "ok"},
		}}})
	}
	return llm.Playbook{Turns: []llm.PlaybookTurn{{Spawn: children}, {Result: "done"}}}
}

// S43: siblings finishing at the same moment, over and over: ten runs at once
// on four workers, each with five children. Everything that appends to a
// run's event log takes the run's row lock last, so they queue rather than
// deadlock, and each log stays numbered without a gap.
func TestS43SimultaneousSiblingsNeitherDeadlockNorLeaveGaps(t *testing.T) {
	h := newHarness(t)
	processes := []*process{h.startCoordinator("")}
	for i := 1; i <= 4; i++ {
		processes = append(processes, h.startWorker(fmt.Sprintf("worker-%d", i), ""))
	}
	runs := make([]string, 0, 10)
	for i := range 10 {
		runs = append(runs, h.submit(fiveChildren(i).Prompt()))
	}
	for _, run := range runs {
		require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	}
	for _, run := range runs {
		h.checkInvariants(run)
		h.requireGaplessEvents(run)
		require.Len(t, h.deliveries(run), 5)
	}
	h.requireNoDeadlocks(processes...)
}

type sseMessage struct {
	Event string
	Data  json.RawMessage
}

// watch follows a run's live event stream, as a browser would, and keeps every
// message in arrival order.
func (h *harness) watch(runID string) (func() []sseMessage, func()) {
	h.t.Helper()
	ctx, cancel := context.WithCancel(h.ctx)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+h.httpAddr+"/runs/"+runID+"/events", nil)
	require.NoError(h.t, err)
	response, err := http.DefaultClient.Do(request)
	require.NoError(h.t, err)
	var mu sync.Mutex
	var messages []sseMessage
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer response.Body.Close()
		scanner := bufio.NewScanner(response.Body)
		event := ""
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				event = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				mu.Lock()
				messages = append(messages, sseMessage{Event: event, Data: json.RawMessage(strings.TrimPrefix(line, "data: "))})
				mu.Unlock()
			}
		}
	}()
	seen := func() []sseMessage {
		mu.Lock()
		defer mu.Unlock()
		return append([]sseMessage(nil), messages...)
	}
	return seen, func() { cancel(); <-done }
}

// S44: one child writes a long answer, streaming tokens for four seconds,
// while its sibling finishes. A model turn holds no database lock and its
// tokens never touch Postgres, so the run's row stays free: the sibling's
// completion lands — and reaches a live viewer — while the long turn is still
// streaming.
func TestS44LongStreamingTurnDoesNotHoldUpItsSiblings(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	h.startWorker("worker-2", "")
	streaming := llm.Playbook{Turns: []llm.PlaybookTurn{{Sleep: "4s", Stream: 20, Result: "long answer"}}}
	// The sibling takes a second: long enough that the stream is under way when
	// it finishes, short enough to finish well before the stream ends.
	quick := llm.Playbook{Turns: []llm.PlaybookTurn{{Sleep: "1s", Result: "quick answer"}}}
	run := h.submit(llm.Playbook{Turns: []llm.PlaybookTurn{
		{Spawn: []llm.PlaybookChild{{Playbook: streaming, ModelTier: "flash"}, {Playbook: quick, ModelTier: "flash"}}},
		{Result: "done"},
	}}.Prompt())
	seen, stop := h.watch(run)
	defer stop()

	var long, short string
	h.eventually(15*time.Second, "both children to exist", func() bool {
		return h.db.QueryRow(h.ctx, `SELECT
			(SELECT id::text FROM tasks WHERE run_id = $1 AND child_index = 0),
			(SELECT id::text FROM tasks WHERE run_id = $1 AND child_index = 1)`, run).Scan(&long, &short) == nil
	})
	h.eventually(15*time.Second, "the quick child to finish", func() bool {
		status, _, _ := h.task(short)
		return status == "completed"
	})

	// The long turn is still streaming, and nothing holds the run's row.
	status, _, _ := h.task(long)
	require.Equal(t, "running", status, "the long turn is still going")
	tx, err := h.db.Begin(h.ctx)
	require.NoError(t, err)
	_, err = tx.Exec(h.ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE NOWAIT`, run)
	require.NoError(t, err, "no one holds the run's row during a model turn")
	require.NoError(t, tx.Rollback(h.ctx))

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireGaplessEvents(run)

	// What the viewer saw: the sibling's completion arrived in the middle of
	// the long turn's stream, with tokens before it and after it.
	completedAt, firstToken, lastToken := -1, -1, -1
	for i, message := range seen() {
		var payload struct {
			Type    string          `json:"type"`
			TaskID  string          `json:"task_id"`
			Payload json.RawMessage `json:"payload"`
		}
		_ = json.Unmarshal(message.Data, &payload)
		switch {
		case message.Event == "token" && payload.TaskID == long:
			if firstToken < 0 {
				firstToken = i
			}
			lastToken = i
		case message.Event == "state" && payload.Type == "task_completed" && strings.Contains(string(payload.Payload), short):
			completedAt = i
		}
	}
	require.GreaterOrEqual(t, firstToken, 0, "the viewer saw the long turn's tokens")
	require.GreaterOrEqual(t, completedAt, 0, "the viewer saw the sibling complete")
	require.Less(t, firstToken, completedAt, "tokens were already streaming when the sibling completed")
	require.Greater(t, lastToken, completedAt, "and kept streaming after")
}
