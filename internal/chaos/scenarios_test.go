//go:build chaos

package chaos

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

const runTimeout = 90 * time.Second

func call(name string, args map[string]string) llm.PlaybookCall {
	encoded, err := json.Marshal(args)
	if err != nil {
		panic(err)
	}
	return llm.PlaybookCall{Name: name, Args: encoded}
}

// standardPlaybook exercises every moving part in one run: the root writes a
// file, spawns three children that each write a file and notify, then lists
// the workspace, notifies once more, and answers.
func standardPlaybook() llm.Playbook {
	children := make([]llm.PlaybookChild, 0, 3)
	for i := range 3 {
		children = append(children, llm.PlaybookChild{ModelTier: "flash", Playbook: llm.Playbook{Turns: []llm.PlaybookTurn{
			{Tools: []llm.PlaybookCall{
				call("write_file", map[string]string{"path": fmt.Sprintf("notes/child-%d.md", i), "content": fmt.Sprintf("findings %d", i)}),
				call("notify", map[string]string{"message": fmt.Sprintf("child %d done", i)}),
			}},
			{Result: fmt.Sprintf("child %d result", i)},
		}}})
	}
	return llm.Playbook{Turns: []llm.PlaybookTurn{
		{Tools: []llm.PlaybookCall{call("write_file", map[string]string{"path": "plan.md", "content": "three children"})}},
		{Spawn: children},
		{Tools: []llm.PlaybookCall{call("list_files", nil), call("notify", map[string]string{"message": "run done"})}},
		{Result: "done"},
	}}
}

// requireStandardEffects checks the effects the standard playbook must have
// had in the outside world: every file written, every message delivered once.
func (h *harness) requireStandardEffects(runID string) {
	h.t.Helper()
	var messages []string
	for _, delivery := range h.deliveries(runID) {
		messages = append(messages, delivery.Message)
	}
	sort.Strings(messages)
	require.Equal(h.t, []string{"child 0 done", "child 1 done", "child 2 done", "run done"}, messages,
		"each notification arrived exactly once")
	for _, name := range []string{"plan.md", "notes/child-0.md", "notes/child-1.md", "notes/child-2.md"} {
		_, err := os.Stat(filepath.Join(h.baseEnv["WORKSPACE_ROOT"], runID, filepath.FromSlash(name)))
		require.NoError(h.t, err, "%s was written", name)
	}
}

func (h *harness) rootAttempt(runID string) int {
	h.t.Helper()
	var attempt int
	require.NoError(h.t, h.db.QueryRow(h.ctx, `SELECT attempt FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, runID).Scan(&attempt))
	return attempt
}

// Baseline: no faults. If this fails, nothing else means anything.
func TestBaselineRunSatisfiesAllInvariants(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	h.startWorker("worker-2", "")

	run := h.submit(standardPlaybook().Prompt())
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	require.Zero(t, h.rootAttempt(run), "nothing failed, so nothing was retried")
}

// S1: a worker dies mid-task — after its first model call was journaled, before
// it acted on it. Its lease expires, another worker takes the task over, and
// the run finishes with every effect exactly once.
func TestS1WorkerKilledMidTask(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	// worker-1 is the only worker when the run starts, so the root task — and
	// the crash — are certainly its.
	doomed := h.startWorker("worker-1", "worker.after_model_call")

	run := h.submit(standardPlaybook().Prompt())
	h.eventually(30*time.Second, "worker-1 to crash mid-task", func() bool { return doomed.crashCount() == 1 })
	h.startWorker("worker-2", "")

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	require.Equal(t, 1, h.rootAttempt(run), "the lease expired once, so the root ran a second attempt")
	var retried int
	require.NoError(t, h.db.QueryRow(h.ctx, `
		SELECT count(*) FROM events WHERE run_id = $1 AND type = 'task_retried'
			AND payload->>'attempt' = '0' AND payload->>'next_attempt' = '1'`, run).Scan(&retried))
	require.Equal(t, 1, retried, "the expired attempt is recorded as attempt 0 ending")
}

// S9: the coordinator dies mid-run, after applying an outcome but before
// acknowledging it. On restart the broker redelivers that outcome, which the
// fence must reject as a duplicate; nothing is lost and nothing ends twice.
func TestS9CoordinatorKilledMidRun(t *testing.T) {
	h := newHarness(t)
	// The third outcome applied is a child's completion, mid-fan-in.
	coordinator := h.startCoordinator("applier.after_commit#3")
	h.startWorker("worker-1", "")
	h.startWorker("worker-2", "")

	run := h.submit(standardPlaybook().Prompt())
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	require.Equal(t, 1, coordinator.crashCount(), "the crash point fired")
	h.checkInvariants(run)
	h.requireStandardEffects(run)
}
