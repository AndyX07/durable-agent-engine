//go:build chaos

package chaos

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

// cancelChildTurn is how long each child's first model turn takes: long enough
// that a worker which failed to stop would still be inside it well after the
// cancel, and would then notify.
const cancelChildTurn = 6 * time.Second

// slowNotifyingChildren spawns three children whose first turn is slow and
// ends in a notification, then notifies once more itself. Every notification
// comes after work the cancel interrupts, so any that arrives is a failure to
// stop.
func slowNotifyingChildren() llm.Playbook {
	children := make([]llm.PlaybookChild, 0, 3)
	for i := range 3 {
		children = append(children, llm.PlaybookChild{ModelTier: "flash", Playbook: llm.Playbook{Turns: []llm.PlaybookTurn{
			{Sleep: cancelChildTurn.String(), Tools: []llm.PlaybookCall{call("notify", map[string]string{"message": fmt.Sprintf("child %d done", i)})}},
			{Result: fmt.Sprintf("child %d result", i)},
		}}})
	}
	return llm.Playbook{Turns: []llm.PlaybookTurn{
		{Spawn: children},
		{Tools: []llm.PlaybookCall{call("notify", map[string]string{"message": "run done"})}},
		{Result: "done"},
	}}
}

func (h *harness) cancel(runID string) int {
	h.t.Helper()
	response, err := http.Post("http://"+h.httpAddr+"/runs/"+runID+"/cancel", "application/json", nil)
	require.NoError(h.t, err)
	defer response.Body.Close()
	require.Equal(h.t, http.StatusOK, response.StatusCode)
	var body struct {
		CancelledTasks int `json:"cancelled_tasks"`
	}
	require.NoError(h.t, json.NewDecoder(response.Body).Decode(&body))
	return body.CancelledTasks
}

// S45: a run is cancelled mid-flight, with a child running on each of the two
// workers and a third child's dispatch waiting in the queue. Nobody tells the
// workers: each finds its task cancelled at its next heartbeat, abandons the
// turn it is in, and reports nothing. The queued dispatch is dropped by
// whichever worker takes it, not dead-lettered. Nothing happens to the run
// after the cancel, nothing is delivered, and the workers are free for the
// next run.
func TestS45CancelMidRunStopsEveryTask(t *testing.T) {
	h := newHarness(t)
	coordinator := h.startCoordinator("")
	workers := []*process{h.startWorker("worker-1", ""), h.startWorker("worker-2", "")}
	run := h.submit(slowNotifyingChildren().Prompt())
	h.eventually(30*time.Second, "a child running on each worker and the third queued", func() bool {
		var running int
		err := h.db.QueryRow(h.ctx, `
			SELECT count(*) FROM tasks WHERE run_id = $1 AND parent_id IS NOT NULL AND status = 'running'`, run).Scan(&running)
		return err == nil && running == 2 && h.queueDepth("tasks.flash") == 1
	})

	require.Equal(t, 4, h.cancel(run), "the blocked root, two running children and the queued one")
	cancelled := time.Now()
	require.Equal(t, "cancelled", h.awaitFinished(run, time.Second))

	// Heartbeats here are a second apart, far shorter than the turn.
	h.eventually(3*time.Second, "both workers to let go of their children", func() bool {
		return workers[0].logCount("its run was cancelled, stopping")+workers[1].logCount("its run was cancelled, stopping") == 2
	})
	h.awaitDrained("tasks.flash")
	require.Zero(t, h.queueDepth("tasks.dead"), "a cancelled task's dispatch is expected, so it is dropped, not dead-lettered")

	// Wait until the children's turns would have ended, had they carried on.
	time.Sleep(time.Until(cancelled.Add(cancelChildTurn + 2*time.Second)))
	h.requireDelivered(run)
	for _, call := range h.models.forRun(run) {
		require.True(t, call.At.Before(cancelled), "the model was asked turn %d of %s after the cancel", call.Turn, call.Key)
	}
	var last, cancelSeq int64
	require.NoError(t, h.db.QueryRow(h.ctx, `
		SELECT max(seq), max(seq) FILTER (WHERE type = 'run_cancelled') FROM events WHERE run_id = $1`, run).Scan(&last, &cancelSeq))
	require.Equal(t, cancelSeq, last, "nothing happened to the run after the cancel")
	h.checkInvariants(run)

	next := h.submit(notifyPlaybook("after the cancel").Prompt())
	require.Equal(t, "completed", h.awaitFinished(next, runTimeout), "the workers are free for other work")
	h.checkInvariants(next)
	h.requireNoDeadlocks(coordinator, workers[0], workers[1])
}
