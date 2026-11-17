//go:build chaos

package chaos

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

// S15: a journal entry no longer matches the request the code makes when it
// replays — here because it was tampered with, in practice because the code
// changed under a running task. Replaying a recorded answer to a different
// question would be wrong, so the task fails, loudly and permanently, rather
// than quietly re-asking or carrying on.
func TestS15TamperedJournalFailsLoudlyOnReplay(t *testing.T) {
	playbook := standardPlaybook()
	h := newHarness(t)
	h.startCoordinator("")
	worker := h.startWorker("worker-1", "worker.after_model_call")
	run := h.submit(playbook.Prompt())
	h.eventually(30*time.Second, "the crash after the first model call", func() bool { return worker.crashCount() == 1 })
	root := h.rootID(run)
	// The retry comes only once the lease expires, seconds from now.
	_, err := h.db.Exec(h.ctx, `UPDATE task_events SET request_hash = 'tampered' WHERE task_id = $1 AND seq = 0`, root)
	require.NoError(t, err)

	require.Equal(t, "failed", h.awaitFinished(run, runTimeout))
	status, _, taskError := h.task(root)
	require.Equal(t, "dead", status)
	require.Contains(t, taskError, "non-determinism at step 0")
	require.Equal(t, 1, h.eventCount(run, "task_dead", root), "dead at once: no retry ladder for a determinism failure")
	h.requireTurnsAsked(run, nil) // it did not paper over the mismatch by asking again
	h.checkInvariants(run)
}

// twoRounds spawns once, then — after that round fans in — spawns again.
func twoRounds() llm.Playbook {
	child := func(name string) llm.PlaybookChild {
		return llm.PlaybookChild{ModelTier: "flash", Playbook: llm.Playbook{Turns: []llm.PlaybookTurn{{Result: name + " result"}}}}
	}
	return llm.Playbook{Turns: []llm.PlaybookTurn{
		{Spawn: []llm.PlaybookChild{child("first round")}},
		{Spawn: []llm.PlaybookChild{child("second round a"), child("second round b")}},
		{Result: "done"},
	}}
}

// S17: a parent spawns two rounds. Each round's journal result holds that
// round's children only — the second round must not pick up the first's.
func TestS17EachSpawnRoundGetsOnlyItsOwnChildren(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	run := h.submit(twoRounds().Prompt())
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))

	rows, err := h.db.Query(h.ctx, `SELECT result FROM task_events WHERE task_id = $1 AND kind = 'spawn' ORDER BY seq`, h.rootID(run))
	require.NoError(t, err)
	var rounds [][]string
	for rows.Next() {
		var raw json.RawMessage
		require.NoError(t, rows.Scan(&raw))
		var children []struct {
			Result string `json:"result"`
		}
		require.NoError(t, json.Unmarshal(raw, &children))
		var results []string
		for _, child := range children {
			results = append(results, child.Result)
		}
		rounds = append(rounds, results)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, [][]string{
		{"first round result"},
		{"second round a result", "second round b result"},
	}, rounds)
	h.requireTurnsAsked(run, nil)
	h.checkInvariants(run)
}

// S18: the same two rounds cost the parent nothing. Pausing for children and
// resuming is not failing, so its attempt never climbs and it is never
// dead-lettered, however many rounds it runs.
func TestS18SpawnRoundsDoNotCostAttempts(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	run := h.submit(twoRounds().Prompt())
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	root := h.rootID(run)
	require.Zero(t, h.rootAttempt(run))
	require.Zero(t, h.eventCount(run, "task_retried", root))
	require.Equal(t, 2, h.eventCount(run, "task_unblocked", root), "resumed once per round")
	require.Zero(t, h.queueDepth("tasks.dead"))
	h.checkInvariants(run)
}
