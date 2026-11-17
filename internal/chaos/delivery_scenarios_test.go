//go:build chaos

package chaos

import (
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// failingRootPlaybook fails on its only turn, every time.
func failingRootPlaybook() llm.Playbook {
	return llm.Playbook{Turns: []llm.PlaybookTurn{{Fail: "this task cannot succeed"}}}
}

// S23: every dispatch is delivered twice. Each task must still run once:
// the claim admits one copy and quietly drops the other.
func TestS23EveryDispatchDeliveredTwice(t *testing.T) {
	h := newHarness(t)
	coordinator := h.startCoordinatorWith("", map[string]string{"DAE_FAULTS": "relay.duplicate_publish"})
	h.startWorker("worker-1", "")
	h.startWorker("worker-2", "")
	run := h.submit(standardPlaybook().Prompt())

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, nil)
	// Five dispatches: the root, its three children, the root again after fan-in.
	require.Equal(t, 5, coordinator.logCount("a second time"), "every dispatch really was sent twice")
	require.Zero(t, h.rootAttempt(run), "no duplicate cost an attempt")
}

// S24: outcomes arriving late and out of order — a worker's report from an
// attempt that is long over, for tasks that have since finished. Every one
// must be recognised as stale and change nothing.
func TestS24StaleOutcomesArrivingLateChangeNothing(t *testing.T) {
	h := newHarness(t)
	coordinator := h.startCoordinator("")
	h.startWorker("worker-1", "")
	run := h.submit(standardPlaybook().Prompt())
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	root := h.rootID(run)
	var child string
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT id::text FROM tasks WHERE parent_id = $1 LIMIT 1`, root).Scan(&child))
	var eventsBefore int
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT count(*) FROM events WHERE run_id = $1`, run).Scan(&eventsBefore))

	for _, stale := range []model.Outcome{
		{TaskID: root, RunID: run, Attempt: 0, Kind: model.OutcomeCompleted, Result: "a different answer"},
		{TaskID: root, RunID: run, Attempt: 0, Kind: model.OutcomeSpawned, Children: []model.ChildSpec{{Prompt: "again", ModelTier: "flash"}}},
		{TaskID: child, RunID: run, Attempt: 0, Kind: model.OutcomeFailed, Error: "late failure"},
		{TaskID: root, RunID: run, Attempt: 7, Kind: model.OutcomeCompleted, Result: "from an attempt that never was"},
	} {
		h.injectJSON("results", stale)
	}
	h.awaitDrained("results")
	h.eventually(10*time.Second, "the coordinator to reject all four", func() bool {
		return coordinator.logCount("fenced outcome") == 4
	})

	var eventsAfter int
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT count(*) FROM events WHERE run_id = $1`, run).Scan(&eventsAfter))
	require.Equal(t, eventsBefore, eventsAfter, "no stale outcome changed anything")
	var result string
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT result FROM tasks WHERE id = $1`, root).Scan(&result))
	require.Equal(t, "done", result)
	require.Zero(t, h.queueDepth("results.dead"), "stale is not malformed: they are dropped, not dead-lettered")
	h.checkInvariants(run)
}

// S25: a dispatch arrives for a task that is already dead. That should never
// happen, so it is set aside in tasks.dead for a human to look at, rather
// than silently acknowledged.
func TestS25DispatchForADeadTaskIsDeadLettered(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	run := h.submit(failingRootPlaybook().Prompt())
	require.Equal(t, "failed", h.awaitFinished(run, runTimeout))
	before := h.queueDepth("tasks.dead")

	h.injectJSON("tasks.pro", model.Dispatch{TaskID: h.rootID(run), RunID: run, ModelTier: "pro"})
	h.eventually(15*time.Second, "the dispatch to reach tasks.dead", func() bool {
		return h.queueDepth("tasks.dead") == before+1
	})
	h.checkInvariants(run)
}

// S26: a duplicate dispatch arrives for a task another worker is running
// right now. That is an ordinary duplicate: acknowledged and dropped, not
// dead-lettered, and the running task is undisturbed.
func TestS26DuplicateForARunningTaskIsQuietlyDropped(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	h.startWorker("worker-2", "")
	slow := llm.Playbook{Turns: []llm.PlaybookTurn{{Sleep: "3s", Result: "done"}}}
	run := h.submit(slow.Prompt())
	root := h.rootID(run)
	h.eventually(15*time.Second, "a worker to start the task", func() bool {
		var status string
		err := h.db.QueryRow(h.ctx, `SELECT status FROM tasks WHERE id = $1`, root).Scan(&status)
		return err == nil && status == "running"
	})

	// The busy worker already holds its one unacknowledged pro message, so the
	// broker hands the duplicate to the idle worker while the task runs.
	h.injectJSON("tasks.pro", model.Dispatch{TaskID: root, RunID: run, ModelTier: "pro"})
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.awaitDrained("tasks.pro")
	require.Zero(t, h.queueDepth("tasks.dead"), "an ordinary duplicate is not dead-lettered")
	require.Zero(t, h.rootAttempt(run))
	h.requireTurnsAsked(run, nil)
	h.checkInvariants(run)
}

// S27: publishing an outcome stalls for longer than the lease, as it would
// with the broker stalled. The stall is injected at the publishing worker; a
// real broker outage is part of the partition scenarios. The heartbeat keeps
// renewing the lease throughout, so the outcome is still accepted when it
// lands, and the task is never retried.
func TestS27PublishStallLongerThanTheLease(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	worker := h.startWorkerWith("worker-1", "", map[string]string{"DAE_DELAY_AT": "worker.before_publish=6s"}) // lease is 4s
	run := h.submit(standardPlaybook().Prompt())

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	require.Zero(t, h.rootAttempt(run), "the lease never expired")
	require.Zero(t, h.eventCount(run, "task_retried", ""), "nothing was retried")
	require.Equal(t, 1, worker.logCount("pausing 6s at worker.before_publish"), "the stall really happened")
}

// S28: garbage on the results queue — not JSON, JSON with no task, and an
// outcome for a task that does not exist. Each is set aside in results.dead,
// and the coordinator keeps applying real outcomes around them.
func TestS28MalformedOutcomesAreDeadLetteredAndTheRunContinues(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	h.startWorker("worker-2", "")
	run := h.submit(standardPlaybook().Prompt())

	h.inject("results", []byte("this is not JSON"))
	h.inject("results", []byte(`{"kind":"completed","result":"whose?"}`))
	h.injectJSON("results", model.Outcome{TaskID: uuid.NewString(), Kind: model.OutcomeCompleted, Result: "no such task"})

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.eventually(15*time.Second, "all three to reach results.dead", func() bool { return h.queueDepth("results.dead") == 3 })
	h.checkInvariants(run)
	h.requireStandardEffects(run)
}
