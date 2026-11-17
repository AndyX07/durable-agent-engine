//go:build chaos

package chaos

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (h *harness) rootID(runID string) string {
	h.t.Helper()
	var id string
	require.NoError(h.t, h.db.QueryRow(h.ctx, `SELECT id::text FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, runID).Scan(&id))
	return id
}

func (h *harness) eventCount(runID, kind, taskID string) int {
	h.t.Helper()
	var count int
	require.NoError(h.t, h.db.QueryRow(h.ctx, `
		SELECT count(*) FROM events WHERE run_id = $1 AND type = $2 AND ($3 = '' OR payload->>'task_id' = $3)`,
		runID, kind, taskID).Scan(&count))
	return count
}

// coordinatorCrash runs the standard playbook on two workers with the
// coordinator armed to crash once at crashAt.
func coordinatorCrash(t *testing.T, crashAt string) (*harness, string) {
	t.Helper()
	h := newHarness(t)
	coordinator := h.startCoordinator(crashAt)
	h.startWorker("worker-1", "")
	h.startWorker("worker-2", "")
	run := h.submit(standardPlaybook().Prompt())
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	require.Equal(t, 1, coordinator.crashCount(), "the crash point fired")
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, nil)
	return h, run
}

// S10: the coordinator dies after the first dispatch was committed to the
// outbox but before it was published. The outbox row survives the crash, and
// the restarted relay publishes it: nothing waits forever (I3).
func TestS10CoordinatorCrashBetweenOutboxAndPublish(t *testing.T) {
	coordinatorCrash(t, "relay.before_publish")
}

// S11: the coordinator dies after publishing a dispatch but before deleting
// its outbox row, so the restarted relay publishes it again. The second copy
// must be harmless: the claim rejects it and nothing runs twice.
func TestS11CoordinatorCrashBetweenPublishAndOutboxDelete(t *testing.T) {
	h, run := coordinatorCrash(t, "relay.after_publish")
	require.Zero(t, h.rootAttempt(run), "the duplicate dispatch did not cost an attempt")
}

// S12: the coordinator dies just before committing the last child's
// completion, which carries the parent's fan-in. Because they are one
// transaction, the crash loses both, never just the fan-in; the outcome is
// redelivered and applied in full.
func TestS12CoordinatorCrashBeforeFanInCommit(t *testing.T) {
	h, run := coordinatorCrash(t, "store.fanin_before_commit")
	root := h.rootID(run)
	require.Equal(t, 1, h.eventCount(run, "task_unblocked", root), "the parent was unblocked exactly once")
	rows, err := h.db.Query(h.ctx, `SELECT id::text FROM tasks WHERE parent_id = $1`, root)
	require.NoError(t, err)
	children, err := collect(rows)
	require.NoError(t, err)
	require.Len(t, children, 3)
	for _, child := range children {
		require.Equal(t, 1, h.eventCount(run, "task_completed", child), "child %s completed exactly once", child)
	}
}

// S38: a fan-in that was lost after all — every child finished but the parent
// stayed blocked, with no dispatch owed and no child results in its journal.
// The atomic transaction makes that impossible on its own, so it is made by
// hand. Only the orphan reaper can rescue the parent, and it must fill in the
// spawn result too, or the parent would spawn its children again.
func TestS38OrphanReaperRevivesParentAfterLostFanIn(t *testing.T) {
	h := newHarness(t)
	coordinator := h.startCoordinator("")
	// worker-1 dies right after the last child's outcome is published (its
	// fourth acknowledgement: the root's spawn, then three children), and
	// stays down, so nobody picks up the parent the fan-in releases.
	h.stayDown["worker-1"] = true
	worker := h.startWorker("worker-1", "worker.before_ack#4")
	run := h.submit(standardPlaybook().Prompt())
	h.eventually(30*time.Second, "worker-1 to crash after the last child", func() bool { return worker.crashCount() == 1 })
	root := h.rootID(run)
	h.eventually(15*time.Second, "the fan-in to release the parent", func() bool {
		var pending bool
		err := h.db.QueryRow(h.ctx, `
			SELECT t.status = 'pending' AND NOT EXISTS (
				SELECT 1 FROM tasks c WHERE c.parent_id = t.id AND c.status <> 'completed')
			FROM tasks t WHERE t.id = $1`, root).Scan(&pending)
		return err == nil && pending
	})

	// Undo the fan-in, as if its transaction had been lost.
	coordinator.stop()
	for _, statement := range []string{
		`UPDATE tasks SET status = 'blocked', pending_children = 1, updated_at = now() WHERE id = $1 AND status = 'pending'`,
		`DELETE FROM outbox WHERE task_id = $1`,
		`UPDATE task_events SET result = NULL WHERE task_id = $1 AND kind = 'spawn'`,
	} {
		_, err := h.db.Exec(h.ctx, statement, root)
		require.NoError(t, err)
	}
	h.purge("tasks.pro", "tasks.flash") // and any dispatch already on its way

	h.startCoordinator("") // its reapers run as it starts
	h.startWorker("worker-2", "")
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, nil) // the parent's spawn turn was replayed, not asked again
	var children int
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT count(*) FROM tasks WHERE parent_id = $1`, root).Scan(&children))
	require.Equal(t, 3, children, "the children were not spawned again")
	require.Equal(t, 2, h.eventCount(run, "task_unblocked", root), "the fan-in, then the reaper's rescue")

	var spawnResult json.RawMessage
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT result FROM task_events WHERE task_id = $1 AND kind = 'spawn'`, root).Scan(&spawnResult))
	var results []struct {
		Result string `json:"result"`
	}
	require.NoError(t, json.Unmarshal(spawnResult, &results))
	require.Len(t, results, 3, "the reaper filled in every child's result")
}
