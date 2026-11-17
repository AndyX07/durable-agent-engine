//go:build chaos && linux

package chaos

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// freezeOwner starts worker-1 alone with a stop point right after its first
// model call, so it freezes holding the run's root task — as a machine does
// under a long GC pause or a stalled VM. Then a second worker comes up, and
// the frozen worker's lease runs out.
func freezeOwner(t *testing.T) (*harness, string, *process) {
	t.Helper()
	h := newHarness(t)
	h.startCoordinator("")
	zombie := h.startWorkerWith("worker-1", "", map[string]string{"DAE_STOP_AT": "worker.after_model_call"})
	run := h.submit(standardPlaybook().Prompt())
	h.eventually(30*time.Second, "worker-1 to freeze holding the root task", zombie.frozen)
	h.startWorker("worker-2", "")
	return h, run, zombie
}

// S7: the frozen worker wakes up while its replacement is mid-run. Before its
// next journal write it finds that a newer attempt owns the task, and stops:
// it does not touch the replacement's journal, and nothing ends twice.
func TestS7ZombieWakesMidRunAndIsFenced(t *testing.T) {
	h, run, zombie := freezeOwner(t)
	h.eventually(30*time.Second, "worker-2 to take the root task over", func() bool {
		var owner string
		err := h.db.QueryRow(h.ctx, `
			SELECT coalesce(assigned_worker, status::text) FROM tasks
			WHERE run_id = $1 AND parent_id IS NULL AND attempt >= 1`, run).Scan(&owner)
		return err == nil && owner != "pending"
	})
	zombie.resume()

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.eventually(10*time.Second, "worker-1 to notice it was replaced", func() bool {
		return zombie.logged("replaced by a newer attempt")
	})
	// Once it stops its stale attempt, worker-1 is an ordinary worker again and
	// may take other tasks of the run. What must not happen is its old attempt
	// carrying on: that would ask the root's next turn a second time.
	h.requireTurnsAsked(run, nil)
	require.Equal(t, 1, h.rootAttempt(run))
}

// S8: the frozen worker wakes up after the whole run has finished without it.
// It must do nothing visible: no model call, no notification, no event.
func TestS8ZombieWakesAfterTheRunAndDoesNothing(t *testing.T) {
	h, run, zombie := freezeOwner(t)
	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	var eventsBefore int
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT count(*) FROM events WHERE run_id = $1`, run).Scan(&eventsBefore))
	deliveriesBefore := len(h.deliveries(run))

	zombie.resume()
	h.eventually(10*time.Second, "worker-1 to notice it was replaced", func() bool {
		return zombie.logged("replaced by a newer attempt")
	})
	time.Sleep(2 * time.Second) // room for anything it might still do

	var eventsAfter int
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT count(*) FROM events WHERE run_id = $1`, run).Scan(&eventsAfter))
	require.Equal(t, eventsBefore, eventsAfter, "no new events")
	require.Len(t, h.deliveries(run), deliveriesBefore, "no new notifications")
	require.Equal(t, 1, h.modelCallsBy(run, "worker-1"), "no model call after waking")
	h.checkInvariants(run)
}
