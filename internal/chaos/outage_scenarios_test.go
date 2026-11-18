//go:build chaos

package chaos

import (
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

const outage = 10 * time.Second // two and a half leases

// slowChildrenPlaybook is the standard playbook with children whose model
// turn takes a while, so the run is mid-flight for long enough to cut a
// dependency out from under it.
func slowChildrenPlaybook() llm.Playbook {
	playbook := standardPlaybook()
	for i := range playbook.Turns[1].Spawn {
		playbook.Turns[1].Spawn[i].Playbook.Turns[0].Sleep = "2s"
	}
	return playbook
}

// awaitChildrenRunning waits until the children have been picked up, so an
// outage starting now catches them mid-turn.
func (h *harness) awaitChildrenRunning(runID string) {
	h.t.Helper()
	h.eventually(30*time.Second, "the children to start", func() bool {
		var running int
		err := h.db.QueryRow(h.ctx, `
			SELECT count(*) FROM tasks WHERE run_id = $1 AND parent_id IS NOT NULL AND status = 'running'`, runID).Scan(&running)
		return err == nil && running > 0
	})
}

// S29: RabbitMQ becomes unreachable for longer than a lease, mid-run: every
// connection drops and new ones are refused. Work in flight carries on —
// leases live in Postgres — and when the broker is back, every process must
// find its way back to it: dispatches still in the outbox go out, outcomes
// that could not be sent are sent, and the run finishes with every effect
// exactly once.
func TestS29RabbitMQOutageMidRun(t *testing.T) {
	h := newHarness(t)
	processes := []*process{h.startCoordinator(""), h.startWorker("worker-1", ""), h.startWorker("worker-2", "")}
	run := h.submit(slowChildrenPlaybook().Prompt())
	h.awaitChildrenRunning(run)

	h.rabbitProxy.cut()
	time.Sleep(outage)
	h.rabbitProxy.restore()

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, nil)
	for _, p := range processes {
		require.Positive(t, p.logCount("broker: reconnected"), "%s lost RabbitMQ and found it again", p.name)
	}
}

// S30: Redis becomes unreachable mid-run. It only limits how many model calls
// run at once and carries live tokens, so the system fails open: workers fall
// back to a local limit and keep going, and since no effect depends on Redis,
// none happens twice.
func TestS30RedisOutageMidRunFailsOpen(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	workers := []*process{h.startWorker("worker-1", ""), h.startWorker("worker-2", "")}
	run := h.submit(slowChildrenPlaybook().Prompt())
	h.awaitChildrenRunning(run)

	h.redisProxy.cut()
	time.Sleep(outage)
	h.redisProxy.restore()

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, nil)
	fellBack := 0
	for _, worker := range workers {
		fellBack += worker.logCount("semaphore: Redis unreachable")
	}
	require.Positive(t, fellBack, "model calls really did run on the local limit")
}
