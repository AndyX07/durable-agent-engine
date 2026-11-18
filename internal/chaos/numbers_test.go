//go:build chaos

package chaos

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// These two scenarios produce the figures reported in the README. Each prints
// a NUMBERS block; run them on their own with:
//
//	scripts/chaos.sh -run 'TestNumbers'

// Every 7% chance applies on each pass through its point, and a task execution
// passes through several, so roughly three executions in ten are killed. The
// test measures the rate it actually got rather than trusting the arithmetic.
const killChances = "worker.after_model_call=0.07,journal.after_exec.tool_call=0.07,worker.before_ack=0.07"

// TestNumbersKillRateSoak keeps workers dying at random through a batch of
// runs. Every invariant must hold for every run, whatever it cost; the
// figures are what it cost.
func TestNumbersKillRateSoak(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	var workers []*process
	for i := 1; i <= 4; i++ {
		workers = append(workers, h.startWorkerWith(fmt.Sprintf("worker-%d", i), "", map[string]string{"DAE_CRASH_CHANCE": killChances}))
	}
	runs := make([]string, 0, 12)
	for range 12 {
		runs = append(runs, h.submit(standardPlaybook().Prompt()))
	}
	statuses := map[string]int{}
	for _, run := range runs {
		statuses[h.awaitFinished(run, 5*time.Minute)]++
	}
	for _, run := range runs {
		h.checkInvariants(run) // I1–I4, including no duplicate effects
	}

	var attempts, tasks, completed, dead, deliveries int
	for _, run := range runs {
		var started, all, done, failed int
		require.NoError(t, h.db.QueryRow(h.ctx, `
			SELECT (SELECT count(*) FROM events WHERE run_id = $1 AND type = 'task_started'),
				count(*), count(*) FILTER (WHERE status = 'completed'), count(*) FILTER (WHERE status = 'dead')
			FROM tasks WHERE run_id = $1`, run).Scan(&started, &all, &done, &failed))
		attempts, tasks, completed, dead = attempts+started, tasks+all, completed+done, dead+failed
		deliveries += len(h.deliveries(run))
	}
	kills := 0
	for _, worker := range workers {
		kills += worker.crashCount()
	}
	killRate := float64(kills) / float64(attempts)
	require.Greater(t, killRate, 0.15, "the soak really killed workers")

	t.Logf("NUMBERS — kill-rate soak\n"+
		"  runs              %d (%d completed, %d failed)\n"+
		"  tasks             %d: %d completed, %d gave up after MAX_ATTEMPTS\n"+
		"  task executions   %d (each time a worker picked a task up), %d killed mid-task (%.0f%%)\n"+
		"  notifications     %d delivered, 0 duplicates (I2 checked per run)",
		len(runs), statuses["completed"], statuses["failed"],
		tasks, completed, dead,
		attempts, kills, 100*killRate,
		deliveries)
}

// TestNumbersCoordinatorRecovery kills the coordinator repeatedly under a
// steady load and times how long the system goes without it: from the kill
// until the restarted coordinator applies its first outcome. Workers keep
// working meanwhile and their outcomes queue in RabbitMQ, so recovery is the
// restart plus draining that queue. It includes the harness's 200 ms restart
// delay, standing in for an orchestrator's.
func TestNumbersCoordinatorRecovery(t *testing.T) {
	h := newHarness(t)
	coordinator := h.startCoordinator("")
	for i := 1; i <= 4; i++ {
		h.startWorker(fmt.Sprintf("worker-%d", i), "")
	}
	playbook := standardPlaybook()
	for i := range playbook.Turns[1].Spawn {
		playbook.Turns[1].Spawn[i].Playbook.Turns[0].Sleep = "2s"
	}
	runs := make([]string, 0, 10)
	for range 10 {
		runs = append(runs, h.submit(playbook.Prompt()))
	}

	// Outcomes the coordinator applies; workers write the other event types.
	lastApplied := func() int64 {
		var id int64
		require.NoError(t, h.db.QueryRow(h.ctx, `
			SELECT coalesce(max(id), 0) FROM events
			WHERE type NOT IN ('run_submitted', 'task_started', 'tool_called')`).Scan(&id))
		return id
	}
	var recoveries []time.Duration
	for range 5 {
		time.Sleep(1500 * time.Millisecond)
		killedAt := time.Now()
		coordinator.kill()
		time.Sleep(20 * time.Millisecond) // anything the dying process committed is before the line
		line := lastApplied()
		for lastApplied() <= line {
			require.Less(t, time.Since(killedAt), 30*time.Second, "the coordinator never came back")
			time.Sleep(10 * time.Millisecond)
		}
		recoveries = append(recoveries, time.Since(killedAt))
	}
	for _, run := range runs {
		require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
		h.checkInvariants(run)
		h.requireStandardEffects(run)
	}

	var total time.Duration
	samples := make([]string, 0, len(recoveries))
	for _, recovery := range recoveries {
		total += recovery
		samples = append(samples, recovery.Round(time.Millisecond).String())
	}
	sorted := append([]time.Duration(nil), recoveries...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	t.Logf("NUMBERS — coordinator recovery\n"+
		"  kills             %d, under 10 concurrent runs on 4 workers\n"+
		"  recovery          mean %s, max %s  (kill → first outcome applied by the new process)\n"+
		"  samples           %s\n"+
		"  runs              all %d completed with every invariant and every effect exactly once",
		len(recoveries), (total / time.Duration(len(recoveries))).Round(time.Millisecond),
		sorted[len(sorted)-1].Round(time.Millisecond), strings.Join(samples, ", "), len(runs))
}
