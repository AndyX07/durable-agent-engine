//go:build chaos

package chaos

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

// Every scenario here starts a single worker armed with a crash point, so the
// crash lands on the run's own task, deterministically. The supervisor brings
// the worker back without the crash point, and after the lease expires it
// picks the task up again.

// notifyPlaybook sends one notification and finishes. It isolates the one
// tool call whose duplicate would be a visible mistake.
func notifyPlaybook(message string) llm.Playbook {
	return llm.Playbook{Turns: []llm.PlaybookTurn{
		{Tools: []llm.PlaybookCall{call("notify", map[string]string{"message": message})}},
		{Result: "done"},
	}}
}

func writePlaybook() llm.Playbook {
	return llm.Playbook{Turns: []llm.PlaybookTurn{
		{Tools: []llm.PlaybookCall{call("write_file", map[string]string{"path": "report.md", "content": "final"})}},
		{Result: "done"},
	}}
}

// crashOnce runs a playbook on one worker armed with crashAt and waits for the
// crash to happen and the run to end.
func crashOnce(t *testing.T, crashAt string, playbook llm.Playbook) (*harness, string, string) {
	t.Helper()
	h := newHarness(t)
	h.startCoordinator("")
	worker := h.startWorker("worker-1", crashAt)
	run := h.submit(playbook.Prompt())
	h.eventually(30*time.Second, "the crash at "+crashAt, func() bool { return worker.crashCount() == 1 })
	return h, run, h.awaitFinished(run, runTimeout)
}

func (h *harness) requireDelivered(runID string, messages ...string) {
	h.t.Helper()
	var got []string
	for _, delivery := range h.deliveries(runID) {
		got = append(got, delivery.Message)
	}
	if messages == nil {
		require.Empty(h.t, got, "nothing should have been delivered")
		return
	}
	require.Equal(h.t, messages, got, "delivered exactly these, each once")
}

// S2: the worker dies after the notification went out and the ledger recorded
// it, but before the journal recorded the step's result. The retry finds an
// unfinished journal step, runs it again, and the ledger hands back the
// recorded result instead of sending again.
func TestS2CrashAfterEffectBeforeJournalResult(t *testing.T) {
	h, run, status := crashOnce(t, "journal.after_exec.tool_call", notifyPlaybook("s2 notice"))
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireDelivered(run, "s2 notice")
	h.requireTurnsAsked(run, nil)
}

// S3: the worker dies after journaling the intent to call the tool, before
// claiming it in the ledger. Nothing happened, so the retry does it, once.
// (S19 and S20 cover the other half of this window: claimed, not yet run.)
func TestS3CrashAfterIntentBeforeTool(t *testing.T) {
	h, run, status := crashOnce(t, "journal.after_intent.tool_call", notifyPlaybook("s3 notice"))
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireDelivered(run, "s3 notice")
	h.requireTurnsAsked(run, nil)
}

// S4: the model answered, then the worker died before the answer was
// journaled. The retry finds an unfinished step and asks again — the only
// re-ask allowed — with no false determinism error.
func TestS4CrashBetweenModelAnswerAndJournal(t *testing.T) {
	playbook := standardPlaybook()
	h, run, status := crashOnce(t, "journal.after_exec.model_call", playbook)
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, map[string]int{turnKey(playbook.Prompt(), 0): 2})
}

// S5: the worker published its outcome but died before acknowledging the
// dispatch. The coordinator applies the outcome; the broker redelivers the
// dispatch, which is now a harmless duplicate.
func TestS5CrashBetweenOutcomeAndAck(t *testing.T) {
	h, run, status := crashOnce(t, "worker.before_ack", standardPlaybook())
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	require.Zero(t, h.rootAttempt(run), "the outcome counted, so the task was never retried")
}

// S6: the worker dies holding a model-call permit. With room for one call at a
// time, the run can only finish if the dead worker's permit is reclaimed, and
// that happens when it expires — after the lease, so the retry visibly waits.
func TestS6CrashHoldingASemaphorePermit(t *testing.T) {
	h := newHarness(t)
	h.startCoordinator("")
	worker := h.startWorkerWith("worker-1", "worker.after_permit", map[string]string{
		"SEM_LIMIT_PRO": "1", "SEM_LIMIT_FLASH": "1", "SEM_TTL_SECONDS": "8",
	})
	playbook := standardPlaybook()
	run := h.submit(playbook.Prompt())
	h.eventually(30*time.Second, "the crash holding a permit", func() bool { return worker.crashCount() == 1 })
	crashedAt := time.Now()
	held, err := h.redis.ZCard(context.Background(), "sem:pro").Result()
	require.NoError(t, err)
	require.EqualValues(t, 1, held, "the dead worker's permit is still held")

	require.Equal(t, "completed", h.awaitFinished(run, runTimeout))
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	var firstCall time.Time
	for _, call := range h.models.forRun(run) {
		if call.Key == llm.PlaybookKey(playbook.Prompt()) && call.Turn == 0 {
			firstCall = call.At
		}
	}
	require.GreaterOrEqual(t, firstCall.Sub(crashedAt), 6*time.Second,
		"the retry waited for the dead permit to expire, not just for the lease")
	for _, key := range []string{"sem:pro", "sem:flash"} {
		left, err := h.redis.ZCard(context.Background(), key).Result()
		require.NoError(t, err)
		require.Zero(t, left, "%s: every permit was released", key)
	}
}

// S14: the worker dies mid-loop, after its second model call. The retry
// replays both journaled answers instead of asking the model again.
func TestS14ResumeReplaysCompletedTurnsWithoutModelCalls(t *testing.T) {
	h, run, status := crashOnce(t, "worker.after_model_call#2", standardPlaybook())
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, nil) // every turn exactly once, despite the crash
	require.Equal(t, 1, h.rootAttempt(run))
}

// S16: after fan-in, the parent's worker dies right after picking the parent
// back up. The retry replays the spawn from the journal, children's results
// included, instead of spawning them again.
func TestS16ParentCrashAfterFanInDoesNotRespawn(t *testing.T) {
	// One worker takes tasks one at a time: the root (1), its three children
	// (2-4), then the root again after fan-in (5).
	h, run, status := crashOnce(t, "worker.after_claim#5", standardPlaybook())
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireStandardEffects(run)
	h.requireTurnsAsked(run, nil)
	var children int
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT count(*) FROM tasks WHERE run_id = $1 AND parent_id IS NOT NULL`, run).Scan(&children))
	require.Equal(t, 3, children, "the children were not spawned a second time")
	require.Equal(t, 1, h.rootAttempt(run), "the crash after fan-in cost the root one attempt")
}

// S19: the worker dies after claiming a file write, before doing it. Nobody
// can tell whether it happened, but writing the same file again is harmless,
// so the retry takes the claim over once it is stale, and says so.
func TestS19AbandonedIdempotentClaimIsTakenOver(t *testing.T) {
	h, run, status := crashOnce(t, "ledger.after_claim", writePlaybook())
	require.Equal(t, "completed", status)
	h.checkInvariants(run)
	h.requireTurnsAsked(run, nil)
	content, err := os.ReadFile(filepath.Join(h.baseEnv["WORKSPACE_ROOT"], run, "report.md"))
	require.NoError(t, err)
	require.Equal(t, "final", string(content))
	var reclaimed bool
	require.NoError(t, h.db.QueryRow(h.ctx, `
		SELECT (payload->>'reclaimed')::bool FROM events WHERE run_id = $1 AND type = 'tool_called'`, run).Scan(&reclaimed))
	require.True(t, reclaimed, "the takeover is recorded, not hidden")
}

// S20: the same crash on a notification. Sending again could send it twice,
// so the retry refuses: the task fails permanently and the message is never
// sent. Here it really had not been sent — the price of never guessing.
func TestS20AbandonedNonIdempotentClaimFailsInsteadOfResending(t *testing.T) {
	h, run, status := crashOnce(t, "ledger.after_claim", notifyPlaybook("s20 notice"))
	require.Equal(t, "failed", status)
	h.checkInvariants(run)
	h.requireDelivered(run)
	var taskError string
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT coalesce(error, '') FROM tasks WHERE run_id = $1 AND parent_id IS NULL`, run).Scan(&taskError))
	require.Contains(t, taskError, "may or may not have run")
	var resolved bool
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT result IS NOT NULL FROM tool_calls WHERE run_id = $1`, run).Scan(&resolved))
	require.False(t, resolved, "the unresolved claim stays as evidence")
}
