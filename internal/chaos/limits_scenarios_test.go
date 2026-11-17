//go:build chaos

package chaos

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

// oneChild spawns a single flash child running the given playbook, then
// answers once the child is done — however the child ended.
func oneChild(child llm.Playbook) llm.Playbook {
	return llm.Playbook{Turns: []llm.PlaybookTurn{
		{Spawn: []llm.PlaybookChild{{Playbook: child, ModelTier: "flash"}}},
		{Result: "done"},
	}}
}

// limitRun runs a playbook to its end on one worker, with any settings
// overridden for every process, and returns the run and its only child.
func limitRun(t *testing.T, playbook llm.Playbook, settings map[string]string) (*harness, string, string) {
	t.Helper()
	h := newHarness(t)
	for key, value := range settings {
		h.baseEnv[key] = value
	}
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	run := h.submit(playbook.Prompt())
	h.awaitFinished(run, runTimeout)
	var child string
	_ = h.db.QueryRow(h.ctx, `SELECT id::text FROM tasks WHERE parent_id = $1`, h.rootID(run)).Scan(&child)
	return h, run, child
}

func (h *harness) task(id string) (status string, attempt int, taskError string) {
	h.t.Helper()
	require.NoError(h.t, h.db.QueryRow(h.ctx,
		`SELECT status, attempt, coalesce(error, '') FROM tasks WHERE id = $1`, id).Scan(&status, &attempt, &taskError))
	return status, attempt, taskError
}

func failingChild() llm.Playbook {
	return llm.Playbook{Turns: []llm.PlaybookTurn{{Fail: "this subtask cannot succeed"}}}
}

// S32: a subtask that fails cleanly every time is retried, then given up on
// after exactly MAX_ATTEMPTS tries — not retried forever.
func TestS32FailingSubtaskIsDeadAfterExactlyMaxAttempts(t *testing.T) {
	playbook := oneChild(failingChild())
	h, run, child := limitRun(t, playbook, nil)
	status, attempt, _ := h.task(child)
	require.Equal(t, "dead", status)
	require.Equal(t, 3, attempt, "attempts 0, 1 and 2 failed; MAX_ATTEMPTS is 3")
	require.Equal(t, 2, h.eventCount(run, "task_retried", child))
	require.Equal(t, 1, h.eventCount(run, "task_dead", child))
	h.requireTurnsAsked(run, map[string]int{turnKey(failingChild().Prompt(), 0): 3})
	h.checkInvariants(run)
}

// S33: the parent of that dead subtask is not stuck. Fan-in fires on a dead
// child as on a finished one, and the parent resumes with the child marked
// failed, free to decide what to do about it.
func TestS33ParentResumesWithTheDeadChildMarkedFailed(t *testing.T) {
	h, run, _ := limitRun(t, oneChild(failingChild()), nil)
	status, _, _ := h.task(h.rootID(run))
	require.Equal(t, "completed", status)
	var spawnResult json.RawMessage
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT result FROM task_events WHERE task_id = $1 AND kind = 'spawn'`, h.rootID(run)).Scan(&spawnResult))
	var children []struct {
		Failed bool `json:"failed"`
	}
	require.NoError(t, json.Unmarshal(spawnResult, &children))
	require.Len(t, children, 1)
	require.True(t, children[0].Failed, "the parent was told its child failed")
	h.checkInvariants(run)
}

// A child that tries to spawn, used to hit the depth and budget caps.
func spawningChild(grandchildren int) llm.Playbook {
	spawn := make([]llm.PlaybookChild, 0, grandchildren)
	for range grandchildren {
		spawn = append(spawn, llm.PlaybookChild{ModelTier: "flash", Playbook: llm.Playbook{Turns: []llm.PlaybookTurn{{Result: "grandchild"}}}})
	}
	return llm.Playbook{Turns: []llm.PlaybookTurn{{Spawn: spawn}, {Result: "child done"}}}
}

// S34: a task tries to spawn past the depth cap. The coordinator refuses — it
// does not trust the worker to have withheld the spawn tool — and the task is
// dead at once, without retries, since a retry would only ask again. Its
// parent's fan-in still fires.
func TestS34SpawnPastTheDepthCapIsRefusedAndFanInStillFires(t *testing.T) {
	h, run, child := limitRun(t, oneChild(spawningChild(1)), map[string]string{"MAX_DEPTH": "1"})
	status, attempt, taskError := h.task(child)
	require.Equal(t, "dead", status)
	require.Zero(t, attempt, "a cap cannot be retried away")
	require.Contains(t, taskError, "maximum depth")
	var grandchildren int
	require.NoError(t, h.db.QueryRow(h.ctx, `SELECT count(*) FROM tasks WHERE parent_id = $1`, child).Scan(&grandchildren))
	require.Zero(t, grandchildren)
	rootStatus, _, _ := h.task(h.rootID(run))
	require.Equal(t, "completed", rootStatus, "the parent's fan-in fired on the dead child")
	h.requireTurnsAsked(run, nil)
	h.checkInvariants(run)
}

// Budget arithmetic for S35 and S36, with 100 tokens reserved per child and
// each model call using 15: the run starts with 250; the root's one child
// reserves 100 and the root's call uses 15, leaving 135; the child's two
// grandchildren would need 200.
var tightBudget = map[string]string{"RUN_TOKEN_BUDGET": "250", "EST_TOKENS_PER_TASK": "100"}

// S35: the budget runs out mid-run, at a spawn. Spending more tokens cannot
// make room, so the spawning task is dead at once, without the retry ladder.
func TestS35BudgetExhaustedAtSpawnIsDeadWithoutRetries(t *testing.T) {
	h, run, child := limitRun(t, oneChild(spawningChild(2)), tightBudget)
	status, attempt, taskError := h.task(child)
	require.Equal(t, "dead", status)
	require.Zero(t, attempt, "no retry ladder")
	require.Contains(t, taskError, "token budget exhausted")
	require.Zero(t, h.eventCount(run, "task_retried", child))
	h.requireTurnsAsked(run, nil)
	h.checkInvariants(run)
}

// S36: the same refusal comes after the spawn already moved the task to
// blocked. It must still end dead and stay dead: a blocked task with no
// unfinished children looks exactly like what the orphan reaper rescues, and
// rescuing it would spawn, be refused, and loop forever.
func TestS36BudgetRefusalDoesNotLoopThroughTheOrphanReaper(t *testing.T) {
	h, run, child := limitRun(t, oneChild(spawningChild(2)), tightBudget)
	time.Sleep(3 * time.Second) // three reaper passes
	status, _, _ := h.task(child)
	require.Equal(t, "dead", status, "still dead after the reapers had their chance")
	require.Zero(t, h.eventCount(run, "task_unblocked", child), "never revived")
	require.Equal(t, 1, h.eventCount(run, "task_dead", child))
	h.requireTurnsAsked(run, nil)
	h.checkInvariants(run)
}

// S37: the root itself fails every attempt. The run must end failed — not sit
// "active" forever because nothing marked it finished.
func TestS37RootFailingEveryAttemptFailsTheRun(t *testing.T) {
	playbook := failingRootPlaybook()
	h := newHarness(t)
	h.startCoordinator("")
	h.startWorker("worker-1", "")
	run := h.submit(playbook.Prompt())
	require.Equal(t, "failed", h.awaitFinished(run, runTimeout))
	status, attempt, _ := h.task(h.rootID(run))
	require.Equal(t, "dead", status)
	require.Equal(t, 3, attempt)
	require.Equal(t, 1, h.eventCount(run, "run_failed", ""))
	h.requireTurnsAsked(run, map[string]int{turnKey(playbook.Prompt(), 0): 3})
	h.checkInvariants(run)
}
