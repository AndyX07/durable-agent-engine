package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// journalToolCall writes the journal intent a worker writes before a tool call,
// and returns the ledger claim that call would make.
func journalToolCall(t *testing.T, ctx context.Context, db *store.Store, runID, taskID string, seq int, name, arguments, owner string) model.ToolClaim {
	t.Helper()
	request, err := journal.CanonicalBytes(llm.ToolCall{ID: "call", Name: name, Arguments: arguments})
	require.NoError(t, err)
	require.NoError(t, db.AppendJournalIntent(ctx, taskID, seq, model.KindToolCall, journal.Hash(request), request))
	canonical := journal.CanonicalArguments(arguments)
	return model.ToolClaim{
		Key: uuid.NewString(), RunID: runID, TaskID: taskID, StepSeq: seq, ToolName: name,
		ArgsHash: journal.Hash(canonical), Owner: owner + "/" + uuid.NewString(),
	}
}

func TestRunEffectsReportsEachCallOnceWithWhatHappenedToIt(t *testing.T) {
	db, pool, ctx := openRecoveryStore(t)
	run, taskID := recoveryRun(t, db, pool, ctx)

	// Step 1 ran normally.
	done := journalToolCall(t, ctx, db, run.ID, taskID, 1, "write_file", `{"path":"plan.md","content":"x"}`, "worker-a")
	claimed, err := db.ClaimToolCall(ctx, done)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, db.StoreToolResult(ctx, done.Key, done.Owner, json.RawMessage(`{"ok":true}`), false))

	// Step 2's first owner died mid-call; another worker took it over and finished it.
	takenOver := journalToolCall(t, ctx, db, run.ID, taskID, 2, "write_file", `{"path":"notes.md","content":"y"}`, "worker-a")
	claimed, err = db.ClaimToolCall(ctx, takenOver)
	require.NoError(t, err)
	require.True(t, claimed)
	rescuer := "worker-b/" + uuid.NewString()
	reclaimed, err := db.ReclaimToolCall(ctx, takenOver.Key, rescuer, 0)
	require.NoError(t, err)
	require.True(t, reclaimed)
	require.NoError(t, db.StoreToolResult(ctx, takenOver.Key, rescuer, json.RawMessage(`{"ok":true}`), true))

	// Step 3 is claimed and unresolved. Its journal step was truncated and
	// asked again, and now holds a different message, which must not be
	// reported as this call's.
	unresolved := journalToolCall(t, ctx, db, run.ID, taskID, 3, "notify", `{"message":"asked again"}`, "worker-c")
	unresolved.ArgsHash = journal.Hash(journal.CanonicalArguments(`{"message":"first ask"}`))
	claimed, err = db.ClaimToolCall(ctx, unresolved)
	require.NoError(t, err)
	require.True(t, claimed)

	effects, err := db.RunEffects(ctx, run.ID, time.Minute)
	require.NoError(t, err)
	require.Len(t, effects, 3)
	require.Equal(t, model.Effect{TaskID: taskID, Step: 1, Tool: "write_file", Target: "plan.md", Worker: "worker-a",
		ClaimedAt: effects[0].ClaimedAt, Done: true}, effects[0])
	require.Equal(t, model.Effect{TaskID: taskID, Step: 2, Tool: "write_file", Target: "notes.md", Worker: "worker-b",
		ClaimedAt: effects[1].ClaimedAt, Done: true, TakenOver: true}, effects[1])
	require.Equal(t, model.Effect{TaskID: taskID, Step: 3, Tool: "notify", Worker: "worker-c",
		ClaimedAt: effects[2].ClaimedAt}, effects[2], "unresolved, not yet stale, and no target it cannot vouch for")

	effects, err = db.RunEffects(ctx, run.ID, 0)
	require.NoError(t, err)
	require.True(t, effects[2].Stale, "unresolved for longer than a live call takes")
	require.False(t, effects[0].Stale, "a finished call is never stale")

	_, err = db.RunEffects(ctx, uuid.NewString(), time.Minute)
	require.ErrorIs(t, err, store.ErrRunNotFound)
	_, err = db.RunEffects(ctx, "not-a-run", time.Minute)
	require.ErrorIs(t, err, store.ErrRunNotFound)
}
