package llm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPlaybookFollowsTurnsFromTheConversation(t *testing.T) {
	child := Playbook{Turns: []PlaybookTurn{{Result: "child done"}}}
	playbook := Playbook{Turns: []PlaybookTurn{
		{Tools: []PlaybookCall{{Name: "write_file", Args: json.RawMessage(`{"path":"a.md","content":"x"}`)}, {Name: "list_files"}}},
		{Spawn: []PlaybookChild{{Playbook: child, ModelTier: "flash"}}},
		{Result: "all done"},
	}}
	messages := []Message{{Role: RoleSystem, Content: "system"}, {Role: RoleUser, Content: playbook.Prompt()}}
	model := PlaybookModel{}

	first, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []ToolCall{
		{ID: "call_0_0", Name: "write_file", Arguments: `{"path":"a.md","content":"x"}`},
		{ID: "call_0_1", Name: "list_files", Arguments: "{}"},
	}, first.ToolCalls)

	messages = append(messages,
		Message{Role: RoleAssistant, ToolCalls: first.ToolCalls},
		Message{Role: RoleTool, ToolCallID: "call_0_0", Content: `{}`},
		Message{Role: RoleTool, ToolCallID: "call_0_1", Content: `{}`})
	second, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []ChildSpec{{Prompt: child.Prompt(), ModelTier: "flash"}}, second.Children)

	messages = append(messages, Message{Role: RoleUser, Content: "Child task results: ..."})
	third, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "all done", third.Result)

	again, err := model.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, third, again, "the same conversation always gets the same answer")
}

func TestPlaybookFailTurnFailsEveryTime(t *testing.T) {
	playbook := Playbook{Turns: []PlaybookTurn{{Fail: "boom"}}}
	messages := []Message{{Role: RoleUser, Content: playbook.Prompt()}}
	for range 2 {
		_, err := PlaybookModel{}.Step(context.Background(), "pro", "run", messages, nil, nil)
		require.ErrorContains(t, err, "boom")
	}
}

func TestPlaybookAnswersOrdinaryPromptsLikeTheScriptedModel(t *testing.T) {
	var streamed []string
	step, err := PlaybookModel{}.Step(context.Background(), "pro", "run", []Message{{Role: RoleUser, Content: "hello"}}, nil, func(s string) { streamed = append(streamed, s) })
	require.NoError(t, err)
	require.Equal(t, "scripted response", step.Result)
	require.Equal(t, []string{"scripted response"}, streamed)
}

func TestPlaybookReportsEveryCallToItsWitness(t *testing.T) {
	var reports []PlaybookCallReport
	witness := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var report PlaybookCallReport
		require.NoError(t, json.NewDecoder(r.Body).Decode(&report))
		reports = append(reports, report)
	}))
	defer witness.Close()
	playbook := Playbook{Turns: []PlaybookTurn{{Result: "done"}}}
	model := PlaybookModel{Witness: witness.URL, WorkerID: "worker-1"}

	_, err := model.Step(context.Background(), "pro", "run-1", []Message{{Role: RoleUser, Content: playbook.Prompt()}}, nil, nil)
	require.NoError(t, err)
	_, err = model.Step(context.Background(), "pro", "run-1", []Message{{Role: RoleUser, Content: "not a playbook"}}, nil, nil)
	require.NoError(t, err)

	require.Equal(t, []PlaybookCallReport{{RunID: "run-1", WorkerID: "worker-1", Key: PlaybookKey(playbook.Prompt()), Turn: 0}}, reports,
		"only playbook calls are reported")
}

func TestPlaybookSleepDelaysTheAnswerAndRespectsCancellation(t *testing.T) {
	playbook := Playbook{Turns: []PlaybookTurn{{Sleep: "50ms", Result: "slow"}}}
	messages := []Message{{Role: RoleUser, Content: playbook.Prompt()}}

	started := time.Now()
	step, err := PlaybookModel{}.Step(context.Background(), "pro", "run", messages, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "slow", step.Result)
	require.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = PlaybookModel{}.Step(ctx, "pro", "run", messages, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPlaybookStreamsChunksAcrossTheSleep(t *testing.T) {
	playbook := Playbook{Turns: []PlaybookTurn{{Sleep: "60ms", Stream: 3, Result: "done"}}}
	var chunks []time.Duration
	started := time.Now()
	step, err := PlaybookModel{}.Step(context.Background(), "pro", "run", []Message{{Role: RoleUser, Content: playbook.Prompt()}}, nil,
		func(string) { chunks = append(chunks, time.Since(started)) })
	require.NoError(t, err)
	require.Equal(t, "done", step.Result)
	require.Len(t, chunks, 4, "three chunks while thinking, then the answer")
	require.Less(t, chunks[0], chunks[2], "the chunks arrive over time, not all at once")
}

func TestPlaybookSaysItsTextWordByWord(t *testing.T) {
	playbook := Playbook{Turns: []PlaybookTurn{{Sleep: "30ms", Say: "Reading the  sources.", Stream: 9, Result: "done"}}}
	var said []string
	_, err := PlaybookModel{}.Step(context.Background(), "pro", "run", []Message{{Role: RoleUser, Content: playbook.Prompt()}}, nil,
		func(chunk string) { said = append(said, chunk) })
	require.NoError(t, err)
	require.Equal(t, []string{"Reading ", "the ", "sources. "}, said[:3], "the text, not filler: Say wins over Stream")
}
