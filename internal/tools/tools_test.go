package tools

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

type echoTool struct{ name string }

func (e echoTool) Spec() llm.ToolSpec {
	return llm.ToolSpec{Name: e.name, Description: "echo", Schema: json.RawMessage(`{"type":"object"}`)}
}
func (echoTool) Idempotent() bool { return true }
func (echoTool) Execute(_ context.Context, _ *model.Task, arguments string) (json.RawMessage, error) {
	var args struct {
		Text string `json:"text"`
	}
	if err := DecodeArguments(arguments, &args); err != nil {
		return ErrorResult("invalid arguments: " + err.Error()), nil
	}
	return json.Marshal(map[string]string{"echo": args.Text})
}

func TestRegistryKeepsSpecOrder(t *testing.T) {
	registry, err := NewRegistry(echoTool{name: "b"}, echoTool{name: "a"})
	require.NoError(t, err)
	specs := registry.Specs()
	require.Equal(t, "b", specs[0].Name)
	require.Equal(t, "a", specs[1].Name)
}

func TestRegistryRejectsDuplicateAndReservedNames(t *testing.T) {
	_, err := NewRegistry(echoTool{name: "a"}, echoTool{name: "a"})
	require.Error(t, err)
	_, err = NewRegistry(echoTool{name: llm.SpawnName})
	require.Error(t, err)
}

func TestRegistryLooksUpTools(t *testing.T) {
	registry, err := NewRegistry(echoTool{name: "echo"})
	require.NoError(t, err)
	tool, ok := registry.Lookup("echo")
	require.True(t, ok)
	result, err := tool.Execute(context.Background(), &model.Task{}, `{"text":"hi"}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"echo":"hi"}`, string(result))

	_, ok = registry.Lookup("missing")
	require.False(t, ok)
}

func TestToolReportsBadArgumentsAsResults(t *testing.T) {
	tool := echoTool{name: "echo"}
	result, err := tool.Execute(context.Background(), &model.Task{}, `{"text":`)
	require.NoError(t, err, "malformed arguments are the model's mistake, not a task failure")
	require.Contains(t, string(result), "invalid arguments")

	result, err = tool.Execute(context.Background(), &model.Task{}, "")
	require.NoError(t, err, "an empty argument string is treated as {}")
	require.JSONEq(t, `{"echo":""}`, string(result))
}
