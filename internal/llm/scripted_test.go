package llm

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScriptedReturnsConfiguredSteps(t *testing.T) {
	model := NewScripted([]Step{{Result: "first"}, {Result: "second"}}, nil)
	first, err := model.Step(context.Background(), "pro", "run-1", nil, nil, nil)
	require.NoError(t, err)
	second, err := model.Step(context.Background(), "pro", "run-1", nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "first", first.Result)
	require.Equal(t, "second", second.Result)
	require.Equal(t, 2, model.Calls())
}

func TestSpawnToolAdvertisesChildLimit(t *testing.T) {
	tool := SpawnTool(3)
	var schema struct {
		Properties struct {
			Children struct {
				MinItems int `json:"minItems"`
				MaxItems int `json:"maxItems"`
			} `json:"children"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(tool.Schema, &schema))
	require.Equal(t, 1, schema.Properties.Children.MinItems)
	require.Equal(t, 3, schema.Properties.Children.MaxItems)
}
