package llm

import (
	"context"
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
