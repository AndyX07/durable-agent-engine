package coord

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

type fakeMetricsReader struct {
	runs  []model.RunTokens
	tasks []model.TaskLatency
	err   error
}

func (f fakeMetricsReader) RunTokens(context.Context) ([]model.RunTokens, error) {
	return f.runs, f.err
}
func (f fakeMetricsReader) TaskLatencies(context.Context) ([]model.TaskLatency, error) {
	return f.tasks, f.err
}

func TestMetricsHandlerWritesPrometheusText(t *testing.T) {
	handler := MetricsHandler(fakeMetricsReader{
		runs:  []model.RunTokens{{RunID: "run", Tokens: 12}},
		tasks: []model.TaskLatency{{TaskID: "task", Seconds: 1.5}},
	})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Body.String(), `dae_run_tokens_total{run_id="run"} 12`)
	require.Contains(t, response.Body.String(), `dae_task_latency_seconds{task_id="task"} 1.500000`)
}

func TestMetricsHandlerReportsUnavailableStore(t *testing.T) {
	handler := MetricsHandler(fakeMetricsReader{err: errors.New("down")})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
}
