package coord

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

type MetricsReader interface {
	RunTokens(context.Context) ([]model.RunTokens, error)
	TaskLatencies(context.Context) ([]model.TaskLatency, error)
}

func MetricsHandler(metrics MetricsReader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		runs, err := metrics.RunTokens(r.Context())
		if err != nil {
			http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
			return
		}
		tasks, err := metrics.TaskLatencies(r.Context())
		if err != nil {
			http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
			return
		}

		var body strings.Builder
		body.WriteString("# TYPE dae_run_tokens_total gauge\n")
		for _, run := range runs {
			fmt.Fprintf(&body, "dae_run_tokens_total{run_id=%s} %d\n", strconv.Quote(run.RunID), run.Tokens)
		}
		body.WriteString("# TYPE dae_task_latency_seconds gauge\n")
		for _, task := range tasks {
			fmt.Fprintf(&body, "dae_task_latency_seconds{task_id=%s} %.6f\n", strconv.Quote(task.TaskID), task.Seconds)
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(body.String()))
	})
}
