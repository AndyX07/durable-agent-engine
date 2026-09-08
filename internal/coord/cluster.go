package coord

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

type WorkerReader interface {
	Workers(context.Context) ([]model.Worker, error)
}

// ClusterHandler serves the worker liveness view. Liveness is derived from a
// stale heartbeat rather than stored as a second, potentially divergent state.
func ClusterHandler(workers WorkerReader, heartbeat time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		items, err := workers.Workers(r.Context())
		if err != nil {
			http.Error(w, "cluster unavailable", http.StatusServiceUnavailable)
			return
		}

		cutoff := time.Now().Add(-3 * heartbeat)
		for i := range items {
			items[i].Alive = !items[i].LastHeartbeat.Before(cutoff)
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(struct {
			Workers []model.Worker `json:"workers"`
		}{Workers: items}); err != nil {
			return
		}
	})
}
