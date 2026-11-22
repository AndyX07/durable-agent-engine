package coord

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
)

type EffectReader interface {
	RunEffects(ctx context.Context, runID string, reclaimAfter time.Duration) ([]model.Effect, error)
}

// EffectsHandler serves GET /runs/{id}/effects: the run's side-effect ledger,
// one row per tool call. reclaimAfter must be the workers' own threshold, so
// a claim reported stale is one they would also presume abandoned.
func EffectsHandler(effects EffectReader, reclaimAfter time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		list, err := effects.RunEffects(r.Context(), r.PathValue("id"), reclaimAfter)
		if errors.Is(err, store.ErrRunNotFound) {
			http.Error(w, "run not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, "effects unavailable", http.StatusServiceUnavailable)
			return
		}
		if list == nil {
			list = []model.Effect{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Effects []model.Effect `json:"effects"`
		}{Effects: list})
	})
}
