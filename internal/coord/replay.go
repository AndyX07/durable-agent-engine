package coord

import (
	"context"
	"errors"
	"net/http"

	"github.com/AndyX07/durable-agent-engine/internal/store"
)

type TaskReplayer interface {
	ReplayTask(context.Context, string) error
}

func TaskReplayHandler(tasks TaskReplayer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		taskID := r.PathValue("id")
		if taskID == "" {
			http.Error(w, "task ID is required", http.StatusBadRequest)
			return
		}
		if err := tasks.ReplayTask(r.Context(), taskID); errors.Is(err, store.ErrTaskNotFound) {
			http.Error(w, "task not found", http.StatusNotFound)
			return
		} else if errors.Is(err, store.ErrReplayConflict) {
			http.Error(w, "task cannot be replayed", http.StatusConflict)
			return
		} else if err != nil {
			http.Error(w, "unable to replay task", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
}
