package coord

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
)

type RunCreator interface {
	CreateRun(context.Context, string, int) (model.Run, error)
}

type RunReader interface {
	RunStatus(context.Context, string) (model.RunStatusView, error)
}

func RunsHandler(runs RunCreator, budget int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		defer r.Body.Close()
		var request struct {
			Goal string `json:"goal"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&request); err != nil || strings.TrimSpace(request.Goal) == "" {
			http.Error(w, "goal is required", http.StatusBadRequest)
			return
		}
		run, err := runs.CreateRun(r.Context(), strings.TrimSpace(request.Goal), budget)
		if err != nil {
			http.Error(w, "unable to create run", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(struct {
			RunID string `json:"run_id"`
		}{RunID: run.ID}); err != nil && !errors.Is(err, context.Canceled) {
			return
		}
	})
}

type RunLister interface {
	RecentRuns(context.Context, int) ([]model.RunSummary, error)
}

const (
	defaultRunList = 20
	maxRunList     = 100
)

// RunListHandler serves GET /runs, newest first. ?limit= picks how many, up
// to maxRunList.
func RunListHandler(runs RunLister) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		limit := defaultRunList
		if value := r.URL.Query().Get("limit"); value != "" {
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed < 1 || parsed > maxRunList {
				http.Error(w, "limit must be between 1 and 100", http.StatusBadRequest)
				return
			}
			limit = parsed
		}
		list, err := runs.RecentRuns(r.Context(), limit)
		if err != nil {
			http.Error(w, "runs unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Runs []model.RunSummary `json:"runs"`
		}{Runs: list})
	})
}

func RunHandler(runs RunReader) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		runID := r.PathValue("id")
		if runID == "" {
			http.Error(w, "run ID is required", http.StatusBadRequest)
			return
		}
		view, err := runs.RunStatus(r.Context(), runID)
		if errors.Is(err, store.ErrTaskNotFound) {
			http.Error(w, "run not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, "run unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(view)
	})
}
