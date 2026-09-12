package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

func TestSubmitAndStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/runs":
			require.Equal(t, http.MethodPost, r.Method)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"run_id":"run-1"}`))
		case "/runs/run-1":
			require.Equal(t, http.MethodGet, r.Method)
			_, _ = w.Write([]byte(`{"id":"run-1","status":"completed","task_status":"completed","result":"answer"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := server.Client()
	runID, err := submit(context.Background(), client, server.URL, "hello")
	require.NoError(t, err)
	require.Equal(t, "run-1", runID)
	view, err := status(context.Background(), client, server.URL, runID)
	require.NoError(t, err)
	require.Equal(t, model.RunCompleted, view.Status)
	require.Equal(t, "answer", view.Result)
}
