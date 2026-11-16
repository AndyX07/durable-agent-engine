package tools

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

var notifyTask = &model.Task{ID: "task-1", RunID: runA}

func TestNotifyDeliversTheMessage(t *testing.T) {
	var received map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		require.Equal(t, "application/json", r.Header.Get("Content-Type"))
		require.NoError(t, json.NewDecoder(r.Body).Decode(&received))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":7}`))
	}))
	defer server.Close()

	result, err := NewNotify(server.URL, nil).Execute(context.Background(), notifyTask, `{"message":"report ready"}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"delivered":true,"id":7}`, string(result))
	require.Equal(t, map[string]string{"run_id": runA, "task_id": "task-1", "message": "report ready"}, received)
}

func TestNotifyIsNotIdempotent(t *testing.T) {
	require.False(t, NewNotify("http://unused", nil).Idempotent())
}

func TestNotifyReportsModelMistakesWithoutSending(t *testing.T) {
	sent := false
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { sent = true }))
	defer server.Close()
	notify := NewNotify(server.URL, nil)

	for arguments, want := range map[string]string{
		`{"message":`:     "invalid arguments",
		`{}`:              "message is required",
		`{"message":" "}`: "message is required",
		`{"message":"` + strings.Repeat("x", maxNotifyChars+1) + `"}`: "limit",
	} {
		result, err := notify.Execute(context.Background(), notifyTask, arguments)
		require.NoError(t, err)
		require.Contains(t, string(result), want)
	}
	require.False(t, sent, "a bad call never reaches the notifier")
}

func TestNotifyTreatsARefusalAsAResultForTheModel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "channel does not exist", http.StatusBadRequest)
	}))
	defer server.Close()

	result, err := NewNotify(server.URL, nil).Execute(context.Background(), notifyTask, `{"message":"hi"}`)
	require.NoError(t, err, "a 4xx means the message was refused, so nothing was delivered")
	require.Contains(t, string(result), "channel does not exist")
}

func TestNotifyKnowsWhenNothingWasSent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := server.URL
	server.Close() // connections are now refused

	_, err := NewNotify(url, nil).Execute(context.Background(), notifyTask, `{"message":"hi"}`)
	require.ErrorIs(t, err, ErrNotPerformed, "a refused connection means the message never left")

	limited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer limited.Close()
	_, err = NewNotify(limited.URL, nil).Execute(context.Background(), notifyTask, `{"message":"hi"}`)
	require.ErrorIs(t, err, ErrNotPerformed)
}

func TestNotifyTreatsAnUnclearFailureAsUnknown(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failing.Close()
	_, err := NewNotify(failing.URL, nil).Execute(context.Background(), notifyTask, `{"message":"hi"}`)
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrNotPerformed), "a server error can come after the message was handled")

	// The handler holds the reply until the test ends. It cannot wait on the
	// request context: the server only notices a client hanging up once the
	// body has been read, so that wait would never end.
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release
	}))
	defer slow.Close()
	defer close(release) // runs first, so Close is not left waiting on the handler
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = NewNotify(slow.URL, nil).Execute(ctx, notifyTask, `{"message":"hi"}`)
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrNotPerformed), "a timeout after connecting leaves delivery unknown")
}
