package coord

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeEffectReader struct {
	effects      []model.Effect
	err          error
	reclaimAfter time.Duration
}

func (f *fakeEffectReader) RunEffects(_ context.Context, _ string, reclaimAfter time.Duration) ([]model.Effect, error) {
	f.reclaimAfter = reclaimAfter
	return f.effects, f.err
}

func effectsRequest() *http.Request {
	request := httptest.NewRequest(http.MethodGet, "/runs/run-1/effects", nil)
	request.SetPathValue("id", "run-1")
	return request
}

func TestEffectsHandlerListsTheLedger(t *testing.T) {
	claimed := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	reader := &fakeEffectReader{effects: []model.Effect{{
		TaskID: "task-1", Step: 1, Tool: "notify", Target: "report ready", Worker: "worker-2",
		ClaimedAt: claimed, Done: true,
	}}}
	response := httptest.NewRecorder()

	EffectsHandler(reader, 2*time.Minute).ServeHTTP(response, effectsRequest())
	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"effects":[{"task_id":"task-1","step":1,"tool":"notify","target":"report ready","worker":"worker-2",
		"claimed_at":"2026-11-22T10:00:00Z","done":true,"taken_over":false,"stale":false}]}`, response.Body.String())
	require.Equal(t, 2*time.Minute, reader.reclaimAfter, "stale means what it means to the workers")
}

func TestEffectsHandlerSendsAnEmptyListNotNull(t *testing.T) {
	response := httptest.NewRecorder()
	EffectsHandler(&fakeEffectReader{}, time.Minute).ServeHTTP(response, effectsRequest())
	require.JSONEq(t, `{"effects":[]}`, response.Body.String())
}

func TestEffectsHandlerMapsStoreErrors(t *testing.T) {
	for _, test := range []struct {
		err  error
		want int
	}{
		{store.ErrRunNotFound, http.StatusNotFound},
		{errors.New("connection refused"), http.StatusServiceUnavailable},
	} {
		response := httptest.NewRecorder()
		EffectsHandler(&fakeEffectReader{err: test.err}, time.Minute).ServeHTTP(response, effectsRequest())
		require.Equal(t, test.want, response.Code, "for %v", test.err)
	}
}
