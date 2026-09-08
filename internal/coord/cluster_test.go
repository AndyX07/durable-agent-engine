package coord

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

type fakeWorkers struct {
	items []model.Worker
	err   error
}

func (f fakeWorkers) Workers(context.Context) ([]model.Worker, error) {
	return f.items, f.err
}

func TestClusterHandlerDerivesLiveness(t *testing.T) {
	now := time.Now()
	handler := ClusterHandler(fakeWorkers{items: []model.Worker{
		{ID: "live", LastHeartbeat: now.Add(-30 * time.Second)},
		{ID: "dead", LastHeartbeat: now.Add(-90 * time.Second)},
	}}, 20*time.Second)

	request := httptest.NewRequest(http.MethodGet, "/cluster", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	var body struct {
		Workers []model.Worker `json:"workers"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&body))
	require.True(t, body.Workers[0].Alive)
	require.False(t, body.Workers[1].Alive)
}

func TestClusterHandlerHandlesMethodAndStoreErrors(t *testing.T) {
	handler := ClusterHandler(fakeWorkers{err: errors.New("database down")}, time.Second)

	methodRequest := httptest.NewRequest(http.MethodPost, "/cluster", nil)
	methodResponse := httptest.NewRecorder()
	handler.ServeHTTP(methodResponse, methodRequest)
	require.Equal(t, http.StatusMethodNotAllowed, methodResponse.Code)

	storeRequest := httptest.NewRequest(http.MethodGet, "/cluster", nil)
	storeResponse := httptest.NewRecorder()
	handler.ServeHTTP(storeResponse, storeRequest)
	require.Equal(t, http.StatusServiceUnavailable, storeResponse.Code)
}
