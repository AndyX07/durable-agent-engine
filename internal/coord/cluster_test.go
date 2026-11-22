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

type fakeQueues struct {
	depths map[string]model.QueueDepth
	err    error
}

func (f fakeQueues) QueueDepths(context.Context) (map[string]model.QueueDepth, error) {
	return f.depths, f.err
}

type fakePermits struct {
	usage map[string]model.PermitUsage
	err   error
}

func (f fakePermits) Usage(context.Context) (map[string]model.PermitUsage, error) {
	return f.usage, f.err
}

// hangingPermits stands in for a backend that never answers.
type hangingPermits struct{}

func (hangingPermits) Usage(ctx context.Context) (map[string]model.PermitUsage, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func getCluster(t *testing.T, cluster Cluster) (int, map[string]json.RawMessage) {
	t.Helper()
	response := httptest.NewRecorder()
	ClusterHandler(cluster).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/cluster", nil))
	var body map[string]json.RawMessage
	if response.Code == http.StatusOK {
		require.NoError(t, json.NewDecoder(response.Body).Decode(&body))
	}
	return response.Code, body
}

func TestClusterHandlerDerivesLiveness(t *testing.T) {
	now := time.Now()
	code, body := getCluster(t, Cluster{Heartbeat: 20 * time.Second, Workers: fakeWorkers{items: []model.Worker{
		{ID: "live", LastHeartbeat: now.Add(-30 * time.Second)},
		{ID: "dead", LastHeartbeat: now.Add(-90 * time.Second)},
	}}})

	require.Equal(t, http.StatusOK, code)
	var workers []model.Worker
	require.NoError(t, json.Unmarshal(body["workers"], &workers))
	require.True(t, workers[0].Alive)
	require.False(t, workers[1].Alive)
	require.NotContains(t, body, "queues", "no inspector configured, so no section")
	require.NotContains(t, body, "unavailable")
}

func TestClusterHandlerHandlesMethodAndStoreErrors(t *testing.T) {
	handler := ClusterHandler(Cluster{Workers: fakeWorkers{err: errors.New("database down")}, Heartbeat: time.Second})

	methodResponse := httptest.NewRecorder()
	handler.ServeHTTP(methodResponse, httptest.NewRequest(http.MethodPost, "/cluster", nil))
	require.Equal(t, http.StatusMethodNotAllowed, methodResponse.Code)

	storeResponse := httptest.NewRecorder()
	handler.ServeHTTP(storeResponse, httptest.NewRequest(http.MethodGet, "/cluster", nil))
	require.Equal(t, http.StatusServiceUnavailable, storeResponse.Code)
}

func TestClusterHandlerReportsQueuesAndPermits(t *testing.T) {
	code, body := getCluster(t, Cluster{
		Workers: fakeWorkers{}, Heartbeat: time.Second,
		Queues:  fakeQueues{depths: map[string]model.QueueDepth{"tasks.pro": {Ready: 3, Consumers: 4}}},
		Permits: fakePermits{usage: map[string]model.PermitUsage{"pro": {Held: 2, Limit: 8}}},
	})
	require.Equal(t, http.StatusOK, code)
	require.JSONEq(t, `[]`, string(body["workers"]), "an empty cluster is a list, not null")
	require.JSONEq(t, `{"tasks.pro":{"ready":3,"consumers":4}}`, string(body["queues"]))
	require.JSONEq(t, `{"pro":{"held":2,"limit":8}}`, string(body["semaphores"]))
	require.NotContains(t, body, "unavailable")
}

// A backend that is down, or one that hangs, costs only its own section.
func TestClusterHandlerDegradesOneSectionAtATime(t *testing.T) {
	started := time.Now()
	code, body := getCluster(t, Cluster{
		Workers: fakeWorkers{items: []model.Worker{{ID: "w1", LastHeartbeat: time.Now()}}}, Heartbeat: time.Second,
		Queues:  fakeQueues{err: errors.New("broker connection is down; reconnecting")},
		Permits: hangingPermits{},
	})
	require.Equal(t, http.StatusOK, code)
	require.Less(t, time.Since(started), 3*inspectTimeout, "a hanging backend is cut off")

	var workers []model.Worker
	require.NoError(t, json.Unmarshal(body["workers"], &workers))
	require.Len(t, workers, 1, "the workers are still listed")
	require.NotContains(t, body, "queues")
	require.NotContains(t, body, "semaphores")
	var unavailable map[string]string
	require.NoError(t, json.Unmarshal(body["unavailable"], &unavailable))
	require.Equal(t, "broker connection is down; reconnecting", unavailable["queues"])
	require.Contains(t, unavailable["semaphores"], "deadline exceeded")
}
