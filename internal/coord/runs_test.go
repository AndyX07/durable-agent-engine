package coord

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeRunCreator struct {
	goal   string
	budget int
	err    error
}

type fakeRunReader struct {
	view model.RunStatusView
	err  error
}

func (f fakeRunReader) RunStatus(context.Context, string) (model.RunStatusView, error) {
	return f.view, f.err
}

func (f *fakeRunCreator) CreateRun(_ context.Context, goal string, budget int) (model.Run, error) {
	f.goal, f.budget = goal, budget
	return model.Run{ID: "run-1"}, f.err
}

func TestRunsHandlerCreatesRun(t *testing.T) {
	creator := new(fakeRunCreator)
	handler := RunsHandler(creator, 123)
	request := httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(`{"goal":"  write a note  "}`))
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)
	require.Equal(t, http.StatusCreated, response.Code)
	require.Equal(t, "write a note", creator.goal)
	require.Equal(t, 123, creator.budget)
}

func TestRunsHandlerRejectsInvalidRequests(t *testing.T) {
	handler := RunsHandler(new(fakeRunCreator), 1)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(`{"goal":""}`)))
	require.Equal(t, http.StatusBadRequest, response.Code)
}

type fakeRunLister struct {
	limit int
	runs  []model.RunSummary
	err   error
}

func (f *fakeRunLister) RecentRuns(_ context.Context, limit int) ([]model.RunSummary, error) {
	f.limit = limit
	return f.runs, f.err
}

func TestRunListHandlerListsRecentRuns(t *testing.T) {
	submitted := time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)
	lister := &fakeRunLister{runs: []model.RunSummary{
		{ID: "run-2", Goal: "second", Status: model.RunActive, SubmittedAt: submitted},
	}}
	response := httptest.NewRecorder()
	RunListHandler(lister).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/runs", nil))
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, 20, lister.limit, "default page size")
	require.JSONEq(t, `{"runs":[{"id":"run-2","goal":"second","status":"active","tokens_used":0,"submitted_at":"2026-11-18T09:00:00Z"}]}`,
		response.Body.String())

	response = httptest.NewRecorder()
	RunListHandler(lister).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/runs?limit=5", nil))
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, 5, lister.limit)
}

func TestRunListHandlerRejectsBadLimitsAndReportsStoreErrors(t *testing.T) {
	for _, limit := range []string{"0", "101", "ten"} {
		response := httptest.NewRecorder()
		RunListHandler(&fakeRunLister{}).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/runs?limit="+limit, nil))
		require.Equal(t, http.StatusBadRequest, response.Code, "limit=%s", limit)
	}
	response := httptest.NewRecorder()
	RunListHandler(&fakeRunLister{err: errors.New("database down")}).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/runs", nil))
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
}

func TestRunHandlerReturnsPersistedRunStatus(t *testing.T) {
	handler := RunHandler(fakeRunReader{view: model.RunStatusView{
		ID: "run-1", Status: model.RunCompleted, TaskStatus: model.StatusCompleted, Result: "answer",
	}})
	request := httptest.NewRequest(http.MethodGet, "/runs/run-1", nil)
	request.SetPathValue("id", "run-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"id":"run-1","status":"completed","task_status":"completed","result":"answer"}`, response.Body.String())
}

type fakeRunCanceller struct {
	runID    string
	estimate int
	err      error
}

func (f *fakeRunCanceller) CancelRun(_ context.Context, runID string, estimate int) (int, error) {
	f.runID, f.estimate = runID, estimate
	return 3, f.err
}

func cancelRequest(runID string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, "/runs/"+runID+"/cancel", nil)
	request.SetPathValue("id", runID)
	return request
}

func TestCancelHandlerCancelsTheRun(t *testing.T) {
	runs := new(fakeRunCanceller)
	response := httptest.NewRecorder()

	CancelHandler(runs, 100).ServeHTTP(response, cancelRequest("run-1"))
	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"run_id":"run-1","cancelled_tasks":3}`, response.Body.String())
	require.Equal(t, "run-1", runs.runID)
	require.Equal(t, 100, runs.estimate, "the estimate each spawned child reserved is handed back")
}

func TestCancelHandlerMapsStoreErrors(t *testing.T) {
	for _, test := range []struct {
		err  error
		want int
	}{
		{store.ErrRunNotFound, http.StatusNotFound},
		{store.ErrRunFinished, http.StatusConflict},
		{errors.New("connection refused"), http.StatusServiceUnavailable},
	} {
		response := httptest.NewRecorder()
		CancelHandler(&fakeRunCanceller{err: test.err}, 100).ServeHTTP(response, cancelRequest("run-1"))
		require.Equal(t, test.want, response.Code, "for %v", test.err)
	}
}
