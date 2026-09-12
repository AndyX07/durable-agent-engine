package coord

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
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

func TestRunsHandlerCreatesRunAndWorkspace(t *testing.T) {
	creator := new(fakeRunCreator)
	handler := RunsHandler(creator, t.TempDir(), 123)
	request := httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(`{"goal":"  write a note  "}`))
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)
	require.Equal(t, http.StatusCreated, response.Code)
	require.Equal(t, "write a note", creator.goal)
	require.Equal(t, 123, creator.budget)
}

func TestRunsHandlerRejectsInvalidRequests(t *testing.T) {
	handler := RunsHandler(new(fakeRunCreator), t.TempDir(), 1)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/runs", strings.NewReader(`{"goal":""}`)))
	require.Equal(t, http.StatusBadRequest, response.Code)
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
