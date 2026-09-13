package coord

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeTaskReplayer struct {
	taskID string
	err    error
}

func (f *fakeTaskReplayer) ReplayTask(_ context.Context, taskID string) error {
	f.taskID = taskID
	return f.err
}

func TestTaskReplayHandler(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want int
	}{
		{name: "accepted", want: http.StatusAccepted},
		{name: "missing", err: store.ErrTaskNotFound, want: http.StatusNotFound},
		{name: "conflict", err: store.ErrReplayConflict, want: http.StatusConflict},
		{name: "unavailable", err: errors.New("database unavailable"), want: http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			replayer := &fakeTaskReplayer{err: test.err}
			request := httptest.NewRequest(http.MethodPost, "/tasks/task-1/replay", nil)
			request.SetPathValue("id", "task-1")
			response := httptest.NewRecorder()
			TaskReplayHandler(replayer).ServeHTTP(response, request)
			require.Equal(t, test.want, response.Code)
			require.Equal(t, "task-1", replayer.taskID)
		})
	}
}
