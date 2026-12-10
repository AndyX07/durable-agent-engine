package coord

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/stretchr/testify/require"
)

type fakeTaskReplayer struct {
	taskID   string
	estimate int
	err      error
}

func (f *fakeTaskReplayer) ReplayTask(_ context.Context, taskID string, estimate int) error {
	f.taskID, f.estimate = taskID, estimate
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
		{name: "conflict with a reason", err: fmt.Errorf("%w: its parent has already moved on", store.ErrReplayConflict), want: http.StatusConflict},
		{name: "unavailable", err: errors.New("database unavailable"), want: http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			replayer := &fakeTaskReplayer{err: test.err}
			request := httptest.NewRequest(http.MethodPost, "/tasks/task-1/replay", nil)
			request.SetPathValue("id", "task-1")
			response := httptest.NewRecorder()
			TaskReplayHandler(replayer, 100).ServeHTTP(response, request)
			require.Equal(t, test.want, response.Code)
			require.Equal(t, "task-1", replayer.taskID)
			require.Equal(t, 100, replayer.estimate, "a replayed child reserves its estimate again")
		})
	}
}
