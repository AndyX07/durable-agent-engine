package notifier

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func post(t *testing.T, handler http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/notify", strings.NewReader(body)))
	return response
}

func list(t *testing.T, handler http.Handler, query string) (int, []Delivery) {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/deliveries"+query, nil))
	require.Equal(t, http.StatusOK, response.Code)
	var body struct {
		Count      int        `json:"count"`
		Deliveries []Delivery `json:"deliveries"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	return body.Count, body.Deliveries
}

func TestNotifierRecordsAndCountsEveryDelivery(t *testing.T) {
	handler := (&Server{}).Handler()
	first := post(t, handler, `{"run_id":"run-a","task_id":"t1","message":"hello"}`)
	require.Equal(t, http.StatusCreated, first.Code)
	require.JSONEq(t, `{"id":1}`, first.Body.String())
	post(t, handler, `{"run_id":"run-a","task_id":"t1","message":"hello"}`)
	post(t, handler, `{"run_id":"run-b","task_id":"t2","message":"other"}`)

	count, deliveries := list(t, handler, "")
	require.Equal(t, 3, count, "a duplicate is recorded, not hidden: counting duplicates is the point")
	require.Equal(t, "hello", deliveries[0].Message)
	count, _ = list(t, handler, "?run_id=run-a")
	require.Equal(t, 2, count)
}

func TestNotifierRejectsBadRequests(t *testing.T) {
	handler := (&Server{}).Handler()
	require.Equal(t, http.StatusBadRequest, post(t, handler, `{"message":`).Code)
	require.Equal(t, http.StatusBadRequest, post(t, handler, `{"message":"  "}`).Code)
	count, _ := list(t, handler, "")
	require.Zero(t, count)
}

func TestNotifierRecordsBeforeTheDelayedReply(t *testing.T) {
	server := &Server{Delay: time.Hour}
	handler := server.Handler()
	ctx, cancel := context.WithCancel(context.Background())
	request := httptest.NewRequest(http.MethodPost, "/notify", strings.NewReader(`{"run_id":"run-a","message":"hi"}`)).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		handler.ServeHTTP(httptest.NewRecorder(), request)
		close(done)
	}()

	require.Eventually(t, func() bool {
		count, _ := list(t, handler, "")
		return count == 1
	}, time.Second, 5*time.Millisecond, "the delivery counts while the sender is still waiting")
	cancel() // the sender gives up — or dies — before hearing back
	<-done
	count, _ := list(t, handler, "")
	require.Equal(t, 1, count, "the message stays delivered")
}
