package coord

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

// memoryEventReader stands in for the events table. When gate is set, the
// first read snapshots history and then blocks, modelling a commit that lands
// while the handler's history query is in flight.
type memoryEventReader struct {
	mu      sync.Mutex
	events  []model.Event
	gate    chan struct{}
	started chan struct{}
}

func (r *memoryEventReader) EventsSince(_ context.Context, _ string, from int64) ([]model.Event, error) {
	r.mu.Lock()
	var events []model.Event
	for _, event := range r.events {
		if event.Seq > from {
			events = append(events, event)
		}
	}
	gate := r.gate
	r.gate = nil
	r.mu.Unlock()
	if gate != nil {
		close(r.started)
		<-gate
	}
	return events, nil
}

func (r *memoryEventReader) append(event model.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

type sseRecorder struct {
	header  http.Header
	mu      sync.Mutex
	body    bytes.Buffer
	flushed chan struct{}
}

func newSSERecorder() *sseRecorder {
	return &sseRecorder{header: make(http.Header), flushed: make(chan struct{}, 8)}
}
func (r *sseRecorder) Header() http.Header { return r.header }
func (r *sseRecorder) WriteHeader(int)     {}
func (r *sseRecorder) Write(body []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.body.Write(body)
}
func (r *sseRecorder) Flush() {
	select {
	case r.flushed <- struct{}{}:
	default:
	}
}
func (r *sseRecorder) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.body.String()
}

// serve runs the handler until the returned stop function is called.
func serve(t *testing.T, gateway *Gateway, target string) (*sseRecorder, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	request := httptest.NewRequest(http.MethodGet, target, nil).WithContext(ctx)
	request.SetPathValue("id", "run")
	response := newSSERecorder()
	done := make(chan struct{})
	go func() {
		gateway.EventsHandler().ServeHTTP(response, request)
		close(done)
	}()
	return response, func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("SSE handler did not stop")
		}
	}
}

func TestEventsHandlerCatchesCommitDuringHistoryQuery(t *testing.T) {
	gate := make(chan struct{})
	reader := &memoryEventReader{
		events: []model.Event{{ID: 1, RunID: "run", Seq: 1, Type: "run_submitted"}},
		gate:   gate, started: make(chan struct{}),
	}
	gateway := NewGateway(reader, nil)
	gateway.listening.Store(true)
	gateway.PollInterval = time.Hour // prove the notification, not the poll, delivers seq 2
	response, stop := serve(t, gateway, "/runs/run/events?from=0")

	<-reader.started // subscribed, and history was read before seq 2 existed
	reader.append(model.Event{ID: 2, RunID: "run", Seq: 2, Type: "task_started"})
	gateway.Hub.Notify("run")
	close(gate)
	<-response.flushed
	<-response.flushed
	stop()

	body := response.String()
	first := strings.Index(body, `"seq":1`)
	second := strings.Index(body, `"seq":2`)
	require.GreaterOrEqual(t, first, 0)
	require.Greater(t, second, first)
	require.NotContains(t, body, "event: degraded")
}

func TestEventsHandlerRejectsInvalidFrom(t *testing.T) {
	gateway := NewGateway(&memoryEventReader{}, nil)
	request := httptest.NewRequest(http.MethodGet, "/runs/run/events?from=-1", nil)
	request.SetPathValue("id", "run")
	response := httptest.NewRecorder()
	gateway.EventsHandler().ServeHTTP(response, request)
	require.Equal(t, http.StatusBadRequest, response.Code)
}

func TestEventsHandlerReconnectFromSequenceSkipsAlreadySeenHistory(t *testing.T) {
	reader := &memoryEventReader{events: []model.Event{
		{ID: 1, RunID: "run", Seq: 1, Type: "run_submitted"},
		{ID: 2, RunID: "run", Seq: 2, Type: "task_started"},
	}}
	gateway := NewGateway(reader, nil)
	gateway.listening.Store(true)
	response, stop := serve(t, gateway, "/runs/run/events?from=1")
	<-response.flushed
	stop()
	require.NotContains(t, response.String(), `"seq":1`)
	require.Contains(t, response.String(), `"seq":2`)
}

func TestEventsHandlerSendsEachEventOnceAcrossRepeatedNotifications(t *testing.T) {
	reader := &memoryEventReader{}
	gateway := NewGateway(reader, nil)
	gateway.listening.Store(true)
	gateway.PollInterval = 5 * time.Millisecond // let the poll overlap the notifications
	response, stop := serve(t, gateway, "/runs/run/events")

	reader.append(model.Event{ID: 1, RunID: "run", Seq: 1, Type: "run_submitted"})
	for range 5 {
		gateway.Hub.Notify("run")
	}
	<-response.flushed
	time.Sleep(30 * time.Millisecond)
	stop()
	require.Equal(t, 1, strings.Count(response.String(), `"seq":1`))
}

func TestEventsHandlerFallsBackToPollingWhenListenerIsDown(t *testing.T) {
	reader := &memoryEventReader{}
	gateway := NewGateway(reader, nil) // no listener has connected
	gateway.PollInterval = 5 * time.Millisecond
	response, stop := serve(t, gateway, "/runs/run/events")

	<-response.flushed // degraded status was sent
	reader.append(model.Event{ID: 1, RunID: "run", Seq: 1, Type: "run_submitted"})
	<-response.flushed // durable event arrived through polling, with no notification
	stop()
	require.Contains(t, response.String(), "event: degraded")
	require.Contains(t, response.String(), `"seq":1`)
}

func TestEventsHandlerStreamsTokensSeparatelyFromState(t *testing.T) {
	gateway := NewGateway(&memoryEventReader{}, nil)
	gateway.listening.Store(true)
	response, stop := serve(t, gateway, "/runs/run/events")

	require.Eventually(t, func() bool {
		gateway.Hub.mu.Lock()
		defer gateway.Hub.mu.Unlock()
		return len(gateway.Hub.subscribers["run"]) == 1
	}, time.Second, time.Millisecond)
	gateway.Hub.PublishToken(model.Token{RunID: "run", TaskID: "task", Chunk: "hel"})
	<-response.flushed
	stop()
	require.Contains(t, response.String(), "event: token\ndata: {\"run_id\":\"run\",\"task_id\":\"task\",\"chunk\":\"hel\"}")
}

func TestHubDeliversDuplicateTokensAndCoalescesWakes(t *testing.T) {
	hub := NewHub()
	sub, unsubscribe := hub.Subscribe("run")
	defer unsubscribe()
	hub.Notify("run")
	hub.Notify("run")
	hub.PublishToken(model.Token{RunID: "run", TaskID: "task", Chunk: "a"})
	hub.PublishToken(model.Token{RunID: "run", TaskID: "task", Chunk: "a"})

	require.Len(t, sub.Tokens(), 2) // chunks have no seq, so nothing dedupes them
	require.Len(t, sub.Wake(), 1)   // a burst of commits becomes one re-read
}

func TestHubRoutesByRunAndReachesEveryClient(t *testing.T) {
	hub := NewHub()
	other, closeOther := hub.Subscribe("other")
	clientOne, closeOne := hub.Subscribe("run")
	clientTwo, closeTwo := hub.Subscribe("run")
	defer closeOther()
	defer closeOne()
	defer closeTwo()

	hub.Notify("run")
	hub.PublishToken(model.Token{RunID: "run", TaskID: "task", Chunk: "a"})

	require.Len(t, other.Wake(), 0)
	require.Len(t, other.Tokens(), 0)
	for _, client := range []*Subscription{clientOne, clientTwo} {
		require.Len(t, client.Wake(), 1)
		require.Len(t, client.Tokens(), 1)
	}

	hub.NotifyAll()
	require.Len(t, other.Wake(), 1)
}

func TestHubDropsClientThatFallsBehindOnTokens(t *testing.T) {
	hub := NewHub()
	slow, unsubscribe := hub.Subscribe("run")
	defer unsubscribe()
	for range tokenBuffer + 1 {
		hub.PublishToken(model.Token{RunID: "run", TaskID: "task", Chunk: "a"})
	}

	drained := 0
	for range slow.Tokens() {
		drained++
	}
	require.Equal(t, tokenBuffer, drained) // channel was closed after the buffer filled
	hub.mu.Lock()
	defer hub.mu.Unlock()
	require.Empty(t, hub.subscribers)
}
