package coord

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

const tokenBuffer = 64

type EventsReader interface {
	EventsSince(context.Context, string, int64) ([]model.Event, error)
}

// EventListener rings once per committed transaction that appended events to
// a run. It carries only the run ID; the gateway always re-reads Postgres.
type EventListener interface {
	ListenRunEvents(ctx context.Context, ready func(), notify func(runID string)) error
}

type TokenSource interface {
	SubscribeTokens(ctx context.Context, onToken func(model.Token)) error
}

// Subscription is one SSE connection's view of the hub. Wake holds at most one
// pending signal, so a burst of notifications collapses into a single re-read.
// Tokens is closed when the client falls too far behind.
type Subscription struct {
	wake   chan struct{}
	tokens chan model.Token
}

func (s *Subscription) Wake() <-chan struct{}      { return s.wake }
func (s *Subscription) Tokens() <-chan model.Token { return s.tokens }

// Hub fans process-wide notifications and token chunks out to SSE
// connections. It never holds state events itself: those are always read from
// Postgres, so there is nothing here to dedupe or lose.
type Hub struct {
	mu          sync.Mutex
	subscribers map[string]map[*Subscription]struct{}
}

func NewHub() *Hub {
	return &Hub{subscribers: make(map[string]map[*Subscription]struct{})}
}

func (h *Hub) Subscribe(runID string) (*Subscription, func()) {
	sub := &Subscription{wake: make(chan struct{}, 1), tokens: make(chan model.Token, tokenBuffer)}
	h.mu.Lock()
	if h.subscribers[runID] == nil {
		h.subscribers[runID] = make(map[*Subscription]struct{})
	}
	h.subscribers[runID][sub] = struct{}{}
	h.mu.Unlock()

	var once sync.Once
	return sub, func() {
		once.Do(func() {
			h.mu.Lock()
			h.removeLocked(runID, sub)
			h.mu.Unlock()
		})
	}
}

// Notify tells every connection on runID that new events may exist.
func (h *Hub) Notify(runID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subscribers[runID] {
		wake(sub)
	}
}

// NotifyAll is used after the listener reconnects: anything committed while it
// was down produced no notification, so every connection re-reads once.
func (h *Hub) NotifyAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, subs := range h.subscribers {
		for sub := range subs {
			wake(sub)
		}
	}
}

// PublishToken drops a connection whose buffer is full rather than blocking
// the single token subscriber that serves every client.
func (h *Hub) PublishToken(token model.Token) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subscribers[token.RunID] {
		select {
		case sub.tokens <- token:
		default:
			h.removeLocked(token.RunID, sub)
		}
	}
}

func wake(sub *Subscription) {
	select {
	case sub.wake <- struct{}{}:
	default:
	}
}

func (h *Hub) removeLocked(runID string, sub *Subscription) {
	subs := h.subscribers[runID]
	if _, ok := subs[sub]; !ok {
		return
	}
	delete(subs, sub)
	close(sub.tokens)
	if len(subs) == 0 {
		delete(h.subscribers, runID)
	}
}

type Gateway struct {
	Store        EventsReader
	Hub          *Hub
	PollInterval time.Duration
	// PingInterval spaces the pings sent on a quiet stream. A client cannot
	// tell a silent stream from a dead one, such as a connection a proxy kept
	// open after the coordinator died, so it treats a few missed pings as a
	// dropped connection and reconnects.
	PingInterval time.Duration
	Logger       *log.Logger
	listening    atomic.Bool
}

func NewGateway(store EventsReader, logger *log.Logger) *Gateway {
	return &Gateway{Store: store, Hub: NewHub(), PollInterval: time.Second, PingInterval: 5 * time.Second, Logger: logger}
}

func (g *Gateway) EventsHandler() http.Handler {
	return http.HandlerFunc(g.serveEvents)
}

func (g *Gateway) serveEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	runID := r.PathValue("id")
	if runID == "" {
		http.Error(w, "run ID is required", http.StatusBadRequest)
		return
	}
	from, err := parseFrom(r.URL.Query().Get("from"))
	if err != nil {
		http.Error(w, "from must be a non-negative integer", http.StatusBadRequest)
		return
	}

	// Subscribe first. A commit that lands while EventsSince runs leaves a
	// wake signal behind, and the loop re-reads as soon as history is sent.
	sub, unsubscribe := g.Hub.Subscribe(runID)
	defer unsubscribe()
	history, err := g.Store.EventsSince(r.Context(), runID, from)
	if err != nil {
		http.Error(w, "event history unavailable", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	if !g.listening.Load() {
		if !writeSSE(w, flusher, "degraded", map[string]string{"mode": "postgres-polling"}) {
			return
		}
	}
	lastSeq := from
	if !writeEvents(w, flusher, history, &lastSeq) {
		return
	}
	// caught_up marks where replayed history ends and live delivery begins.
	// Token chunks are never replayed, so a client learns here that any task
	// already running is mid-turn: the start of its current turn is gone.
	if !writeSSE(w, flusher, "caught_up", map[string]int64{"seq": lastSeq}) {
		return
	}

	pollEvery := g.PollInterval
	if pollEvery <= 0 {
		pollEvery = time.Second
	}
	poll := time.NewTicker(pollEvery)
	defer poll.Stop()
	pingEvery := g.PingInterval
	if pingEvery <= 0 {
		pingEvery = 5 * time.Second
	}
	ping := time.NewTicker(pingEvery)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			if !writeSSE(w, flusher, "ping", struct{}{}) {
				return
			}
		case token, ok := <-sub.Tokens():
			if !ok || !writeSSE(w, flusher, "token", token) {
				return
			}
		case <-sub.Wake():
			if !g.catchUp(r.Context(), w, flusher, runID, &lastSeq) {
				return
			}
		case <-poll.C:
			// The poll is the safety net for notifications lost while the
			// listener reconnects, and the whole mechanism while it is down.
			if !g.catchUp(r.Context(), w, flusher, runID, &lastSeq) {
				return
			}
		}
	}
}

// catchUp sends every event after lastSeq. Only a failed client write ends the
// stream; a failed read is retried on the next wake or poll.
func (g *Gateway) catchUp(ctx context.Context, w http.ResponseWriter, flusher http.Flusher, runID string, lastSeq *int64) bool {
	events, err := g.Store.EventsSince(ctx, runID, *lastSeq)
	if err != nil {
		g.logf("read SSE history for run %s: %v", runID, err)
		return true
	}
	return writeEvents(w, flusher, events, lastSeq)
}

func writeEvents(w http.ResponseWriter, flusher http.Flusher, events []model.Event, lastSeq *int64) bool {
	for _, event := range events {
		if event.Seq <= *lastSeq {
			continue
		}
		if !writeSSE(w, flusher, "state", event) {
			return false
		}
		*lastSeq = event.Seq
	}
	return true
}

// ListenEvents keeps the Postgres notification listener connected. While it
// is down, SSE connections fall back to their poll.
func (g *Gateway) ListenEvents(ctx context.Context, listener EventListener) {
	for {
		err := listener.ListenRunEvents(ctx, func() {
			g.listening.Store(true)
			g.Hub.NotifyAll()
		}, g.Hub.Notify)
		g.listening.Store(false)
		if ctx.Err() != nil {
			return
		}
		g.logf("listen for run events: %v", err)
		if !wait(ctx, time.Second) {
			return
		}
	}
}

// ConsumeTokens keeps one process-wide token subscription and fans chunks out
// through the hub. Chunks published while it reconnects are lost by design.
func (g *Gateway) ConsumeTokens(ctx context.Context, source TokenSource) {
	for {
		err := source.SubscribeTokens(ctx, g.Hub.PublishToken)
		if ctx.Err() != nil {
			return
		}
		g.logf("subscribe to model tokens: %v", err)
		if !wait(ctx, time.Second) {
			return
		}
	}
}

func parseFrom(value string) (int64, error) {
	if value == "" {
		return 0, nil
	}
	from, err := strconv.ParseInt(value, 10, 64)
	if err != nil || from < 0 {
		return 0, strconv.ErrSyntax
	}
	return from, nil
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, name string, value any) bool {
	data, err := json.Marshal(value)
	if err != nil {
		return false
	}
	if _, err := w.Write([]byte("event: " + name + "\ndata: " + string(data) + "\n\n")); err != nil {
		return false
	}
	flusher.Flush()
	return true
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (g *Gateway) logf(format string, args ...any) {
	if g.Logger != nil {
		g.Logger.Printf(format, args...)
	}
}
