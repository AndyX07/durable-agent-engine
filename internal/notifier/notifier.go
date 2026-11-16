package notifier

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
)

type Delivery struct {
	ID         int       `json:"id"`
	RunID      string    `json:"run_id"`
	TaskID     string    `json:"task_id"`
	Message    string    `json:"message"`
	ReceivedAt time.Time `json:"received_at"`
}

// Server keeps deliveries in memory, so restarting it clears them.
type Server struct {
	// Delay holds each response after the delivery is recorded. It widens the
	// window in which a sender can die after its message landed but before it
	// learned so — the window the side-effect ledger exists for.
	Delay time.Duration
	// OnDelivery, when set, observes each recorded delivery (for logging).
	OnDelivery func(Delivery)

	mu         sync.Mutex
	deliveries []Delivery
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /notify", s.notify)
	mux.HandleFunc("GET /deliveries", s.list)
	return mux
}

func (s *Server) notify(w http.ResponseWriter, r *http.Request) {
	var request struct {
		RunID   string `json:"run_id"`
		TaskID  string `json:"task_id"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&request); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(request.Message) == "" {
		http.Error(w, "message is required", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	delivery := Delivery{
		ID: len(s.deliveries) + 1, RunID: request.RunID, TaskID: request.TaskID,
		Message: request.Message, ReceivedAt: time.Now().UTC(),
	}
	s.deliveries = append(s.deliveries, delivery)
	s.mu.Unlock()
	if s.OnDelivery != nil {
		s.OnDelivery(delivery)
	}

	// The message is delivered from here on, whether or not the sender stays
	// around to hear about it.
	if s.Delay > 0 {
		timer := time.NewTimer(s.Delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]int{"id": delivery.ID})
}

// list returns every delivery, or one run's with ?run_id=, plus the count.
func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	runID := r.URL.Query().Get("run_id")
	s.mu.Lock()
	deliveries := make([]Delivery, 0, len(s.deliveries))
	for _, delivery := range s.deliveries {
		if runID == "" || delivery.RunID == runID {
			deliveries = append(deliveries, delivery)
		}
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"count": len(deliveries), "deliveries": deliveries})
}
