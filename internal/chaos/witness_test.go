//go:build chaos

package chaos

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/stretchr/testify/require"
)

// modelWitness counts the calls that actually reach the model. The journal
// replays completed steps without asking the model again, so a turn asked
// twice is visible here and nowhere else.
type modelWitness struct {
	url   string
	mu    sync.Mutex
	calls []modelCall
}

type modelCall struct {
	llm.PlaybookCallReport
	At time.Time
}

func newModelWitness(t *testing.T) *modelWitness {
	t.Helper()
	witness := &modelWitness{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report llm.PlaybookCallReport
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		witness.mu.Lock()
		witness.calls = append(witness.calls, modelCall{PlaybookCallReport: report, At: time.Now()})
		witness.mu.Unlock()
	}))
	t.Cleanup(server.Close)
	witness.url = server.URL
	return witness
}

func (w *modelWitness) forRun(runID string) []modelCall {
	w.mu.Lock()
	defer w.mu.Unlock()
	var calls []modelCall
	for _, call := range w.calls {
		if call.RunID == runID {
			calls = append(calls, call)
		}
	}
	return calls
}

// turnKey names one turn of one task, as counted by requireTurnsAsked.
func turnKey(prompt string, turn int) string {
	return fmt.Sprintf("%s/%d", llm.PlaybookKey(prompt), turn)
}

// requireTurnsAsked checks that every turn reached the model exactly once,
// except those listed with the number of times they were expected to.
func (h *harness) requireTurnsAsked(runID string, expected map[string]int) {
	h.t.Helper()
	counts := map[string]int{}
	for _, call := range h.models.forRun(runID) {
		counts[fmt.Sprintf("%s/%d", call.Key, call.Turn)]++
	}
	var wrong []string
	for key, count := range counts {
		want, ok := expected[key]
		if !ok {
			want = 1
		}
		if count != want {
			wrong = append(wrong, fmt.Sprintf("%s asked %d times, want %d", key, count, want))
		}
	}
	for key, want := range expected {
		if counts[key] == 0 && want > 0 {
			wrong = append(wrong, fmt.Sprintf("%s never asked, want %d", key, want))
		}
	}
	require.Empty(h.t, wrong, "model calls: %s", strings.Join(wrong, "; "))
}

func (h *harness) modelCallsBy(runID, worker string) int {
	count := 0
	for _, call := range h.models.forRun(runID) {
		if call.WorkerID == worker {
			count++
		}
	}
	return count
}
