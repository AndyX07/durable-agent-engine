package store_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/ledger"
	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/notifier"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
	"github.com/stretchr/testify/require"
)

func deliveryCount(server *httptest.Server) (int, error) {
	response, err := http.Get(server.URL + "/deliveries")
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	var body struct {
		Count int `json:"count"`
	}
	err = json.NewDecoder(response.Body).Decode(&body)
	return body.Count, err
}

func (f ledgerFixture) notifyRunner(t *testing.T, url, worker string) ledger.Runner {
	t.Helper()
	registry, err := tools.NewRegistry(tools.NewNotify(url, nil))
	require.NoError(t, err)
	return ledger.Runner{Store: f.db, Tools: registry, WorkerID: worker, ReclaimAfter: time.Minute, PollInterval: 50 * time.Millisecond}
}

func (f ledgerFixture) ageClaims(t *testing.T, age time.Duration) {
	t.Helper()
	_, err := f.pool.Exec(f.ctx, `UPDATE tool_calls SET claimed_at = now() - $2 * interval '1 second' WHERE task_id = $1`, f.task.ID, age.Seconds())
	require.NoError(t, err)
}

// The message reaches the notifier, then the sender dies before the reply.
// The retry cannot know the message went out, so it must refuse rather than
// send it again — and the notifier, as the independent witness, confirms one.
func TestNotifyInterruptedAfterDeliveryIsNeverSentTwice(t *testing.T) {
	f := newLedgerFixture(t)
	f.call = llm.ToolCall{ID: "call_1", Name: "notify", Arguments: `{"message":"report ready"}`}
	server := httptest.NewServer((&notifier.Server{Delay: time.Minute}).Handler())
	defer server.Close()
	url := server.URL + "/notify"

	f.crashAfterIntent(t)
	dying, die := context.WithCancel(f.ctx)
	go func() {
		// The worker is killed once the message has landed, while it waits
		// for the reply.
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if count, err := deliveryCount(server); err == nil && count == 1 {
				break
			}
		}
		die()
	}()
	_, err := f.notifyRunner(t, url, "worker-a").Run(dying, f.task, f.seq, f.call)
	require.Error(t, err, "the sender never learned the outcome")

	f.ageClaims(t, 10*time.Minute) // the dead worker's claim goes stale
	_, err = f.step(f.notifyRunner(t, url, "worker-b"))
	require.ErrorIs(t, err, model.ErrPermanent)
	count, err := deliveryCount(server)
	require.NoError(t, err)
	require.Equal(t, 1, count, "delivered exactly once")
}

// The notifier is down, so the request never left. That is known for certain,
// so the claim is released and a later retry delivers the message once.
func TestNotifyThatNeverReachedTheNotifierIsRetried(t *testing.T) {
	f := newLedgerFixture(t)
	f.call = llm.ToolCall{ID: "call_1", Name: "notify", Arguments: `{"message":"report ready"}`}
	down := httptest.NewServer(http.NotFoundHandler())
	downURL := down.URL + "/notify"
	down.Close()

	_, err := f.step(f.notifyRunner(t, downURL, "worker-a"))
	require.ErrorIs(t, err, tools.ErrNotPerformed)
	var claims int
	require.NoError(t, f.pool.QueryRow(f.ctx, `SELECT count(*) FROM tool_calls WHERE task_id = $1`, f.task.ID).Scan(&claims))
	require.Zero(t, claims, "nothing was sent, so nothing is left claimed")

	server := httptest.NewServer((&notifier.Server{}).Handler())
	defer server.Close()
	result, err := f.step(f.notifyRunner(t, server.URL+"/notify", "worker-b"))
	require.NoError(t, err)
	require.JSONEq(t, `{"id":1,"delivered":true}`, string(result))
	count, err := deliveryCount(server)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}
