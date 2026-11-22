package coord

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

// inspectTimeout bounds each optional read, so a backend that is down makes
// the view report it as unavailable rather than making the request hang.
const inspectTimeout = time.Second

type WorkerReader interface {
	Workers(context.Context) ([]model.Worker, error)
}

type QueueInspector interface {
	QueueDepths(context.Context) (map[string]model.QueueDepth, error)
}

type PermitReader interface {
	Usage(context.Context) (map[string]model.PermitUsage, error)
}

// Cluster is the GET /cluster view. Workers come from Postgres and are
// required; queue depths (RabbitMQ) and permits (Redis) are optional, and each
// degrades on its own: with RabbitMQ down the view still lists the workers and
// says the queues are unavailable, the way the system itself keeps going.
type Cluster struct {
	Workers   WorkerReader
	Heartbeat time.Duration
	Queues    QueueInspector // nil leaves queues out
	Permits   PermitReader   // nil leaves semaphores out
}

type clusterView struct {
	Workers     []model.Worker               `json:"workers"`
	Queues      map[string]model.QueueDepth  `json:"queues,omitempty"`
	Semaphores  map[string]model.PermitUsage `json:"semaphores,omitempty"`
	Unavailable map[string]string            `json:"unavailable,omitempty"`
}

// ClusterHandler serves the cluster view. Liveness is derived from a stale
// heartbeat rather than stored as a second, potentially divergent state.
func ClusterHandler(cluster Cluster) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		workers, err := cluster.Workers.Workers(r.Context())
		if err != nil {
			http.Error(w, "cluster unavailable", http.StatusServiceUnavailable)
			return
		}
		cutoff := time.Now().Add(-3 * cluster.Heartbeat)
		for i := range workers {
			workers[i].Alive = !workers[i].LastHeartbeat.Before(cutoff)
		}
		view := clusterView{Workers: workers}
		if view.Workers == nil {
			view.Workers = []model.Worker{}
		}

		unavailable := map[string]string{}
		if cluster.Queues != nil {
			ctx, cancel := context.WithTimeout(r.Context(), inspectTimeout)
			view.Queues, err = cluster.Queues.QueueDepths(ctx)
			cancel()
			if err != nil {
				unavailable["queues"] = err.Error()
			}
		}
		if cluster.Permits != nil {
			ctx, cancel := context.WithTimeout(r.Context(), inspectTimeout)
			view.Semaphores, err = cluster.Permits.Usage(ctx)
			cancel()
			if err != nil {
				unavailable["semaphores"] = err.Error()
			}
		}
		if len(unavailable) > 0 {
			view.Unavailable = unavailable
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(view)
	})
}
