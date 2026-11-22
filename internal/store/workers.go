package store

import (
	"context"
	"encoding/json"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

// WorkerControlChannel carries dev-only commands to worker processes, such as
// the web UI's kill button. Like run events, it rides on LISTEN/NOTIFY: no
// new dependency, and it works whenever the database does.
const WorkerControlChannel = "worker_control"

func (s *Store) UpsertWorker(ctx context.Context, id string, tiers []string, inFlight int) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO workers (id, tiers, in_flight, last_heartbeat)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (id) DO UPDATE
		SET tiers = EXCLUDED.tiers,
		    in_flight = EXCLUDED.in_flight,
		    last_heartbeat = now()`, id, tiers, inFlight)
	return err
}

// Workers lists every registered worker with the tasks it holds a lease on.
// A worker that died keeps its tasks here until their leases expire and the
// reaper takes them back.
func (s *Store) Workers(ctx context.Context) ([]model.Worker, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT w.id, w.tiers, w.in_flight, w.last_heartbeat,
			coalesce(json_agg(json_build_object('task_id', t.id, 'run_id', t.run_id, 'attempt', t.attempt)
				ORDER BY t.updated_at) FILTER (WHERE t.id IS NOT NULL), '[]')
		FROM workers w
		LEFT JOIN tasks t ON t.assigned_worker = w.id AND t.status = 'running'
		GROUP BY w.id
		ORDER BY w.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []model.Worker
	for rows.Next() {
		var worker model.Worker
		var tasks []byte
		if err := rows.Scan(&worker.ID, &worker.Tiers, &worker.InFlight, &worker.LastHeartbeat, &tasks); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(tasks, &worker.Tasks); err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}

// SendWorkerCommand notifies every listening worker; only the one named acts.
// Delivery is not guaranteed: a worker that is not listening never hears it.
func (s *Store) SendWorkerCommand(ctx context.Context, command model.WorkerCommand) error {
	payload, err := json.Marshal(command)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `SELECT pg_notify($1, $2)`, WorkerControlChannel, string(payload))
	return err
}

// ListenWorkerCommands calls handle with each command sent on the control
// channel, until the connection fails or ctx ends.
func (s *Store) ListenWorkerCommands(ctx context.Context, ready func(), handle func(model.WorkerCommand)) error {
	return s.listen(ctx, WorkerControlChannel, ready, func(payload string) {
		var command model.WorkerCommand
		if json.Unmarshal([]byte(payload), &command) == nil {
			handle(command)
		}
	})
}
