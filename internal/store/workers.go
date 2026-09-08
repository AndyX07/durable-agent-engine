package store

import (
	"context"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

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

func (s *Store) Workers(ctx context.Context) ([]model.Worker, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, tiers, in_flight, last_heartbeat
		FROM workers
		ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []model.Worker
	for rows.Next() {
		var worker model.Worker
		if err := rows.Scan(&worker.ID, &worker.Tiers, &worker.InFlight, &worker.LastHeartbeat); err != nil {
			return nil, err
		}
		workers = append(workers, worker)
	}
	return workers, rows.Err()
}
