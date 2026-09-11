package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
)

func (s *Store) CreateRun(ctx context.Context, goal string, budget int) (model.Run, error) {
	if goal == "" {
		return model.Run{}, fmt.Errorf("goal is required")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return model.Run{}, err
	}
	defer tx.Rollback(ctx)

	runID := uuid.NewString()
	taskID := uuid.NewString()
	if _, err := tx.Exec(ctx, `INSERT INTO runs (id, goal, token_budget_total, token_budget_remaining) VALUES ($1, $2, $3, $3)`, runID, goal, budget); err != nil {
		return model.Run{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO tasks (id, run_id, prompt, status, depth, model_tier) VALUES ($1, $2, $3, 'pending', 0, 'pro')`, taskID, runID, goal); err != nil {
		return model.Run{}, err
	}

	var seq int64
	if err := tx.QueryRow(ctx, `UPDATE runs SET next_seq = next_seq + 1 WHERE id = $1 RETURNING next_seq`, runID).Scan(&seq); err != nil {
		return model.Run{}, err
	}
	payload, err := json.Marshal(map[string]string{"task_id": taskID, "goal": goal})
	if err != nil {
		return model.Run{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO events (run_id, seq, type, payload) VALUES ($1, $2, 'run_submitted', $3)`, runID, seq, payload); err != nil {
		return model.Run{}, err
	}
	dispatch, err := json.Marshal(model.Dispatch{TaskID: taskID, RunID: runID, ModelTier: "pro"})
	if err != nil {
		return model.Run{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO outbox (routing_key, task_id, payload) VALUES ('tasks.pro', $1, $2)`, taskID, dispatch); err != nil {
		return model.Run{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return model.Run{}, err
	}
	return model.Run{ID: runID}, nil
}

func (s *Store) DueOutbox(ctx context.Context, limit int) ([]model.OutboxRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, routing_key, payload FROM outbox ORDER BY id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []model.OutboxRow
	for rows.Next() {
		var row model.OutboxRow
		if err := rows.Scan(&row.ID, &row.RoutingKey, &row.Payload); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

func (s *Store) DeleteOutbox(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM outbox WHERE id = $1`, id)
	return err
}
