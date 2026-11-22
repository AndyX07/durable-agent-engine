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

	if err := appendEvent(ctx, tx, runID, "run_submitted", map[string]string{"task_id": taskID, "goal": goal, "model_tier": "pro"}); err != nil {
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

// RecentRuns lists the newest runs first. There is no index on submitted_at:
// this sorts the whole runs table, which is fine for a demo's few hundred
// rows and would need one in front of real traffic.
func (s *Store) RecentRuns(ctx context.Context, limit int) ([]model.RunSummary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, goal, status, tokens_used, submitted_at, completed_at
		FROM runs ORDER BY submitted_at DESC, id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	runs := make([]model.RunSummary, 0, limit)
	for rows.Next() {
		var run model.RunSummary
		if err := rows.Scan(&run.ID, &run.Goal, &run.Status, &run.TokensUsed, &run.SubmittedAt, &run.CompletedAt); err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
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
