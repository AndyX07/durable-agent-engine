package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/jackc/pgx/v5"
)

var ErrTaskNotFound = errors.New("task not found")

func (s *Store) ClaimTask(ctx context.Context, taskID, workerID string, lease time.Duration) (*model.Task, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	task := new(model.Task)
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'running', assigned_worker = $2,
			lease_expires_at = now() + $3 * interval '1 second', updated_at = now()
		WHERE id = $1 AND status = 'pending'
		RETURNING id::text, run_id::text, prompt, model_tier, attempt, status, assigned_worker, lease_expires_at`,
		taskID, workerID, lease.Seconds()).Scan(&task.ID, &task.RunID, &task.Prompt, &task.ModelTier, &task.Attempt, &task.Status, &task.AssignedTo, &task.LeaseExpiry)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var seq int64
	if err := tx.QueryRow(ctx, `UPDATE runs SET next_seq = next_seq + 1 WHERE id = $1 RETURNING next_seq`, task.RunID).Scan(&seq); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(map[string]any{"task_id": task.ID, "worker_id": workerID, "attempt": task.Attempt})
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO events (run_id, seq, type, payload) VALUES ($1, $2, 'task_started', $3)`, task.RunID, seq, payload); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return task, nil
}

func (s *Store) TaskStatus(ctx context.Context, taskID string) (model.TaskStatus, error) {
	var status model.TaskStatus
	err := s.pool.QueryRow(ctx, `SELECT status FROM tasks WHERE id = $1`, taskID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrTaskNotFound
	}
	return status, err
}

func (s *Store) HeartbeatTask(ctx context.Context, taskID, workerID string, attempt int, lease time.Duration) error {
	command, err := s.pool.Exec(ctx, `
		UPDATE tasks SET lease_expires_at = now() + $4 * interval '1 second', updated_at = now()
		WHERE id = $1 AND assigned_worker = $2 AND attempt = $3 AND status = 'running'`, taskID, workerID, attempt, lease.Seconds())
	if err != nil {
		return err
	}
	if command.RowsAffected() == 0 {
		return model.ErrFenced
	}
	return nil
}

// ApplyCompleted transitions only a currently owned task. applied=false means a
// valid stale outcome was fenced; ErrTaskNotFound identifies a poison outcome.
func (s *Store) ApplyCompleted(ctx context.Context, outcome model.Outcome) (applied bool, err error) {
	if outcome.Kind != model.OutcomeCompleted {
		return false, fmt.Errorf("unknown outcome kind %q", outcome.Kind)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var runID string
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'completed', result = $3, updated_at = now()
		WHERE id = $1 AND attempt = $2 AND status = 'running'
		RETURNING run_id::text`, outcome.TaskID, outcome.Attempt, outcome.Result).Scan(&runID)
	if errors.Is(err, pgx.ErrNoRows) {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tasks WHERE id = $1)`, outcome.TaskID).Scan(&exists); err != nil {
			return false, err
		}
		if !exists {
			return false, ErrTaskNotFound
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'completed', completed_at = now(), tokens_used = tokens_used + $2, token_budget_remaining = token_budget_remaining - $2 WHERE id = $1`, runID, outcome.Usage.Total()); err != nil {
		return false, err
	}
	for _, event := range []struct {
		kind    string
		payload map[string]any
	}{
		{"task_completed", map[string]any{"task_id": outcome.TaskID, "attempt": outcome.Attempt}},
		{"run_completed", map[string]any{"task_id": outcome.TaskID}},
	} {
		var seq int64
		if err := tx.QueryRow(ctx, `UPDATE runs SET next_seq = next_seq + 1 WHERE id = $1 RETURNING next_seq`, runID).Scan(&seq); err != nil {
			return false, err
		}
		payload, err := json.Marshal(event.payload)
		if err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO events (run_id, seq, type, payload) VALUES ($1, $2, $3, $4)`, runID, seq, event.kind, payload); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}
