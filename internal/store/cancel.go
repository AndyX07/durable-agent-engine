package store

import (
	"context"
	"errors"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	ErrRunNotFound = errors.New("run not found")
	ErrRunFinished = errors.New("run has already finished")
)

// CancelRun stops a run. Every task that has not finished is cancelled in one
// transaction, together with the run's own status, the events that announce
// it, and the dispatches not yet published. It returns how many tasks it
// cancelled.
//
// Nothing is sent to the workers. A worker running one of these tasks finds
// out the way a worker whose lease was taken over finds out: its next
// heartbeat, or the journal guard before its next step, matches no row, so it
// abandons the attempt without reporting. A dispatch already in the queue is
// claimed by nobody, because a claim needs the task to be pending.
//
// Side effects already made stay made. Cancelling stops work; it does not
// undo it.
func (s *Store) CancelRun(ctx context.Context, runID string, estimate int) (int, error) {
	if _, err := uuid.Parse(runID); err != nil {
		return 0, ErrRunNotFound
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	// Read without a lock: the lock order is tasks before runs, so the run row
	// is locked last, after its tasks.
	var status model.RunStatus
	err = tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrRunNotFound
	}
	if err != nil {
		return 0, err
	}
	if status != model.RunActive {
		return 0, ErrRunFinished
	}

	// Each pass sees only tasks committed before it began. A spawn that
	// commits while the first pass waits for its parent's lock creates
	// children that pass cannot see, so passes repeat until one finds nothing.
	// That ends quickly: once a task is cancelled here, no spawn can add
	// children under it, because a spawn needs its parent to be running.
	var cancelled []cancelledTask
	for {
		batch, err := cancelUnfinished(ctx, tx, runID)
		if err != nil {
			return 0, err
		}
		if len(batch) == 0 {
			break
		}
		cancelled = append(cancelled, batch...)
	}

	ids := make([]string, 0, len(cancelled))
	reserved := 0
	for _, task := range cancelled {
		ids = append(ids, task.id)
		// Every child's estimate was reserved when it was spawned and is
		// returned when it finishes. These will never finish, so return it now.
		if task.child {
			reserved += estimate
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE task_id = ANY($1::uuid[])`, ids); err != nil {
		return 0, err
	}
	command, err := tx.Exec(ctx, `
		UPDATE runs SET status = 'cancelled', completed_at = now(),
			token_budget_remaining = token_budget_remaining + $2
		WHERE id = $1 AND status = 'active'`, runID, reserved)
	if err != nil {
		return 0, err
	}
	if command.RowsAffected() != 1 {
		// The root finished between the check above and the passes, so there
		// was nothing left to cancel it from.
		return 0, ErrRunFinished
	}
	for _, task := range cancelled {
		if err := appendEvent(ctx, tx, runID, "task_cancelled", map[string]any{"task_id": task.id, "attempt": task.attempt}); err != nil {
			return 0, err
		}
	}
	if err := appendEvent(ctx, tx, runID, "run_cancelled", map[string]any{"tasks": len(cancelled)}); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(cancelled), nil
}

type cancelledTask struct {
	id      string
	attempt int
	child   bool
}

// cancelUnfinished cancels the run's unfinished tasks that this statement can
// see. It locks children before their parents, the order every other
// transaction takes them in: an applier holding a finished child's lock goes
// on to lock its parent, and taking the parent first here would deadlock
// with it.
func cancelUnfinished(ctx context.Context, tx pgx.Tx, runID string) ([]cancelledTask, error) {
	rows, err := tx.Query(ctx, `
		WITH doomed AS (
			SELECT id FROM tasks
			WHERE run_id = $1 AND status IN ('pending', 'running', 'blocked')
			ORDER BY depth DESC, id
			FOR UPDATE
		)
		UPDATE tasks t
		SET status = 'cancelled', error = 'run cancelled',
			assigned_worker = NULL, lease_expires_at = NULL, updated_at = now()
		FROM doomed
		WHERE t.id = doomed.id
		RETURNING t.id::text, t.attempt, t.parent_id IS NOT NULL`, runID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (cancelledTask, error) {
		var task cancelledTask
		err := row.Scan(&task.id, &task.attempt, &task.child)
		return task, err
	})
}
