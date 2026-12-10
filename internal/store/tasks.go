package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/crashpoint"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	ErrTaskNotFound   = errors.New("task not found")
	ErrReplayConflict = errors.New("task cannot be replayed")
)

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
		RETURNING id::text, run_id::text, prompt, model_tier, depth, attempt, status, assigned_worker, lease_expires_at`,
		taskID, workerID, lease.Seconds()).Scan(&task.ID, &task.RunID, &task.Prompt, &task.ModelTier, &task.Depth, &task.Attempt, &task.Status, &task.AssignedTo, &task.LeaseExpiry)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	// Steps that already have a result will be replayed from the journal
	// instead of run again: after a crash, and for a parent resuming after
	// fan-in. Reported so a viewer can tell a resumed task from a fresh one.
	var journaled int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM task_events WHERE task_id = $1 AND result IS NOT NULL`, task.ID).Scan(&journaled); err != nil {
		return nil, err
	}
	if err := appendEvent(ctx, tx, task.RunID, "task_started", map[string]any{
		"task_id": task.ID, "worker_id": workerID, "attempt": task.Attempt, "journaled_steps": journaled,
	}); err != nil {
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

// ReplayTask starts a dead task over with an empty journal. It is deliberately
// distinct from automatic retry: retries preserve the journal and resume the
// same path, while replay permits the model to make new decisions.
//
// estimate is the token reservation each spawned child holds; a replayed
// child takes it again, since its death returned it.
func (s *Store) ReplayTask(ctx context.Context, taskID string, estimate int) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var task queuedTask
	var status model.TaskStatus
	var runStatus model.RunStatus
	var root bool
	err = tx.QueryRow(ctx, `
		SELECT t.id::text, t.run_id::text, t.model_tier, t.status, t.parent_id IS NULL, r.status
		FROM tasks t JOIN runs r ON r.id = t.run_id
		WHERE t.id = $1 FOR UPDATE OF t`, taskID).
		Scan(&task.id, &task.runID, &task.modelTier, &status, &root, &runStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrTaskNotFound
	}
	if err != nil {
		return err
	}
	// A cancelled run stays cancelled. Replaying a task that died before the
	// cancel would start work nobody is waiting for, and its fan-in would wake
	// a cancelled parent.
	if status != model.StatusDead || runStatus == model.RunCancelled {
		return ErrReplayConflict
	}

	var inFlightChildren bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM tasks
			WHERE parent_id = $1 AND status NOT IN ('completed', 'dead', 'cancelled')
		)`, taskID).Scan(&inFlightChildren); err != nil {
		return err
	}
	if inFlightChildren {
		return ErrReplayConflict
	}

	// A child that died was already counted by its parent's fan-in. Replaying
	// it only makes sense while the parent still waits on that same spawn
	// round, and then the parent must wait for it again; otherwise its
	// completion would count twice, waking the parent before its siblings are
	// done. A parent that has moved on has already used the child's result.
	// The parent is locked after the child, the order every transaction uses.
	if !root {
		var parentID string
		var waiting bool
		err := tx.QueryRow(ctx, `
			SELECT p.id::text,
				p.status = 'blocked' AND c.spawn_seq = (SELECT max(spawn_seq) FROM tasks WHERE parent_id = p.id)
			FROM tasks c JOIN tasks p ON p.id = c.parent_id
			WHERE c.id = $1
			FOR UPDATE OF p`, taskID).Scan(&parentID, &waiting)
		if err != nil {
			return err
		}
		if !waiting {
			return fmt.Errorf("%w: its parent has already moved on", ErrReplayConflict)
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET pending_children = pending_children + 1, updated_at = now() WHERE id = $1`, parentID); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT id FROM tasks WHERE parent_id = $1
			UNION ALL
			SELECT child.id FROM tasks child JOIN descendants parent ON child.parent_id = parent.id
		)
		DELETE FROM outbox WHERE task_id IN (SELECT id FROM descendants)`, taskID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT id FROM tasks WHERE parent_id = $1
			UNION ALL
			SELECT child.id FROM tasks child JOIN descendants parent ON child.parent_id = parent.id
		)
		DELETE FROM tasks WHERE id IN (SELECT id FROM descendants)`, taskID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM tool_calls WHERE task_id = $1 AND result IS NULL`, taskID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM task_events WHERE task_id = $1`, taskID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE task_id = $1`, taskID); err != nil {
		return err
	}
	command, err := tx.Exec(ctx, `
		UPDATE tasks
		SET status = 'pending', attempt = 0, error = NULL, result = NULL,
			pending_children = 0, assigned_worker = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND status = 'dead'`, taskID)
	if err != nil {
		return err
	}
	if command.RowsAffected() != 1 {
		return ErrReplayConflict
	}
	if root {
		if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'active', completed_at = NULL WHERE id = $1`, task.runID); err != nil {
			return err
		}
	} else {
		// The child's death returned its reservation; take it again, or its
		// next ending would return it a second time.
		err := reserveBudget(ctx, tx, task.runID, estimate)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: the run's token budget cannot cover it", ErrReplayConflict)
		}
		if err != nil {
			return err
		}
	}
	if err := appendEvent(ctx, tx, task.runID, "task_replayed", map[string]any{"task_id": taskID}); err != nil {
		return err
	}
	if err := enqueue(ctx, tx, task); err != nil {
		return err
	}
	return tx.Commit(ctx)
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

// ReapExpired retries tasks whose owner stopped renewing its lease. Bumping the
// attempt fences the old worker if it later publishes an outcome.
func (s *Store) ReapExpired(ctx context.Context, maxAttempts, estimate, limit int) (int, error) {
	return reap(ctx, limit, func() (bool, error) {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return false, err
		}
		defer tx.Rollback(ctx)

		var taskID string
		err = tx.QueryRow(ctx, `
			SELECT id::text FROM tasks
			WHERE status = 'running' AND lease_expires_at < now()
			ORDER BY lease_expires_at
			LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&taskID)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}

		var transition taskTransition
		var status model.TaskStatus
		var attempt int
		err = tx.QueryRow(ctx, `
			UPDATE tasks
			SET attempt = attempt + 1,
				status = CASE WHEN attempt + 1 >= $2 THEN 'dead'::task_status ELSE 'pending'::task_status END,
				error = 'task lease expired', assigned_worker = NULL, lease_expires_at = NULL, updated_at = now()
			WHERE id = $1 AND status = 'running'
			RETURNING parent_id::text, run_id::text, spawn_seq, model_tier, attempt, status`, taskID, maxAttempts).
			Scan(&transition.parentID, &transition.runID, &transition.spawnSeq, &transition.modelTier, &attempt, &status)
		if err != nil {
			return false, err
		}

		// attempt is the new value; the attempt that expired is the one before.
		// Events name the attempt that ended, which is what the single-ownership
		// check counts on.
		ended := attempt - 1
		outcome := model.Outcome{TaskID: taskID, Attempt: ended, Kind: model.OutcomeFailed, Error: "task lease expired"}
		if status == model.StatusPending {
			if err := appendEvent(ctx, tx, transition.runID, "task_retried", map[string]any{
				"task_id": taskID, "attempt": ended, "next_attempt": attempt, "reason": "lease_expired",
			}); err != nil {
				return false, err
			}
			if err := enqueue(ctx, tx, queuedTask{id: taskID, runID: transition.runID, modelTier: transition.modelTier}); err != nil {
				return false, err
			}
		} else if err := s.finishDead(ctx, tx, outcome, transition, estimate); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, err
		}
		return true, nil
	})
}

// ReapStuckPending re-enqueues a task only when its prior dispatch is no
// longer represented by an outbox row.
func (s *Store) ReapStuckPending(ctx context.Context, age time.Duration, limit int) (int, error) {
	return reap(ctx, limit, func() (bool, error) {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return false, err
		}
		defer tx.Rollback(ctx)

		var task queuedTask
		err = tx.QueryRow(ctx, `
			SELECT t.id::text, t.run_id::text, t.model_tier
			FROM tasks t
			WHERE t.status = 'pending' AND t.updated_at < now() - $1 * interval '1 second'
				AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.task_id = t.id)
			ORDER BY t.updated_at
			LIMIT 1 FOR UPDATE SKIP LOCKED`, age.Seconds()).Scan(&task.id, &task.runID, &task.modelTier)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET updated_at = now() WHERE id = $1`, task.id); err != nil {
			return false, err
		}
		if err := enqueue(ctx, tx, task); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, err
		}
		return true, nil
	})
}

// ReapOrphanedParents repairs a parent whose children are all terminal but
// whose fan-in transaction was lost before it could unblock and dispatch it.
func (s *Store) ReapOrphanedParents(ctx context.Context, limit int) (int, error) {
	return reap(ctx, limit, func() (bool, error) {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return false, err
		}
		defer tx.Rollback(ctx)

		var parent queuedTask
		var spawnSeq *int
		err = tx.QueryRow(ctx, `
			SELECT p.id::text, p.run_id::text, p.model_tier,
				(SELECT MAX(c.spawn_seq) FROM tasks c WHERE c.parent_id = p.id)
			FROM tasks p
			WHERE p.status = 'blocked'
				AND NOT EXISTS (
					SELECT 1 FROM tasks c
					WHERE c.parent_id = p.id AND c.status NOT IN ('completed', 'dead', 'cancelled')
				)
			ORDER BY p.updated_at
			LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&parent.id, &parent.runID, &parent.modelTier, &spawnSeq)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE tasks SET status = 'pending', pending_children = 0, updated_at = now()
			WHERE id = $1 AND status = 'blocked'`, parent.id); err != nil {
			return false, err
		}
		if err := fillSpawnResult(ctx, tx, parent.id, spawnSeq); err != nil {
			return false, err
		}
		if err := appendEvent(ctx, tx, parent.runID, "task_unblocked", map[string]any{"task_id": parent.id}); err != nil {
			return false, err
		}
		if err := enqueue(ctx, tx, parent); err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, err
		}
		return true, nil
	})
}

func reap(ctx context.Context, limit int, one func() (bool, error)) (int, error) {
	if limit < 1 {
		return 0, nil
	}
	count := 0
	for count < limit {
		found, err := one()
		if err != nil || !found {
			return count, err
		}
		count++
	}
	return count, nil
}

type taskTransition struct {
	parentID  *string
	runID     string
	spawnSeq  *int
	modelTier string
}

// ApplyCompleted records a terminal success and, when it is a child, atomically
// decrements its parent's current spawn round.
func (s *Store) ApplyCompleted(ctx context.Context, outcome model.Outcome, estimate int) (bool, error) {
	if outcome.Kind != model.OutcomeCompleted {
		return false, fmt.Errorf("unexpected completed outcome kind %q", outcome.Kind)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var transition taskTransition
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'completed', result = $3, updated_at = now()
		WHERE id = $1 AND attempt = $2 AND status = 'running'
		RETURNING parent_id::text, run_id::text, spawn_seq, model_tier`, outcome.TaskID, outcome.Attempt, outcome.Result).
		Scan(&transition.parentID, &transition.runID, &transition.spawnSeq, &transition.modelTier)
	if err != nil {
		return s.fencedOrMissing(ctx, tx, outcome.TaskID, err)
	}

	unblocked, err := fanIn(ctx, tx, transition.parentID, transition.spawnSeq)
	if err != nil {
		return false, err
	}
	if err := reconcileBudget(ctx, tx, transition.runID, outcome.Usage.Total(), reservedEstimate(transition, estimate)); err != nil {
		return false, err
	}
	// The answer goes in the event as well as the row, so a page rebuilt from
	// the event log after a refresh still has every task's answer. The text a
	// task streamed on the way there is never stored, so this is all it keeps.
	if err := appendEvent(ctx, tx, transition.runID, "task_completed", map[string]any{
		"task_id": outcome.TaskID, "attempt": outcome.Attempt, "tokens": outcome.Usage.Total(), "result": outcome.Result,
	}); err != nil {
		return false, err
	}
	if transition.parentID == nil {
		if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'completed', completed_at = now() WHERE id = $1`, transition.runID); err != nil {
			return false, err
		}
		if err := appendEvent(ctx, tx, transition.runID, "run_completed", map[string]any{"task_id": outcome.TaskID}); err != nil {
			return false, err
		}
	} else if unblocked != nil {
		if err := appendEvent(ctx, tx, transition.runID, "task_unblocked", map[string]any{"task_id": unblocked.id}); err != nil {
			return false, err
		}
		if err := enqueue(ctx, tx, *unblocked); err != nil {
			return false, err
		}
		// The last child's completion and its parent's fan-in are one
		// transaction: a crash here loses both together, never just the fan-in.
		crashpoint.Hit("store.fanin_before_commit")
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// ApplySpawned blocks a parent, creates its ordered children, reserves their
// estimated budget, and durably queues every child in the same transaction.
func (s *Store) ApplySpawned(ctx context.Context, outcome model.Outcome, maxDepth, maxChildren, estimate int) (bool, error) {
	if outcome.Kind != model.OutcomeSpawned {
		return false, fmt.Errorf("unexpected spawned outcome kind %q", outcome.Kind)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var depth int
	var runID string
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'blocked', updated_at = now()
		WHERE id = $1 AND attempt = $2 AND status = 'running'
		RETURNING depth, run_id::text`, outcome.TaskID, outcome.Attempt).Scan(&depth, &runID)
	if err != nil {
		defer tx.Rollback(ctx)
		return s.fencedOrMissing(ctx, tx, outcome.TaskID, err)
	}

	if reason := spawnRejection(outcome.Children, depth, maxDepth, maxChildren); reason != "" {
		_ = tx.Rollback(ctx)
		return s.applyPermanentDead(ctx, outcome, reason, estimate)
	}

	spawnSeq, err := nextSpawnSeq(ctx, tx, outcome.TaskID, outcome.SpawnSeq)
	if err != nil {
		_ = tx.Rollback(ctx)
		return false, err
	}
	children := make([]queuedTask, 0, len(outcome.Children))
	for index, child := range outcome.Children {
		id := uuid.NewString()
		if _, err := tx.Exec(ctx, `
			INSERT INTO tasks (id, run_id, parent_id, spawn_seq, child_index, prompt, status, depth, model_tier)
			VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $8)`,
			id, runID, outcome.TaskID, spawnSeq, index, child.Prompt, depth+1, child.ModelTier); err != nil {
			_ = tx.Rollback(ctx)
			return false, err
		}
		children = append(children, queuedTask{id: id, runID: runID, modelTier: child.ModelTier, index: index})
	}
	if _, err := tx.Exec(ctx, `UPDATE tasks SET pending_children = $2, updated_at = now() WHERE id = $1`, outcome.TaskID, len(children)); err != nil {
		_ = tx.Rollback(ctx)
		return false, err
	}
	if err := reserveBudget(ctx, tx, runID, len(children)*estimate); err != nil {
		_ = tx.Rollback(ctx)
		if errors.Is(err, pgx.ErrNoRows) {
			return s.applyPermanentDead(ctx, outcome, "token budget exhausted", estimate)
		}
		return false, err
	}
	if err := reconcileBudget(ctx, tx, runID, outcome.Usage.Total(), 0); err != nil {
		_ = tx.Rollback(ctx)
		return false, err
	}
	if err := appendEvent(ctx, tx, runID, "task_spawned", map[string]any{"task_id": outcome.TaskID, "attempt": outcome.Attempt, "children": len(children), "tokens": outcome.Usage.Total()}); err != nil {
		_ = tx.Rollback(ctx)
		return false, err
	}
	for _, child := range children {
		if err := appendEvent(ctx, tx, runID, "task_created", map[string]any{
			"task_id": child.id, "parent_id": outcome.TaskID, "child_index": child.index,
			"prompt": outcome.Children[child.index].Prompt, "model_tier": child.modelTier,
		}); err != nil {
			_ = tx.Rollback(ctx)
			return false, err
		}
		if err := enqueue(ctx, tx, child); err != nil {
			_ = tx.Rollback(ctx)
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// ApplyFailed retries a transient failure or makes it terminal after the retry
// budget is exhausted. Permanent failures skip the retry ladder.
func (s *Store) ApplyFailed(ctx context.Context, outcome model.Outcome, maxAttempts, estimate int) (bool, error) {
	if outcome.Kind != model.OutcomeFailed {
		return false, fmt.Errorf("unexpected failed outcome kind %q", outcome.Kind)
	}
	if outcome.Permanent {
		return s.applyPermanentDead(ctx, outcome, outcome.Error, estimate)
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var transition taskTransition
	var status model.TaskStatus
	err = tx.QueryRow(ctx, `
		UPDATE tasks
		SET attempt = attempt + 1,
			status = CASE WHEN attempt + 1 >= $3 THEN 'dead'::task_status ELSE 'pending'::task_status END,
			error = $4, assigned_worker = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND attempt = $2 AND status = 'running'
		RETURNING parent_id::text, run_id::text, spawn_seq, model_tier, status`,
		outcome.TaskID, outcome.Attempt, maxAttempts, outcome.Error).
		Scan(&transition.parentID, &transition.runID, &transition.spawnSeq, &transition.modelTier, &status)
	if err != nil {
		return s.fencedOrMissing(ctx, tx, outcome.TaskID, err)
	}

	if status == model.StatusPending {
		if err := reconcileBudget(ctx, tx, transition.runID, outcome.Usage.Total(), 0); err != nil {
			return false, err
		}
		if err := appendEvent(ctx, tx, transition.runID, "task_retried", map[string]any{
			"task_id": outcome.TaskID, "attempt": outcome.Attempt, "next_attempt": outcome.Attempt + 1,
			"reason": "attempt_failed", "error": outcome.Error, "tokens": outcome.Usage.Total(),
		}); err != nil {
			return false, err
		}
		if err := enqueue(ctx, tx, queuedTask{id: outcome.TaskID, runID: transition.runID, modelTier: transition.modelTier}); err != nil {
			return false, err
		}
	} else {
		if err := s.finishDead(ctx, tx, outcome, transition, estimate); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) applyPermanentDead(ctx context.Context, outcome model.Outcome, reason string, estimate int) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var transition taskTransition
	err = tx.QueryRow(ctx, `
		UPDATE tasks SET status = 'dead', error = $3, assigned_worker = NULL, lease_expires_at = NULL, updated_at = now()
		WHERE id = $1 AND attempt = $2 AND status IN ('running', 'blocked')
		RETURNING parent_id::text, run_id::text, spawn_seq, model_tier`, outcome.TaskID, outcome.Attempt, reason).
		Scan(&transition.parentID, &transition.runID, &transition.spawnSeq, &transition.modelTier)
	if err != nil {
		return s.fencedOrMissing(ctx, tx, outcome.TaskID, err)
	}
	if err := s.finishDead(ctx, tx, outcome, transition, estimate); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) finishDead(ctx context.Context, tx pgx.Tx, outcome model.Outcome, transition taskTransition, estimate int) error {
	unblocked, err := fanIn(ctx, tx, transition.parentID, transition.spawnSeq)
	if err != nil {
		return err
	}
	if err := reconcileBudget(ctx, tx, transition.runID, outcome.Usage.Total(), reservedEstimate(transition, estimate)); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, transition.runID, "task_dead", map[string]any{"task_id": outcome.TaskID, "attempt": outcome.Attempt, "error": outcome.Error, "tokens": outcome.Usage.Total()}); err != nil {
		return err
	}
	if transition.parentID == nil {
		if _, err := tx.Exec(ctx, `UPDATE runs SET status = 'failed', completed_at = now() WHERE id = $1`, transition.runID); err != nil {
			return err
		}
		return appendEvent(ctx, tx, transition.runID, "run_failed", map[string]any{"task_id": outcome.TaskID})
	}
	if unblocked == nil {
		return nil
	}
	if err := appendEvent(ctx, tx, transition.runID, "task_unblocked", map[string]any{"task_id": unblocked.id}); err != nil {
		return err
	}
	return enqueue(ctx, tx, *unblocked)
}

type queuedTask struct {
	id        string
	runID     string
	modelTier string
	index     int
}

func enqueue(ctx context.Context, tx pgx.Tx, task queuedTask) error {
	payload, err := json.Marshal(model.Dispatch{TaskID: task.id, RunID: task.runID, ModelTier: task.modelTier})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox (routing_key, task_id, payload) VALUES ($1, $2, $3)`, "tasks."+task.modelTier, task.id, payload)
	return err
}

func fanIn(ctx context.Context, tx pgx.Tx, parentID *string, spawnSeq *int) (*queuedTask, error) {
	if parentID == nil {
		return nil, nil
	}
	var pending int
	var status model.TaskStatus
	var parent queuedTask
	err := tx.QueryRow(ctx, `
		UPDATE tasks
		SET pending_children = pending_children - 1,
			status = CASE WHEN pending_children - 1 = 0 THEN 'pending'::task_status ELSE status END,
			updated_at = now()
		WHERE id = $1 AND pending_children > 0
		RETURNING pending_children, status, id::text, run_id::text, model_tier`, *parentID).
		Scan(&pending, &status, &parent.id, &parent.runID, &parent.modelTier)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("parent %s has no pending children", *parentID)
	}
	if err != nil {
		return nil, err
	}
	if pending != 0 || status != model.StatusPending {
		return nil, nil
	}
	if err := fillSpawnResult(ctx, tx, *parentID, spawnSeq); err != nil {
		return nil, err
	}
	return &parent, nil
}

func fillSpawnResult(ctx context.Context, tx pgx.Tx, parentID string, spawnSeq *int) error {
	if spawnSeq == nil {
		return nil
	}
	_, err := tx.Exec(ctx, `
		UPDATE task_events
		SET result = (
			SELECT jsonb_agg(jsonb_build_object('prompt', prompt, 'result', result, 'failed', status = 'dead') ORDER BY child_index)
			FROM tasks WHERE parent_id = $1 AND spawn_seq = $2
		)
		WHERE task_id = $1 AND seq = $2 AND kind = 'spawn'`, parentID, *spawnSeq)
	return err
}

func reserveBudget(ctx context.Context, tx pgx.Tx, runID string, amount int) error {
	var remaining int
	err := tx.QueryRow(ctx, `
		UPDATE runs SET token_budget_remaining = token_budget_remaining - $2
		WHERE id = $1 AND token_budget_remaining >= $2
		RETURNING token_budget_remaining`, runID, amount).Scan(&remaining)
	return err
}

func reconcileBudget(ctx context.Context, tx pgx.Tx, runID string, actual, estimate int) error {
	_, err := tx.Exec(ctx, `
		UPDATE runs
		SET tokens_used = tokens_used + $2,
			token_budget_remaining = token_budget_remaining + ($3 - $2)
		WHERE id = $1`, runID, actual, estimate)
	return err
}

func reservedEstimate(transition taskTransition, estimate int) int {
	if transition.parentID == nil {
		return 0
	}
	return estimate
}

func appendEvent(ctx context.Context, tx pgx.Tx, runID, kind string, payload any) error {
	var seq int64
	if err := tx.QueryRow(ctx, `UPDATE runs SET next_seq = next_seq + 1 WHERE id = $1 RETURNING next_seq`, runID).Scan(&seq); err != nil {
		return err
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO events (run_id, seq, type, payload) VALUES ($1, $2, $3, $4)`, runID, seq, kind, encoded); err != nil {
		return err
	}
	// Delivered only if the transaction commits, and Postgres collapses
	// identical notifications within one transaction, so a multi-event
	// transition rings the doorbell once.
	_, err = tx.Exec(ctx, `SELECT pg_notify($1, $2)`, RunEventsChannel, runID)
	return err
}

func nextSpawnSeq(ctx context.Context, tx pgx.Tx, parentID string, requested int) (int, error) {
	if requested > 0 {
		return requested, nil
	}
	var next int
	err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(spawn_seq), -1) + 1 FROM tasks WHERE parent_id = $1`, parentID).Scan(&next)
	return next, err
}

func spawnRejection(children []model.ChildSpec, depth, maxDepth, maxChildren int) string {
	if len(children) == 0 {
		return "spawn requires at least one child"
	}
	if depth+1 > maxDepth {
		return fmt.Sprintf("maximum depth %d exceeded", maxDepth)
	}
	if len(children) > maxChildren {
		return fmt.Sprintf("maximum children %d exceeded", maxChildren)
	}
	for _, child := range children {
		if strings.TrimSpace(child.Prompt) == "" {
			return "child prompt is required"
		}
		if child.ModelTier != "flash" && child.ModelTier != "pro" {
			return fmt.Sprintf("unknown child model tier %q", child.ModelTier)
		}
	}
	return ""
}

func (s *Store) fencedOrMissing(ctx context.Context, tx pgx.Tx, taskID string, cause error) (bool, error) {
	if !errors.Is(cause, pgx.ErrNoRows) {
		return false, cause
	}
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tasks WHERE id = $1)`, taskID).Scan(&exists); err != nil {
		return false, err
	}
	if !exists {
		return false, ErrTaskNotFound
	}
	return false, nil
}
