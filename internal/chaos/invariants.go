package chaos

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/notifier"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TerminalConvergence is I1: the run finished, as completed, failed or
// cancelled, and so did every task in it.
func TerminalConvergence(ctx context.Context, db *pgxpool.Pool, runID string) error {
	var status string
	if err := db.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1`, runID).Scan(&status); err != nil {
		return fmt.Errorf("I1: read run: %w", err)
	}
	if status != "completed" && status != "failed" && status != "cancelled" {
		return fmt.Errorf("I1: run is %s, not completed, failed or cancelled", status)
	}
	rows, err := db.Query(ctx, `
		SELECT id::text || ' (' || status || ')' FROM tasks
		WHERE run_id = $1 AND status NOT IN ('completed', 'dead', 'cancelled') ORDER BY created_at`, runID)
	if err != nil {
		return fmt.Errorf("I1: read tasks: %w", err)
	}
	unfinished, err := collect(rows)
	if err != nil {
		return err
	}
	if len(unfinished) > 0 {
		return fmt.Errorf("I1: run is %s but tasks are unfinished: %s", status, strings.Join(unfinished, ", "))
	}
	return nil
}

// NoDuplicateEffects is I2 for non-idempotent effects, judged by the witness
// rather than the engine: no message reached the notifier twice. Scenarios
// give every notify call a distinct message, so a repeat is a duplicate.
func NoDuplicateEffects(deliveries []notifier.Delivery) error {
	seen := map[string]int{}
	var duplicated []string
	for _, delivery := range deliveries {
		key := delivery.TaskID + " " + delivery.Message
		seen[key]++
		if seen[key] == 2 {
			duplicated = append(duplicated, fmt.Sprintf("%q from task %s", delivery.Message, delivery.TaskID))
		}
	}
	if len(duplicated) > 0 {
		return fmt.Errorf("I2: delivered more than once: %s", strings.Join(duplicated, ", "))
	}
	return nil
}

// NoOrphans is I3: no unfinished task is stranded without a way forward. A
// task may be briefly between owners — a lease just expired, a dispatch in the
// broker — and the reapers repair those, so only a gap older than grace
// counts. Sampled while a run is in progress, it catches recovery that never
// happens.
func NoOrphans(ctx context.Context, db *pgxpool.Pool, runID string, grace time.Duration) error {
	rows, err := db.Query(ctx, `
		SELECT t.id::text || ': ' || CASE
			WHEN t.status = 'running' THEN 'running on an expired lease'
			WHEN t.status = 'pending' THEN 'pending with no dispatch owed'
			ELSE 'blocked though every child has finished' END
		FROM tasks t
		WHERE t.run_id = $1 AND (
			(t.status = 'running' AND t.lease_expires_at < now() - $2 * interval '1 second')
			OR (t.status = 'pending' AND t.updated_at < now() - $2 * interval '1 second'
				AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.task_id = t.id))
			OR (t.status = 'blocked'
				AND NOT EXISTS (SELECT 1 FROM tasks c WHERE c.parent_id = t.id AND c.status NOT IN ('completed', 'dead', 'cancelled'))
				AND (SELECT max(c.updated_at) FROM tasks c WHERE c.parent_id = t.id) < now() - $2 * interval '1 second')
		)`, runID, grace.Seconds())
	if err != nil {
		return fmt.Errorf("I3: read tasks: %w", err)
	}
	orphans, err := collect(rows)
	if err != nil {
		return err
	}
	if len(orphans) > 0 {
		return fmt.Errorf("I3: orphaned for over %s: %s", grace, strings.Join(orphans, "; "))
	}
	return nil
}

// SingleOwnership is I4: no attempt of a task ended twice. It cannot be read
// from final state, because a second transition overwrites the first, so it
// is read from the append-only event log, where every way an attempt can end
// (completed, retried, dead, cancelled) names the attempt that ended. An
// explicit replay restarts attempts at 0, so counting starts over after
// task_replayed.
func SingleOwnership(ctx context.Context, db *pgxpool.Pool, runID string) error {
	rows, err := db.Query(ctx, `
		SELECT type, payload->>'task_id', coalesce(payload->>'attempt', '')
		FROM events
		WHERE run_id = $1 AND type IN ('task_completed', 'task_retried', 'task_dead', 'task_cancelled', 'task_replayed')
		ORDER BY seq`, runID)
	if err != nil {
		return fmt.Errorf("I4: read events: %w", err)
	}
	defer rows.Close()
	epoch := map[string]int{}
	ended := map[string]string{}
	var violations []string
	for rows.Next() {
		var kind, taskID, attempt string
		if err := rows.Scan(&kind, &taskID, &attempt); err != nil {
			return fmt.Errorf("I4: scan event: %w", err)
		}
		if kind == "task_replayed" {
			epoch[taskID]++
			continue
		}
		if attempt == "" {
			violations = append(violations, fmt.Sprintf("%s for task %s carries no attempt", kind, taskID))
			continue
		}
		key := fmt.Sprintf("%s/%d/%s", taskID, epoch[taskID], attempt)
		if previous, ok := ended[key]; ok {
			violations = append(violations, fmt.Sprintf("task %s attempt %s ended twice (%s, then %s)", taskID, attempt, previous, kind))
			continue
		}
		ended[key] = kind
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("I4: read events: %w", err)
	}
	if len(violations) > 0 {
		return fmt.Errorf("I4: %s", strings.Join(violations, "; "))
	}
	return nil
}

type stringRows interface {
	Next() bool
	Scan(...any) error
	Err() error
	Close()
}

func collect(rows stringRows) ([]string, error) {
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}
