package store

import (
	"context"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/jackc/pgx/v5"
)

// RunEventsChannel is the LISTEN/NOTIFY channel that carries a run ID whenever
// that run gains events. The payload is a doorbell, not the event: readers
// always fetch the rows themselves, so Postgres stays the only history.
const RunEventsChannel = "run_events"

// EventsSince returns the sequenced, durable history a reconnecting SSE client
// needs. Tokens intentionally never appear here.
func (s *Store) EventsSince(ctx context.Context, runID string, fromSeq int64) ([]model.Event, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, run_id::text, seq, type, payload, created_at
		FROM events
		WHERE run_id = $1 AND seq > $2
		ORDER BY seq`, runID, fromSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []model.Event
	for rows.Next() {
		var event model.Event
		if err := rows.Scan(&event.ID, &event.RunID, &event.Seq, &event.Type, &event.Payload, &event.CreatedAt); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

// ListenRunEvents calls notify with a run ID each time a transaction that
// appended events to that run commits. It returns when the connection fails or
// ctx ends; notifications sent while nobody listens are lost, so callers must
// re-read history after ready fires on a reconnect.
func (s *Store) ListenRunEvents(ctx context.Context, ready func(), notify func(runID string)) error {
	return s.listen(ctx, RunEventsChannel, ready, notify)
}

// listen holds a LISTEN on channel and calls notify with each payload.
func (s *Store) listen(ctx context.Context, channel string, ready func(), notify func(string)) error {
	pooled, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	// LISTEN is session state. Hijacking keeps a subscribed connection from
	// going back into the pool, where it would buffer notifications forever.
	conn := pooled.Hijack()
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		return err
	}
	ready()
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		notify(notification.Payload)
	}
}

// RunTokens reports the authoritative per-run spend kept by budget
// reconciliation.
func (s *Store) RunTokens(ctx context.Context) ([]model.RunTokens, error) {
	rows, err := s.pool.Query(ctx, `SELECT id::text, tokens_used FROM runs ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []model.RunTokens
	for rows.Next() {
		var row model.RunTokens
		if err := rows.Scan(&row.RunID, &row.Tokens); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

// TaskLatencies measures each task's most recent claim: from task_started to
// the next outcome event for the same task. A parent is claimed again after
// fan-in, so only its latest segment is reported.
func (s *Store) TaskLatencies(ctx context.Context) ([]model.TaskLatency, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (s.payload->>'task_id')
			s.payload->>'task_id',
			EXTRACT(EPOCH FROM (e.created_at - s.created_at))::float8
		FROM events s
		JOIN LATERAL (
			SELECT o.created_at FROM events o
			WHERE o.run_id = s.run_id AND o.seq > s.seq
				AND o.type IN ('task_spawned', 'task_retried', 'task_completed', 'task_dead')
				AND o.payload->>'task_id' = s.payload->>'task_id'
			ORDER BY o.seq
			LIMIT 1
		) e ON true
		WHERE s.type = 'task_started'
		ORDER BY s.payload->>'task_id', s.seq DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []model.TaskLatency
	for rows.Next() {
		var row model.TaskLatency
		if err := rows.Scan(&row.TaskID, &row.Seconds); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}
