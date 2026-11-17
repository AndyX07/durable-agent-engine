package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/jackc/pgx/v5"
)

func (s *Store) LoadJournal(ctx context.Context, taskID string) ([]journal.Entry, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT seq, kind, request_hash, request, result
		FROM task_events WHERE task_id = $1 ORDER BY seq`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	entries := make([]journal.Entry, 0)
	for rows.Next() {
		var entry journal.Entry
		if err := rows.Scan(&entry.Seq, &entry.Kind, &entry.RequestHash, &entry.Request, &entry.Result); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

func (s *Store) AppendJournalIntent(ctx context.Context, taskID string, seq int, kind model.Kind, requestHash string, request json.RawMessage) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO task_events (task_id, seq, kind, request_hash, request)
		VALUES ($1, $2, $3, $4, $5)`, taskID, seq, kind, requestHash, request)
	return err
}

// AppendJournalResult returns the result as JSONB stored it, which is what
// every later replay will read.
func (s *Store) AppendJournalResult(ctx context.Context, taskID string, seq int, result json.RawMessage) (json.RawMessage, error) {
	var stored json.RawMessage
	err := s.pool.QueryRow(ctx, `
		UPDATE task_events SET result = $3 WHERE task_id = $1 AND seq = $2 AND result IS NULL
		RETURNING result`, taskID, seq, result).Scan(&stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("journal result missing for task %s step %d", taskID, seq)
	}
	return stored, err
}

func (s *Store) TruncateJournalFrom(ctx context.Context, taskID string, seq int) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM task_events WHERE task_id = $1 AND seq >= $2`, taskID, seq)
	return err
}
