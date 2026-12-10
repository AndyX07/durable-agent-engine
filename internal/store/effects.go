package store

import (
	"context"
	"encoding/json"
	"time"
	"unicode/utf8"

	"github.com/AndyX07/durable-agent-engine/internal/journal"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// RunEffects reads a run's side-effect ledger, oldest claim first. This is the
// table the ledger dedupes on, not a projection of it: its key is the call
// itself, so a call has one row however many times its task was claimed,
// retried or replayed from the journal.
//
// reclaimAfter is the age at which the workers presume an unresolved claim's
// owner dead; an unresolved row older than that is reported as stale.
func (s *Store) RunEffects(ctx context.Context, runID string, reclaimAfter time.Duration) ([]model.Effect, error) {
	if _, err := uuid.Parse(runID); err != nil {
		return nil, ErrRunNotFound
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1)`, runID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrRunNotFound
	}
	// A reclaim moves claimed_at and leaves created_at, which the claim's
	// insert set to the same instant, so a gap between them means taken over.
	rows, err := s.pool.Query(ctx, `
		SELECT c.task_id::text, c.step_seq, c.tool_name, split_part(c.claimed_by, '/', 1), c.claimed_at,
			c.result IS NOT NULL, c.claimed_at > c.created_at,
			c.result IS NULL AND c.claimed_at < now() - $2 * interval '1 second',
			c.args_hash, coalesce(e.request->>'arguments', '')
		FROM tool_calls c
		LEFT JOIN task_events e
			ON e.task_id = c.task_id AND e.seq = c.step_seq AND e.kind = 'tool_call' AND e.request->>'name' = c.tool_name
		WHERE c.run_id = $1
		ORDER BY c.created_at, c.task_id, c.step_seq`, runID, reclaimAfter.Seconds())
	if err != nil {
		return nil, err
	}
	effects, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Effect, error) {
		var effect model.Effect
		var argsHash, arguments string
		err := row.Scan(&effect.TaskID, &effect.Step, &effect.Tool, &effect.Worker, &effect.ClaimedAt,
			&effect.Done, &effect.TakenOver, &effect.Stale, &argsHash, &arguments)
		// The journal step can hold a different call than the ledger row: one
		// that was truncated and asked again. Its arguments name this call's
		// target only if they hash the same.
		if arguments != "" && journal.Hash(journal.CanonicalArguments(arguments)) == argsHash {
			effect.Target = target(arguments)
		}
		return effect, err
	})
	if err != nil {
		return nil, err
	}
	return effects, nil
}

// target picks what a call acted on out of its arguments: the file for the
// workspace tools, the message for notify, the title for a tool that creates
// something, such as the tickets MCP server's create_ticket.
func target(arguments string) string {
	var fields map[string]any
	if json.Unmarshal([]byte(arguments), &fields) != nil {
		return ""
	}
	for _, name := range []string{"path", "message", "title"} {
		if value, ok := fields[name].(string); ok && value != "" {
			return shorten(value, 80)
		}
	}
	return ""
}

func shorten(text string, limit int) string {
	if utf8.RuneCountInString(text) <= limit {
		return text
	}
	runes := []rune(text)
	return string(runes[:limit-1]) + "…"
}
