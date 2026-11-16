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

// ErrClaimLost means another owner holds the claim now, so this attempt must
// not record a result.
var ErrClaimLost = errors.New("tool claim lost to another owner")

// ClaimToolCall records the intent to run a tool call. It reports true when
// this caller now owns the call, and false when a row for the key already
// exists — from an earlier attempt, resolved or not.
func (s *Store) ClaimToolCall(ctx context.Context, claim model.ToolClaim) (bool, error) {
	var key string
	err := s.pool.QueryRow(ctx, `
		INSERT INTO tool_calls (idem_key, run_id, task_id, step_seq, tool_name, args_hash, claimed_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (idem_key) DO NOTHING
		RETURNING idem_key`,
		claim.Key, claim.RunID, claim.TaskID, claim.StepSeq, claim.ToolName, claim.ArgsHash, claim.Owner).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// ToolCallState reads an existing claim. A nil result means the call is
// unresolved: it may be running now, or its owner may have died. stale is
// computed on the database clock, so worker clock skew cannot affect it.
func (s *Store) ToolCallState(ctx context.Context, key string, reclaimAfter time.Duration) (json.RawMessage, bool, error) {
	var result json.RawMessage
	var stale bool
	err := s.pool.QueryRow(ctx, `
		SELECT result, claimed_at < now() - $2 * interval '1 second'
		FROM tool_calls WHERE idem_key = $1`, key, reclaimAfter.Seconds()).Scan(&result, &stale)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("tool claim %s disappeared", key)
	}
	return result, stale, err
}

// ReclaimToolCall takes over an unresolved claim old enough that its owner is
// presumed dead. Only one caller can win: the condition and the update are a
// single statement.
func (s *Store) ReclaimToolCall(ctx context.Context, key, owner string, reclaimAfter time.Duration) (bool, error) {
	command, err := s.pool.Exec(ctx, `
		UPDATE tool_calls SET claimed_by = $2, claimed_at = now()
		WHERE idem_key = $1 AND result IS NULL AND claimed_at < now() - $3 * interval '1 second'`,
		key, owner, reclaimAfter.Seconds())
	if err != nil {
		return false, err
	}
	return command.RowsAffected() == 1, nil
}

// StoreToolResult resolves a claim and appends tool_called in the same
// transaction. Only the current owner can resolve it: an owner whose claim
// was taken over gets ErrClaimLost.
func (s *Store) StoreToolResult(ctx context.Context, key, owner string, result json.RawMessage, reclaimed bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var runID, taskID, toolName string
	var stepSeq int
	err = tx.QueryRow(ctx, `
		UPDATE tool_calls SET result = $3
		WHERE idem_key = $1 AND claimed_by = $2 AND result IS NULL
		RETURNING run_id::text, task_id::text, step_seq, tool_name`, key, owner, result).
		Scan(&runID, &taskID, &stepSeq, &toolName)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrClaimLost
	}
	if err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, runID, "tool_called", map[string]any{
		"task_id": taskID, "seq": stepSeq, "tool": toolName, "reclaimed": reclaimed,
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ReleaseToolCall deletes an unresolved claim this owner holds, after a failed
// call the ledger knows is safe to run again, so the retry need not wait for
// the claim to go stale.
func (s *Store) ReleaseToolCall(ctx context.Context, key, owner string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM tool_calls WHERE idem_key = $1 AND claimed_by = $2 AND result IS NULL`, key, owner)
	return err
}
