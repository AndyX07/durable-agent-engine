package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

type Entry struct {
	Seq         int
	Kind        model.Kind
	RequestHash string
	Request     json.RawMessage
	Result      json.RawMessage
}

type Store interface {
	LoadJournal(context.Context, string) ([]Entry, error)
	AppendJournalIntent(context.Context, string, int, model.Kind, string, json.RawMessage) error
	// AppendJournalResult records a step's result and returns it as stored.
	// Storage may rewrite JSON (Postgres JSONB reorders keys and adds spaces),
	// and a replay reads the stored form, so the first run must use it too.
	AppendJournalResult(context.Context, string, int, json.RawMessage) (json.RawMessage, error)
	TruncateJournalFrom(context.Context, string, int) error
}

type Journal struct {
	store   Store
	taskID  string
	entries map[int]Entry
}

func Open(ctx context.Context, store Store, taskID string) (*Journal, error) {
	entries, err := store.LoadJournal(ctx, taskID)
	if err != nil {
		return nil, err
	}
	journal := &Journal{store: store, taskID: taskID, entries: make(map[int]Entry, len(entries))}
	for _, entry := range entries {
		if entry.RequestHash == "" {
			canonical, err := CanonicalBytes(entry.Request)
			if err != nil {
				return nil, fmt.Errorf("canonicalize journal request at step %d: %w", entry.Seq, err)
			}
			entry.RequestHash = Hash(canonical)
		}
		journal.entries[entry.Seq] = entry
	}
	return journal, nil
}

// Step returns replayed=true when the recorded result is used and exec is not
// called. An intent without a result is discarded along with all later steps,
// because those steps may have depended on an unknown outcome.
func (j *Journal) Step(ctx context.Context, seq int, kind model.Kind, request any, exec func() (json.RawMessage, error)) (result json.RawMessage, replayed bool, err error) {
	canonical, err := CanonicalBytes(request)
	if err != nil {
		return nil, false, err
	}
	hash := Hash(canonical)
	if entry, ok := j.entries[seq]; ok {
		if entry.Kind != kind || entry.RequestHash != hash {
			return nil, false, fmt.Errorf("%w at step %d", model.ErrNonDeterministic, seq)
		}
		if entry.Result != nil {
			return append(json.RawMessage(nil), entry.Result...), true, nil
		}
		if err := j.store.TruncateJournalFrom(ctx, j.taskID, seq); err != nil {
			return nil, false, err
		}
		for index := range j.entries {
			if index >= seq {
				delete(j.entries, index)
			}
		}
	}
	if err := j.store.AppendJournalIntent(ctx, j.taskID, seq, kind, hash, canonical); err != nil {
		return nil, false, err
	}
	j.entries[seq] = Entry{Seq: seq, Kind: kind, RequestHash: hash, Request: canonical}
	result, err = exec()
	if err != nil {
		return nil, false, err
	}
	// Return what was stored, not what exec produced. A replay can only ever
	// see the stored form; if the first run used different bytes, everything
	// built from this result would differ on replay and fail the determinism
	// check.
	stored, err := j.store.AppendJournalResult(ctx, j.taskID, seq, result)
	if err != nil {
		return nil, false, err
	}
	entry := j.entries[seq]
	entry.Result = append(json.RawMessage(nil), stored...)
	j.entries[seq] = entry
	return append(json.RawMessage(nil), stored...), false, nil
}

func Hash(canonical []byte) string {
	sum := sha256.Sum256(canonical)
	return fmt.Sprintf("%x", sum[:])
}

// CanonicalBytes is stable for maps, structs, and JSON round trips. It first
// normalizes through json.Decoder so the same rules apply to all callers.
func CanonicalBytes(value any) ([]byte, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var normalized any
	if err := decoder.Decode(&normalized); err != nil {
		return nil, err
	}
	var output bytes.Buffer
	if err := writeCanonical(&output, normalized); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

func writeCanonical(output *bytes.Buffer, value any) error {
	switch value := value.(type) {
	case nil:
		output.WriteString("null")
	case bool:
		if value {
			output.WriteString("true")
		} else {
			output.WriteString("false")
		}
	case string:
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		output.Write(encoded)
	case json.Number:
		output.WriteString(value.String())
	case []any:
		output.WriteByte('[')
		for index, item := range value {
			if index > 0 {
				output.WriteByte(',')
			}
			if err := writeCanonical(output, item); err != nil {
				return err
			}
		}
		output.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(value))
		for key := range value {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		output.WriteByte('{')
		for index, key := range keys {
			if index > 0 {
				output.WriteByte(',')
			}
			encoded, err := json.Marshal(key)
			if err != nil {
				return err
			}
			output.Write(encoded)
			output.WriteByte(':')
			if err := writeCanonical(output, value[key]); err != nil {
				return err
			}
		}
		output.WriteByte('}')
	default:
		return fmt.Errorf("unsupported canonical value %T", value)
	}
	return nil
}
