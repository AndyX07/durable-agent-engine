package model

import (
	"encoding/json"
	"time"
)

type Run struct {
	ID string `json:"id"`
}

// Event is a durable state transition. ID orders publication globally while Seq
// orders events within one run for SSE catch-up.
type Event struct {
	ID        int64           `json:"id"`
	RunID     string          `json:"run_id"`
	Seq       int64           `json:"seq"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// Token is an ephemeral model-output chunk. Unlike Event, it deliberately has
// no sequence number and is never persisted in Postgres.
type Token struct {
	RunID  string `json:"run_id"`
	TaskID string `json:"task_id"`
	Chunk  string `json:"chunk"`
}

// RunTokens and TaskLatency are read straight from Postgres for GET /metrics.
type RunTokens struct {
	RunID  string
	Tokens int
}

type TaskLatency struct {
	TaskID  string
	Seconds float64
}

type RunStatusView struct {
	ID         string     `json:"id"`
	Status     RunStatus  `json:"status"`
	TaskStatus TaskStatus `json:"task_status"`
	Result     string     `json:"result,omitempty"`
}

// RunSummary is one row of GET /runs, the list a viewer picks a run from.
type RunSummary struct {
	ID          string     `json:"id"`
	Goal        string     `json:"goal"`
	Status      RunStatus  `json:"status"`
	TokensUsed  int        `json:"tokens_used"`
	SubmittedAt time.Time  `json:"submitted_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

// QueueDepth is what GET /cluster reports for one RabbitMQ queue. Ready counts
// messages waiting for a consumer; messages a worker holds unacknowledged are
// not in it, and show up as that worker's in_flight instead.
type QueueDepth struct {
	Ready     int `json:"ready"`
	Consumers int `json:"consumers"`
}

// PermitUsage is how many of a tier's model-call permits are held right now.
type PermitUsage struct {
	Held  int `json:"held"`
	Limit int `json:"limit"`
}

type Task struct {
	ID          string
	RunID       string
	Prompt      string
	ModelTier   string
	Depth       int
	Attempt     int
	Status      TaskStatus
	AssignedTo  string
	LeaseExpiry time.Time
}

// Dispatch identifies a task to be claimed. The database, not this message, is
// authoritative for every field used to execute it.
type Dispatch struct {
	TaskID    string `json:"task_id"`
	RunID     string `json:"run_id"`
	ModelTier string `json:"model_tier"`
}

// Usage follows the provider's counting: PromptTokens is the whole input,
// and CachedTokens is the part of it served from the provider's prompt cache.
// Cached tokens are a subset of the prompt, not extra tokens.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	CachedTokens     int `json:"cached_tokens"`
}

// Total is every token the call processed. CachedTokens is deliberately not
// added: it is already inside PromptTokens.
func (u Usage) Total() int {
	return u.PromptTokens + u.CompletionTokens
}

type OutcomeKind string

const (
	OutcomeCompleted OutcomeKind = "completed"
	OutcomeSpawned   OutcomeKind = "spawned"
	OutcomeFailed    OutcomeKind = "failed"
)

// ChildSpec is a requested child task. Its order is meaningful: fan-in returns
// child results in child-index order.
type ChildSpec struct {
	Prompt    string `json:"prompt"`
	ModelTier string `json:"model_tier"`
}

// Outcome is sent by a worker only after it holds a task lease.
type Outcome struct {
	TaskID    string      `json:"task_id"`
	RunID     string      `json:"run_id"`
	Attempt   int         `json:"attempt"`
	WorkerID  string      `json:"worker_id"`
	Kind      OutcomeKind `json:"kind"`
	Permanent bool        `json:"permanent,omitempty"`
	Result    string      `json:"result,omitempty"`
	Children  []ChildSpec `json:"children,omitempty"`
	SpawnSeq  int         `json:"spawn_seq,omitempty"`
	Error     string      `json:"error,omitempty"`
	Usage     Usage       `json:"usage"`
}

// ToolClaim is one row of the side-effect ledger (tool_calls) as it is first
// written. Key identifies the call; Owner identifies one attempt to run it and
// is unique per claim, so a stale owner can never store a result over a newer
// one.
type ToolClaim struct {
	Key      string
	RunID    string
	TaskID   string
	StepSeq  int
	ToolName string
	ArgsHash string
	Owner    string
}

// Effect is one row of the side-effect ledger as GET /runs/{id}/effects
// reports it: one tool call, however many times its task was claimed.
type Effect struct {
	TaskID string `json:"task_id"`
	Step   int    `json:"step"`
	Tool   string `json:"tool"`
	// Target is the file or message the call acted on, when the journal still
	// holds its arguments.
	Target    string    `json:"target,omitempty"`
	Worker    string    `json:"worker"` // whose claim it is now
	ClaimedAt time.Time `json:"claimed_at"`
	Done      bool      `json:"done"` // its result is recorded
	// TakenOver means its first owner was presumed dead and another worker
	// ran it again, which the ledger allows only for a tool safe to repeat.
	TakenOver bool `json:"taken_over"`
	// Stale means unresolved for longer than a live call can take, so its
	// owner is presumed dead and whether it ran is unknown.
	Stale bool `json:"stale"`
}

type OutboxRow struct {
	ID         int64
	RoutingKey string
	Payload    []byte
}
