package model

import "time"

type Run struct {
	ID string `json:"id"`
}

type RunStatusView struct {
	ID         string     `json:"id"`
	Status     RunStatus  `json:"status"`
	TaskStatus TaskStatus `json:"task_status"`
	Result     string     `json:"result,omitempty"`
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

type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	CachedTokens     int `json:"cached_tokens"`
}

func (u Usage) Total() int {
	return u.PromptTokens + u.CompletionTokens + u.CachedTokens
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

type OutboxRow struct {
	ID         int64
	RoutingKey string
	Payload    []byte
}
