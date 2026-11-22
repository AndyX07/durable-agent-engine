package model

import "errors"

// Kind is a journal step kind. These strings MUST match task_events.kind exactly:
// fan-in filters on kind = 'spawn' when it fills in a parent's spawn result.
type Kind string

const (
	KindModelCall Kind = "model_call"
	KindToolCall  Kind = "tool_call"
	KindSpawn     Kind = "spawn"
)

// TaskStatus mirrors the task_status enum. There is no 'failed' or 'dispatched'.
type TaskStatus string

const (
	StatusPending   TaskStatus = "pending"
	StatusRunning   TaskStatus = "running"
	StatusBlocked   TaskStatus = "blocked"
	StatusCompleted TaskStatus = "completed"
	StatusDead      TaskStatus = "dead"
	// StatusCancelled is set only by cancelling the task's run.
	StatusCancelled TaskStatus = "cancelled"
)

// IsTerminal reports whether the task will never run again.
func (s TaskStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusDead || s == StatusCancelled
}

// RunStatus mirrors the run_status enum.
type RunStatus string

const (
	RunActive    RunStatus = "active"
	RunCompleted RunStatus = "completed"
	RunFailed    RunStatus = "failed"
	RunCancelled RunStatus = "cancelled"
)

var (
	// ErrSuspend is the only sentinel here that is not an error condition: it is
	// how a spawn step tells the agent loop to return a "spawned" outcome and stop.
	ErrSuspend = errors.New("suspend")

	// ErrNonDeterministic means the journal's recorded request at a seq does not
	// match the request the code is now making. Fail loudly — papering over it
	// corrupts replays and hides prompt-construction bugs.
	ErrNonDeterministic = errors.New("non-determinism")

	// ErrPermanent skips the attempt ladder and sends the task straight to dead.
	ErrPermanent = errors.New("permanent")

	// ErrFenced means another worker owns this task now.
	ErrFenced = errors.New("fenced")
)
