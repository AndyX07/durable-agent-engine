package model

import "time"

// Worker is the liveness record reported by the cluster endpoint.
// Alive is derived when the record is read; it is never persisted.
type Worker struct {
	ID            string       `json:"id"`
	Tiers         []string     `json:"tiers"`
	InFlight      int          `json:"in_flight"`
	LastHeartbeat time.Time    `json:"last_heartbeat"`
	Alive         bool         `json:"alive"`
	Tasks         []WorkerTask `json:"tasks"` // tasks whose lease it holds right now
}

// WorkerTask is a running task as the cluster view lists it under its worker.
type WorkerTask struct {
	TaskID  string `json:"task_id"`
	RunID   string `json:"run_id"`
	Attempt int    `json:"attempt"`
}

// WorkerCommand is a dev-only instruction sent to one worker process.
type WorkerCommand struct {
	WorkerID string `json:"worker_id"`
	Action   string `json:"action"`
}

// CommandKill makes a worker exit on the spot, as SIGKILL would.
const CommandKill = "kill"
