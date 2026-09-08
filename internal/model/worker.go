package model

import "time"

// Worker is the liveness record reported by the cluster endpoint.
// Alive is derived when the record is read; it is never persisted.
type Worker struct {
	ID            string    `json:"id"`
	Tiers         []string  `json:"tiers"`
	InFlight      int       `json:"in_flight"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	Alive         bool      `json:"alive"`
}
