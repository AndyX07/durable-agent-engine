package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	// Infrastructure
	DatabaseURL string
	RabbitMQURL string
	RedisURL    string

	// Model
	DeepSeekAPIKey  string
	DeepSeekBaseURL string

	// Worker identity
	WorkerID    string
	WorkerTiers []string

	// Leases and liveness
	Lease     time.Duration
	Heartbeat time.Duration

	// Limits
	MaxAttempts int
	MaxChildren int
	MaxTurns    int
	MaxDepth    int

	// Workspace: each run gets WorkspaceRoot/<run_id>, shared by its tasks
	WorkspaceRoot string

	// Notify: the endpoint the notify tool posts to; empty disables the tool
	NotifyURL string

	// MCPConfig: a JSON file listing MCP servers whose tools workers offer
	// the model; empty means no MCP tools
	MCPConfig string

	// Semaphore
	SemLimitFlash int
	SemLimitPro   int
	SemTTL        time.Duration

	// Recovery timings
	ClaimReclaim time.Duration
	ToolTimeout  time.Duration
	StuckPending time.Duration
	ReaperEvery  time.Duration

	// Budget
	RunTokenBudget   int
	EstTokensPerTask int

	// HTTP
	HTTPAddr string

	// DevControls turns on endpoints that let anyone who can reach the
	// coordinator kill workers. There is no authentication, so it is off
	// unless DEV_CONTROLS=true, and is meant for local demos only.
	DevControls bool
}

// SemLimit returns the concurrent model-call permit count for a tier.
func (c Config) SemLimit(tier string) int {
	if tier == "pro" {
		return c.SemLimitPro
	}
	return c.SemLimitFlash
}

// Load reads the environment and validates it. It does not touch the network or
// the filesystem, so it is safe to call before anything else.
func Load() (Config, error) {
	c := Config{
		DatabaseURL: env("DATABASE_URL", ""),
		RabbitMQURL: env("RABBITMQ_URL", ""),
		RedisURL:    env("REDIS_URL", ""),

		DeepSeekAPIKey:  env("DEEPSEEK_API_KEY", ""),
		DeepSeekBaseURL: env("DEEPSEEK_BASE_URL", "https://api.deepseek.com"),

		WorkerID:    env("WORKER_ID", ""),
		WorkerTiers: list(env("WORKER_TIERS", "flash,pro")),

		Lease:     secs("LEASE_SECONDS", 90),
		Heartbeat: secs("HEARTBEAT_SECONDS", 20),

		MaxAttempts: num("MAX_ATTEMPTS", 3),
		MaxChildren: num("MAX_CHILDREN", 5),
		MaxTurns:    num("MAX_TURNS", 12),
		MaxDepth:    num("MAX_DEPTH", 3),

		WorkspaceRoot: env("WORKSPACE_ROOT", "./.workspace"),
		NotifyURL:     env("NOTIFY_URL", ""),
		MCPConfig:     env("MCP_CONFIG", ""),

		SemLimitFlash: num("SEM_LIMIT_FLASH", 32),
		SemLimitPro:   num("SEM_LIMIT_PRO", 8),
		SemTTL:        secs("SEM_TTL_SECONDS", 300),

		ClaimReclaim: secs("CLAIM_RECLAIM_SECONDS", 120),
		ToolTimeout:  secs("TOOL_TIMEOUT_SECONDS", 60),
		StuckPending: secs("STUCK_PENDING_SECONDS", 180),
		ReaperEvery:  secs("REAPER_INTERVAL_SECONDS", 5),

		RunTokenBudget:   num("RUN_TOKEN_BUDGET", 200000),
		EstTokensPerTask: num("EST_TOKENS_PER_TASK", 8000),

		HTTPAddr: env("HTTP_ADDR", ":8080"),

		DevControls: env("DEV_CONTROLS", "") == "true",
	}
	if err := c.validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c Config) validate() error {
	if c.DatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	// The heartbeat is what lets a short lease survive a long model call. Too
	// close to the lease and a single slow beat expires a healthy task.
	if c.Heartbeat >= c.Lease {
		return fmt.Errorf("HEARTBEAT_SECONDS (%s) must be well under LEASE_SECONDS (%s)",
			c.Heartbeat, c.Lease)
	}
	// Below 2x the lease, the stuck-pending reaper races live dispatches and
	// re-enqueues tasks a worker is about to claim.
	if c.StuckPending < 2*c.Lease {
		return fmt.Errorf("STUCK_PENDING_SECONDS (%s) must be >= 2x LEASE_SECONDS (%s)",
			c.StuckPending, c.Lease)
	}
	// A permit that outlives its task's reassignment by many multiples means
	// retries queue behind permits held by dead processes.
	if c.SemTTL < c.Lease {
		return fmt.Errorf("SEM_TTL_SECONDS (%s) should be at least LEASE_SECONDS (%s)",
			c.SemTTL, c.Lease)
	}
	// A tool claim older than CLAIM_RECLAIM_SECONDS is presumed abandoned. That
	// only holds if no call can legitimately run that long.
	if c.ClaimReclaim <= c.ToolTimeout {
		return fmt.Errorf("CLAIM_RECLAIM_SECONDS (%s) must exceed TOOL_TIMEOUT_SECONDS (%s)",
			c.ClaimReclaim, c.ToolTimeout)
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("MAX_ATTEMPTS must be at least 1")
	}
	if c.MaxChildren < 1 {
		return fmt.Errorf("MAX_CHILDREN must be at least 1")
	}
	if c.MaxDepth < 0 {
		return fmt.Errorf("MAX_DEPTH cannot be negative")
	}
	if c.SemLimitFlash < 1 || c.SemLimitPro < 1 {
		return fmt.Errorf("semaphore limits must be at least 1")
	}
	if c.EstTokensPerTask <= 0 {
		return fmt.Errorf("EST_TOKENS_PER_TASK must be positive")
	}
	for _, t := range c.WorkerTiers {
		if t != "flash" && t != "pro" {
			return fmt.Errorf("WORKER_TIERS: unknown tier %q (want flash or pro)", t)
		}
	}
	return nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func num(key string, def int) int {
	if v, err := strconv.Atoi(env(key, "")); err == nil {
		return v
	}
	return def
}

func secs(key string, def int) time.Duration {
	return time.Duration(num(key, def)) * time.Second
}

func list(v string) []string {
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
