package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"github.com/AndyX07/durable-agent-engine/internal/broker"
	"github.com/AndyX07/durable-agent-engine/internal/config"
	"github.com/AndyX07/durable-agent-engine/internal/ledger"
	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/mcptools"
	"github.com/AndyX07/durable-agent-engine/internal/semaphore"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/AndyX07/durable-agent-engine/internal/tokens"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
	"github.com/AndyX07/durable-agent-engine/internal/worker"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	queue, err := broker.Open(cfg.RabbitMQURL)
	if err != nil {
		log.Fatal(err)
	}
	defer queue.Close()
	modelSemaphore, err := semaphore.New(cfg.RedisURL, cfg.SemTTL, cfg.SemLimitFlash, cfg.SemLimitPro)
	if err != nil {
		log.Fatal(err)
	}
	defer modelSemaphore.Close()
	var tokenPublisher worker.TokenPublisher
	if cfg.RedisURL == "" {
		log.Printf("REDIS_URL is unset; token streaming is disabled")
	} else if tokenStream, err := tokens.New(cfg.RedisURL); err != nil {
		log.Printf("token streaming disabled: %v", err)
	} else {
		defer tokenStream.Close()
		tokenPublisher = tokenStream
	}

	// MCP tools are gathered before the worker announces itself, because it
	// waits until every configured server answers.
	var mcpTools []tools.Tool
	if cfg.MCPConfig != "" {
		servers, err := mcptools.LoadConfig(cfg.MCPConfig, cfg.ToolTimeout, os.LookupEnv)
		if err != nil {
			log.Fatal(err)
		}
		toolset, err := mcptools.Connect(ctx, servers, log.Printf)
		if err != nil {
			log.Fatal(err)
		}
		defer toolset.Close()
		mcpTools = toolset.Tools
	}

	var inFlight atomic.Int32
	slot := make(chan struct{}, 1)
	heartbeats := make(chan error, 1)
	go func() {
		heartbeats <- worker.RunHeartbeats(ctx, db, cfg.WorkerID, cfg.WorkerTiers, func() int { return int(inFlight.Load()) }, cfg.Heartbeat)
	}()
	// Without an API key the worker follows playbook prompts (the chaos harness)
	// and answers anything else with a fixed reply.
	// PLAYBOOK_WITNESS_URL is a chaos-harness hook: the playbook model reports
	// each live model call there. It is unset everywhere else.
	var modelClient llm.Model = llm.PlaybookModel{Witness: os.Getenv("PLAYBOOK_WITNESS_URL"), WorkerID: cfg.WorkerID}
	if cfg.DeepSeekAPIKey != "" {
		modelClient = llm.NewDeepSeek(cfg.DeepSeekAPIKey, cfg.DeepSeekBaseURL)
		log.Printf("worker using DeepSeek model client")
	} else {
		log.Printf("DEEPSEEK_API_KEY is unset; worker using the playbook model")
	}
	workspace, err := tools.NewWorkspace(cfg.WorkspaceRoot)
	if err != nil {
		log.Fatal(err)
	}
	available := workspace.Tools()
	if cfg.NotifyURL != "" {
		available = append(available, tools.NewNotify(cfg.NotifyURL, nil))
		log.Printf("notify tool posts to %s", cfg.NotifyURL)
	} else {
		log.Printf("NOTIFY_URL is unset; notify tool disabled")
	}
	available = append(available, mcpTools...)
	toolRegistry, err := tools.NewRegistry(available...)
	if err != nil {
		log.Fatal(err)
	}
	toolRunner := ledger.Runner{
		Store: db, Tools: toolRegistry, WorkerID: cfg.WorkerID,
		ReclaimAfter: cfg.ClaimReclaim, ToolTimeout: cfg.ToolTimeout, Logger: log.Default(),
	}
	processor := worker.Processor{
		Store: db, Publisher: queue, Model: modelClient, Semaphore: modelSemaphore, Tokens: tokenPublisher, Tools: toolRunner, WorkerID: cfg.WorkerID,
		Lease: cfg.Lease, HeartbeatInterval: cfg.Heartbeat, MaxChildren: cfg.MaxChildren, MaxDepth: cfg.MaxDepth,
		MaxTurns: cfg.MaxTurns, InFlight: &inFlight, Slot: slot, Logger: log.Default(),
	}
	if cfg.DevControls {
		go worker.ObeyCommands(ctx, db, cfg.WorkerID, os.Exit, log.Default())
		log.Printf("DEV_CONTROLS is on: this worker can be killed from the web UI")
	}
	for _, tier := range cfg.WorkerTiers {
		deliveries, err := queue.Consume("tasks." + tier)
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			for delivery := range deliveries {
				processor.Handle(ctx, broker.Delivery{Delivery: delivery})
			}
		}()
	}
	select {
	case err := <-heartbeats:
		if err != nil {
			log.Fatal(err)
		}
	case <-ctx.Done():
	}
}
