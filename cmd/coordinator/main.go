package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/broker"
	"github.com/AndyX07/durable-agent-engine/internal/config"
	"github.com/AndyX07/durable-agent-engine/internal/coord"
	"github.com/AndyX07/durable-agent-engine/internal/semaphore"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/AndyX07/durable-agent-engine/internal/tokens"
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

	gateway := coord.NewGateway(db, log.Default())
	cluster := coord.Cluster{Workers: db, Heartbeat: cfg.Heartbeat, Queues: queue}
	if cfg.RedisURL != "" {
		// Read-only here: the coordinator never acquires a permit, it only
		// reports how many the workers hold.
		permits, err := semaphore.New(cfg.RedisURL, cfg.SemTTL, cfg.SemLimitFlash, cfg.SemLimitPro)
		if err != nil {
			log.Fatal(err)
		}
		defer permits.Close()
		cluster.Permits = permits
	}
	mux := http.NewServeMux()
	if cfg.DevControls {
		cluster.Control = db
		mux.Handle("POST /workers/{id}/kill", cluster.KillHandler())
		log.Printf("DEV_CONTROLS is on: anyone who can reach this port can kill workers")
	}
	mux.Handle("GET /cluster", coord.ClusterHandler(cluster))
	mux.Handle("GET /runs", coord.RunListHandler(db))
	mux.Handle("POST /runs", coord.RunsHandler(db, cfg.RunTokenBudget))
	mux.Handle("GET /runs/{id}", coord.RunHandler(db))
	mux.Handle("POST /runs/{id}/cancel", coord.CancelHandler(db, cfg.EstTokensPerTask))
	mux.Handle("GET /runs/{id}/effects", coord.EffectsHandler(db, cfg.ClaimReclaim))
	// The workers write a run's files; the coordinator only reads them, so in
	// Compose it mounts the shared workspace read-only.
	files := coord.RunFiles{Runs: db, Root: cfg.WorkspaceRoot}
	mux.Handle("GET /runs/{id}/files", files.ListHandler())
	mux.Handle("GET /runs/{id}/files/{path...}", files.FileHandler())
	mux.Handle("GET /runs/{id}/events", gateway.EventsHandler())
	mux.Handle("GET /metrics", coord.MetricsHandler(db))
	mux.Handle("POST /tasks/{id}/replay", coord.TaskReplayHandler(db, cfg.EstTokensPerTask))
	server := &http.Server{Addr: cfg.HTTPAddr, Handler: mux}
	relay := coord.OutboxRelay{Store: db, Publisher: queue, IsConnectionError: broker.IsConnectionError, Logger: log.Default()}
	reapers := coord.Reapers{
		Store: db, MaxAttempts: cfg.MaxAttempts, EstTokensPerTask: cfg.EstTokensPerTask,
		StuckPending: cfg.StuckPending, Interval: cfg.ReaperEvery, Logger: log.Default(),
	}
	go relay.Run(ctx)
	go reapers.Run(ctx)
	go gateway.ListenEvents(ctx, db)
	if cfg.RedisURL == "" {
		log.Printf("REDIS_URL is unset; token streaming is disabled")
	} else if tokenStream, err := tokens.New(cfg.RedisURL); err != nil {
		log.Printf("token streaming disabled: %v", err)
	} else {
		defer tokenStream.Close()
		go gateway.ConsumeTokens(ctx, tokenStream)
	}
	results, err := queue.Consume(broker.ResultsQueue)
	if err != nil {
		log.Fatal(err)
	}
	applier := coord.ResultApplier{
		Store: db, MaxAttempts: cfg.MaxAttempts, MaxChildren: cfg.MaxChildren,
		MaxDepth: cfg.MaxDepth, EstTokensPerTask: cfg.EstTokensPerTask, Logger: log.Default(),
	}
	go func() {
		for delivery := range results {
			applier.Apply(ctx, broker.Delivery{Delivery: delivery})
		}
	}()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()

	log.Printf("coordinator listening on %s", cfg.HTTPAddr)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
