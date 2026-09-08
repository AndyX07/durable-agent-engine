package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/AndyX07/durable-agent-engine/internal/config"
	"github.com/AndyX07/durable-agent-engine/internal/store"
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

	if err := worker.RunHeartbeats(ctx, db, cfg.WorkerID, cfg.WorkerTiers, func() int { return 0 }, cfg.Heartbeat); err != nil {
		log.Fatal(err)
	}
}
