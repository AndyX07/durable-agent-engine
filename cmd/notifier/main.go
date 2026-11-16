package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/notifier"
)

// The notifier stands in for an external service, so it reads its two
// settings directly instead of loading the engine's configuration.
func main() {
	addr := os.Getenv("NOTIFIER_ADDR")
	if addr == "" {
		addr = ":8090"
	}
	delay := time.Duration(0)
	if value := os.Getenv("NOTIFIER_DELAY_SECONDS"); value != "" {
		seconds, err := strconv.Atoi(value)
		if err != nil || seconds < 0 {
			log.Fatalf("NOTIFIER_DELAY_SECONDS must be a non-negative integer, got %q", value)
		}
		delay = time.Duration(seconds) * time.Second
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	server := &notifier.Server{Delay: delay, OnDelivery: func(delivery notifier.Delivery) {
		log.Printf("delivery %d for run %s task %s: %q", delivery.ID, delivery.RunID, delivery.TaskID, delivery.Message)
	}}
	httpServer := &http.Server{Addr: addr, Handler: server.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	log.Printf("notifier listening on %s (response delay %s)", addr, delay)
	if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
