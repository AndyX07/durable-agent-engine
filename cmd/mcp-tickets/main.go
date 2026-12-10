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

	"github.com/AndyX07/durable-agent-engine/internal/tickets"
)

// The tickets server stands in for a third-party MCP server, so it reads its
// one setting directly instead of loading the engine's configuration.
func main() {
	addr := os.Getenv("TICKETS_ADDR")
	if addr == "" {
		addr = ":8091"
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	server := &tickets.Server{OnCall: func(tool, detail string) {
		log.Printf("%s %q", tool, detail)
	}}
	httpServer := &http.Server{Addr: addr, Handler: server.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	log.Printf("tickets MCP server listening on %s/mcp", addr)
	if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
