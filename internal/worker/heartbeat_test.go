package worker

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeRegistry struct {
	mu    sync.Mutex
	calls int
	last  struct {
		id       string
		tiers    []string
		inFlight int
	}
}

func (f *fakeRegistry) UpsertWorker(_ context.Context, id string, tiers []string, inFlight int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.last.id = id
	f.last.tiers = tiers
	f.last.inFlight = inFlight
	return nil
}

func TestRunHeartbeatsRegistersImmediately(t *testing.T) {
	registry := new(fakeRegistry)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunHeartbeats(ctx, registry, "worker-1", []string{"flash", "pro"}, func() int { return 0 }, time.Hour)
	}()

	require.Eventually(t, func() bool {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		return registry.calls == 1
	}, time.Second, 10*time.Millisecond)
	cancel()
	require.NoError(t, <-done)

	registry.mu.Lock()
	defer registry.mu.Unlock()
	require.Equal(t, "worker-1", registry.last.id)
	require.Equal(t, []string{"flash", "pro"}, registry.last.tiers)
}

func TestRunHeartbeatsRejectsInvalidConfiguration(t *testing.T) {
	registry := new(fakeRegistry)
	require.Error(t, RunHeartbeats(context.Background(), registry, "", nil, func() int { return 0 }, time.Second))
	require.Error(t, RunHeartbeats(context.Background(), registry, "worker-1", nil, func() int { return 0 }, 0))
}
