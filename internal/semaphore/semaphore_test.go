package semaphore

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestLocalFallbackLimitsOneCallPerTier(t *testing.T) {
	semaphore, err := New("", time.Second, 8, 2)
	require.NoError(t, err)
	first, err := semaphore.Acquire(context.Background(), "flash", "first")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = semaphore.Acquire(ctx, "flash", "second")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	first()
	second, err := semaphore.Acquire(context.Background(), "flash", "second")
	require.NoError(t, err)
	second()
}

func TestRedisFailureFallsBackToLocalLimit(t *testing.T) {
	semaphore, err := New("redis://127.0.0.1:1/0", time.Second, 8, 2)
	require.NoError(t, err)
	first, err := semaphore.Acquire(context.Background(), "flash", "first")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = semaphore.Acquire(ctx, "flash", "second")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	first()
}

func TestRedisSemaphoreReclaimsExpiredPermit(t *testing.T) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Skip("REDIS_URL is required for the Redis integration test")
	}
	semaphore, err := New(redisURL, 75*time.Millisecond, 1, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, semaphore.Close()) })
	tier := "test-" + uuid.NewString()
	_, err = semaphore.Acquire(context.Background(), tier, "dead-holder")
	require.NoError(t, err)

	blocked, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err = semaphore.Acquire(blocked, tier, "replacement-before-expiry")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	time.Sleep(100 * time.Millisecond)
	release, err := semaphore.Acquire(context.Background(), tier, "replacement-after-expiry")
	require.NoError(t, err)
	release()
}
