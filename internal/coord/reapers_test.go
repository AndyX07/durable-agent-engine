package coord

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeRecoveryStore struct {
	expiredCalls int
	pendingCalls int
	orphanCalls  int
	expiredArgs  struct{ maxAttempts, estimate, limit int }
	pendingAge   time.Duration
}

func (f *fakeRecoveryStore) ReapExpired(_ context.Context, maxAttempts, estimate, limit int) (int, error) {
	f.expiredCalls++
	f.expiredArgs.maxAttempts, f.expiredArgs.estimate, f.expiredArgs.limit = maxAttempts, estimate, limit
	return 0, nil
}

func (f *fakeRecoveryStore) ReapStuckPending(_ context.Context, age time.Duration, _ int) (int, error) {
	f.pendingCalls++
	f.pendingAge = age
	return 0, nil
}

func (f *fakeRecoveryStore) ReapOrphanedParents(context.Context, int) (int, error) {
	f.orphanCalls++
	return 0, nil
}

func TestReapersDrainAllRecoveryPaths(t *testing.T) {
	store := new(fakeRecoveryStore)
	Reapers{Store: store, MaxAttempts: 3, EstTokensPerTask: 8000, StuckPending: 3 * time.Minute, BatchSize: 7}.Drain(context.Background())
	require.Equal(t, 1, store.expiredCalls)
	require.Equal(t, 1, store.pendingCalls)
	require.Equal(t, 1, store.orphanCalls)
	require.Equal(t, 3, store.expiredArgs.maxAttempts)
	require.Equal(t, 8000, store.expiredArgs.estimate)
	require.Equal(t, 7, store.expiredArgs.limit)
	require.Equal(t, 3*time.Minute, store.pendingAge)
}
