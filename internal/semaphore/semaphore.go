package semaphore

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const acquireScript = `
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[3]) then
  redis.call('ZADD', KEYS[1], ARGV[1] + ARGV[2], ARGV[4])
  return 1
end
return 0
`

// Semaphore limits concurrent model calls across workers. Redis failures fall
// back to a conservative per-process limiter so inference stays available.
type Semaphore struct {
	client     *redis.Client
	acquire    *redis.Script
	ttl        time.Duration
	limitFlash int
	limitPro   int
	fallback   *local
	// degraded is set while Redis is unreachable, so the switch to the local
	// limit and back is logged once each way rather than on every call.
	degraded atomic.Bool
}

func New(redisURL string, ttl time.Duration, limitFlash, limitPro int) (*Semaphore, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("semaphore TTL must be positive")
	}
	if limitFlash < 1 || limitPro < 1 {
		return nil, fmt.Errorf("semaphore limits must be positive")
	}
	semaphore := &Semaphore{
		acquire:    redis.NewScript(acquireScript),
		ttl:        ttl,
		limitFlash: limitFlash,
		limitPro:   limitPro,
		fallback:   newLocal(1),
	}
	if redisURL == "" {
		return semaphore, nil
	}
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse Redis URL: %w", err)
	}
	semaphore.client = redis.NewClient(options)
	return semaphore, nil
}

// Acquire blocks until the caller owns a permit or its context ends. holderID
// must be unique for each model-call attempt; reusing it would undercount
// concurrent zombie and replacement workers in the sorted set.
func (s *Semaphore) Acquire(ctx context.Context, tier, holderID string) (func(), error) {
	if holderID == "" {
		return nil, fmt.Errorf("semaphore holder ID is required")
	}
	if s.client == nil {
		return s.fallback.Acquire(ctx, tier)
	}
	key := "sem:" + tier
	for {
		now := time.Now().UnixMilli()
		acquired, err := s.acquire.Run(ctx, s.client, []string{key}, now, s.ttl.Milliseconds(), s.limit(tier), holderID).Int()
		if err != nil {
			if ctx.Err() == nil && s.degraded.CompareAndSwap(false, true) {
				log.Printf("semaphore: Redis unreachable (%v); limiting model calls locally until it is back", err)
			}
			return s.fallback.Acquire(ctx, tier)
		}
		if s.degraded.CompareAndSwap(true, false) {
			log.Printf("semaphore: Redis is back")
		}
		if acquired == 1 {
			return s.release(key, holderID), nil
		}
		if err := wait(ctx, 10*time.Millisecond+time.Duration(rand.IntN(21))*time.Millisecond); err != nil {
			return nil, err
		}
	}
}

func (s *Semaphore) Close() error {
	if s.client == nil {
		return nil
	}
	return s.client.Close()
}

func (s *Semaphore) limit(tier string) int {
	if tier == "pro" {
		return s.limitPro
	}
	return s.limitFlash
}

func (s *Semaphore) release(key, holderID string) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = s.client.ZRem(ctx, key, holderID).Err()
		})
	}
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type local struct {
	limit int
	mu    sync.Mutex
	sets  map[string]chan struct{}
}

func newLocal(limit int) *local {
	return &local{limit: limit, sets: make(map[string]chan struct{})}
}

func (l *local) Acquire(ctx context.Context, tier string) (func(), error) {
	l.mu.Lock()
	permits := l.sets[tier]
	if permits == nil {
		permits = make(chan struct{}, l.limit)
		l.sets[tier] = permits
	}
	l.mu.Unlock()
	select {
	case permits <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-permits }) }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
