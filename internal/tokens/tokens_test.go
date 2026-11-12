package tokens

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

func TestPublishedTokenReachesSubscriber(t *testing.T) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Skip("REDIS_URL is required for the Redis integration test")
	}
	stream, err := New(redisURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stream.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	received := make(chan model.Token, 1)
	go func() {
		_ = stream.SubscribeTokens(ctx, func(token model.Token) {
			select {
			case received <- token:
			default:
			}
		})
	}()

	// Pub/sub drops anything published before the subscription exists, so
	// keep publishing until the subscriber is listening.
	want := model.Token{RunID: "run", TaskID: "task", Chunk: "hello"}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case got := <-received:
			require.Equal(t, want, got)
			return
		case <-ticker.C:
			require.NoError(t, stream.PublishToken(ctx, want))
		case <-ctx.Done():
			t.Fatal("token was not received")
		}
	}
}
