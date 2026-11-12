package tokens

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/redis/go-redis/v9"
)

// Channel carries every run's chunks; each payload names its run, and the
// coordinator's hub routes chunks to that run's SSE clients.
const Channel = "run-tokens"

type Redis struct {
	client *redis.Client
}

func New(redisURL string) (*Redis, error) {
	if redisURL == "" {
		return nil, fmt.Errorf("Redis URL is required for token streaming")
	}
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse Redis URL: %w", err)
	}
	return &Redis{client: redis.NewClient(options)}, nil
}

// PublishToken is best effort: the short timeout bounds how long a slow Redis
// can stall the model stream that calls it.
func (r *Redis) PublishToken(ctx context.Context, token model.Token) error {
	body, err := json.Marshal(token)
	if err != nil {
		return err
	}
	publishCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	return r.client.Publish(publishCtx, Channel, body).Err()
}

// SubscribeTokens delivers chunks until ctx ends or the subscription fails.
// Chunks published while nobody is subscribed are simply gone.
func (r *Redis) SubscribeTokens(ctx context.Context, onToken func(model.Token)) error {
	pubsub := r.client.Subscribe(ctx, Channel)
	defer pubsub.Close()
	// Receive confirms the subscription, so an unreachable Redis is reported
	// here instead of hiding behind the client's background reconnects.
	if _, err := pubsub.Receive(ctx); err != nil {
		return err
	}
	messages := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case message, ok := <-messages:
			if !ok {
				return errors.New("token subscription closed")
			}
			var token model.Token
			if err := json.Unmarshal([]byte(message.Payload), &token); err != nil || token.RunID == "" || token.TaskID == "" {
				continue
			}
			onToken(token)
		}
	}
}

func (r *Redis) Close() error {
	return r.client.Close()
}
