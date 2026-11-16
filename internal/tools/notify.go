package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
)

// ErrNotPerformed marks a failed call whose effect certainly did not happen,
// such as a request that never reached the server. The ledger releases the
// claim for such a failure even when the tool is not idempotent, so the retry
// tries again instead of failing the task.
var ErrNotPerformed = errors.New("tool call was not performed")

const maxNotifyChars = 2000

// Notify sends a message to an external notification endpoint. It is the one
// tool where running twice is a visible mistake — the recipient gets the
// message twice — so it is not idempotent, and an interrupted call is never
// repeated.
type Notify struct {
	url    string
	client *http.Client
}

func NewNotify(url string, client *http.Client) *Notify {
	if client == nil {
		client = http.DefaultClient
	}
	return &Notify{url: url, client: client}
}

func (*Notify) Spec() llm.ToolSpec {
	return llm.ToolSpec{
		Name:        "notify",
		Description: "Send a message to the operator's notification channel. Every call delivers a real message that cannot be taken back, so call it once, and only when the task asks you to notify someone.",
		Schema: json.RawMessage(fmt.Sprintf(`{
			"type":"object",
			"properties":{"message":{"type":"string","minLength":1,"maxLength":%d}},
			"required":["message"]
		}`, maxNotifyChars)),
	}
}

func (*Notify) Idempotent() bool { return false }

func (n *Notify) Execute(ctx context.Context, task *model.Task, arguments string) (json.RawMessage, error) {
	var args struct {
		Message string `json:"message"`
	}
	if err := DecodeArguments(arguments, &args); err != nil {
		return ErrorResult("invalid arguments: " + err.Error()), nil
	}
	if strings.TrimSpace(args.Message) == "" {
		return ErrorResult("message is required"), nil
	}
	if length := len([]rune(args.Message)); length > maxNotifyChars {
		return ErrorResult(fmt.Sprintf("message is %d characters; the limit is %d", length, maxNotifyChars)), nil
	}

	body, err := json.Marshal(map[string]string{"run_id": task.RunID, "task_id": task.ID, "message": args.Message})
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, n.url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: build request: %v", ErrNotPerformed, err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := n.client.Do(request)
	if err != nil {
		if neverSent(err) {
			return nil, fmt.Errorf("%w: %v", ErrNotPerformed, err)
		}
		// The request may have arrived before the connection failed.
		return nil, fmt.Errorf("notify request failed, delivery unknown: %w", err)
	}
	defer response.Body.Close()
	detail, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))

	switch status := response.StatusCode; {
	case status >= 200 && status < 300:
		var receipt struct {
			ID int `json:"id"`
		}
		_ = json.Unmarshal(detail, &receipt)
		return json.Marshal(map[string]any{"delivered": true, "id": receipt.ID})
	case status == http.StatusTooManyRequests:
		return nil, fmt.Errorf("%w: notifier is rate limiting", ErrNotPerformed)
	case status >= 400 && status < 500:
		// Refused outright, so nothing was delivered; the model can fix it.
		return ErrorResult(fmt.Sprintf("notifier rejected the message (%s): %s", response.Status, strings.TrimSpace(string(detail)))), nil
	default:
		// A server error can come after the message was already handled.
		return nil, fmt.Errorf("notifier answered %s, delivery unknown", response.Status)
	}
}

// neverSent reports a failure to connect at all — refused, unreachable, or a
// name that does not resolve — which means no request reached the server.
func neverSent(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}
