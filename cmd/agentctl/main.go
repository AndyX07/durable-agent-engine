package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/model"
)

func main() {
	if len(os.Args) < 3 || os.Args[1] != "run" {
		fmt.Fprintln(os.Stderr, "usage: agentctl run <goal>")
		os.Exit(2)
	}
	endpoint := strings.TrimRight(os.Getenv("COORDINATOR_URL"), "/")
	if endpoint == "" {
		endpoint = "http://localhost:8080"
	}
	goal := strings.Join(os.Args[2:], " ")
	ctx, cancel := context.WithTimeout(context.Background(), 26*time.Minute)
	defer cancel()
	client := &http.Client{Timeout: 30 * time.Second}
	runID, err := submit(ctx, client, endpoint, goal)
	if err != nil {
		fatal(err)
	}
	for {
		view, err := status(ctx, client, endpoint, runID)
		if err != nil {
			fatal(err)
		}
		switch view.Status {
		case model.RunCompleted:
			fmt.Println(view.Result)
			return
		case model.RunFailed:
			fatal(fmt.Errorf("run %s failed", runID))
		case model.RunCancelled:
			fatal(fmt.Errorf("run %s was cancelled", runID))
		}
		select {
		case <-ctx.Done():
			fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func submit(ctx context.Context, client *http.Client, endpoint, goal string) (string, error) {
	payload, err := json.Marshal(map[string]string{"goal": goal})
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/runs", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 8<<10))
		return "", fmt.Errorf("submit run: %s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	var body struct {
		RunID string `json:"run_id"`
	}
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		return "", err
	}
	return body.RunID, nil
}

func status(ctx context.Context, client *http.Client, endpoint, runID string) (model.RunStatusView, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/runs/"+runID, nil)
	if err != nil {
		return model.RunStatusView{}, err
	}
	response, err := client.Do(request)
	if err != nil {
		return model.RunStatusView{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 8<<10))
		return model.RunStatusView{}, fmt.Errorf("read run: %s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	var view model.RunStatusView
	if err := json.NewDecoder(response.Body).Decode(&view); err != nil {
		return model.RunStatusView{}, err
	}
	return view, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "agentctl:", err)
	os.Exit(1)
}
