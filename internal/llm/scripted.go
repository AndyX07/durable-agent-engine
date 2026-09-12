package llm

import (
	"context"
	"sync"
)

// Scripted is deterministic and network-free, making it suitable for tests and
// the first end-to-end execution path.
type Scripted struct {
	mu    sync.Mutex
	steps []Step
	err   error
	calls int
}

func NewScripted(steps []Step, err error) *Scripted {
	if len(steps) == 0 {
		steps = []Step{{Result: "scripted response"}}
	}
	return &Scripted{steps: steps, err: err}
}

func (s *Scripted) Step(ctx context.Context, _, _ string, _ []Message, _ []ToolSpec, onToken func(string)) (Step, error) {
	if err := ctx.Err(); err != nil {
		return Step{}, err
	}
	s.mu.Lock()
	index := s.calls
	s.calls++
	step := s.steps[len(s.steps)-1]
	if index < len(s.steps) {
		step = s.steps[index]
	}
	err := s.err
	s.mu.Unlock()
	if err != nil {
		return Step{}, err
	}
	if onToken != nil && step.Result != "" {
		onToken(step.Result)
	}
	return step, nil
}

func (s *Scripted) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}
