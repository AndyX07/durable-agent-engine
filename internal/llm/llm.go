package llm

import "context"

type Role string

const RoleUser Role = "user"

type Message struct {
	Role    Role
	Content string
}

type Usage struct {
	PromptTokens     int
	CompletionTokens int
	CachedTokens     int
}

type Step struct {
	Result string
	Usage  Usage
}

type Model interface {
	Step(ctx context.Context, tier string, messages []Message, onToken func(string)) (Step, error)
}
