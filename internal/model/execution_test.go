package model

import "testing"

func TestUsageTotalDoesNotCountCachedTokensTwice(t *testing.T) {
	// Figures from a live DeepSeek call: 1024 of the 1119 prompt tokens were
	// cache hits, so the call processed 1119 + 55 tokens, not 1119 + 55 + 1024.
	usage := Usage{PromptTokens: 1119, CompletionTokens: 55, CachedTokens: 1024}
	if got := usage.Total(); got != 1174 {
		t.Fatalf("Total() = %d, want 1174", got)
	}
}
