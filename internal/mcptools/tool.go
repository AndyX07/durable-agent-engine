package mcptools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
)

// maxResultBytes caps the text of a result. Results are journaled and sent
// back to the model, so an unbounded one would bloat both.
const maxResultBytes = 64 << 10

// Tool is one MCP server tool, offered to the model as an engine tool.
type Tool struct {
	conn       *connection
	remote     string // the tool's name on its server
	spec       llm.ToolSpec
	idempotent bool
}

func (t *Tool) Spec() llm.ToolSpec { return t.spec }

// Idempotent is the server's annotation, unless the config overrides it.
func (t *Tool) Idempotent() bool { return t.idempotent }

func (t *Tool) Execute(ctx context.Context, _ *model.Task, arguments string) (json.RawMessage, error) {
	var object map[string]json.RawMessage
	if err := tools.DecodeArguments(arguments, &object); err != nil {
		return tools.ErrorResult("arguments must be a JSON object: " + err.Error()), nil
	}
	if object == nil {
		object = map[string]json.RawMessage{} // "null"
	}

	ctx, cancel := context.WithTimeout(ctx, t.conn.config.timeout())
	defer cancel()
	result, err := t.conn.call(ctx, t.remote, object)
	if err != nil {
		if message, refused := refusal(err); refused {
			return tools.ErrorResult("the server refused the call: " + message), nil
		}
		return nil, failure(t.conn.config.Name, err)
	}
	return convert(result)
}

// convert turns a call's result into the JSON that is journaled and shown to
// the model.
func convert(result *mcp.CallToolResult) (json.RawMessage, error) {
	text := describe(result.Content)
	if result.IsError {
		// The tool ran and reported a problem; the model decides what next.
		if text == "" {
			text = "the tool reported an error"
		}
		clipped, _ := clip(text)
		return tools.ErrorResult(clipped), nil
	}
	if result.StructuredContent != nil {
		if encoded, err := json.Marshal(result.StructuredContent); err == nil && len(encoded) <= maxResultBytes {
			return encoded, nil
		}
	}
	clipped, truncated := clip(text)
	body := map[string]any{"text": clipped}
	if truncated {
		body["truncated"] = true
	}
	return json.Marshal(body)
}

// describe joins a result's content into text. Binary content is described
// rather than kept: the journal stores every result, and the model is sent
// text.
func describe(content []mcp.Content) string {
	parts := make([]string, 0, len(content))
	for _, block := range content {
		switch block := block.(type) {
		case *mcp.TextContent:
			parts = append(parts, block.Text)
		case *mcp.ImageContent:
			parts = append(parts, fmt.Sprintf("[image: %s, %d bytes, not shown]", block.MIMEType, len(block.Data)))
		case *mcp.AudioContent:
			parts = append(parts, fmt.Sprintf("[audio: %s, %d bytes, not shown]", block.MIMEType, len(block.Data)))
		case *mcp.ResourceLink:
			parts = append(parts, fmt.Sprintf("[resource link: %s %s]", block.Name, block.URI))
		case *mcp.EmbeddedResource:
			switch resource := block.Resource; {
			case resource == nil:
			case resource.Text != "":
				parts = append(parts, resource.Text)
			default:
				parts = append(parts, fmt.Sprintf("[resource: %s %s, %d bytes, not shown]", resource.URI, resource.MIMEType, len(resource.Blob)))
			}
		default:
			parts = append(parts, "[unsupported content, not shown]")
		}
	}
	return strings.Join(parts, "\n")
}

// clip cuts text to maxResultBytes without splitting a character.
func clip(text string) (string, bool) {
	if len(text) <= maxResultBytes {
		return text, false
	}
	cut := maxResultBytes
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut], true
}
