package mcptools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/tools"
)

// maxToolName is the longest function name the model APIs accept.
const maxToolName = 64

// Model APIs accept only these characters in a function name; MCP tool names
// may also contain dots.
var invalidNameChars = regexp.MustCompile(`[^A-Za-z0-9_-]`)

// retryEvery is how long Connect waits before asking a server again.
var retryEvery = 2 * time.Second

// Toolset is the MCP tools a worker offers, and the sessions behind them.
type Toolset struct {
	Tools       []tools.Tool
	connections []*connection
}

// Connect asks every configured server for its tools, waiting for any that
// is not up yet. A server that turns the worker away is not waited for:
// waiting cannot fix a wrong token, so Connect fails at once and says so.
// Every worker must offer the same tools: they are part of each journaled
// model request, so a worker that started without some of them would fail
// the determinism check when it replays a task. For the same reason the
// tools come back sorted by name.
func Connect(ctx context.Context, servers []Server, logf func(string, ...any)) (*Toolset, error) {
	set := &Toolset{}
	for _, config := range servers {
		if config.TimeoutSeconds <= 0 {
			set.Close()
			return nil, fmt.Errorf("MCP server %s: timeout_seconds must be positive", config.Name)
		}
		conn := newConnection(config)
		set.connections = append(set.connections, conn)
		for {
			attempt, cancel := context.WithTimeout(ctx, config.timeout())
			listed, err := conn.listTools(attempt)
			cancel()
			if err == nil {
				built, err := buildTools(conn, listed)
				if err != nil {
					set.Close()
					return nil, fmt.Errorf("MCP server %s: %w", config.Name, err)
				}
				set.Tools = append(set.Tools, built...)
				logf("MCP server %s offers %d tools", config.Name, len(built))
				break
			}
			var denied *deniedError
			if errors.As(err, &denied) {
				set.Close()
				return nil, fmt.Errorf("MCP server %s turned the worker away (%v): %s", config.Name, denied, credentialsAdvice(config))
			}
			logf("waiting for MCP server %s at %s: %v", config.Name, config.URL, err)
			select {
			case <-ctx.Done():
				set.Close()
				return nil, fmt.Errorf("MCP server %s never answered: %w", config.Name, err)
			case <-time.After(retryEvery):
			}
		}
	}
	sort.Slice(set.Tools, func(i, j int) bool { return set.Tools[i].Spec().Name < set.Tools[j].Spec().Name })
	return set, nil
}

// credentialsAdvice says what to check when a server turns the worker away.
// It names the headers but never their values, which may be secrets.
func credentialsAdvice(config Server) string {
	names := make([]string, 0, len(config.Headers))
	for name := range config.Headers {
		names = append(names, name)
	}
	sort.Strings(names)
	advice := "it wants credentials, and its config sends no headers"
	if len(names) > 0 {
		advice = "check the credentials in its headers (" + strings.Join(names, ", ") + ")"
	}
	return advice + ". Workers can't sign in through a browser, so a server that only allows OAuth sign-in can't be used"
}

// Close ends every session.
func (s *Toolset) Close() {
	for _, conn := range s.connections {
		conn.close()
	}
}

func buildTools(conn *connection, listed []*mcp.Tool) ([]tools.Tool, error) {
	config := conn.config
	remoteFor := make(map[string]string, len(listed))
	built := make([]tools.Tool, 0, len(listed))
	for _, remote := range listed {
		name := config.Name + "__" + invalidNameChars.ReplaceAllString(remote.Name, "_")
		if len(name) > maxToolName {
			return nil, fmt.Errorf("tool %q: %q is longer than the %d characters model APIs allow", remote.Name, name, maxToolName)
		}
		if other, clash := remoteFor[name]; clash {
			return nil, fmt.Errorf("tools %q and %q would both be named %q", other, remote.Name, name)
		}
		remoteFor[name] = remote.Name

		schema, err := inputSchema(remote.InputSchema)
		if err != nil {
			return nil, fmt.Errorf("tool %q: %w", remote.Name, err)
		}
		idempotent, overridden := config.safety(remote.Name)
		if !overridden {
			idempotent = annotatedSafe(remote.Annotations)
		}
		built = append(built, &Tool{
			conn:       conn,
			remote:     remote.Name,
			spec:       llm.ToolSpec{Name: name, Description: description(remote), Schema: schema},
			idempotent: idempotent,
		})
	}

	offered := make(map[string]bool, len(listed))
	for _, remote := range listed {
		offered[remote.Name] = true
	}
	for _, name := range append(append([]string{}, config.Idempotent...), config.NotIdempotent...) {
		if !offered[name] {
			return nil, fmt.Errorf("the config lists tool %q, but the server has no such tool", name)
		}
	}
	return built, nil
}

// annotatedSafe trusts a tool to be safe to repeat only if its annotations
// say it changes nothing, or that repeating it has no further effect. A tool
// without annotations is not, so a server that labels nothing can cost a
// retry but never a duplicate effect.
func annotatedSafe(annotations *mcp.ToolAnnotations) bool {
	return annotations != nil && (annotations.ReadOnlyHint || annotations.IdempotentHint)
}

func description(tool *mcp.Tool) string {
	switch {
	case tool.Description != "":
		return tool.Description
	case tool.Title != "":
		return tool.Title
	case tool.Annotations != nil:
		return tool.Annotations.Title
	}
	return ""
}

func inputSchema(schema any) (json.RawMessage, error) {
	if schema == nil {
		return json.RawMessage(`{"type":"object","properties":{}}`), nil
	}
	encoded, err := json.Marshal(schema) // map keys come out sorted, the same on every worker
	if err != nil {
		return nil, fmt.Errorf("input schema: %w", err)
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(encoded, &object) != nil || object == nil {
		return nil, fmt.Errorf("input schema is not a JSON object")
	}
	return encoded, nil
}
