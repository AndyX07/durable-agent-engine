// Package mcptools offers the tools of MCP servers to the model as engine
// tools. Each call still goes through the journal and the side-effect ledger,
// so it is replayed after a crash, and a call that is not safe to repeat is
// never sent twice.
package mcptools

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

// Server is one entry of the MCP_CONFIG file.
type Server struct {
	// Name prefixes the server's tools (name__tool), so two servers' tools
	// cannot collide.
	Name string `json:"name"`
	// URL is the server's Streamable HTTP endpoint.
	URL string `json:"url"`
	// TimeoutSeconds bounds each call. LoadConfig fills in
	// TOOL_TIMEOUT_SECONDS when it is left out, and refuses a longer one, so
	// CLAIM_RECLAIM_SECONDS stays longer than any call.
	TimeoutSeconds int `json:"timeout_seconds"`
	// Headers are sent with every request, typically a token. A value may name
	// environment variables as ${NAME}, so secrets stay out of the file.
	Headers map[string]string `json:"headers"`
	// Idempotent and NotIdempotent override what the server's annotations say
	// about whether a tool is safe to repeat. Annotations are only hints.
	Idempotent    []string `json:"idempotent"`
	NotIdempotent []string `json:"not_idempotent"`
}

func (s Server) timeout() time.Duration { return time.Duration(s.TimeoutSeconds) * time.Second }

type file struct {
	Servers []Server `json:"servers"`
}

var (
	// No underscores: "__" separates the server's name from the tool's.
	serverName  = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,19}$`)
	headerName  = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
	envVariable = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)
)

// LoadConfig reads and checks an MCP_CONFIG file. lookup resolves the
// ${NAME} references in header values, normally os.LookupEnv.
func LoadConfig(path string, toolTimeout time.Duration, lookup func(string) (string, bool)) ([]Server, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("MCP_CONFIG: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields() // a misspelt key would otherwise be ignored silently
	var parsed file
	if err := decoder.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("MCP_CONFIG %s: %w", path, err)
	}

	seen := make(map[string]bool, len(parsed.Servers))
	for i := range parsed.Servers {
		server := &parsed.Servers[i]
		if err := server.check(toolTimeout, lookup); err != nil {
			return nil, fmt.Errorf("MCP_CONFIG %s: server %q: %w", path, server.Name, err)
		}
		if seen[server.Name] {
			return nil, fmt.Errorf("MCP_CONFIG %s: server name %q is used twice", path, server.Name)
		}
		seen[server.Name] = true
	}
	return parsed.Servers, nil
}

func (s *Server) check(toolTimeout time.Duration, lookup func(string) (string, bool)) error {
	if !serverName.MatchString(s.Name) {
		return fmt.Errorf("name must be 1-20 lowercase letters, digits or dashes")
	}
	endpoint, err := url.Parse(s.URL)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" {
		return fmt.Errorf("url must be an http or https URL")
	}

	switch {
	case s.TimeoutSeconds < 0:
		return fmt.Errorf("timeout_seconds cannot be negative")
	case s.TimeoutSeconds == 0:
		s.TimeoutSeconds = int(toolTimeout / time.Second)
	case s.timeout() > toolTimeout:
		// The ledger presumes a claim older than CLAIM_RECLAIM_SECONDS is
		// abandoned, which holds only while no call can run longer than
		// TOOL_TIMEOUT_SECONDS.
		return fmt.Errorf("timeout_seconds (%d) exceeds TOOL_TIMEOUT_SECONDS (%s); raise TOOL_TIMEOUT_SECONDS, and CLAIM_RECLAIM_SECONDS above it",
			s.TimeoutSeconds, toolTimeout)
	}

	for name, value := range s.Headers {
		if !headerName.MatchString(name) {
			return fmt.Errorf("header %q is not a valid header name", name)
		}
		// The MCP transport sets these itself.
		if canonical := http.CanonicalHeaderKey(name); strings.HasPrefix(canonical, "Mcp-") ||
			canonical == "Content-Type" || canonical == "Accept" || canonical == "Last-Event-Id" {
			return fmt.Errorf("header %q is set by the MCP transport and cannot be configured", name)
		}
		expanded, err := expand(value, lookup)
		if err != nil {
			return fmt.Errorf("header %q: %w", name, err)
		}
		s.Headers[name] = expanded
	}

	overridden := make(map[string]bool, len(s.Idempotent))
	for _, tool := range s.Idempotent {
		overridden[tool] = true
	}
	for _, tool := range s.NotIdempotent {
		if overridden[tool] {
			return fmt.Errorf("tool %q is listed as both idempotent and not_idempotent", tool)
		}
	}
	return nil
}

// expand replaces each ${NAME} with that environment variable. A variable
// that is unset or empty is an error, so a missing token fails at startup
// rather than at the first call.
func expand(value string, lookup func(string) (string, bool)) (string, error) {
	var missing []string
	expanded := envVariable.ReplaceAllStringFunc(value, func(reference string) string {
		name := envVariable.FindStringSubmatch(reference)[1]
		resolved, ok := lookup(name)
		if !ok || resolved == "" {
			missing = append(missing, name)
		}
		return resolved
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("environment variable %s is not set", strings.Join(missing, ", "))
	}
	return expanded, nil
}

// safety is the per-tool override from the config, if any.
func (s *Server) safety(tool string) (idempotent, overridden bool) {
	for _, name := range s.Idempotent {
		if name == tool {
			return true, true
		}
	}
	for _, name := range s.NotIdempotent {
		if name == tool {
			return false, true
		}
	}
	return false, false
}
