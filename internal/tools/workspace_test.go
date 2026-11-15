package tools

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/stretchr/testify/require"
)

const (
	runA = "11111111-1111-1111-1111-111111111111"
	runB = "22222222-2222-2222-2222-222222222222"
)

func newWorkspace(t *testing.T) (*Workspace, map[string]Tool) {
	t.Helper()
	workspace, err := NewWorkspace(t.TempDir())
	require.NoError(t, err)
	byName := make(map[string]Tool)
	for _, tool := range workspace.Tools() {
		byName[tool.Spec().Name] = tool
	}
	return workspace, byName
}

// call runs a tool and decodes its result. It fails the test on a returned
// error, since every case here is either success or a result for the model.
func call(t *testing.T, tool Tool, runID string, arguments string) map[string]any {
	t.Helper()
	raw, err := tool.Execute(context.Background(), &model.Task{RunID: runID}, arguments)
	require.NoError(t, err)
	var result map[string]any
	require.NoError(t, json.Unmarshal(raw, &result))
	return result
}

func args(t *testing.T, fields map[string]string) string {
	t.Helper()
	encoded, err := json.Marshal(fields)
	require.NoError(t, err)
	return string(encoded)
}

func TestCleanPath(t *testing.T) {
	for _, test := range []struct {
		raw, want, err string
	}{
		{raw: "notes/a.md", want: "notes/a.md"},
		{raw: "./notes//a.md", want: "notes/a.md"},
		{raw: `notes\a.md`, want: "notes/a.md"},
		{raw: "notes/../a.md", want: "a.md"},
		{raw: "", want: "."},
		{raw: ".", want: "."},
		{raw: "..", err: "escapes"},
		{raw: "../secret", err: "escapes"},
		{raw: "notes/../../secret", err: "escapes"},
		{raw: `..\secret`, err: "escapes"},
		{raw: "/etc/passwd", err: "relative"},
		{raw: `\windows\system32`, err: "relative"},
		{raw: "a\x00b", err: "NUL"},
	} {
		got, err := cleanPath(test.raw)
		if test.err != "" {
			require.ErrorContains(t, err, test.err, "path %q", test.raw)
			continue
		}
		require.NoError(t, err, "path %q", test.raw)
		require.Equal(t, test.want, got, "path %q", test.raw)
	}
}

func TestWriteThenReadRoundTrip(t *testing.T) {
	_, tools := newWorkspace(t)
	written := call(t, tools["write_file"], runA, args(t, map[string]string{"path": "notes/db/postgres.md", "content": "# Postgres\n"}))
	require.Equal(t, map[string]any{"path": "notes/db/postgres.md", "bytes": float64(11)}, written)

	read := call(t, tools["read_file"], runA, args(t, map[string]string{"path": "notes/db/postgres.md"}))
	require.Equal(t, map[string]any{"path": "notes/db/postgres.md", "content": "# Postgres\n", "truncated": false}, read)
}

func TestWriteFileTwiceLeavesTheSameFile(t *testing.T) {
	_, tools := newWorkspace(t)
	arguments := args(t, map[string]string{"path": "report.md", "content": "final"})
	first := call(t, tools["write_file"], runA, arguments)
	second := call(t, tools["write_file"], runA, arguments)

	require.Equal(t, first, second, "a repeated call is indistinguishable from one call")
	read := call(t, tools["read_file"], runA, args(t, map[string]string{"path": "report.md"}))
	require.Equal(t, "final", read["content"])
}

func TestFileToolsReportModelMistakesAsResults(t *testing.T) {
	_, tools := newWorkspace(t)
	call(t, tools["write_file"], runA, args(t, map[string]string{"path": "notes/a.md", "content": "a"}))

	for _, test := range []struct {
		tool, arguments, want string
	}{
		{tool: "read_file", arguments: `{"path":"missing.md"}`, want: "does not exist"},
		{tool: "read_file", arguments: `{"path":"notes"}`, want: "is a directory"},
		{tool: "read_file", arguments: `{"path":""}`, want: "must name a file"},
		{tool: "read_file", arguments: `{"path":"../../etc/passwd"}`, want: "escapes"},
		{tool: "read_file", arguments: `{"path":"/etc/passwd"}`, want: "relative"},
		{tool: "read_file", arguments: `{"path":`, want: "invalid arguments"},
		{tool: "write_file", arguments: `{"path":"x.md"}`, want: "required"},
		{tool: "write_file", arguments: `{"path":"notes","content":"x"}`, want: "is a directory"},
		{tool: "write_file", arguments: `{"path":"notes/a.md/b.md","content":"x"}`, want: "part of the path is a file"},
		{tool: "write_file", arguments: `{"path":"../escape.md","content":"x"}`, want: "escapes"},
		{tool: "list_files", arguments: `{"path":"notes/a.md"}`, want: "is a file"},
		{tool: "list_files", arguments: `{"path":"missing"}`, want: "does not exist"},
	} {
		result := call(t, tools[test.tool], runA, test.arguments)
		require.Contains(t, result["error"], test.want, "%s %s", test.tool, test.arguments)
	}
}

func TestWriteFileAcceptsEmptyContent(t *testing.T) {
	_, tools := newWorkspace(t)
	result := call(t, tools["write_file"], runA, `{"path":"empty.md","content":""}`)
	require.Equal(t, float64(0), result["bytes"])
}

func TestWriteFileRejectsOversizedContent(t *testing.T) {
	_, tools := newWorkspace(t)
	result := call(t, tools["write_file"], runA, args(t, map[string]string{"path": "big.md", "content": strings.Repeat("x", maxWriteBytes+1)}))
	require.Contains(t, result["error"], "limit")
}

func TestReadFileTruncatesLargeContent(t *testing.T) {
	_, tools := newWorkspace(t)
	call(t, tools["write_file"], runA, args(t, map[string]string{"path": "big.md", "content": strings.Repeat("x", maxReadBytes+10)}))
	result := call(t, tools["read_file"], runA, `{"path":"big.md"}`)
	require.Equal(t, true, result["truncated"])
	require.Len(t, result["content"], maxReadBytes)
}

func TestListFilesWalksInStableOrder(t *testing.T) {
	_, tools := newWorkspace(t)
	empty := call(t, tools["list_files"], runA, `{}`)
	require.Equal(t, map[string]any{"files": []any{}, "truncated": false}, empty, "a run that has written nothing has an empty workspace")

	for _, name := range []string{"report.md", "notes/b.md", "notes/a.md"} {
		call(t, tools["write_file"], runA, args(t, map[string]string{"path": name, "content": name}))
	}
	all := call(t, tools["list_files"], runA, ``)
	require.Equal(t, []any{
		map[string]any{"path": "notes/a.md", "size": float64(10)},
		map[string]any{"path": "notes/b.md", "size": float64(10)},
		map[string]any{"path": "report.md", "size": float64(9)},
	}, all["files"])

	notes := call(t, tools["list_files"], runA, `{"path":"notes"}`)
	require.Len(t, notes["files"], 2)
}

func TestRunsCannotSeeEachOthersFiles(t *testing.T) {
	_, tools := newWorkspace(t)
	call(t, tools["write_file"], runA, `{"path":"secret.md","content":"run A only"}`)

	result := call(t, tools["read_file"], runB, `{"path":"secret.md"}`)
	require.Contains(t, result["error"], "does not exist")
	result = call(t, tools["read_file"], runB, args(t, map[string]string{"path": "../" + runA + "/secret.md"}))
	require.Contains(t, result["error"], "escapes")
	listing := call(t, tools["list_files"], runB, `{}`)
	require.Empty(t, listing["files"])
}

func TestSymlinkInsideWorkspaceCannotLeadOutside(t *testing.T) {
	workspace, tools := newWorkspace(t)
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("outside"), 0o644))
	runDir := filepath.Join(workspace.root, runA)
	require.NoError(t, os.MkdirAll(runDir, 0o755))
	if err := os.Symlink(outside, filepath.Join(runDir, "link")); err != nil {
		t.Skipf("cannot create symlinks here: %v", err)
	}

	result := call(t, tools["read_file"], runA, `{"path":"link/secret.txt"}`)
	require.Contains(t, result["error"], "escapes")
	result = call(t, tools["write_file"], runA, `{"path":"link/planted.txt","content":"x"}`)
	require.Contains(t, result["error"], "escapes")
	_, err := os.Stat(filepath.Join(outside, "planted.txt"))
	require.ErrorIs(t, err, os.ErrNotExist, "nothing was written outside the workspace")
	listing := call(t, tools["list_files"], runA, `{}`)
	require.Empty(t, listing["files"], "the listing does not follow the link")
}

func TestInvalidRunIDIsAnInfrastructureError(t *testing.T) {
	_, tools := newWorkspace(t)
	_, err := tools["write_file"].Execute(context.Background(), &model.Task{RunID: "../../etc"}, `{"path":"a.md","content":"x"}`)
	require.Error(t, err)
}

func TestFileToolsAreIdempotent(t *testing.T) {
	_, tools := newWorkspace(t)
	for name, tool := range tools {
		require.True(t, tool.Idempotent(), name)
	}
}
