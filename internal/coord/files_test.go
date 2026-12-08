package coord

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/stretchr/testify/require"
)

const (
	runWithFiles = "11111111-1111-1111-1111-111111111111"
	runNoFiles   = "22222222-2222-2222-2222-222222222222"
	otherRun     = "33333333-3333-3333-3333-333333333333"
)

// workspace lays out a run's folder the way the workers' tools do, plus a
// neighbouring run whose files must never be reachable from it.
func workspace(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	write := func(name, content string) {
		full := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
	}
	write(runWithFiles+"/report.md", "# Report\n\nThree findings.\n")
	write(runWithFiles+"/notes/sources.md", "sources")
	write(runWithFiles+"/page.html", "<html><script>alert(1)</script></html>")
	write(runWithFiles+"/image.bin", "\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")
	write(otherRun+"/secret.md", "not yours")
	return root
}

func filesRequest(runID, name string) *http.Request {
	target := "/runs/" + runID + "/files"
	if name != "" {
		target += "/" + name
	}
	request := httptest.NewRequest(http.MethodGet, target, nil)
	request.SetPathValue("id", runID)
	request.SetPathValue("path", name)
	return request
}

func knownRuns() fakeRunReader {
	return fakeRunReader{view: model.RunStatusView{Status: model.RunCompleted}}
}

func TestFilesListsWhatTheRunWrote(t *testing.T) {
	files := RunFiles{Runs: knownRuns(), Root: workspace(t)}
	response := httptest.NewRecorder()
	files.ListHandler().ServeHTTP(response, filesRequest(runWithFiles, ""))
	require.Equal(t, http.StatusOK, response.Code)

	var body struct {
		Files []RunFile `json:"files"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	var paths []string
	for _, file := range body.Files {
		paths = append(paths, file.Path)
	}
	require.Equal(t, []string{"image.bin", "notes/sources.md", "page.html", "report.md"}, paths, "every file, by path, nested ones included")
	require.Equal(t, int64(len("sources")), body.Files[1].Size)
}

func TestFilesListIsEmptyForARunThatWroteNothing(t *testing.T) {
	files := RunFiles{Runs: knownRuns(), Root: workspace(t)}
	response := httptest.NewRecorder()
	files.ListHandler().ServeHTTP(response, filesRequest(runNoFiles, ""))
	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"files":[],"truncated":false}`, response.Body.String())
}

func TestFilesRefuseUnknownOrMalformedRuns(t *testing.T) {
	missing := RunFiles{Runs: fakeRunReader{err: store.ErrTaskNotFound}, Root: workspace(t)}
	for _, request := range []*http.Request{filesRequest(runWithFiles, ""), filesRequest(runWithFiles, "report.md")} {
		response := httptest.NewRecorder()
		if request.PathValue("path") == "" {
			missing.ListHandler().ServeHTTP(response, request)
		} else {
			missing.FileHandler().ServeHTTP(response, request)
		}
		require.Equal(t, http.StatusNotFound, response.Code, "a run Postgres doesn't know")
	}

	files := RunFiles{Runs: knownRuns(), Root: workspace(t)}
	response := httptest.NewRecorder()
	files.ListHandler().ServeHTTP(response, filesRequest("..", ""))
	require.Equal(t, http.StatusNotFound, response.Code, "a run ID becomes a folder name, so it must be a UUID")
}

func TestFileServesTextAsPlainTextAndNeverAsHTML(t *testing.T) {
	files := RunFiles{Runs: knownRuns(), Root: workspace(t)}

	response := httptest.NewRecorder()
	files.FileHandler().ServeHTTP(response, filesRequest(runWithFiles, "report.md"))
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, "# Report\n\nThree findings.\n", response.Body.String())
	require.Equal(t, "text/plain; charset=utf-8", response.Header().Get("Content-Type"))

	response = httptest.NewRecorder()
	files.FileHandler().ServeHTTP(response, filesRequest(runWithFiles, "page.html"))
	require.Equal(t, "text/plain; charset=utf-8", response.Header().Get("Content-Type"),
		"HTML the model wrote is shown as text, so it can't run on the page's origin")
	require.Equal(t, "nosniff", response.Header().Get("X-Content-Type-Options"))
	require.Contains(t, response.Header().Get("Content-Security-Policy"), "sandbox")

	response = httptest.NewRecorder()
	files.FileHandler().ServeHTTP(response, filesRequest(runWithFiles, "image.bin"))
	require.Equal(t, "application/octet-stream", response.Header().Get("Content-Type"))
}

func TestFileDownloadAsksTheBrowserToSave(t *testing.T) {
	files := RunFiles{Runs: knownRuns(), Root: workspace(t)}
	request := filesRequest(runWithFiles, "notes/sources.md")
	request.URL.RawQuery = "download=1"
	response := httptest.NewRecorder()
	files.FileHandler().ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, `attachment; filename=sources.md`, response.Header().Get("Content-Disposition"))
}

func TestFileStaysInsideTheRunsFolder(t *testing.T) {
	root := workspace(t)
	files := RunFiles{Runs: knownRuns(), Root: root}
	for _, name := range []string{
		"../" + otherRun + "/secret.md", // climbing out by name
		"/etc/passwd",                   // an absolute path
		"notes",                         // a folder, not a file
		"missing.md",                    // nothing there
	} {
		response := httptest.NewRecorder()
		files.FileHandler().ServeHTTP(response, filesRequest(runWithFiles, name))
		require.Equal(t, http.StatusNotFound, response.Code, "for %q", name)
		require.NotContains(t, response.Body.String(), "not yours")
	}

	// Climbing out through a symlink is refused by os.Root itself.
	link := filepath.Join(root, runWithFiles, "escape.md")
	if err := os.Symlink(filepath.Join(root, otherRun, "secret.md"), link); err != nil {
		t.Skipf("cannot create symlinks here: %v", err)
	}
	response := httptest.NewRecorder()
	files.FileHandler().ServeHTTP(response, filesRequest(runWithFiles, "escape.md"))
	require.Equal(t, http.StatusNotFound, response.Code)
	require.NotContains(t, response.Body.String(), "not yours")

	response = httptest.NewRecorder()
	files.ListHandler().ServeHTTP(response, filesRequest(runWithFiles, ""))
	require.NotContains(t, response.Body.String(), "escape.md", "a symlink is not listed as a file")
}
