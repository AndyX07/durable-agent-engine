package coord

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/AndyX07/durable-agent-engine/internal/store"
	"github.com/google/uuid"
)

// maxListedFiles bounds one listing; a run that wrote more is reported as
// truncated rather than sent whole.
const maxListedFiles = 1000

// RunFiles serves the files a run's tools wrote, read-only, from the run's
// folder in the shared workspace. Every read goes through os.Root, so a path
// that climbs out of the run's folder, by ".." or through a symlink, is
// refused by the operating system rather than by string checks alone.
type RunFiles struct {
	Runs RunReader // tells an unknown run (404) from a run with no files yet
	Root string    // WORKSPACE_ROOT: one folder per run, named by its ID
}

type RunFile struct {
	Path     string    `json:"path"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
}

// ListHandler serves GET /runs/{id}/files: every regular file in the run's
// folder, by path. A run whose tools wrote nothing has an empty list.
func (f RunFiles) ListHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runID := r.PathValue("id")
		if !f.knownRun(w, r, runID) {
			return
		}
		files, truncated, err := f.list(runID)
		if err != nil {
			http.Error(w, "files unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Files     []RunFile `json:"files"`
			Truncated bool      `json:"truncated"`
		}{Files: files, Truncated: truncated})
	})
}

// FileHandler serves GET /runs/{id}/files/{path...}: one file's bytes, as
// plain text when they are text and as a download otherwise. The model wrote
// these files, so they are never served as HTML or anything else a browser
// would run on this origin. ?download=1 asks the browser to save the file.
func (f RunFiles) FileHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runID, name := r.PathValue("id"), r.PathValue("path")
		if !fs.ValidPath(name) || name == "." {
			http.Error(w, "file not found", http.StatusNotFound)
			return
		}
		if !f.knownRun(w, r, runID) {
			return
		}
		root, err := os.OpenRoot(filepath.Join(f.Root, runID))
		if err != nil {
			http.Error(w, "file not found", http.StatusNotFound)
			return
		}
		defer root.Close()
		// Open refuses a path that leaves the root, even through a symlink.
		file, err := root.Open(filepath.FromSlash(name))
		if err != nil {
			http.Error(w, "file not found", http.StatusNotFound)
			return
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil || !info.Mode().IsRegular() {
			http.Error(w, "file not found", http.StatusNotFound)
			return
		}

		head := make([]byte, 512)
		n, _ := io.ReadFull(file, head)
		contentType := "application/octet-stream"
		if detected := http.DetectContentType(head[:n]); strings.HasPrefix(detected, "text/") {
			contentType = "text/plain; charset=utf-8"
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			http.Error(w, "file unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
		if r.URL.Query().Get("download") != "" {
			w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": path.Base(name)}))
		}
		http.ServeContent(w, r, path.Base(name), info.ModTime(), file)
	})
}

// knownRun writes a 404 for a run ID that isn't a UUID or isn't in Postgres.
// The ID becomes a directory name, so it must parse as a UUID first.
func (f RunFiles) knownRun(w http.ResponseWriter, r *http.Request, runID string) bool {
	if _, err := uuid.Parse(runID); err != nil {
		http.Error(w, "run not found", http.StatusNotFound)
		return false
	}
	_, err := f.Runs.RunStatus(r.Context(), runID)
	if errors.Is(err, store.ErrTaskNotFound) {
		http.Error(w, "run not found", http.StatusNotFound)
		return false
	}
	if err != nil {
		http.Error(w, "run unavailable", http.StatusServiceUnavailable)
		return false
	}
	return true
}

func (f RunFiles) list(runID string) ([]RunFile, bool, error) {
	files := []RunFile{}
	root, err := os.OpenRoot(filepath.Join(f.Root, runID))
	if errors.Is(err, fs.ErrNotExist) {
		return files, false, nil // the folder is made on the first write
	}
	if err != nil {
		return nil, false, err
	}
	defer root.Close()
	truncated := false
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil // folders are walked into; symlinks and the like are not files to show
		}
		if len(files) == maxListedFiles {
			truncated = true
			return fs.SkipAll
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		files = append(files, RunFile{Path: name, Size: info.Size(), Modified: info.ModTime().UTC()})
		return nil
	})
	return files, truncated, err
}
