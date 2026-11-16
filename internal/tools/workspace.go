package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/AndyX07/durable-agent-engine/internal/llm"
	"github.com/AndyX07/durable-agent-engine/internal/model"
	"github.com/google/uuid"
)

const (
	maxWriteBytes = 1 << 20  // largest file write_file accepts
	maxReadBytes  = 64 << 10 // read_file returns at most this much content
	maxListed     = 500      // list_files returns at most this many entries
)

type Workspace struct {
	root string
}

func NewWorkspace(root string) (*Workspace, error) {
	if root == "" {
		return nil, fmt.Errorf("workspace root is required")
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absolute, 0o755); err != nil {
		return nil, fmt.Errorf("create workspace root: %w", err)
	}
	return &Workspace{root: absolute}, nil
}

// Tools returns the file tools in a fixed order; the order is part of every
// journaled model request.
func (w *Workspace) Tools() []Tool {
	return []Tool{writeFile{w}, readFile{w}, listFiles{w}}
}

// openRun opens the run's directory, creating it on first use. The run ID
// comes from the database, but it becomes a directory name, so it must parse
// as a UUID before it gets anywhere near the filesystem.
func (w *Workspace) openRun(task *model.Task) (*os.Root, error) {
	if _, err := uuid.Parse(task.RunID); err != nil {
		return nil, fmt.Errorf("invalid run ID %q", task.RunID)
	}
	dir := filepath.Join(w.root, task.RunID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return os.OpenRoot(dir)
}

// cleanPath turns a model-supplied path into a clean, slash-separated path
// inside the run directory, or explains why it cannot. Backslashes count as
// separators on every OS so a path means the same thing wherever it runs.
// "." is the run directory itself.
func cleanPath(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return ".", nil
	}
	if strings.ContainsRune(raw, 0) {
		return "", errors.New("path contains a NUL byte")
	}
	slashed := strings.ReplaceAll(raw, `\`, "/")
	if path.IsAbs(slashed) || filepath.IsAbs(raw) || filepath.VolumeName(raw) != "" {
		return "", errors.New("path must be relative to the run workspace")
	}
	cleaned := path.Clean(slashed)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", errors.New("path escapes the run workspace")
	}
	return cleaned, nil
}

// fileError sorts a filesystem error. Errors caused by the path the model
// chose come back as results it can act on; anything else — permissions, a
// full disk, I/O — is an infrastructure failure and fails the task.
func fileError(target string, err error) (json.RawMessage, error) {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return ErrorResult(fmt.Sprintf("%s does not exist", target)), nil
	case errors.Is(err, syscall.ENOTDIR):
		return ErrorResult(fmt.Sprintf("%s: part of the path is a file, not a directory", target)), nil
	case errors.Is(err, syscall.EISDIR):
		return ErrorResult(fmt.Sprintf("%s is a directory", target)), nil
	case isEscape(err):
		return ErrorResult(fmt.Sprintf("%s escapes the run workspace", target)), nil
	default:
		return nil, err
	}
}

// isEscape reports os.Root refusing a path that resolves outside it, which
// once cleanPath has passed the path only happens through a symlink. Go does
// not export this error, so its message is the only way to recognise it.
func isEscape(err error) bool {
	var pathErr *fs.PathError
	return errors.As(err, &pathErr) && strings.Contains(pathErr.Err.Error(), "path escapes from parent")
}

type writeFile struct{ workspace *Workspace }

func (writeFile) Spec() llm.ToolSpec {
	return llm.ToolSpec{
		Name:        "write_file",
		Description: "Write a UTF-8 text file in this run's shared workspace, replacing it if it exists. Every task in the run, including parents and children, sees the same files. Parent directories are created as needed.",
		Schema: json.RawMessage(`{
			"type":"object",
			"properties":{
				"path":{"type":"string","description":"Relative path, for example notes/postgres.md"},
				"content":{"type":"string"}
			},
			"required":["path","content"]
		}`),
	}
}

// Idempotent is what makes reclaiming an abandoned call safe: write_file only
// ever replaces a whole file, so running the same call twice leaves the same
// file. That is also why there is no append.
func (writeFile) Idempotent() bool { return true }

func (t writeFile) Execute(_ context.Context, task *model.Task, arguments string) (json.RawMessage, error) {
	var args struct {
		Path    *string `json:"path"`
		Content *string `json:"content"`
	}
	if err := DecodeArguments(arguments, &args); err != nil {
		return ErrorResult("invalid arguments: " + err.Error()), nil
	}
	if args.Path == nil || args.Content == nil {
		return ErrorResult("path and content are required"), nil
	}
	target, err := cleanPath(*args.Path)
	if err != nil {
		return ErrorResult(err.Error()), nil
	}
	if target == "." {
		return ErrorResult("path must name a file"), nil
	}
	if len(*args.Content) > maxWriteBytes {
		return ErrorResult(fmt.Sprintf("content is %d bytes; the limit is %d", len(*args.Content), maxWriteBytes)), nil
	}

	root, err := t.workspace.openRun(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if info, err := root.Stat(filepath.FromSlash(target)); err == nil && info.IsDir() {
		return ErrorResult(fmt.Sprintf("%s is a directory", target)), nil
	}
	if dir := path.Dir(target); dir != "." {
		if err := root.MkdirAll(filepath.FromSlash(dir), 0o755); err != nil {
			// The MkdirAll error alone is not enough to tell a symlink leading
			// outside from a file in the way: Go 1.25.0 reports the escape as
			// "file exists", later releases as an escape. Asking the root
			// directly gives the same answer on every version.
			if _, statErr := root.Stat(filepath.FromSlash(dir)); isEscape(statErr) {
				return ErrorResult(fmt.Sprintf("%s escapes the run workspace", dir)), nil
			}
			// A file where a directory is needed shows up differently per OS:
			// ENOTDIR on Linux, "already exists" or "not found" elsewhere.
			if errors.Is(err, syscall.ENOTDIR) || errors.Is(err, fs.ErrExist) || errors.Is(err, fs.ErrNotExist) {
				return ErrorResult(fmt.Sprintf("cannot create directory %s: part of the path is a file", dir)), nil
			}
			return fileError(dir, err)
		}
	}
	if err := root.WriteFile(filepath.FromSlash(target), []byte(*args.Content), 0o644); err != nil {
		return fileError(target, err)
	}
	return json.Marshal(map[string]any{"path": target, "bytes": len(*args.Content)})
}

type readFile struct{ workspace *Workspace }

func (readFile) Spec() llm.ToolSpec {
	return llm.ToolSpec{
		Name:        "read_file",
		Description: fmt.Sprintf("Read a text file from this run's shared workspace. Content beyond %d KB is cut off and marked truncated.", maxReadBytes>>10),
		Schema: json.RawMessage(`{
			"type":"object",
			"properties":{"path":{"type":"string","description":"Relative path, for example notes/postgres.md"}},
			"required":["path"]
		}`),
	}
}

// Idempotent: reading has no side effect. It is still journaled, because a
// file can change and a retry must see what the first attempt saw.
func (readFile) Idempotent() bool { return true }

func (t readFile) Execute(_ context.Context, task *model.Task, arguments string) (json.RawMessage, error) {
	var args struct {
		Path string `json:"path"`
	}
	if err := DecodeArguments(arguments, &args); err != nil {
		return ErrorResult("invalid arguments: " + err.Error()), nil
	}
	target, err := cleanPath(args.Path)
	if err != nil {
		return ErrorResult(err.Error()), nil
	}
	if target == "." {
		return ErrorResult("path must name a file"), nil
	}

	root, err := t.workspace.openRun(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open(filepath.FromSlash(target))
	if err != nil {
		return fileError(target, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return ErrorResult(fmt.Sprintf("%s is a directory; use list_files", target)), nil
	}
	content, err := io.ReadAll(io.LimitReader(file, maxReadBytes+1))
	if err != nil {
		return nil, err
	}
	truncated := len(content) > maxReadBytes
	if truncated {
		content = content[:maxReadBytes]
	}
	return json.Marshal(map[string]any{"path": target, "content": string(content), "truncated": truncated})
}

type listFiles struct{ workspace *Workspace }

func (listFiles) Spec() llm.ToolSpec {
	return llm.ToolSpec{
		Name:        "list_files",
		Description: "List the files in this run's shared workspace, recursively, with their sizes. Use it to find what other tasks in the run have written.",
		Schema: json.RawMessage(`{
			"type":"object",
			"properties":{"path":{"type":"string","description":"Directory to list; omit for the whole workspace"}}
		}`),
	}
}

func (listFiles) Idempotent() bool { return true }

type listedFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

func (t listFiles) Execute(_ context.Context, task *model.Task, arguments string) (json.RawMessage, error) {
	var args struct {
		Path string `json:"path"`
	}
	if err := DecodeArguments(arguments, &args); err != nil {
		return ErrorResult("invalid arguments: " + err.Error()), nil
	}
	target, err := cleanPath(args.Path)
	if err != nil {
		return ErrorResult(err.Error()), nil
	}

	root, err := t.workspace.openRun(task)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Stat(filepath.FromSlash(target))
	if err != nil {
		return fileError(target, err)
	}
	if !info.IsDir() {
		return ErrorResult(fmt.Sprintf("%s is a file; use read_file", target)), nil
	}

	// WalkDir visits entries in lexical order, so the listing is stable. It
	// does not follow symlinks, and non-regular files are skipped.
	files := []listedFile{}
	truncated := false
	err = fs.WalkDir(root.FS(), target, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if len(files) == maxListed {
			truncated = true
			return fs.SkipAll
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		files = append(files, listedFile{Path: name, Size: info.Size()})
		return nil
	})
	if err != nil {
		return fileError(target, err)
	}
	return json.Marshal(map[string]any{"files": files, "truncated": truncated})
}
