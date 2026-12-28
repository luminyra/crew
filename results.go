package crew

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// ResultStore journals finished handler outcomes until the hub answers.
// Use one store per hub and authenticated executor, with one Worker.Run
// at a time. Methods must be safe for concurrent calls, honor cancellation
// and leave the result untouched. Results can contain sensitive data.
//
// Pending runs before opening the first session. Save must durably record
// the result before returning nil. Repeating Save or Remove is harmless.
// Remove retires only that result, by result ID. confirmed is true only
// for a successful reply (including a duplicate). A refusal or Gone is
// final for this delivery, but does not prove the hub has the result.
type ResultStore interface {
	Pending(ctx context.Context) ([]PendingResult, error)
	Save(ctx context.Context, result PendingResult) error
	Remove(ctx context.Context, result PendingResult, confirmed bool) error
}

// FileResultStore keeps one private JSON file per unconfirmed result.
// Its files are not encrypted. Use a private local filesystem that
// supports owner-only permissions, atomic rename and directory sync.
type FileResultStore struct {
	dir string
}

// NewFileResultStore opens or creates a private directory under dir.
// scope must identify the hub and authenticated executor across restarts.
// Keep the parent directory trusted and use a distinct scope after a
// change of identity. The store does not need to be closed.
func NewFileResultStore(dir, scope string) (*FileResultStore, error) {
	if dir == "" || scope == "" {
		return nil, invalid("result store needs a directory and scope")
	}
	path := filepath.Join(dir, fmt.Sprintf("crew-%x", sha256.Sum256([]byte(scope))))
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return nil, invalid("result store directory must be private")
	}
	return &FileResultStore{dir: path}, nil
}

// Use the content digest to catch damage before opening a session. The
// worker serializes the output once and preserves it across restarts.
func resultName(data []byte) string {
	return fmt.Sprintf("%x.json", sha256.Sum256(data))
}

// Pending loads complete records. It ignores temporary files left by
// interrupted writes and rejects damaged records.
func (s *FileResultStore) Pending(ctx context.Context) ([]PendingResult, error) {
	files, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	results := make([]PendingResult, 0, len(files))
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !strings.HasSuffix(file.Name(), ".json") {
			continue
		}
		info, err := file.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
			return nil, invalid("result record must be a private regular file")
		}
		data, err := os.ReadFile(filepath.Join(s.dir, file.Name()))
		if err != nil {
			return nil, err
		}
		var res PendingResult
		if resultName(data) != file.Name() || json.Unmarshal(data, &res) != nil || !res.valid() {
			return nil, invalid("invalid result record")
		}
		results = append(results, res)
	}
	return results, nil
}

func (res PendingResult) valid() bool {
	return res.Kind != "" && res.ID != "" && res.Delivery > 0 && res.ResultID != "" &&
		(res.State == Succeeded || res.State == Failed) && (len(res.Output) == 0 || res.Output.IsValid())
}

// Save syncs the file before making it visible, then syncs the directory.
func (s *FileResultStore) Save(ctx context.Context, res PendingResult) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !res.valid() {
		return invalid("invalid pending result")
	}
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(s.dir, resultName(data))); err != nil {
		return err
	}
	return s.sync()
}

// Remove discards a confirmed or refused result. It never touches a
// different delivery of the same command.
func (s *FileResultStore) Remove(ctx context.Context, res PendingResult, _ bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(s.dir, resultName(data))); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return s.sync()
}

func (s *FileResultStore) sync() error {
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
