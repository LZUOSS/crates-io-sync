// Package target contains mirror targets for local filesystems and S3.
package target

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/kexi/crates-io-mirror/crates"
)

// Target is the sink side of the Source→Pipe→Target pipeline.
type Target interface {
	Snapshot(context.Context) ([]crates.Item, error)
	PutObject(context.Context, crates.Item, string) error
	DeleteObject(context.Context, crates.Item) error
	Info() string
}

// ErrStorage indicates a fatal target storage error.
type ErrStorage struct{ Err error }

// Error implements error.
func (e ErrStorage) Error() string { return "storage error: " + e.Err.Error() }

// Unwrap returns the wrapped error.
func (e ErrStorage) Unwrap() error { return e.Err }

// FileTarget mirrors crates into a local filesystem tree.
type FileTarget struct {
	BasePath string
	Logger   *slog.Logger
}

// NewFileTarget creates a local filesystem target.
func NewFileTarget(basePath string, logger *slog.Logger) *FileTarget {
	if logger == nil {
		logger = slog.Default()
	}
	return &FileTarget{BasePath: basePath, Logger: logger}
}

// Info describes this target.
func (t *FileTarget) Info() string { return fmt.Sprintf("file base=%s", t.BasePath) }

// Snapshot walks the local directory and returns relative file metadata.
func (t *FileTarget) Snapshot(ctx context.Context) ([]crates.Item, error) {
	if t.BasePath == "" {
		return nil, ErrStorage{Err: fmt.Errorf("file base path is required")}
	}
	if err := os.MkdirAll(t.BasePath, 0o755); err != nil {
		return nil, ErrStorage{Err: err}
	}
	base, err := filepath.Abs(t.BasePath)
	if err != nil {
		return nil, ErrStorage{Err: err}
	}
	items := make([]crates.Item, 0)
	err = filepath.WalkDir(base, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(base, path)
		if err != nil {
			return err
		}
		items = append(items, crates.Item{
			ObjectKey:      filepath.ToSlash(rel),
			ObjectSize:     info.Size(),
			ObjectModified: info.ModTime().Unix(),
		})
		return nil
	})
	if err != nil {
		return nil, ErrStorage{Err: err}
	}
	t.Logger.Info("scanned file target", "items", len(items), "base", t.BasePath)
	return items, nil
}

// PutObject saves a downloaded buffer file under the target key.
func (t *FileTarget) PutObject(ctx context.Context, item crates.Item, bufferPath string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	dest, err := safeJoin(t.BasePath, item.Key())
	if err != nil {
		return ErrStorage{Err: err}
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return ErrStorage{Err: err}
	}
	if err := os.Rename(bufferPath, dest); err == nil {
		return nil
	}
	if err := copyFile(bufferPath, dest); err != nil {
		return ErrStorage{Err: err}
	}
	return os.Remove(bufferPath)
}

// DeleteObject removes an object from the local target.
func (t *FileTarget) DeleteObject(ctx context.Context, item crates.Item) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	dest, err := safeJoin(t.BasePath, item.Key())
	if err != nil {
		return ErrStorage{Err: err}
	}
	err = os.Remove(dest)
	if err != nil && !os.IsNotExist(err) {
		return ErrStorage{Err: err}
	}
	return nil
}

func safeJoin(basePath, key string) (string, error) {
	cleanKey := filepath.Clean(filepath.FromSlash(key))
	if cleanKey == "." || strings.HasPrefix(cleanKey, ".."+string(os.PathSeparator)) || filepath.IsAbs(cleanKey) {
		return "", fmt.Errorf("unsafe key: %s", key)
	}
	return filepath.Join(basePath, cleanKey), nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
