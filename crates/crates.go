// Package crates implements the crates.io Source side of the mirror pipeline.
package crates

import (
	"archive/zip"
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultZipMaster is the default crates.io-index ZIP URL.
	DefaultZipMaster = "https://github.com/rust-lang/crates.io-index/archive/master.zip"
	// DefaultCratesBase is the default base URL for crate downloads.
	DefaultCratesBase = "https://static.crates.io/crates"
)

// ErrIndexDownload indicates a fatal failure while fetching the index ZIP.
type ErrIndexDownload struct{ Err error }

// Error implements error.
func (e ErrIndexDownload) Error() string { return "download crates.io index: " + e.Err.Error() }

// Unwrap returns the wrapped error.
func (e ErrIndexDownload) Unwrap() error { return e.Err }

// ErrIndexParse indicates a fatal failure while parsing the index ZIP.
type ErrIndexParse struct{ Err error }

// Error implements error.
func (e ErrIndexParse) Error() string { return "parse crates.io index: " + e.Err.Error() }

// Unwrap returns the wrapped error.
func (e ErrIndexParse) Unwrap() error { return e.Err }

// SnapshotItem is the metadata contract used by the Source→Pipe→Target pipeline.
type SnapshotItem interface {
	Key() string
	Size() int64
	ModifiedUnix() int64
	ChecksumMethod() string
	Checksum() string
	Diff(SnapshotItem) bool
}

// Source represents a storage that can produce a snapshot and object URLs.
type Source interface {
	Snapshot(context.Context) ([]Item, error)
	URL(Item) string
	Info() string
}

// Item is a crates.io snapshot item.
type Item struct {
	ObjectKey      string
	ObjectSize     int64
	ObjectModified int64
	HashMethod     string
	Hash           string
}

// Key returns the object key.
func (i Item) Key() string { return i.ObjectKey }

// Size returns the object size, or zero when unknown.
func (i Item) Size() int64 { return i.ObjectSize }

// ModifiedUnix returns the object mtime as a Unix timestamp, or zero when unknown.
func (i Item) ModifiedUnix() int64 { return i.ObjectModified }

// ChecksumMethod returns the checksum algorithm name.
func (i Item) ChecksumMethod() string { return i.HashMethod }

// Checksum returns the expected checksum hex string.
func (i Item) Checksum() string { return i.Hash }

// Diff returns true when item metadata differs enough to require an update.
func (i Item) Diff(other SnapshotItem) bool {
	if i.Checksum() != "" && other.Checksum() != "" {
		return !strings.EqualFold(i.Checksum(), other.Checksum())
	}
	if i.Size() > 0 && other.Size() > 0 && i.Size() != other.Size() {
		return true
	}
	return false
}

type packageLine struct {
	Name  string `json:"name"`
	Vers  string `json:"vers"`
	Cksum string `json:"cksum"`
}

// CratesIO downloads and parses crates.io-index snapshots.
type CratesIO struct {
	ZipMaster  string
	CratesBase string
	Debug      bool
	Client     *http.Client
	Logger     *slog.Logger
}

// New creates a crates.io source.
func New(zipMaster, cratesBase string, debug bool, client *http.Client, logger *slog.Logger) *CratesIO {
	if zipMaster == "" {
		zipMaster = DefaultZipMaster
	}
	if cratesBase == "" {
		cratesBase = DefaultCratesBase
	}
	if client == nil {
		client = http.DefaultClient
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &CratesIO{ZipMaster: zipMaster, CratesBase: strings.TrimRight(cratesBase, "/"), Debug: debug, Client: client, Logger: logger}
}

// Info describes this source.
func (c *CratesIO) Info() string {
	return fmt.Sprintf("crates.io zip=%s base=%s", c.ZipMaster, c.CratesBase)
}

// URL returns the download URL for a snapshot item.
func (c *CratesIO) URL(item Item) string { return c.CratesBase + "/" + item.Key() }

// Snapshot downloads crates.io-index master.zip and generates crate snapshot items.
func (c *CratesIO) Snapshot(ctx context.Context) ([]Item, error) {
	c.Logger.Info("fetching crates.io-index zip", "url", c.ZipMaster)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.ZipMaster, nil)
	if err != nil {
		return nil, ErrIndexDownload{Err: err}
	}
	req.Header.Set("User-Agent", "crates-io-mirror-go/0.1")
	resp, err := c.Client.Do(req)
	if err != nil {
		return nil, ErrIndexDownload{Err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, ErrIndexDownload{Err: fmt.Errorf("unexpected status %s", resp.Status)}
	}

	tmp, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, ErrIndexDownload{Err: err}
	}
	zr, err := newBytesZipReader(tmp)
	if err != nil {
		return nil, ErrIndexParse{Err: err}
	}

	c.Logger.Info("parsing crates.io-index zip", "files", len(zr.File))
	items := make([]Item, 0, 1_000_000)
	for _, f := range zr.File {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if f.FileInfo().IsDir() || skipIndexFile(f.Name) {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return nil, ErrIndexParse{Err: fmt.Errorf("open %s: %w", f.Name, err)}
		}
		scanner := bufio.NewScanner(rc)
		scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(strings.TrimSpace(string(line))) == 0 {
				continue
			}
			var pkg packageLine
			if err := json.Unmarshal(line, &pkg); err != nil {
				_ = rc.Close()
				return nil, ErrIndexParse{Err: fmt.Errorf("%s: %w", f.Name, err)}
			}
			if pkg.Name == "" || pkg.Vers == "" || pkg.Cksum == "" {
				continue
			}
			key := fmt.Sprintf("%s/%s-%s.crate", pkg.Name, pkg.Name, pkg.Vers)
			items = append(items, Item{ObjectKey: key, HashMethod: "sha256", Hash: strings.ToLower(pkg.Cksum)})
			if c.Debug && len(items) >= 10000 {
				_ = rc.Close()
				return items, nil
			}
		}
		if err := scanner.Err(); err != nil {
			_ = rc.Close()
			return nil, ErrIndexParse{Err: fmt.Errorf("scan %s: %w", f.Name, err)}
		}
		_ = rc.Close()
	}
	c.Logger.Info("parsed crates.io snapshot", "items", len(items), "at", time.Now().Format(time.RFC3339))
	return items, nil
}

func skipIndexFile(name string) bool {
	base := name[strings.LastIndex(name, "/")+1:]
	return strings.HasPrefix(base, ".") || base == "config.json" || base == "README.md" || base == "LICENSE"
}

func newBytesZipReader(data []byte) (*zip.Reader, error) {
	return zip.NewReader(bytesReaderAt(data), int64(len(data)))
}

type bytesReaderAt []byte

func (b bytesReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(b)) {
		return 0, io.EOF
	}
	n := copy(p, b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
