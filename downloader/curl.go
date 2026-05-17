// Package downloader downloads crate archives into temporary buffer files.
package downloader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/kexi/crates-io-mirror/crates"
)

const (
	userAgent             = "crates-io-mirror-go/0.1"
	defaultConnectTimeout = 30
	defaultMaxTime        = 300
)

// Downloader writes full crate downloads into a local buffer directory.
type Downloader struct {
	bufferPath     string
	proxyURL       string
	logger         *slog.Logger
	connectTimeout int
	maxTime        int
}

// New creates a crate downloader backed by the system curl binary.
func New(bufferPath, proxyURL string, logger *slog.Logger, connectTimeout, maxTime int) (*Downloader, error) {
	if _, err := exec.LookPath("curl"); err != nil {
		return nil, fmt.Errorf("curl binary not found on PATH — this tool requires system curl for downloads")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if connectTimeout <= 0 {
		connectTimeout = defaultConnectTimeout
	}
	if maxTime <= 0 {
		maxTime = defaultMaxTime
	}
	return &Downloader{
		bufferPath:     bufferPath,
		proxyURL:       proxyURL,
		logger:         logger,
		connectTimeout: connectTimeout,
		maxTime:        maxTime,
	}, nil
}

// Download downloads a crate in one curl request, verifies sha256, and returns the buffer file path.
func (d *Downloader) Download(ctx context.Context, url string, item crates.Item) (string, error) {
	if err := os.MkdirAll(d.bufferPath, 0o755); err != nil {
		return "", err
	}
	name := fmt.Sprintf("%d-%s.buffer", time.Now().UnixNano(), strings.ReplaceAll(item.Key(), "/", "_"))
	path := filepath.Join(d.bufferPath, name)

	args := []string{
		"-L",
		"-s",
		"-S",
		"--fail",
		"-A", userAgent,
		"-o", path,
		"--connect-timeout", strconv.Itoa(d.connectTimeout),
		"--max-time", strconv.Itoa(d.maxTime),
		"-w", "%{http_code}",
		// Prevent connection reuse so each request goes through a fresh
		// proxy connection. The proxy employs IP randomization, so reusing
		// a connection would stick to the same exit IP across downloads.
		"--no-keepalive",
		"--no-alpn",
	}
	if strings.HasSuffix(strings.ToLower(item.Key()), ".crate") {
		args = append(args, "-H", "Accept-Encoding: identity")
	}
	if d.proxyURL != "" {
		args = append(args, "--proxy", d.proxyURL)
		// Force HTTP/1.1 when using a proxy to avoid reusing the same
		// multiplexed HTTP/2 connection which would share the proxy tunnel.
		args = append(args, "--http1.1")
	}
	args = append(args, url)

	cmd := exec.CommandContext(ctx, "curl", args...)
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		_ = os.Remove(path)
		return "", d.mapCurlError(ctx, item, err, strings.TrimSpace(stderr.String()), strings.TrimSpace(stdout.String()))
	}
	if err := d.verifyChecksum(path, item); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
}

func (d *Downloader) verifyChecksum(path string, item crates.Item) error {
	if !strings.EqualFold(item.ChecksumMethod(), "sha256") || item.Checksum() == "" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(got, item.Checksum()) {
		return ChecksumError{Expected: item.Checksum(), Got: got}
	}
	return nil
}

func (d *Downloader) mapCurlError(ctx context.Context, item crates.Item, err error, stderr, httpCode string) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return DownloadError{Key: item.Key(), Err: err, Message: stderr}
	}
	exitCode := exitErr.ExitCode()
	switch exitCode {
	case 22:
		statusCode, _ := strconv.Atoi(httpCode)
		status := curlMessage(stderr)
		if statusCode > 0 {
			status = fmt.Sprintf("HTTP status %d: %s", statusCode, status)
		}
		return HTTPStatusError{Key: item.Key(), Status: status, StatusCode: statusCode, ExitCode: exitCode}
	case 28:
		return TimeoutError{Key: item.Key(), ExitCode: exitCode, Message: curlMessage(stderr)}
	default:
		return DownloadError{Key: item.Key(), ExitCode: exitCode, Err: err, Message: stderr}
	}
}

func curlMessage(stderr string) string {
	if stderr == "" {
		return "curl download failed"
	}
	return stderr
}

// HTTPStatusError reports a curl HTTP failure. Curl exit code 22 does not reliably expose the status code.
type HTTPStatusError struct {
	Key        string
	Status     string
	StatusCode int
	ExitCode   int
}

func (e HTTPStatusError) Error() string {
	if e.Status != "" {
		return fmt.Sprintf("download %s: %s", e.Key, e.Status)
	}
	return fmt.Sprintf("download %s: curl HTTP error (exit code %d)", e.Key, e.ExitCode)
}

// TimeoutError reports a curl timeout.
type TimeoutError struct {
	Key      string
	ExitCode int
	Message  string
}

func (e TimeoutError) Error() string {
	return fmt.Sprintf("download %s: timeout: %s", e.Key, e.Message)
}

// DownloadError reports a non-HTTP curl failure.
type DownloadError struct {
	Key      string
	ExitCode int
	Err      error
	Message  string
}

func (e DownloadError) Error() string {
	if e.ExitCode != 0 {
		if e.Message != "" {
			return fmt.Sprintf("download %s: curl exit code %d: %s", e.Key, e.ExitCode, e.Message)
		}
		return fmt.Sprintf("download %s: curl exit code %d", e.Key, e.ExitCode)
	}
	if e.Message != "" {
		return fmt.Sprintf("download %s: %s: %v", e.Key, e.Message, e.Err)
	}
	return fmt.Sprintf("download %s: %v", e.Key, e.Err)
}

func (e DownloadError) Unwrap() error { return e.Err }

// ChecksumError reports a sha256 mismatch.
type ChecksumError struct {
	Expected string
	Got      string
}

func (e ChecksumError) Error() string {
	return fmt.Sprintf("checksum mismatch: expected %s got %s", e.Expected, e.Got)
}
