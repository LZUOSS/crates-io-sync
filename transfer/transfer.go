// Package transfer implements the SimpleDiffTransfer pipeline.
package transfer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kexi/crates-io-mirror/crates"
	"github.com/kexi/crates-io-mirror/downloader"
	"github.com/kexi/crates-io-mirror/target"
	"github.com/schollz/progressbar/v3"
)

// ErrTransfer indicates a fatal transfer setup error.
type ErrTransfer struct{ Err error }

// Error implements error.
func (e ErrTransfer) Error() string { return "transfer error: " + e.Err.Error() }

// Unwrap returns the wrapped error.
func (e ErrTransfer) Unwrap() error { return e.Err }

// Source is the transfer source interface.
type Source interface {
	Snapshot(context.Context) ([]crates.Item, error)
	URL(crates.Item) string
	Info() string
}

// Plan describes a generated diff plan.
type Plan struct {
	Updates   []crates.Item
	Deletions []crates.Item
}

// Config controls SimpleDiffTransfer.
type Config struct {
	ConcurrentTransfer int
	BufferPath         string
	ProxyURL           string
	NoDelete           bool
	DryRun             bool
	ForceAll           bool
	Progress           bool
	RetryCount         int
	DownloadTimeout    time.Duration
	ConnectTimeout     time.Duration
}

// SimpleDiffTransfer compares source/target snapshots and transfers differences.
type SimpleDiffTransfer struct {
	Source Source
	Target target.Target
	Client *http.Client
	Config Config
	Logger *slog.Logger
}

// New creates a SimpleDiffTransfer instance.
func New(source Source, target target.Target, client *http.Client, cfg Config, logger *slog.Logger) *SimpleDiffTransfer {
	if cfg.ConcurrentTransfer <= 0 {
		cfg.ConcurrentTransfer = 16
	}
	if client == nil {
		client = http.DefaultClient
	}
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.RetryCount < 0 {
		cfg.RetryCount = 0
	}
	if cfg.DownloadTimeout <= 0 {
		cfg.DownloadTimeout = 300 * time.Second
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 30 * time.Second
	}
	return &SimpleDiffTransfer{Source: source, Target: target, Client: client, Config: cfg, Logger: logger}
}

// Run executes the complete Source→Pipe→Target mirror pipeline.
func (s *SimpleDiffTransfer) Run(ctx context.Context) error {
	s.Logger.Info("begin transfer", "source", s.Source.Info(), "target", s.Target.Info())
	sourceSnapshot, err := s.Source.Snapshot(ctx)
	if err != nil {
		return ErrTransfer{Err: err}
	}
	targetSnapshot, err := s.Target.Snapshot(ctx)
	if err != nil {
		return ErrTransfer{Err: err}
	}
	plan := GeneratePlan(sourceSnapshot, targetSnapshot, s.Config.ForceAll, s.Config.NoDelete)
	printPlan(s.Logger, plan, s.Config.DryRun)
	if s.Config.DryRun {
		return nil
	}
	if err := os.MkdirAll(s.Config.BufferPath, 0o755); err != nil {
		return ErrTransfer{Err: err}
	}
	if err := s.executeUpdates(ctx, plan.Updates); err != nil {
		return err
	}
	if !s.Config.NoDelete {
		s.executeDeletes(ctx, plan.Deletions)
	}
	s.Logger.Info("transfer complete")
	return nil
}

// GeneratePlan sorts snapshots and returns add/update/delete operations.
func GeneratePlan(sourceSnapshot, targetSnapshot []crates.Item, forceAll, noDelete bool) Plan {
	source := dedupSorted(sourceSnapshot)
	targetItems := dedupSorted(targetSnapshot)
	if forceAll {
		targetItems = nil
	}
	plan := Plan{Updates: make([]crates.Item, 0), Deletions: make([]crates.Item, 0)}
	i, j := 0, 0
	for i < len(source) && j < len(targetItems) {
		cmp := strings.Compare(source[i].Key(), targetItems[j].Key())
		switch {
		case cmp < 0:
			plan.Updates = append(plan.Updates, source[i])
			i++
		case cmp > 0:
			if !noDelete {
				plan.Deletions = append(plan.Deletions, targetItems[j])
			}
			j++
		default:
			if source[i].Diff(targetItems[j]) {
				plan.Updates = append(plan.Updates, source[i])
			}
			i++
			j++
		}
	}
	for ; i < len(source); i++ {
		plan.Updates = append(plan.Updates, source[i])
	}
	if !noDelete {
		for ; j < len(targetItems); j++ {
			plan.Deletions = append(plan.Deletions, targetItems[j])
		}
	}
	return plan
}

func dedupSorted(items []crates.Item) []crates.Item {
	items = append([]crates.Item(nil), items...)
	sort.Slice(items, func(i, j int) bool { return items[i].Key() < items[j].Key() })
	out := items[:0]
	for _, item := range items {
		if len(out) == 0 || out[len(out)-1].Key() != item.Key() {
			out = append(out, item)
		}
	}
	return out
}

func printPlan(logger *slog.Logger, plan Plan, dryRun bool) {
	logger.Info("generated transfer plan", "updates", len(plan.Updates), "deletions", len(plan.Deletions), "dry_run", dryRun)
	limit := 25
	for i, item := range plan.Updates {
		if i >= limit {
			break
		}
		logger.Info("plan update", "key", item.Key())
	}
	for i, item := range plan.Deletions {
		if i >= limit {
			break
		}
		logger.Info("plan delete", "key", item.Key())
	}
}

func (s *SimpleDiffTransfer) executeUpdates(ctx context.Context, updates []crates.Item) error {
	total := len(updates)
	jobs := make(chan crates.Item)
	var done atomic.Int64
	var totalBytes atomic.Int64
	var errorsCount atomic.Int64
	var retriesCount atomic.Int64
	var wg sync.WaitGroup
	var bar *progressbar.ProgressBar
	if s.Config.Progress {
		bar = progressbar.Default(int64(total), "mirror")
	}
	workers := s.Config.ConcurrentTransfer
	for w := 0; w < workers; w++ {
		wg.Add(1)
		dl, err := downloader.New(s.Config.BufferPath, s.Config.ProxyURL, s.Logger.With("component", "downloader"), seconds(s.Config.ConnectTimeout), seconds(s.Config.DownloadTimeout))
		if err != nil {
			wg.Done()
			return ErrTransfer{Err: err}
		}
		go func() {
			defer wg.Done()
			for item := range jobs {
				if ctx.Err() != nil {
					return
				}
				bytesDownloaded, retries, err := s.downloadVerifyUpload(ctx, dl, item)
				retriesCount.Add(int64(retries))
				if err != nil {
					errorsCount.Add(1)
					s.Logger.Warn("skipping failed crate", "key", item.Key(), "error", err)
				} else {
					totalBytes.Add(bytesDownloaded)
				}
				count := done.Add(1)
				if bar != nil {
					_ = bar.Add(1)
				} else if count == 1 || count%100 == 0 || int(count) == total {
					fmt.Printf("synced %d/%d %s\n", count, total, item.Key())
				}
			}
		}()
	}
	for _, item := range updates {
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return ctx.Err()
		case jobs <- item:
		}
	}
	close(jobs)
	wg.Wait()
	s.Logger.Info("transfer summary", "message", fmt.Sprintf("transferred %d files (%d bytes), %d errors, %d retries", done.Load()-errorsCount.Load(), totalBytes.Load(), errorsCount.Load(), retriesCount.Load()), "files", done.Load()-errorsCount.Load(), "bytes", totalBytes.Load(), "errors", errorsCount.Load(), "retries", retriesCount.Load())
	return nil
}

func seconds(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	return int(d.Round(time.Second) / time.Second)
}

func (s *SimpleDiffTransfer) executeDeletes(ctx context.Context, deletions []crates.Item) {
	if len(deletions) == 0 {
		return
	}
	jobs := make(chan crates.Item)
	var wg sync.WaitGroup
	for w := 0; w < s.Config.ConcurrentTransfer; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := s.Target.DeleteObject(ctx, item); err != nil {
					s.Logger.Warn("delete failed", "key", item.Key(), "error", err)
				}
			}
		}()
	}
	for _, item := range deletions {
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return
		case jobs <- item:
		}
	}
	close(jobs)
	wg.Wait()
}

func (s *SimpleDiffTransfer) downloadVerifyUpload(ctx context.Context, dl *downloader.Downloader, item crates.Item) (int64, int, error) {
	buffer, retries, err := s.downloadWithRetry(ctx, dl, item)
	if err != nil {
		return 0, retries, err
	}
	info, statErr := os.Stat(buffer)
	if statErr != nil {
		_ = os.Remove(buffer)
		return 0, retries, statErr
	}
	removeBuffer := true
	defer func() {
		if removeBuffer {
			_ = os.Remove(buffer)
		}
	}()
	if err := s.Target.PutObject(ctx, item, buffer); err != nil {
		return 0, retries, err
	}
	removeBuffer = false
	return info.Size(), retries, nil
}

func (s *SimpleDiffTransfer) downloadWithRetry(ctx context.Context, dl *downloader.Downloader, item crates.Item) (string, int, error) {
	maxAttempts := s.Config.RetryCount + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	var lastErr error
	retries := 0
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		downloadCtx, cancel := context.WithTimeout(ctx, s.Config.DownloadTimeout)
		buffer, err := dl.Download(downloadCtx, s.Source.URL(item), item)
		cancel()
		if err == nil {
			return buffer, attempt - 1, nil
		}
		lastErr = err
		if !shouldRetry(err) || attempt == maxAttempts || ctx.Err() != nil {
			break
		}
		retries++
		backoff := time.Duration(1<<min(attempt-1, 2)) * time.Second
		s.Logger.Warn("retrying download", "key", item.Key(), "attempt", attempt+1, "max_attempts", maxAttempts, "backoff", backoff, "error", err)
		select {
		case <-ctx.Done():
			return "", retries, ctx.Err()
		case <-time.After(backoff):
		}
	}
	return "", retries, lastErr
}

func shouldRetry(err error) bool {
	if err == nil {
		return false
	}
	var statusErr downloader.HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode >= 500
	}
	return true
}
