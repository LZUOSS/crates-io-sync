package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kexi/crates-io-mirror/crates"
	"github.com/kexi/crates-io-mirror/proxy"
	"github.com/kexi/crates-io-mirror/target"
	"github.com/kexi/crates-io-mirror/transfer"
)

// Config contains all CLI options.
type Config struct {
	ZipMaster          string
	CratesBase         string
	TargetType         string
	FileBasePath       string
	FileBufferPath     string
	S3Endpoint         string
	S3Bucket           string
	S3Prefix           string
	S3BufferPath       string
	ConcurrentTransfer int
	NoDelete           bool
	DryRun             bool
	ForceAll           bool
	Proxy              string
	Progress           bool
	Debug              bool
	RetryCount         int
	DownloadTimeout    int
}

func main() {
	cfg := parseFlags()
	level := slog.LevelInfo
	if cfg.Debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("mirror failed", "error", err)
		os.Exit(1)
	}
}

func parseFlags() Config {
	cfg := Config{}
	flag.StringVar(&cfg.ZipMaster, "zip-master", crates.DefaultZipMaster, "crates.io index zip URL")
	flag.StringVar(&cfg.CratesBase, "crates-base", crates.DefaultCratesBase, "base URL for crate downloads")
	flag.StringVar(&cfg.TargetType, "target-type", "file", "target: file or s3")
	flag.StringVar(&cfg.FileBasePath, "file-base-path", "", "local directory for file target")
	flag.StringVar(&cfg.FileBufferPath, "file-buffer-path", os.TempDir(), "temp directory for file-target downloads")
	flag.StringVar(&cfg.S3Endpoint, "s3-endpoint", "", "S3 endpoint")
	flag.StringVar(&cfg.S3Bucket, "s3-bucket", "", "S3 bucket name")
	flag.StringVar(&cfg.S3Prefix, "s3-prefix", "", "S3 key prefix")
	flag.StringVar(&cfg.S3BufferPath, "s3-buffer-path", os.TempDir(), "temp directory for S3-target downloads")
	flag.IntVar(&cfg.ConcurrentTransfer, "concurrent-transfer", 16, "concurrent download workers")
	flag.BoolVar(&cfg.NoDelete, "no-delete", false, "don't delete files not in source")
	flag.BoolVar(&cfg.DryRun, "dry-run", false, "print plan without executing")
	flag.BoolVar(&cfg.ForceAll, "force-all", false, "re-transfer all files")
	flag.StringVar(&cfg.Proxy, "proxy", "", "HTTP/HTTPS/SOCKS5 proxy for all requests")
	flag.BoolVar(&cfg.Progress, "progress", false, "show progress bar")
	flag.BoolVar(&cfg.Debug, "debug", false, "debug mode: limit source snapshot to 10000 crates and enable debug logging")
	flag.IntVar(&cfg.RetryCount, "retry-count", 3, "max retry attempts per download")
	flag.IntVar(&cfg.DownloadTimeout, "download-timeout", 300, "per-file download timeout in seconds")
	flag.Parse()
	return cfg
}

func run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	client, err := proxy.NewHTTPClient(cfg.Proxy, cfg.ConcurrentTransfer)
	if err != nil {
		return err
	}
	source := crates.New(cfg.ZipMaster, cfg.CratesBase, cfg.Debug, client, logger.With("component", "source"))
	mirrorTarget, bufferPath, err := buildTarget(ctx, cfg, logger.With("component", "target"))
	if err != nil {
		return err
	}
	if bufferPath == "" {
		return fmt.Errorf("buffer path is required")
	}
	tr := transfer.New(source, mirrorTarget, client, transfer.Config{
		ConcurrentTransfer: cfg.ConcurrentTransfer,
		BufferPath:         bufferPath,
		ProxyURL:           cfg.Proxy,
		NoDelete:           cfg.NoDelete,
		DryRun:             cfg.DryRun,
		ForceAll:           cfg.ForceAll,
		Progress:           cfg.Progress,
		RetryCount:         cfg.RetryCount,
		DownloadTimeout:    time.Duration(cfg.DownloadTimeout) * time.Second,
		ConnectTimeout:     30 * time.Second,
	}, logger.With("component", "transfer"))
	return tr.Run(ctx)
}

func buildTarget(ctx context.Context, cfg Config, logger *slog.Logger) (target.Target, string, error) {
	switch cfg.TargetType {
	case "file":
		if cfg.FileBasePath == "" {
			return nil, "", fmt.Errorf("--file-base-path is required for file target")
		}
		return target.NewFileTarget(cfg.FileBasePath, logger), cfg.FileBufferPath, nil
	case "s3":
		t, err := target.NewS3Target(ctx, cfg.S3Endpoint, cfg.S3Bucket, cfg.S3Prefix, logger)
		return t, cfg.S3BufferPath, err
	default:
		return nil, "", fmt.Errorf("unsupported --target-type %q", cfg.TargetType)
	}
}
