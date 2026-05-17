package target

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/kexi/crates-io-mirror/crates"
)

// S3Target mirrors crates into an S3-compatible bucket.
type S3Target struct {
	Endpoint string
	Bucket   string
	Prefix   string
	Client   *s3.Client
	Logger   *slog.Logger
}

// NewS3Target creates an S3 target using AWS SDK for Go v2.
func NewS3Target(ctx context.Context, endpoint, bucket, prefix string, logger *slog.Logger) (*S3Target, error) {
	if bucket == "" {
		return nil, ErrStorage{Err: fmt.Errorf("s3 bucket is required")}
	}
	if logger == nil {
		logger = slog.Default()
	}
	loadOptions := []func(*config.LoadOptions) error{}
	if endpoint != "" {
		loadOptions = append(loadOptions, config.WithRegion("custom"))
	}
	cfg, err := config.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, ErrStorage{Err: err}
	}
	if endpoint != "" && !hasAWSCredentials() {
		cfg.Credentials = credentials.NewStaticCredentialsProvider("anonymous", "anonymous", "")
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		}
	})
	return &S3Target{Endpoint: endpoint, Bucket: bucket, Prefix: cleanPrefix(prefix), Client: client, Logger: logger}, nil
}

// Info describes this target.
func (t *S3Target) Info() string {
	return fmt.Sprintf("s3 bucket=%s prefix=%s endpoint=%s", t.Bucket, t.Prefix, t.Endpoint)
}

// Snapshot lists target objects under the configured prefix.
func (t *S3Target) Snapshot(ctx context.Context) ([]crates.Item, error) {
	items := make([]crates.Item, 0)
	input := &s3.ListObjectsV2Input{Bucket: aws.String(t.Bucket), Prefix: aws.String(t.Prefix)}
	paginator := s3.NewListObjectsV2Paginator(t.Client, input)
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, ErrStorage{Err: err}
		}
		for _, obj := range page.Contents {
			if obj.Key == nil {
				continue
			}
			key := strings.TrimPrefix(*obj.Key, t.Prefix)
			key = strings.TrimPrefix(key, "/")
			if key == "" {
				continue
			}
			modified := int64(0)
			if obj.LastModified != nil {
				modified = obj.LastModified.Unix()
			}
			items = append(items, crates.Item{ObjectKey: key, ObjectSize: *obj.Size, ObjectModified: modified})
		}
	}
	t.Logger.Info("scanned s3 target", "items", len(items), "bucket", t.Bucket, "prefix", t.Prefix)
	return items, nil
}

// PutObject uploads a downloaded buffer file to S3.
func (t *S3Target) PutObject(ctx context.Context, item crates.Item, bufferPath string) error {
	f, err := os.Open(bufferPath)
	if err != nil {
		return ErrStorage{Err: err}
	}
	defer f.Close()
	_, err = t.Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(t.Bucket),
		Key:         aws.String(t.objectKey(item.Key())),
		Body:        f,
		ContentType: aws.String("application/octet-stream"),
	})
	if err != nil {
		return ErrStorage{Err: err}
	}
	return os.Remove(bufferPath)
}

// DeleteObject deletes an object from S3.
func (t *S3Target) DeleteObject(ctx context.Context, item crates.Item) error {
	_, err := t.Client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(t.Bucket), Key: aws.String(t.objectKey(item.Key()))})
	if err != nil {
		var noSuch types.NoSuchKey
		if strings.Contains(err.Error(), noSuch.ErrorCode()) {
			return nil
		}
		return ErrStorage{Err: err}
	}
	return nil
}

func (t *S3Target) objectKey(key string) string {
	if t.Prefix == "" {
		return key
	}
	return strings.TrimRight(t.Prefix, "/") + "/" + strings.TrimLeft(key, "/")
}

func cleanPrefix(prefix string) string { return strings.Trim(prefix, "/") }

func hasAWSCredentials() bool {
	return os.Getenv("AWS_ACCESS_KEY_ID") != "" || os.Getenv("AWS_PROFILE") != "" || os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE") != ""
}
