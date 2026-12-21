// Package s3 implements object.Signer with an S3-compatible versioned bucket.
package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/monstercameron/GoWebFrameWire/object"
)

// Config supplies the S3 endpoint, bucket, and credentials. Endpoint must be
// an HTTPS origin. The bucket must already exist with versioning enabled.
type Config struct {
	Endpoint  string
	Bucket    string
	AccessKey string
	SecretKey string
	Session   string
	Transport http.RoundTripper
}

// Signer issues constrained S3 capabilities and pins completed objects to a
// provider version. It is safe for concurrent use.
type Signer struct {
	client *minio.Client
	bucket string
	now    func() time.Time
}

// New validates the endpoint and builds a MinIO S3 client. The bucket's
// versioning configuration is checked before a signer is returned.
func New(ctx context.Context, cfg Config) (*Signer, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || cfg.Bucket == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, errors.New("s3: invalid configuration")
	}
	client, err := minio.New(u.Host, &minio.Options{
		Creds:     credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, cfg.Session),
		Secure:    true,
		Transport: cfg.Transport,
	})
	if err != nil {
		return nil, errors.New("s3: invalid client configuration")
	}
	versioning, err := client.GetBucketVersioning(ctx, cfg.Bucket)
	if err != nil || versioning.Status != "Enabled" {
		return nil, errors.New("s3: bucket versioning must be enabled")
	}
	return &Signer{client: client, bucket: cfg.Bucket, now: time.Now}, nil
}

// SignUpload creates a short-lived, create-only signed PUT that binds exact
// Content-Length and Content-Type request headers.
func (s *Signer) SignUpload(ctx context.Context, key string, size int64, mediaType string, expiresAt time.Time) (object.Upload, error) {
	if key == "" || size <= 0 || mediaType == "" {
		return object.Upload{}, object.ErrInvalidArgument
	}
	ttl := expiresAt.Sub(s.now())
	if ttl <= 0 || ttl > 7*24*time.Hour {
		return object.Upload{}, object.ErrExpired
	}
	headers := http.Header{
		"Content-Type":   {mediaType},
		"Content-Length": {fmt.Sprint(size)},
		"If-None-Match":  {"*"},
	}
	u, err := s.client.PresignHeader(ctx, http.MethodPut, s.bucket, key, ttl, nil, headers)
	if err != nil {
		return object.Upload{}, object.ErrProvider
	}
	return object.Upload{
		Method: http.MethodPut, URL: u, ExpiresAt: expiresAt,
		Header: headers, SignedHeaders: []string{"content-type", "content-length", "if-none-match"},
	}, nil
}

// VerifyUpload reads provider metadata for the current staging version and
// requires a version ID and ETag before completion can persist it.
func (s *Signer) VerifyUpload(ctx context.Context, key string) (object.VerifiedUpload, error) {
	info, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return object.VerifiedUpload{}, object.ErrProvider
	}
	if info.VersionID == "" || strings.TrimSpace(info.ETag) == "" || info.Size <= 0 || info.ContentType == "" {
		return object.VerifiedUpload{}, object.ErrVerification
	}
	return object.VerifiedUpload{Size: info.Size, MediaType: info.ContentType, Version: info.VersionID}, nil
}

// DownloadURL signs a GET for the exact immutable S3 version.
func (s *Signer) DownloadURL(ctx context.Context, key, version string, expiresAt time.Time) (*url.URL, error) {
	if key == "" || strings.TrimSpace(version) == "" {
		return nil, object.ErrVerification
	}
	ttl := expiresAt.Sub(s.now())
	if ttl <= 0 || ttl > 7*24*time.Hour {
		return nil, object.ErrExpired
	}
	return s.client.PresignedGetObject(ctx, s.bucket, key, ttl, url.Values{"versionId": {version}})
}

// DeleteStaging removes the current uncompleted version. Missing keys are
// treated as already cleaned so workers can retry after an uncertain result.
func (s *Signer) DeleteStaging(ctx context.Context, key string) error {
	if key == "" {
		return object.ErrInvalidArgument
	}
	info, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		var response minio.ErrorResponse
		if errors.As(err, &response) && response.Code == "NoSuchKey" {
			return nil
		}
		return object.ErrProvider
	}
	if info.VersionID == "" {
		return object.ErrVerification
	}
	if err := s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{VersionID: info.VersionID}); err != nil {
		return object.ErrProvider
	}
	return nil
}

var _ object.Signer = (*Signer)(nil)
