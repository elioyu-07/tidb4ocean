// Copyright 2026 TiDB for Lake contributors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package parquet

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3API is the subset of the AWS SDK used by S3ObjectStore. Keeping this
// interface small allows tests to inject a MinIO-compatible fake without
// coupling the decoder to an SDK client implementation.
type S3API interface {
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// S3ObjectStore implements ObjectStore against AWS S3 and S3-compatible
// endpoints such as MinIO. Endpoint and credentials are configured on the
// supplied client; they never appear in External Table SQL.
type S3ObjectStore struct {
	Client S3API
	Bucket string
}

func (s S3ObjectStore) Size(ctx context.Context, key string) (int64, error) {
	if s.Client == nil || s.Bucket == "" {
		return 0, fmt.Errorf("S3 object store is not configured")
	}
	result, err := s.Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.Bucket), Key: aws.String(s.objectKey(key)),
	})
	if err != nil {
		return 0, err
	}
	if result.ContentLength == nil {
		return 0, fmt.Errorf("S3 object %q has no Content-Length", key)
	}
	return *result.ContentLength, nil
}

// ObjectVersion returns a trusted object identity token for page-cache keys.
// ETag is preferred; VersionId is included when the backend provides it. A
// missing token causes callers to bypass cache reuse rather than guessing.
func (s S3ObjectStore) ObjectVersion(ctx context.Context, key string) (string, error) {
	if s.Client == nil || s.Bucket == "" {
		return "", fmt.Errorf("S3 object store is not configured")
	}
	result, err := s.Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.Bucket), Key: aws.String(s.objectKey(key)),
	})
	if err != nil {
		return "", err
	}
	parts := make([]string, 0, 2)
	if result.ETag != nil && strings.Trim(*result.ETag, "\"") != "" {
		parts = append(parts, "etag:"+strings.Trim(*result.ETag, "\""))
	}
	if result.VersionId != nil && *result.VersionId != "" {
		parts = append(parts, "version:"+*result.VersionId)
	}
	return strings.Join(parts, ";"), nil
}

func (s S3ObjectStore) ReadRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if s.Client == nil || s.Bucket == "" {
		return nil, fmt.Errorf("S3 object store is not configured")
	}
	if offset < 0 || length < 0 {
		return nil, fmt.Errorf("invalid S3 range offset=%d length=%d", offset, length)
	}
	if length == 0 {
		return []byte{}, nil
	}
	rangeValue := fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)
	result, err := s.Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.Bucket), Key: aws.String(s.objectKey(key)), Range: aws.String(rangeValue),
	})
	if err != nil {
		return nil, err
	}
	if result.Body == nil {
		return nil, fmt.Errorf("S3 object %q returned an empty body", key)
	}
	defer result.Body.Close()
	data, err := io.ReadAll(io.LimitReader(result.Body, length+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != length {
		return nil, fmt.Errorf("S3 object %q returned %d bytes for a %d-byte range", key, len(data), length)
	}
	return data, nil
}

func (s S3ObjectStore) objectKey(key string) string {
	parsed, err := url.Parse(key)
	if err != nil || parsed.Scheme == "" {
		return key
	}
	if parsed.Scheme == "s3" && (parsed.Host == "" || parsed.Host == s.Bucket) {
		return strings.TrimPrefix(parsed.Path, "/")
	}
	return key
}

var _ ObjectStore = S3ObjectStore{}
