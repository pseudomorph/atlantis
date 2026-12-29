// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

// Package artifactstest provides an in-memory S3 service for artifact tests.
package artifactstest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type object struct {
	data     []byte
	modified time.Time
}

// S3 implements artifacts.S3Client for one bucket. It checks the content
// length and SHA-256 checksum of an upload, as a real service does.
type S3 struct {
	Bucket string
	// PageSize limits each ListObjectsV2 page; zero means 1000.
	PageSize int
	// FailPut, when set, fails every PutObject before storing anything.
	FailPut error

	mu      sync.Mutex
	objects map[string]object
}

func New(bucket string) *S3 {
	return &S3{Bucket: bucket, objects: map[string]object{}}
}

func (f *S3) bucket(name *string) error {
	if aws.ToString(name) != f.Bucket {
		return &types.NoSuchBucket{Message: aws.String("no such bucket " + aws.ToString(name))}
	}
	return nil
}

func (f *S3) HeadBucket(_ context.Context, in *s3.HeadBucketInput, _ ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	return &s3.HeadBucketOutput{}, f.bucket(in.Bucket)
}

func (f *S3) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if err := f.bucket(in.Bucket); err != nil {
		return nil, err
	}
	if f.FailPut != nil {
		return nil, f.FailPut
	}
	data, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	if in.ContentLength == nil || *in.ContentLength != int64(len(data)) {
		return nil, fmt.Errorf("content length differs from body length %d", len(data))
	}
	sum := sha256.Sum256(data)
	if aws.ToString(in.ChecksumSHA256) != base64.StdEncoding.EncodeToString(sum[:]) {
		return nil, fmt.Errorf("BadDigest: checksum mismatch")
	}
	f.Set(aws.ToString(in.Key), data, time.Now())
	return &s3.PutObjectOutput{}, nil
}

func (f *S3) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if err := f.bucket(in.Bucket); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.objects[aws.ToString(in.Key)]
	if !ok {
		return nil, &types.NoSuchKey{Message: aws.String("no such key " + aws.ToString(in.Key))}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(o.data)), ContentLength: aws.Int64(int64(len(o.data)))}, nil
}

func (f *S3) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	if err := f.bucket(in.Bucket); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.objects, aws.ToString(in.Key))
	return &s3.DeleteObjectOutput{}, nil
}

func (f *S3) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	if err := f.bucket(in.Bucket); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := f.keys(aws.ToString(in.Prefix))
	if token := aws.ToString(in.ContinuationToken); token != "" {
		i, found := slices.BinarySearch(keys, token)
		if !found {
			return nil, fmt.Errorf("invalid continuation token %q", token)
		}
		keys = keys[i:]
	}
	page := f.PageSize
	if page <= 0 {
		page = 1000
	}
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
	if len(keys) > page {
		out.IsTruncated = aws.Bool(true)
		out.NextContinuationToken = aws.String(keys[page])
		keys = keys[:page]
	}
	for _, key := range keys {
		out.Contents = append(out.Contents, types.Object{Key: aws.String(key), LastModified: aws.Time(f.objects[key].modified)})
	}
	return out, nil
}

func (f *S3) keys(prefix string) []string {
	var keys []string
	for key := range f.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

// Keys returns every stored object key in order.
func (f *S3) Keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keys("")
}

// Set stores data under key with the given modification time, as another
// writer or an earlier process would have.
func (f *S3) Set(key string, data []byte, modified time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = object{data: slices.Clone(data), modified: modified}
}
