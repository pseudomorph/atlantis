// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3Client is the subset of the S3 API that the plan archive store uses.
type S3Client interface {
	HeadBucket(ctx context.Context, params *s3.HeadBucketInput, optFns ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	DeleteObject(ctx context.Context, params *s3.DeleteObjectInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

// S3Config selects an S3-compatible bucket and optional key prefix.
type S3Config struct {
	Bucket         string
	Region         string
	Prefix         string
	Endpoint       string
	ForcePathStyle bool
}

const (
	// s3RequestTimeout bounds startup checks and requests without a body.
	s3RequestTimeout = 30 * time.Second
	// s3TransferTimeout bounds an upload or a download including its body.
	s3TransferTimeout = 10 * time.Minute
)

// NewS3Client loads the AWS SDK default credential chain and checks that the
// bucket is reachable.
func NewS3Client(c S3Config) (S3Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), s3RequestTimeout)
	defer cancel()
	config, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(c.Region))
	if err != nil {
		return nil, fmt.Errorf("loading AWS config: %w", err)
	}
	client := s3.NewFromConfig(config, func(o *s3.Options) {
		o.UsePathStyle = c.ForcePathStyle
		if c.Endpoint != "" {
			o.BaseEndpoint = aws.String(c.Endpoint)
		}
	})
	if _, err = client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(c.Bucket)}); err != nil {
		return nil, fmt.Errorf("checking S3 bucket %q: %w", c.Bucket, err)
	}
	return client, nil
}

// S3 stores each archive as one object under an optional key prefix. An
// object is written with a single PutObject that carries its SHA-256, so a key
// is either absent or complete.
type S3 struct {
	client         S3Client
	bucket, prefix string
}

// NewS3 returns a store for the bucket. prefix may be empty.
func NewS3(client S3Client, bucket, prefix string) (*S3, error) {
	if bucket == "" {
		return nil, errors.New("S3 bucket is required")
	}
	prefix = strings.Trim(prefix, "/")
	if prefix != "" {
		prefix += "/"
	}
	return &S3{client: client, bucket: bucket, prefix: prefix}, nil
}

func (s *S3) Put(key string, content []byte) error {
	if err := checkKey(key); err != nil {
		return err
	}
	sum := sha256.Sum256(content)
	ctx, cancel := context.WithTimeout(context.Background(), s3TransferTimeout)
	defer cancel()
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:         aws.String(s.bucket),
		Key:            aws.String(s.prefix + key),
		Body:           bytes.NewReader(content),
		ContentLength:  aws.Int64(int64(len(content))),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum[:])),
	})
	if err != nil {
		return fmt.Errorf("uploading plan archive %q: %w", key, err)
	}
	return nil
}

// Get refuses an object larger than a plan archive can be.
func (s *S3) Get(key string) ([]byte, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), s3TransferTimeout)
	defer cancel()
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)})
	if err != nil {
		return nil, fmt.Errorf("downloading plan archive %q: %w", key, err)
	}
	defer out.Body.Close()
	content, err := io.ReadAll(io.LimitReader(out.Body, maxArchiveBytes+1))
	if err != nil {
		return nil, fmt.Errorf("downloading plan archive %q: %w", key, err)
	}
	if len(content) > maxArchiveBytes {
		return nil, fmt.Errorf("plan archive %q exceeds 100 MiB", key)
	}
	return content, nil
}

func (s *S3) Delete(key string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), s3RequestTimeout)
	defer cancel()
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + key)}); err != nil {
		return fmt.Errorf("deleting plan archive %q: %w", key, err)
	}
	return nil
}

// List returns keys relative to the prefix. It skips objects that are not
// plan archives, so the cleanup job never deletes them.
func (s *S3) List() ([]Object, error) {
	listPrefix := s.prefix + planKeyDir + "/"
	var token *string
	var objects []Object
	for {
		ctx, cancel := context.WithTimeout(context.Background(), s3RequestTimeout)
		out, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket), Prefix: aws.String(listPrefix), ContinuationToken: token})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("listing plan archives: %w", err)
		}
		for _, v := range out.Contents {
			key, ok := strings.CutPrefix(aws.ToString(v.Key), s.prefix)
			if ok && checkKey(key) == nil {
				objects = append(objects, Object{Key: key, ModifiedAt: aws.ToTime(v.LastModified)})
			}
		}
		if !aws.ToBool(out.IsTruncated) {
			return objects, nil
		}
		token = out.NextContinuationToken
		if token == nil {
			return nil, errors.New("listing plan archives: missing continuation token")
		}
	}
}
