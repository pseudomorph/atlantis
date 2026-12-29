// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package artifacts_test

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/core/artifacts"
	. "github.com/runatlantis/atlantis/testing"
)

// TestS3AgainstService runs against a real S3-compatible service, for example
// MinIO, when ATLANTIS_TEST_S3_ENDPOINT and ATLANTIS_TEST_S3_BUCKET are set.
// Credentials come from the AWS SDK default chain. The bucket must exist.
func TestS3AgainstService(t *testing.T) {
	endpoint, bucket := os.Getenv("ATLANTIS_TEST_S3_ENDPOINT"), os.Getenv("ATLANTIS_TEST_S3_BUCKET")
	if endpoint == "" || bucket == "" {
		t.Skip("ATLANTIS_TEST_S3_ENDPOINT and ATLANTIS_TEST_S3_BUCKET are not set")
	}
	config := artifacts.S3Config{Bucket: bucket, Region: "us-east-1", Endpoint: endpoint, ForcePathStyle: true}
	client, err := artifacts.NewS3Client(config)
	Ok(t, err)
	store, err := artifacts.NewS3(client, bucket, "test-"+uuid.NewString())
	Ok(t, err)

	key := "plans/" + uuid.NewString() + ".zip"
	Ok(t, store.Put(key, []byte("archive")))
	got, err := store.Get(key)
	Ok(t, err)
	Equals(t, "archive", string(got))
	Equals(t, []string{key}, keys(t, store))
	Ok(t, store.Delete(key))
	Ok(t, store.Delete(key))
	_, err = store.Get(key)
	Assert(t, err != nil, "read a deleted archive")
	Equals(t, 0, len(keys(t, store)))

	config.Bucket = "missing-" + uuid.NewString()
	_, err = artifacts.NewS3Client(config)
	ErrContains(t, "checking S3 bucket", err)
}
