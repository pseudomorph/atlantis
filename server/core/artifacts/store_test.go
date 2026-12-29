// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package artifacts_test

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/runatlantis/atlantis/server/core/artifacts"
	"github.com/runatlantis/atlantis/server/core/artifacts/artifactstest"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/logging"
	. "github.com/runatlantis/atlantis/testing"
)

const (
	keyA = "plans/11111111-1111-4111-8111-111111111111.zip"
	keyB = "plans/22222222-2222-4222-8222-222222222222.zip"
)

func keys(t *testing.T, store artifacts.Store) []string {
	t.Helper()
	objects, err := store.List()
	Ok(t, err)
	var keys []string
	for _, object := range objects {
		keys = append(keys, object.Key)
	}
	return keys
}

func forEachStore(t *testing.T, test func(t *testing.T, store artifacts.Store)) {
	t.Run("directory", func(t *testing.T) {
		store, err := artifacts.NewDirectory(filepath.Join(t.TempDir(), "archives"))
		Ok(t, err)
		t.Cleanup(func() { Ok(t, store.Close()) })
		test(t, store)
	})
	t.Run("s3", func(t *testing.T) {
		fake := artifactstest.New("bucket")
		fake.PageSize = 1
		// Objects outside the prefix or the plans directory are never listed.
		fake.Set("other/plans/33333333-3333-4333-8333-333333333333.zip", []byte("x"), time.Time{})
		fake.Set("team/notes.txt", []byte("x"), time.Time{})
		store, err := artifacts.NewS3(fake, fake.Bucket, "/team/")
		Ok(t, err)
		test(t, store)
		for _, foreign := range []string{"other/plans/33333333-3333-4333-8333-333333333333.zip", "team/notes.txt"} {
			Assert(t, slices.Contains(fake.Keys(), foreign), "store touched %q", foreign)
		}
	})
}

func TestStoreKeepsWholeArchives(t *testing.T) {
	forEachStore(t, func(t *testing.T, store artifacts.Store) {
		Ok(t, store.Put(keyA, []byte("first")))
		Ok(t, store.Put(keyB, []byte("second")))
		Ok(t, store.Put(keyA, []byte("replaced")))
		got, err := store.Get(keyA)
		Ok(t, err)
		Equals(t, "replaced", string(got))
		Equals(t, []string{keyA, keyB}, keys(t, store))

		Ok(t, store.Delete(keyA))
		Ok(t, store.Delete(keyA))
		_, err = store.Get(keyA)
		Assert(t, err != nil, "read a deleted archive")
		Equals(t, []string{keyB}, keys(t, store))

		for _, bad := range []string{"", "plans/../escape.zip", "/plans/a.zip", "plans/a/b.zip", "logs/a.zip", "plans/a.txt"} {
			ErrContains(t, "invalid plan archive key", store.Put(bad, []byte("x")))
			_, err := store.Get(bad)
			ErrContains(t, "invalid plan archive key", err)
			ErrContains(t, "invalid plan archive key", store.Delete(bad))
		}
	})
}

type storedKeys []string

func (k storedKeys) PlanStorageKeys() ([]string, error) { return k, nil }

// Cleanup deletes an archive that no saved plan names once it is older than
// the grace period that protects a save in progress.
func TestCleanupJobDeletesUnusedArchives(t *testing.T) {
	forEachStore(t, func(t *testing.T, store artifacts.Store) {
		Ok(t, store.Put(keyA, []byte("named")))
		Ok(t, store.Put(keyB, []byte("unused")))
		now := time.Now()
		job := &artifacts.CleanupJob{Store: store, Records: storedKeys{keyA}, Now: func() time.Time { return now }, Logger: logging.NewNoopLogger(t)}
		job.Run()
		Equals(t, []string{keyA, keyB}, keys(t, store))

		now = now.Add(2 * time.Hour)
		job.Run()
		Equals(t, []string{keyA}, keys(t, store))
	})
}

// A write that stopped before its rename leaves a temporary file.
func TestCleanupJobDeletesInterruptedDirectoryWrite(t *testing.T) {
	dir := t.TempDir()
	store, err := artifacts.NewDirectory(dir)
	Ok(t, err)
	defer store.Close()
	Ok(t, os.WriteFile(filepath.Join(dir, keyA+".tmp"), []byte("partial"), 0600))
	Ok(t, os.WriteFile(filepath.Join(dir, "plans", "README"), []byte("not an archive"), 0600))
	job := &artifacts.CleanupJob{Store: store, Records: storedKeys{}, Now: func() time.Time { return time.Now().Add(2 * time.Hour) }, Logger: logging.NewNoopLogger(t)}
	job.Run()
	entries, err := os.ReadDir(filepath.Join(dir, "plans"))
	Ok(t, err)
	Equals(t, 1, len(entries))
	Equals(t, "README", entries[0].Name())
}

type planRecords struct {
	artifacts.PlanRecords
	saved   *artifacts.PlanArtifact
	saveErr error
}

func (r *planRecords) SavePlanArtifact(_ models.PullRequest, _ models.Project, _ string, artifact artifacts.PlanArtifact) error {
	if r.saveErr != nil {
		return r.saveErr
	}
	r.saved = &artifact
	return nil
}

func (r *planRecords) PlanArtifact(models.PullRequest, models.Project, string) (*artifacts.PlanArtifact, error) {
	if r.saved == nil {
		return nil, nil
	}
	saved := *r.saved
	return &saved, nil
}

func planContext(t *testing.T) (command.ProjectContext, string) {
	dir := t.TempDir()
	plan := filepath.Join(dir, "default.tfplan")
	Ok(t, os.WriteFile(plan, []byte("plan"), 0600))
	return command.ProjectContext{
		Log:  logging.NewNoopLogger(t),
		Pull: models.PullRequest{HeadCommit: "head", BaseBranch: "main"}, JobID: "11111111-1111-4111-8111-111111111111", ArtifactsDir: dir,
	}, plan
}

// With a store, the row names the archive and holds no content.
func TestPlanServiceKeepsArchiveInStore(t *testing.T) {
	forEachStore(t, func(t *testing.T, store artifacts.Store) {
		ctx, plan := planContext(t)
		records := &planRecords{}
		service := &artifacts.PlanService{Records: records, Store: store}
		got, err := service.Load(ctx)
		Ok(t, err)
		Assert(t, got == nil, "loaded a plan before one was saved")

		Ok(t, service.Save(ctx, plan, ""))
		Equals(t, keyA, records.saved.StorageKey)
		Assert(t, records.saved.Content == nil, "archive was also written to the database")
		Equals(t, []string{keyA}, keys(t, store))

		got, err = service.Load(ctx)
		Ok(t, err)
		Ok(t, os.Remove(plan))
		Ok(t, artifacts.RestorePlan(ctx, got, plan))
		content, err := os.ReadFile(plan)
		Ok(t, err)
		Equals(t, "plan", string(content))

		// An archive changed in the store fails its recorded hash.
		Ok(t, store.Put(keyA, []byte("tampered")))
		got, err = service.Load(ctx)
		Ok(t, err)
		ErrContains(t, "recorded hash", artifacts.RestorePlan(ctx, got, plan))

		Ok(t, store.Delete(keyA))
		_, err = service.Load(ctx)
		Assert(t, err != nil, "loaded a plan whose archive is gone")

		// The row outlives a switch back to database archives.
		_, err = (&artifacts.PlanService{Records: records}).Load(ctx)
		ErrContains(t, "no longer configured", err)
	})
}

// Archives saved to the database stay readable after a store is configured.
func TestPlanServiceLoadsDatabaseArchiveWithStore(t *testing.T) {
	ctx, plan := planContext(t)
	records := &planRecords{}
	Ok(t, (&artifacts.PlanService{Records: records}).Save(ctx, plan, ""))
	Equals(t, "", records.saved.StorageKey)
	store, err := artifacts.NewDirectory(t.TempDir())
	Ok(t, err)
	defer store.Close()
	got, err := (&artifacts.PlanService{Records: records, Store: store}).Load(ctx)
	Ok(t, err)
	Ok(t, artifacts.RestorePlan(ctx, got, plan))
}

func TestPlanServiceFailedSaveLeavesNoArchive(t *testing.T) {
	ctx, plan := planContext(t)

	// A failed upload saves no row.
	fake := artifactstest.New("bucket")
	fake.FailPut = errors.New("service unavailable")
	store, err := artifacts.NewS3(fake, fake.Bucket, "")
	Ok(t, err)
	records := &planRecords{}
	ErrContains(t, "service unavailable", (&artifacts.PlanService{Records: records, Store: store}).Save(ctx, plan, ""))
	Assert(t, records.saved == nil, "saved a row for a failed upload")

	// A failed row write deletes the uploaded archive.
	fake.FailPut = nil
	records.saveErr = errors.New("claim lost")
	ErrContains(t, "claim lost", (&artifacts.PlanService{Records: records, Store: store}).Save(ctx, plan, ""))
	Equals(t, 0, len(fake.Keys()))
}
