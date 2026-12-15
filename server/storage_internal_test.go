// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/core/artifacts"
	"github.com/runatlantis/atlantis/server/core/logs"
	"github.com/runatlantis/atlantis/server/core/sqlstore"
	"github.com/runatlantis/atlantis/server/events"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/logging"
	. "github.com/runatlantis/atlantis/testing"
)

func TestDurableArtifactBackendWiring(t *testing.T) {
	for _, mode := range []string{"", "database", "filesystem"} {
		t.Run(mode, func(t *testing.T) {
			store, err := sqlstore.OpenServer(t.TempDir())
			Ok(t, err)
			defer store.Close()
			dataDir := t.TempDir()
			runtime, err := newStorageRuntime(store, UserConfig{DataDir: dataDir, Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: "sqlite"}, Artifacts: StorageArtifactsConfig{Type: mode}}})
			Ok(t, err)
			defer runtime.Artifacts.Blobs.Close()
			_, database := runtime.Artifacts.Blobs.(sqlstore.BlobStore)
			_, filesystem := runtime.Artifacts.Blobs.(artifacts.ObjectSnapshots)
			Equals(t, mode != "filesystem", database)
			Equals(t, mode == "filesystem", filesystem)
			_, err = os.Stat(filepath.Join(dataDir, "artifacts"))
			Equals(t, mode == "filesystem", err == nil)
		})
	}
}

func TestArtifactCollectionConfinedToReservedNamespace(t *testing.T) {
	store, err := sqlstore.OpenServer(t.TempDir())
	Ok(t, err)
	defer store.Close()
	directory := t.TempDir()
	runtime, err := newStorageRuntime(store, UserConfig{Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: "sqlite"}, Artifacts: StorageArtifactsConfig{Type: "filesystem", Directory: directory}}})
	Ok(t, err)
	defer runtime.Artifacts.Blobs.Close()
	unrelated := filepath.Join(directory, "shared.plan")
	orphan := filepath.Join(directory, "snapshots", "v1", uuid.NewString(), "plan-snapshot.tar.gz")
	Ok(t, os.MkdirAll(filepath.Dir(orphan), 0700))
	old := time.Now().Add(-2 * time.Hour)
	for _, file := range []string{unrelated, orphan} {
		Ok(t, os.WriteFile(file, []byte("data"), 0600))
		Ok(t, os.Chtimes(file, old, old))
	}
	Ok(t, runtime.Artifacts.Collect(time.Now(), 0))
	_, err = os.Stat(unrelated)
	Ok(t, err)
	_, err = os.Stat(orphan)
	Assert(t, os.IsNotExist(err), "orphan was not removed")
}

type lifecycleReader struct {
	current models.PullRequest
	err     error
}

func (r *lifecycleReader) GetLivePullIdentity(command.ProjectContext) (models.PullRequest, error) {
	return r.current, r.err
}

func TestDurableMaintenanceRetriesLifecycleVerification(t *testing.T) {
	store, err := sqlstore.OpenServer(t.TempDir())
	Ok(t, err)
	defer store.Close()
	runtime, err := newStorageRuntime(store, UserConfig{Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: "sqlite"}}})
	Ok(t, err)
	defer runtime.Artifacts.Blobs.Close()
	pull := models.PullRequest{BaseRepo: models.Repo{FullName: "org/repo"}, Num: 1, State: models.OpenPullState}
	Ok(t, store.QueueLifecycleCheck(pull))
	reader := &lifecycleReader{current: pull, err: errors.New("VCS unavailable")}
	worker := &events.PullClosedExecutor{LivePullHeadFetcher: reader}
	maintain := runtime.Maintain(worker, logging.NewNoopLogger(t))
	maintain()
	ErrContains(t, "awaiting VCS verification", store.AcquireClaim(pull, "blocked"))
	reader.err = nil
	maintain()
	pending, err := store.PendingLifecycleChecks()
	Ok(t, err)
	Equals(t, 0, len(pending))
	Ok(t, store.AcquireClaim(pull, "verified"))
}

func runtimeLogJob(t *testing.T, runtime *storageRuntime) models.Job {
	t.Helper()
	pull := models.PullRequest{Num: -1, BaseRepo: models.Repo{FullName: "org/repo"}, Execution: &models.Execution{Owner: uuid.NewString()}}
	Ok(t, runtime.Store.AcquireClaim(pull, pull.ExecutionOwner()))
	job := models.Job{ID: uuid.NewString(), Kind: models.CommandJob, Command: "version", Pull: pull, Project: models.NewProject(pull.BaseRepo.FullName, ".", ""), Workspace: "default"}
	Ok(t, runtime.Jobs.Start(job))
	Ok(t, runtime.Jobs.AppendLog(job.ID, "persisted"))
	Ok(t, runtime.Jobs.Complete(job.ID, ""))
	Ok(t, runtime.Store.ReleaseClaim(pull))
	return job
}

func TestDurableLogBackendWiring(t *testing.T) {
	for _, mode := range []string{"", "database", "filesystem"} {
		t.Run(mode, func(t *testing.T) {
			store, err := sqlstore.OpenServer(t.TempDir())
			Ok(t, err)
			defer store.Close()
			directory := t.TempDir()
			artifactConfig := StorageArtifactsConfig{Type: mode}
			if mode == "filesystem" {
				artifactConfig.Directory = directory
			}
			runtime, err := newStorageRuntime(store, UserConfig{Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: "sqlite"}, Artifacts: artifactConfig}})
			Ok(t, err)
			defer runtime.Artifacts.Blobs.Close()
			Assert(t, runtime.Jobs.Logs == runtime.Logs, "job writers and maintenance use different log services")
			job := runtimeLogJob(t, runtime)
			data, err := runtime.Logs.ReadAll(job.ID)
			Ok(t, err)
			Equals(t, "persisted\n", string(data))
			// Sealed output stays in the journal until maintenance runs, for every backend.
			_, chunks, err := store.ReadLogJournal(job.ID, 0, 1024)
			Ok(t, err)
			Equals(t, "persisted\n", string(chunks))
			Equals(t, mode == "filesystem", runtime.Logs.Archive != nil)
		})
	}
}

func TestDurableLogMaintenanceArchivesOutsideArtifactNamespace(t *testing.T) {
	for _, mode := range []string{"database", "filesystem"} {
		t.Run(mode, func(t *testing.T) {
			store, err := sqlstore.OpenServer(t.TempDir())
			Ok(t, err)
			defer store.Close()
			directory := t.TempDir()
			artifactConfig := StorageArtifactsConfig{Type: mode}
			if mode == "filesystem" {
				artifactConfig.Directory = directory
			}
			runtime, err := newStorageRuntime(store, UserConfig{Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: "sqlite"}, Artifacts: artifactConfig}})
			Ok(t, err)
			defer runtime.Artifacts.Blobs.Close()
			job := runtimeLogJob(t, runtime)
			runtime.Maintain(&events.PullClosedExecutor{}, logging.NewNoopLogger(t))()
			info, remaining, err := store.ReadLogJournal(job.ID, 0, 1024)
			Ok(t, err)
			archivePath := filepath.Join(directory, filepath.FromSlash(logs.Key(job.ID)))
			if mode == "filesystem" {
				Assert(t, info.ArchivedAt != nil, "maintenance did not publish the completed archive")
				Equals(t, 0, len(remaining))
				object, err := os.ReadFile(archivePath)
				Ok(t, err)
				Equals(t, "persisted\n", string(object))
				// Artifact orphan collection must leave the log namespace alone.
				Ok(t, runtime.Artifacts.Collect(time.Now().Add(24*time.Hour), 0))
				_, err = os.Stat(archivePath)
				Ok(t, err)
			} else {
				Assert(t, info.ArchivedAt == nil, "database backend archived its final journal")
				Equals(t, "persisted\n", string(remaining))
				_, err = os.Stat(archivePath)
				Assert(t, os.IsNotExist(err), "database backend wrote a log file")
			}
			data, err := runtime.Logs.ReadAll(job.ID)
			Ok(t, err)
			Equals(t, "persisted\n", string(data))
		})
	}
}

func TestDurableHeartbeatRefreshesAndSweeps(t *testing.T) {
	store, err := sqlstore.OpenServer(t.TempDir())
	Ok(t, err)
	defer store.Close()
	runtime, err := newStorageRuntime(store, UserConfig{Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: "sqlite"}}})
	Ok(t, err)
	defer runtime.Artifacts.Blobs.Close()
	pull := models.PullRequest{BaseRepo: models.Repo{FullName: "org/repo"}, Num: 1, State: models.OpenPullState}
	pull.Execution = &models.Execution{Owner: uuid.NewString()}
	Ok(t, store.AcquireClaim(pull, pull.ExecutionOwner()))
	defer store.TrackClaim(pull.ExecutionOwner())()
	heartbeat := runtime.Heartbeat(logging.NewNoopLogger(t))
	heartbeat()
	// A refreshed claim is live, so the sweep in the same round leaves it active.
	Ok(t, store.CheckClaim(pull))
}

func TestSharedHeartbeatGivesPeersTimeToRefreshAfterAnOutage(t *testing.T) {
	store := &heartbeatTestStore{}
	now := time.Now()
	tick := runStorageHeartbeat(store, true, func() time.Time { return now }, logging.NewNoopLogger(t))
	interval := sqlstore.ClaimHeartbeatInterval
	for elapsed := time.Duration(0); elapsed < sqlstore.ClaimExpiry; elapsed += interval {
		tick()
		now = now.Add(interval)
	}
	Equals(t, 0, store.sweeps)
	tick()
	Equals(t, 1, store.sweeps)

	store.refreshErr = errors.New("database unavailable")
	now = now.Add(interval)
	tick()
	Equals(t, 1, store.sweeps)

	store.refreshErr = nil
	now = now.Add(sqlstore.ClaimExpiry)
	previousRefreshes := store.refreshes
	for elapsed := time.Duration(0); elapsed < sqlstore.ClaimExpiry; elapsed += interval {
		tick()
		now = now.Add(interval)
	}
	Equals(t, previousRefreshes+int(sqlstore.ClaimExpiry/interval), store.refreshes)
	Equals(t, 1, store.sweeps)
	tick()
	Equals(t, 2, store.sweeps)
}

type heartbeatTestStore struct {
	refreshErr error
	refreshes  int
	sweeps     int
}

func (s *heartbeatTestStore) RefreshClaimHeartbeats() (int64, error) {
	s.refreshes++
	return 0, s.refreshErr
}

func (s *heartbeatTestStore) ExpireClaims() ([]sqlstore.ExpiredClaim, error) {
	s.sweeps++
	return nil, nil
}

func TestSharedArtifactsWarning(t *testing.T) {
	dataDir := t.TempDir()
	shared := t.TempDir()
	for _, c := range []struct {
		name      string
		database  string
		artifacts StorageArtifactsConfig
		warn      bool
	}{
		{"sqlite filesystem", "sqlite", StorageArtifactsConfig{Type: "filesystem"}, false},
		{"postgres database", "postgres", StorageArtifactsConfig{Type: "database"}, false},
		{"postgres default directory", "postgres", StorageArtifactsConfig{Type: "filesystem"}, true},
		{"postgres directory inside data-dir", "postgres", StorageArtifactsConfig{Type: "filesystem", Directory: filepath.Join(dataDir, "shared")}, true},
		{"postgres shared directory", "postgres", StorageArtifactsConfig{Type: "filesystem", Directory: shared}, false},
		{"postgres sibling directory", "postgres", StorageArtifactsConfig{Type: "filesystem", Directory: dataDir + "-artifacts"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			config := UserConfig{DataDir: dataDir, Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: c.database}, Artifacts: c.artifacts}}
			Equals(t, c.warn, sharedArtifactsWarning(config) != "")
		})
	}
}

func TestDurableStartupLeavesCheckoutsForClaimedCleanup(t *testing.T) {
	dataDir := t.TempDir()
	store, err := sqlstore.OpenServer(dataDir)
	Ok(t, err)
	t.Cleanup(func() { Ok(t, store.Close()) })
	leftover := filepath.Join(dataDir, events.WorkingDirPrefix, "github.com", "org", "repo", "1", "default", "default.tfplan")
	Ok(t, os.MkdirAll(filepath.Dir(leftover), 0700))
	Ok(t, os.WriteFile(leftover, []byte("old plan"), 0600))
	runtime, err := newStorageRuntime(store, UserConfig{DataDir: dataDir, Storage: &StorageConfig{Database: StorageDatabaseConfig{Type: "sqlite"}}})
	Ok(t, err)
	t.Cleanup(func() { Ok(t, runtime.Artifacts.Blobs.Close()) })
	data, err := os.ReadFile(leftover)
	Ok(t, err)
	Equals(t, "old plan", string(data))
}

func TestDurableFilesystemArtifactsStayOutsideCheckouts(t *testing.T) {
	dataDir := t.TempDir()
	store, err := sqlstore.OpenServer(dataDir)
	Ok(t, err)
	t.Cleanup(func() { Ok(t, store.Close()) })
	checkouts := filepath.Join(dataDir, events.WorkingDirPrefix)
	Ok(t, os.Mkdir(checkouts, 0700))
	alias := filepath.Join(t.TempDir(), "checkout-alias")
	Ok(t, os.Symlink(checkouts, alias))
	for _, tc := range []struct {
		name, directory string
		rejected        bool
	}{
		{"checkout root", checkouts, true},
		{"checkout child", filepath.Join(checkouts, "github.com", "artifacts"), true},
		{"aliased checkout child", filepath.Join(alias, "github.com", "artifacts"), true},
		{"sibling", filepath.Join(dataDir, "repos-artifacts"), false},
		{"default", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := UserConfig{DataDir: dataDir, Storage: &StorageConfig{Artifacts: StorageArtifactsConfig{Type: "filesystem", Directory: tc.directory}}}
			runtime, err := newStorageRuntime(store, config)
			if tc.rejected {
				ErrContains(t, "filesystem artifacts must be outside the checkout directory", err)
				return
			}
			Ok(t, err)
			Ok(t, runtime.Artifacts.Blobs.Close())
		})
	}
}
