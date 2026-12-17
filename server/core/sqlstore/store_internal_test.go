// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/pressly/goose/v3"
	"github.com/runatlantis/atlantis/server/core/db"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
	"io"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func claimPull() models.PullRequest {
	repo := models.Repo{FullName: "team/infra", Owner: "team", Name: "infra", CloneURL: "https://git.example:8443/gitlab/team/infra.git", VCSHost: models.VCSHost{Type: models.Gitlab, Hostname: "git.example"}}
	return models.PullRequest{Num: 17, BaseRepo: repo, HeadCommit: "revision", HeadBranch: "feature", BaseBranch: "main"}
}

func claimJob(p models.PullRequest, id string) models.Job {
	return models.Job{ID: id, Pull: p, Project: models.NewProject(p.BaseRepo.FullName, ".", ""), Workspace: "default", Command: "plan", State: "running", StartedAt: time.Now().UTC()}
}

// claimed acquires an execution claim for p under a fresh owner.
func claimed(t *testing.T, s *Store, p models.PullRequest) models.PullRequest {
	t.Helper()
	p.Execution = &models.Execution{ID: uuid.NewString()}
	p.BaseRepo.Execution = p.Execution
	Ok(t, s.AcquireClaim(p, p.ExecutionID(), "plan"))
	return p
}

// storedLock acquires a project lock and returns its stored row. Lock writes
// require an execution claim, so an unclaimed pull is claimed first.
func storedLock(t *testing.T, s *Store, p models.PullRequest, directory string) lock {
	t.Helper()
	if p.ExecutionID() == "" {
		p = claimed(t, s, p)
	}
	project := models.NewProject(p.BaseRepo.FullName, directory, "")
	acquired, _, err := s.TryLock(models.ProjectLock{Pull: p, Project: project, Workspace: "default", Time: time.Now().UTC()})
	Ok(t, err)
	Assert(t, acquired, "project lock unavailable")
	var row lock
	Ok(t, s.db.Where("project_id IN (?)", projectIDs(s.db, p.BaseRepo, project, "default")).Take(&row).Error)
	return row
}

func validSnapshot(jobID string) models.PlanSnapshot {
	return models.PlanSnapshot{JobID: jobID, Size: 1, SHA256: strings.Repeat("a", 64), Manifest: models.SnapshotManifest{Version: 1, Files: []models.SnapshotFile{{Kind: "plan", Path: "plan.tfplan", Size: 1, SHA256: strings.Repeat("b", 64), Mode: 0600}}}}
}

func TestExecutionDatabaseConformance(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		t.Run("unfinished ownership blocks reuse", func(t *testing.T) {
			dir := t.TempDir()
			s, err := OpenServer(dir)
			Ok(t, err)
			t.Cleanup(func() { _ = s.Close() })
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "owner-a", "plan"))
			p.Execution = &models.Execution{ID: "owner-a"}
			p.BaseRepo.Execution = p.Execution
			Assert(t, s.AcquireClaim(p, "owner-b", "plan") != nil, "duplicate claim acquired")
			j := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(j))
			Ok(t, s.StartPlan(j.ID))
			projectLock := models.ProjectLock{Pull: p, Project: j.Project, Workspace: j.Workspace, Time: time.Now().UTC()}
			acquired, _, err := s.TryLock(projectLock)
			Ok(t, err)
			Assert(t, acquired, "project lock unavailable")
			Ok(t, s.Close())
			s, err = OpenServer(dir)
			Ok(t, err)
			Ok(t, s.MarkPreviousExecutionsUncertain())
			if d.Name == "postgres" {
				expireOtherInstances(t, s)
			}
			Assert(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", "") != nil, "uncertain owner published completion")
			Assert(t, s.AcquireClaim(p, "owner-b", "plan") != nil, "unfinished work allowed takeover")
			locked, err := s.GetLockInRepo(p.BaseRepo, j.Project, j.Workspace)
			Ok(t, err)
			Assert(t, locked != nil, "startup removed user project lock")
		})
		t.Run("cancellation preserves active outcomes and blocks queued jobs", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			active := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(active))
			Ok(t, s.StartPlan(active.ID))
			Ok(t, s.CancelPull(p))
			Assert(t, s.StartJob(claimJob(p, uuid.NewString())) != nil, "queued job started after cancellation")
			Assert(t, s.ReleaseClaim(p) != nil, "cancellation released unfinished work")
			Ok(t, s.CheckClaim(p))
			a := validSnapshot(active.ID)
			Ok(t, s.BeginSnapshot(a))
			Ok(t, s.CommitSnapshot(a))
			Ok(t, s.FinishJob(active.ID, active.Pull.ExecutionID(), "succeeded", ""))
			got, err := s.Job(active.ID)
			Ok(t, err)
			Equals(t, "succeeded", got.State)
			pending, err := s.PendingPlans(p.BaseRepo, p.Num)
			Ok(t, err)
			Equals(t, 1, len(pending))
			Ok(t, s.ReleaseClaim(p))
			Ok(t, s.AcquireClaim(p, "next-owner", "plan"))
			p.Execution = &models.Execution{ID: "next-owner"}
			cancelled, err := s.IsCancelled(p)
			Ok(t, err)
			Assert(t, !cancelled, "new execution inherited prior cancellation")
		})
		t.Run("job writes require live ownership", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Assert(t, s.StartJob(claimJob(p, uuid.NewString())) != nil, "unclaimed job accepted")
			acquired, _, err := s.TryLock(models.ProjectLock{Pull: p, Project: models.NewProject(p.BaseRepo.FullName, ".", ""), Workspace: "default"})
			Assert(t, err != nil && !acquired, "unclaimed project lock accepted")
			_, err = s.UpdatePullWithResults(p, nil)
			Assert(t, err != nil, "unclaimed status write accepted")
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			j := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(j))
			Ok(t, s.MarkUncertain(p))
			Assert(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", "") != nil, "uncertain owner recorded completion")
			got, err := s.Job(j.ID)
			Ok(t, err)
			Equals(t, "running", got.State)
		})
		t.Run("close during a plan discards its pending plan", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			j := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(j))
			Ok(t, s.StartPlan(j.ID))
			var busy *db.ExecutionBusyError
			Assert(t, errors.As(s.AcquireCloseClaim(p, "closer"), &busy), "close did not report the running command")
			a := validSnapshot(j.ID)
			Ok(t, s.BeginSnapshot(a))
			Ok(t, s.CommitSnapshot(a))
			Ok(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", ""))
			pending, err := s.PendingPlans(p.BaseRepo, p.Num)
			Ok(t, err)
			Equals(t, 0, len(pending))
			Assert(t, errors.Is(s.ReleaseClaim(p), db.ErrClosePending), "release did not hand over the pending close")
		})
		t.Run("snapshot publication requires intent and live ownership", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Assert(t, s.StartJob(claimJob(p, uuid.NewString())) != nil, "unclaimed job accepted")
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			j := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(j))
			a := validSnapshot(j.ID)
			Assert(t, s.CommitSnapshot(a) != nil, "publication without intent accepted")
			Ok(t, s.BeginSnapshot(a))
			rows, err := s.Snapshot(j.ID)
			Ok(t, err)
			Assert(t, rows == nil, "unpublished snapshot was visible")
			Ok(t, s.MarkUncertain(p))
			Assert(t, s.CommitSnapshot(a) != nil, "uncertain owner published snapshot")
			rows, err = s.Snapshot(j.ID)
			Ok(t, err)
			Assert(t, rows == nil, "unpublished snapshot was visible")
		})
		t.Run("snapshot metadata is validated before publication", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			j := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(j))
			snapshot := validSnapshot(j.ID)
			invalid := snapshot
			invalid.Manifest = models.SnapshotManifest{Version: 1, Files: []models.SnapshotFile{{Kind: "plan", Path: "../plan.tfplan", SHA256: snapshot.SHA256, Mode: 0600}}}
			Assert(t, s.BeginSnapshot(invalid) != nil, "unsafe snapshot manifest was reserved")
			Ok(t, s.BeginSnapshot(snapshot))
			Assert(t, s.BeginSnapshot(snapshot) != nil, "producer reserved a second bundle")
			for _, hash := range []string{"", "abc", strings.Repeat("z", 64)} {
				invalid = snapshot
				invalid.SHA256 = hash
				Assert(t, s.CommitSnapshot(invalid) != nil, "invalid bundle checksum was published")
			}
			invalid = snapshot
			invalid.Size = 0
			Assert(t, s.CommitSnapshot(invalid) != nil, "empty bundle was published")
			unpublished, err := s.Snapshot(j.ID)
			Ok(t, err)
			Assert(t, unpublished == nil, "invalid bundle became visible")
			Ok(t, s.CommitSnapshot(snapshot))
		})
		t.Run("cancellation invalidates mutating apply input", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			producer := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(producer))
			Ok(t, s.StartPlan(producer.ID))
			a := validSnapshot(producer.ID)
			Ok(t, s.BeginSnapshot(a))
			Ok(t, s.CommitSnapshot(a))
			Ok(t, s.FinishJob(producer.ID, producer.Pull.ExecutionID(), "succeeded", ""))
			consumer := claimJob(p, uuid.NewString())
			consumer.Command = "apply"
			Ok(t, s.StartJob(consumer))
			Ok(t, s.MarkJobMutating(consumer.ID))
			Ok(t, s.CancelPull(p))
			Ok(t, s.FinishJob(consumer.ID, consumer.Pull.ExecutionID(), "failed", "process cancelled"))
			pending, err := s.PendingPlans(p.BaseRepo, p.Num)
			Ok(t, err)
			Equals(t, 0, len(pending))
		})
		t.Run("API plan inputs end with their invocation", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			p.Num = -42
			p.Execution = &models.Execution{ID: "api-owner"}
			Ok(t, s.AcquireClaim(p, p.ExecutionID(), "plan"))
			j := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(j))
			Ok(t, s.StartPlan(j.ID))
			a := validSnapshot(j.ID)
			Ok(t, s.BeginSnapshot(a))
			Ok(t, s.CommitSnapshot(a))
			Ok(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", ""))
			pending, err := s.PendingPlans(p.BaseRepo, p.Num)
			Ok(t, err)
			Equals(t, 1, len(pending))
			Ok(t, s.ReleaseClaim(p))
			pending, err = s.PendingPlans(p.BaseRepo, p.Num)
			Ok(t, err)
			Equals(t, 0, len(pending))
			history, err := s.Job(j.ID)
			Ok(t, err)
			Equals(t, "succeeded", history.State)
		})
		t.Run("pull identity and foreign keys", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			other := p
			other.BaseRepo.CloneURL = "https://other.example/gitlab/team/infra.git"
			Assert(t, s.CheckClaim(other) != nil, "claim crossed VCS instances")
			other = p
			other.Num++
			Assert(t, s.CheckClaim(other) != nil, "claim crossed pull requests")
			Assert(t, s.db.Exec("INSERT INTO projects(id,repository_id,directory,name,workspace) VALUES ('project','missing','.','','default')").Error != nil, "missing foreign key accepted")
			var claim executionClaim
			Ok(t, s.db.First(&claim).Error)
			var stored pull
			Ok(t, s.db.First(&stored).Error)
			Equals(t, stored.ID, claim.PullID)
			Ok(t, s.ReleaseClaim(p))
		})
	})
}

func TestSchemaRejectsCrossPullRelationships(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimed(t, s, claimPull())
		first := storedLock(t, s, p, ".")
		other := claimPull()
		other.BaseRepo.FullName = "team/other"
		other = claimed(t, s, other)
		second := storedLock(t, s, other, ".")
		Assert(t, s.db.Exec("UPDATE locks SET repository_id = ? WHERE project_id = ?", second.RepositoryID, first.ProjectID).Error != nil, "lock accepted another repository")
		Assert(t, s.db.Exec("UPDATE locks SET pull_id = ? WHERE project_id = ?", second.PullID, first.ProjectID).Error != nil, "lock accepted another repository's pull")
		Assert(t, s.db.Exec("UPDATE locks SET project_id = ? WHERE project_id = ?", second.ProjectID, first.ProjectID).Error != nil, "lock accepted another repository's project")
		Assert(t, s.db.Exec("UPDATE pulls SET repository_id = ? WHERE id = ?", "missing", first.PullID).Error != nil, "pull accepted a missing repository")

		j := claimJob(p, uuid.NewString())
		Ok(t, s.StartJob(j))
		var firstJob job
		Ok(t, s.db.Where("id = ?", j.ID).Take(&firstJob).Error)
		otherJob := claimJob(other, uuid.NewString())
		Ok(t, s.StartJob(otherJob))
		var secondJob job
		Ok(t, s.db.Where("id = ?", otherJob.ID).Take(&secondJob).Error)
		Assert(t, s.db.Exec("UPDATE jobs SET repository_id = ? WHERE id = ?", secondJob.RepositoryID, firstJob.ID).Error != nil, "job accepted another repository")
		Assert(t, s.db.Exec("UPDATE execution_claims SET pull_id = ? WHERE pull_id = ?", "missing", firstJob.PullID).Error != nil, "claim accepted a missing pull")
		Assert(t, s.db.Exec("UPDATE jobs SET pull_id = ? WHERE id = ?", secondJob.PullID, firstJob.ID).Error != nil, "job accepted another repository's pull")
		Assert(t, s.db.Create(&planBinding{JobID: firstJob.ID, PlanJobID: secondJob.ID, ProjectID: *firstJob.ProjectID, PullID: firstJob.PullID}).Error != nil, "job accepted another project's plan")
		Assert(t, s.db.Create(&planBinding{JobID: firstJob.ID, PlanJobID: secondJob.ID, ProjectID: *secondJob.ProjectID, PullID: secondJob.PullID}).Error != nil, "plan binding accepted another project for its consumer")
		Assert(t, s.FinishJob(firstJob.ID, firstJob.ExecutionID, "running", "") != nil, "running accepted as a terminal state")
		Assert(t, s.FinishJob(firstJob.ID, firstJob.ExecutionID, "typo", "") != nil, "unknown terminal state accepted")
	})
}

func TestPortableSchemaConformance(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		t.Run("stable UUID relationships", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimed(t, s, claimPull())
			first := storedLock(t, s, p, ".")
			Ok(t, s.StartJob(claimJob(p, uuid.NewString())))
			_, err := s.UpdatePullWithResults(p, []command.ProjectResult{{RepoRelDir: ".", Workspace: "default"}})
			Ok(t, err)
			for _, table := range []string{"vcs_instances", "repositories", "pulls", "projects"} {
				var ids []string
				Ok(t, s.db.Table(table).Pluck("id", &ids).Error)
				Equals(t, 1, len(ids))
				_, err := uuid.Parse(ids[0])
				Ok(t, err)
			}
			other := claimPull()
			other.BaseRepo.FullName = "team/other"
			second := storedLock(t, s, other, "other")
			Assert(t, s.db.Exec("INSERT INTO locks(project_id,repository_id,pull_id,revision,username,created_at) VALUES (?,?,?,?,?,?)", uuid.NewString(), second.RepositoryID, first.PullID, "revision", "user", time.Now().UTC()).Error != nil, "cross-repository foreign key accepted")
		})
		t.Run("UTC timestamps and nullable completion", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			previousLocation := time.Local
			time.Local = time.FixedZone("local-test", -7*60*60)
			t.Cleanup(func() { time.Local = previousLocation })
			p := claimed(t, s, claimPull())
			at := time.Date(2026, 11, 5, 12, 30, 0, 123456789, time.FixedZone("offset", -7*60*60))
			j := claimJob(p, uuid.NewString())
			j.StartedAt = at
			Ok(t, s.StartJob(j))
			got, err := s.Job(j.ID)
			Ok(t, err)
			Assert(t, got.StartedAt.Equal(at.Truncate(time.Microsecond)), "job timestamp changed instant")
			Assert(t, got.FinishedAt == nil, "unfinished job has a completion timestamp")
			var started int64
			Ok(t, s.db.Model(&job{}).Where("id = ? AND started_at = ?", j.ID, at.UTC().Truncate(time.Microsecond)).Count(&started).Error)
			Equals(t, int64(1), started)
			Ok(t, s.StartPlan(j.ID))
			snapshot := validSnapshot(j.ID)
			snapshot.CreatedAt = at
			Ok(t, s.BeginSnapshot(snapshot))
			Ok(t, s.CommitSnapshot(snapshot))
			published, err := s.Snapshot(j.ID)
			Ok(t, err)
			Assert(t, published != nil, "snapshot is missing")
			Assert(t, published.CreatedAt.Equal(at.Truncate(time.Microsecond)), "snapshot timestamp changed instant")
			autoJob := claimJob(p, uuid.NewString())
			autoJob.Project = models.NewProject(p.BaseRepo.FullName, "another", "")
			Ok(t, s.StartJob(autoJob))
			Ok(t, s.StartPlan(autoJob.ID))
			automatic := validSnapshot(autoJob.ID)
			Ok(t, s.BeginSnapshot(automatic))
			Ok(t, s.CommitSnapshot(automatic))
			var generated struct{ CreatedAt time.Time }
			Ok(t, s.db.Table("plan_snapshots").Where("job_id = ?", autoJob.ID).Take(&generated).Error)
			Assert(t, time.Since(generated.CreatedAt).Abs() < time.Minute, "automatic timestamp changed instant")
			Assert(t, generated.CreatedAt.Location() == time.UTC && generated.CreatedAt.Nanosecond()%1000 == 0, "automatic time is not UTC microseconds")
			var generatedMatches int64
			Ok(t, s.db.Table("plan_snapshots").Where("job_id = ? AND created_at = ?", autoJob.ID, generated.CreatedAt.UTC().Truncate(time.Microsecond)).Count(&generatedMatches).Error)
			Equals(t, int64(1), generatedMatches)
			Ok(t, s.FinishJob(autoJob.ID, autoJob.Pull.ExecutionID(), "succeeded", ""))
			Ok(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", ""))
			got, err = s.Job(j.ID)
			Ok(t, err)
			Assert(t, got.FinishedAt != nil && time.Since(*got.FinishedAt).Abs() < time.Minute, "completion timestamp changed instant")
			project := models.NewProject(p.BaseRepo.FullName, ".", "")
			acquired, _, err := s.TryLock(models.ProjectLock{Pull: p, Project: project, Workspace: "default", Time: at})
			Ok(t, err)
			Assert(t, acquired, "project lock unavailable")
			stored, err := s.GetLockInRepo(p.BaseRepo, project, "default")
			Ok(t, err)
			Assert(t, stored.Time.Equal(at.Truncate(time.Microsecond)), "lock timestamp changed instant")
			var matching int64
			Ok(t, s.db.Model(&lock{}).Where("created_at = ?", at.UTC().Truncate(time.Microsecond)).Count(&matching).Error)
			Equals(t, int64(1), matching)
			Ok(t, s.InvalidatePlans(p.BaseRepo, p.Num))
			Ok(t, s.ReleaseClaim(p))
			now := time.Now().Add(2 * time.Hour)
			rows, err := s.ExpiredSnapshots(now, time.Hour)
			Ok(t, err)
			Equals(t, 0, len(rows))
			rows, err = s.ExpiredSnapshots(now.Add(time.Hour), time.Hour)
			Ok(t, err)
			Equals(t, 2, len(rows))
		})
		t.Run("lock listing follows creation time", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimed(t, s, claimPull())
			at := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			for i, directory := range []string{"second", "first"} {
				lock := models.ProjectLock{Pull: p, Project: models.NewProject(p.BaseRepo.FullName, directory, ""), Workspace: "default", Time: at.Add(-time.Duration(i) * time.Hour)}
				acquired, _, err := s.TryLock(lock)
				Ok(t, err)
				Assert(t, acquired, "project lock unavailable")
			}
			locks, err := s.List()
			Ok(t, err)
			Equals(t, 2, len(locks))
			Equals(t, "first", locks[0].Project.Path)
			Equals(t, "second", locks[1].Project.Path)
		})
		t.Run("snapshot identity and retention comparisons", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "live", "plan"))
			p.Execution = &models.Execution{ID: "live"}
			j := claimJob(p, uuid.NewString())
			Ok(t, s.StartJob(j))
			Ok(t, s.StartPlan(j.ID))
			at := time.Date(2026, 11, 5, 12, 0, 0, 987654321, time.UTC)
			snapshot := validSnapshot(j.ID)
			snapshot.CreatedAt = at
			Ok(t, s.BeginSnapshot(snapshot))
			Ok(t, s.CommitSnapshot(snapshot))
			duplicate := snapshot
			duplicate.Manifest = models.SnapshotManifest{Version: 1, Files: []models.SnapshotFile{{Kind: "plan", Path: "other.tfplan", Size: 1, SHA256: snapshot.SHA256, Mode: 0600}}}
			Assert(t, s.CommitSnapshot(duplicate) != nil, "published snapshot manifest changed")

			Ok(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", ""))
			consumer := claimJob(p, uuid.NewString())
			consumer.Command = "apply"
			Ok(t, s.StartJob(consumer))
			input, err := s.InputSnapshot(consumer.ID)
			Ok(t, err)
			Assert(t, input != nil, "selected snapshot is missing")
			Equals(t, j.ID, input.JobID)
			Equals(t, snapshot.Manifest, input.Manifest)
			Assert(t, input.CreatedAt.Equal(at.Truncate(time.Microsecond)), "snapshot timestamp precision differs")
		})
		t.Run("binary values and booleans", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			store := BlobStore{Store: s}
			allBytes := make([]byte, 256)
			for i := range allBytes {
				allBytes[i] = byte(i)
			}
			p := claimed(t, s, claimPull())
			for _, payload := range [][]byte{{}, []byte("123.0"), allBytes} {
				j := claimJob(p, uuid.NewString())
				Ok(t, s.StartJob(j))
				snapshot := validSnapshot(j.ID)
				Ok(t, s.BeginSnapshot(snapshot))
				meta, err := store.PutSnapshot(j.ID, bytes.NewReader(payload))
				Ok(t, err)
				Equals(t, fmt.Sprintf("%x", sha256.Sum256(payload)), meta.SHA256)
				r, err := store.OpenSnapshot(j.ID)
				Ok(t, err)
				got, err := io.ReadAll(r)
				Ok(t, err)
				Ok(t, r.Close())
				Assert(t, bytes.Equal(payload, got), "binary payload changed")
			}
			j := claimJob(p, uuid.NewString())
			j.Private = true
			Ok(t, s.StartJob(j))
			got, err := s.Job(j.ID)
			Ok(t, err)
			Assert(t, got.Private, "boolean true did not round trip")
			Ok(t, s.CancelPull(p))
			cancelled, err := s.IsCancelled(p)
			Ok(t, err)
			Assert(t, cancelled, "cancellation did not round trip")
		})
	})
}

func TestSchemaConstraintsAndAtomicStatus(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s, err := d.Fresh(t).Open()
		Ok(t, err)
		defer s.Close()
		p := models.PullRequest{Num: 1, HeadCommit: "first", BaseBranch: "main", BaseRepo: models.Repo{FullName: "owner/repo", VCSHost: models.VCSHost{Hostname: "git.example"}}}
		p.Execution = &models.Execution{ID: "schema-test"}
		Ok(t, s.AcquireClaim(p, p.ExecutionID(), "plan"))
		result := command.ProjectResult{RepoRelDir: ".", Workspace: "default", ProjectName: "first"}
		_, err = s.UpdatePullWithResults(p, []command.ProjectResult{result})
		Ok(t, err)
		for _, table := range []string{"vcs_instances", "repositories", "pulls", "projects", "pull_statuses", "project_statuses"} {
			var n int64
			Ok(t, s.db.Table(table).Count(&n).Error)
			Equals(t, int64(1), n)
		}
		Assert(t, s.db.Exec("INSERT INTO projects(id, repository_id, directory, name, workspace) VALUES ('project', 'missing', '.', '', 'default')").Error != nil, "foreign keys not enforced")
		_ = injectFailure(t, s, "BEFORE INSERT", "project_statuses", "injected failure")
		p.HeadCommit = "second"
		result.ProjectName = "second"
		_, err = s.UpdatePullWithResults(p, []command.ProjectResult{result})
		Assert(t, err != nil, "injected failure ignored")
		got, err := s.GetPullStatus(p)
		Ok(t, err)
		Equals(t, "first", got.Pull.HeadCommit)
		Equals(t, "first", got.Projects[0].ProjectName)
		var stored pull
		Ok(t, s.db.First(&stored).Error)
		Equals(t, "first", stored.HeadCommit)
		var count int64
		Ok(t, s.db.Model(&project{}).Count(&count).Error)
		Equals(t, int64(1), count)
	})
}

func TestNewerSchemaRejected(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s, err := d.Open()
		Ok(t, err)
		Ok(t, s.db.Exec("INSERT INTO goose_db_version(version_id, is_applied) VALUES (999, ?)", true).Error)
		Ok(t, s.Close())
		_, err = d.Open()
		Assert(t, err != nil, "accepted unsupported schema")
	})
}

func TestVersionedMigrationPreservesRows(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		store, err := d.Open()
		Ok(t, err)
		defer store.Close()
		Ok(t, store.db.Exec("INSERT INTO command_locks(command, unix_time) VALUES (?, ?)", int(command.Apply), 123).Error)
		files := fstest.MapFS{}
		entries, err := fs.ReadDir(migrationFiles, "migrations")
		Ok(t, err)
		for _, entry := range entries {
			data, err := migrationFiles.ReadFile("migrations/" + entry.Name())
			Ok(t, err)
			files[entry.Name()] = &fstest.MapFile{Data: data}
		}
		files[fmt.Sprintf("%05d_test.sql", len(entries)+1)] = &fstest.MapFile{Data: []byte("-- +goose Up\nALTER TABLE command_locks ADD COLUMN note TEXT NOT NULL DEFAULT '';\n")}

		provider, err := goose.NewProvider(gooseDialect(store), store.conn, files)
		Ok(t, err)
		applied, err := provider.Up(context.Background())
		Ok(t, err)
		Equals(t, 1, len(applied))
		lock, err := store.CheckCommandLock(command.Apply)
		Ok(t, err)
		Equals(t, int64(123), lock.LockMetadata.UnixTime)
		var note string
		Ok(t, store.db.Raw("SELECT note FROM command_locks WHERE command = ?", int(command.Apply)).Scan(&note).Error)
		Equals(t, "", note)
	})
}

func TestSyntheticCollisionDoesNotOverwriteHistory(t *testing.T) {
	for _, state := range []string{"active", "uncertain", "released"} {
		t.Run(state, func(t *testing.T) {
			s := conformanceStore(t)
			p := claimPull()
			p.Num = -17
			p.Execution = &models.Execution{ID: "first"}
			Ok(t, s.AcquireClaim(p, "first", "plan"))
			switch state {
			case "uncertain":
				Ok(t, s.MarkUncertain(p))
			case "released":
				Ok(t, s.ReleaseClaim(p))
			}
			other := p
			other.HeadCommit = "replacement"
			other.Execution = &models.Execution{ID: "next"}
			Assert(t, errors.Is(s.AcquireClaim(other, "next", "plan"), db.ErrSyntheticPullCollision), "historical API identity was reused")
			var stored pull
			Ok(t, s.db.First(&stored).Error)
			Equals(t, p.HeadCommit, stored.HeadCommit)
			var count int64
			Ok(t, s.db.Table("pulls").Count(&count).Error)
			Equals(t, int64(1), count)
		})
	}
}

func TestPlanBindingConstraints(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Execution = &models.Execution{ID: "owner"}
	Ok(t, s.AcquireClaim(p, "owner", "plan"))
	command := claimJob(p, uuid.NewString())
	Ok(t, s.StartJob(command))
	var row job
	Ok(t, s.db.Where("id = ?", command.ID).Take(&row).Error)
	ErrContains(t, "CHECK constraint failed", s.db.Create(&planBinding{JobID: row.ID, PlanJobID: row.ID, ProjectID: *row.ProjectID, PullID: row.PullID}).Error)
	Ok(t, s.FinishJob(command.ID, command.Pull.ExecutionID(), "succeeded", ""))
}

func TestAdmissionRejectsInvalidReadyProducer(t *testing.T) {
	for _, kind := range []string{"apply", "unfinished-plan"} {
		t.Run(kind, func(t *testing.T) {
			s := conformanceStore(t)
			p := claimPull()
			p.Execution = &models.Execution{ID: "owner"}
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			producer := claimJob(p, uuid.NewString())
			if kind == "apply" {
				producer.Command = "apply"
			}
			Ok(t, s.StartJob(producer))
			if kind == "apply" {
				Ok(t, s.FinishJob(producer.ID, producer.Pull.ExecutionID(), "succeeded", ""))
			}
			var row job
			Ok(t, s.db.Where("id = ?", producer.ID).Take(&row).Error)
			Ok(t, s.db.Create(&pendingPlan{ProjectID: *row.ProjectID, PullID: row.PullID, JobID: row.ID, Ready: true}).Error)
			consumer := claimJob(p, uuid.NewString())
			consumer.Command = "apply"
			ErrContains(t, "not a completed plan", s.StartJob(consumer))
			absent, err := s.Job(consumer.ID)
			Ok(t, err)
			Assert(t, absent == nil, "invalid producer admitted a consumer")
		})
	}
}

func TestOpenPullJobsListsVisibleJobsAndHooks(t *testing.T) {
	store := conformanceStore(t)
	open := claimed(t, store, claimPull())
	plan := claimJob(open, uuid.NewString())
	hook := claimJob(open, uuid.NewString())
	hook.Kind = models.WorkflowHookJob
	private := claimJob(open, uuid.NewString())
	private.Private = true

	closed := claimPull()
	closed.Num++
	closed = claimed(t, store, closed)
	closedJob := claimJob(closed, uuid.NewString())
	for _, job := range []models.Job{plan, hook, private, closedJob} {
		Ok(t, store.StartJob(job))
		Ok(t, store.FinishJob(job.ID, job.Pull.ExecutionID(), "succeeded", ""))
	}
	Ok(t, store.FinishCloseCleanup(closed))

	rows, err := store.OpenPullJobs()
	Ok(t, err)
	byID := make(map[string]models.JobSummary, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	Equals(t, 2, len(byID))
	Equals(t, open.Num, byID[plan.ID].PullNumber)
	Equals(t, open.BaseRepo.FullName, byID[plan.ID].RepoFullName)
	Equals(t, plan.Workspace, byID[plan.ID].Workspace)
	Equals(t, open.Num, byID[hook.ID].PullNumber)
	Equals(t, "", byID[hook.ID].Path)
	history, err := store.Job(closedJob.ID)
	Ok(t, err)
	Assert(t, history != nil, "closed PR job should still be available by ID")

	// A new command on the closed PR lists its jobs again.
	_ = claimed(t, store, closed)
	rows, err = store.OpenPullJobs()
	Ok(t, err)
	Equals(t, 3, len(rows))
}

func TestWorkflowHooksHaveNoProject(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Execution = &models.Execution{ID: "owner"}
	Ok(t, s.AcquireClaim(p, "owner", "plan"))
	hook := claimJob(p, uuid.NewString())
	hook.Kind, hook.Command = models.WorkflowHookJob, "pre_workflow_hook"
	Ok(t, s.StartJob(hook))
	var count int64
	Ok(t, s.db.Model(&project{}).Count(&count).Error)
	Equals(t, int64(0), count)
	stored, err := s.Job(hook.ID)
	Ok(t, err)
	Equals(t, models.Project{}, stored.Project)
	Equals(t, "", stored.Workspace)
	command := claimJob(p, uuid.NewString())
	Ok(t, s.StartJob(command))
	var row job
	Ok(t, s.db.Where("id = ?", command.ID).Take(&row).Error)
	Assert(t, row.ProjectID != nil, "project command lost its project")
	for _, statement := range []string{
		"UPDATE jobs SET project_id=NULL WHERE id=?",
		"UPDATE jobs SET execution_id='' WHERE id=?",
	} {
		ErrContains(t, "CHECK constraint failed", s.db.Exec(statement, command.ID).Error)
	}
	ErrContains(t, "CHECK constraint failed", s.db.Exec("UPDATE jobs SET project_id=? WHERE id=?", *row.ProjectID, hook.ID).Error)
	ErrContains(t, "FOREIGN KEY constraint failed", s.db.Create(&planBinding{JobID: hook.ID, PlanJobID: command.ID, ProjectID: *row.ProjectID, PullID: row.PullID}).Error)
	Ok(t, s.FinishJob(hook.ID, p.ExecutionID(), "succeeded", ""))
}

func TestCompletionWriteFailureRetainsProjectReservation(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Execution = &models.Execution{ID: "apply-owner"}
	Ok(t, s.AcquireClaim(p, p.ExecutionID(), "plan"))
	j := claimJob(p, uuid.NewString())
	j.Command = "apply"
	Ok(t, s.StartJob(j))
	acquired, _, err := s.TryLock(models.ProjectLock{Pull: p, Project: j.Project, Workspace: j.Workspace})
	Ok(t, err)
	Assert(t, acquired, "apply reservation missing")
	Ok(t, s.db.Exec("CREATE TRIGGER reject_completion BEFORE UPDATE OF state ON jobs BEGIN SELECT RAISE(ABORT, 'database completion unavailable'); END").Error)
	Assert(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", "") != nil, "completion failure was ignored")
	Assert(t, s.ReleaseClaim(p) != nil, "unknown outcome released its claim")
	Ok(t, s.MarkUncertain(p))
	other := p
	other.Num++
	other.Execution = &models.Execution{ID: "other-pr"}
	Ok(t, s.AcquireClaim(other, other.ExecutionID(), "plan"))
	acquired, _, err = s.TryLock(models.ProjectLock{Pull: other, Project: j.Project, Workspace: j.Workspace})
	Ok(t, err)
	Assert(t, !acquired, "another PR applied while the prior outcome was uncertain")
}

func TestUnlockRecoveryRequiresStoppedAttestation(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Execution = &models.Execution{ID: "crashed"}
	Ok(t, s.AcquireClaim(p, "crashed", "plan"))
	finished := claimJob(p, "completed-plan")
	Ok(t, s.StartJob(finished))
	Ok(t, s.FinishJob(finished.ID, p.ExecutionID(), "succeeded", ""))
	j := claimJob(p, "interrupted-apply")
	Ok(t, s.StartJob(j))
	Ok(t, s.StartPlan(j.ID))
	lock := models.ProjectLock{Pull: p, Project: j.Project, Workspace: j.Workspace}
	acquired, _, err := s.TryLock(lock)
	Ok(t, err)
	Assert(t, acquired, "reservation missing")
	ErrContains(t, "execution is active", s.AcquireUnlockClaim(p, "recovery", "operator", true))
	Ok(t, s.MarkUncertain(p))
	ErrContains(t, "--confirm-stopped", s.AcquireUnlockClaim(p, "recovery", "operator", false))
	var old job
	Ok(t, s.db.Where("id = ?", j.ID).Take(&old).Error)
	Equals(t, "running", old.State)
	Ok(t, s.AcquireUnlockClaim(p, "recovery", "operator", true))
	p.Execution = &models.Execution{ID: "recovery"}
	p.BaseRepo.Execution = p.Execution
	Ok(t, s.CheckClaim(p))
	Ok(t, s.db.Where("id = ?", j.ID).Take(&old).Error)
	Equals(t, "interrupted", old.State)
	Assert(t, old.FinishedAt != nil, "interrupted job lacks completion time")
	var pending int64
	Ok(t, s.db.Table("pending_plans").Count(&pending).Error)
	Equals(t, int64(0), pending)
	completed, err := s.Job(finished.ID)
	Ok(t, err)
	Equals(t, "succeeded", completed.State)
	var claim executionClaim
	Ok(t, s.db.First(&claim).Error)
	Equals(t, "recovery", claim.ExecutionID)
	Equals(t, "unlock", claim.CommandName)
	reservation, err := s.GetLockInRepo(p.BaseRepo, j.Project, j.Workspace)
	Ok(t, err)
	Assert(t, reservation != nil, "reconciliation released reservation before unlock")
	_, err = s.UnlockByPullInRepo(p.BaseRepo, p.Num)
	Ok(t, err)
	Ok(t, s.ReleaseClaim(p))
	Ok(t, s.AcquireClaim(p, "fresh-plan", "plan"))
}

func TestFailedRecoveryIsAtomic(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Execution = &models.Execution{ID: "crashed"}
	Ok(t, s.AcquireClaim(p, "crashed", "plan"))
	j := claimJob(p, uuid.NewString())
	Ok(t, s.StartJob(j))
	Ok(t, s.MarkUncertain(p))
	Ok(t, s.db.Exec("CREATE TRIGGER reject_recovery BEFORE UPDATE OF execution_id ON execution_claims BEGIN SELECT RAISE(ABORT, 'claim update unavailable'); END").Error)
	Assert(t, s.AcquireUnlockClaim(p, "recovery", "operator", true) != nil, "failed claim update accepted")
	var existing executionClaim
	Ok(t, s.db.First(&existing).Error)
	Equals(t, "crashed", existing.ExecutionID)
	Equals(t, "uncertain", existing.State)
	var stored job
	Ok(t, s.db.Where("id = ?", j.ID).Take(&stored).Error)
	Equals(t, "running", stored.State)
}

func TestAPIRecoveryRetriesByOriginalInvocation(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Num = -7
	p.Execution = &models.Execution{ID: "original"}
	Ok(t, s.AcquireClaim(p, "original", "plan"))
	first, second := claimJob(p, uuid.NewString()), claimJob(p, uuid.NewString())
	Ok(t, s.StartJob(first))
	Ok(t, s.StartJob(second))
	_, err := s.AcquireAPIJobUnlock(first.ID, "r1", "api-token", true)
	ErrContains(t, "active", err)
	Ok(t, s.MarkUncertain(p))
	recovered, err := s.AcquireAPIJobUnlock(first.ID, "r1", "api-token", true)
	Ok(t, err)
	Ok(t, s.MarkUncertain(recovered))
	recovered, err = s.AcquireAPIJobUnlock(second.ID, "r2", "api-token", true)
	Ok(t, err)
	Ok(t, s.ReleaseClaim(recovered))
	recovered, err = s.AcquireAPIJobUnlock(first.ID, "r3", "api-token", true)
	Ok(t, err)
	Ok(t, s.ReleaseClaim(recovered))
	for _, original := range []models.Job{first, second} {
		stored, err := s.Job(original.ID)
		Ok(t, err)
		Equals(t, "interrupted", stored.State)
	}
}

// A refused claim names the holder's command and commit, and says when the
// holder needs stopped-work recovery instead of a wait.
func TestBusyClaimNamesHolder(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.HeadCommit = "0123456789abcdef"
	holder := claimed(t, s, p)

	err := s.AcquireClaim(p, "second", "apply")
	var busy *db.ExecutionBusyError
	Assert(t, errors.As(err, &busy), "got %v", err)
	Assert(t, errors.Is(err, db.ErrExecutionBusy), "busy error does not match ErrExecutionBusy")
	Equals(t, "cannot run \"apply\": pull request 17 is currently locked by \"plan\" for commit 0123456.\nWait until the previous command is complete and try again", err.Error())

	Ok(t, s.MarkUncertain(holder))
	ErrContains(t, "did not finish cleanly", s.AcquireClaim(p, "third", "apply"))
	ErrContains(t, "atlantis unlock --confirm-stopped", s.AcquireClaim(p, "third", "apply"))
}

func TestClosePendingClearsAfterCleanupAttempt(t *testing.T) {
	s := conformanceStore(t)
	active := claimed(t, s, claimPull())

	closing := claimPull()
	closing.Execution = &models.Execution{ID: "close"}
	Assert(t, errors.Is(s.AcquireCloseClaim(closing, "close"), db.ErrExecutionBusy), "claim was not busy")

	// The busy holder's release must hand it the cleanup without freeing the claim.
	Equals(t, db.ErrClosePending, s.ReleaseClaim(active))
	Ok(t, s.CheckClaim(active))

	// The attempt clears the flag and frees the claim, so a later command's
	// release does not run the old close.
	Ok(t, s.FinishCloseCleanup(active))
	ErrContains(t, "claim is missing", s.CheckClaim(active))
	Ok(t, s.ReleaseClaim(claimed(t, s, claimPull())))
}

func TestCloseClaimWithoutContentionRunsCleanupAtRelease(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Execution = &models.Execution{ID: "close"}
	p.BaseRepo.Execution = p.Execution
	Ok(t, s.AcquireCloseClaim(p, "close"))
	Equals(t, db.ErrClosePending, s.ReleaseClaim(p))
	Ok(t, s.FinishCloseCleanup(p))
	ErrContains(t, "claim is missing", s.CheckClaim(p))
}

func readyPlan(t *testing.T, s *Store, p models.PullRequest) models.Job {
	t.Helper()
	plan := claimJob(p, uuid.NewString())
	plan.Revision = p.HeadCommit
	Ok(t, s.StartJob(plan))
	Ok(t, s.StartPlan(plan.ID))
	snapshot := validSnapshot(plan.ID)
	Ok(t, s.BeginSnapshot(snapshot))
	Ok(t, s.CommitSnapshot(snapshot))
	Ok(t, s.FinishJob(plan.ID, plan.Pull.ExecutionID(), "succeeded", ""))
	return plan
}
