// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
	"gorm.io/gorm"
	"strings"
	"testing"
	"time"
)

func TestDatabaseClock(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		Ok(t, s.db.Transaction(func(tx *gorm.DB) error {
			before := time.Now()
			first, err := databaseNow(tx)
			after := time.Now()
			Ok(t, err)
			Equals(t, time.UTC, first.Location())
			Equals(t, 0, first.Nanosecond()%1000)
			Assert(t, !first.Before(before.Add(-time.Second)) && !first.After(after.Add(time.Second)), "database clock changed the current instant")
			time.Sleep(10 * time.Millisecond)
			second, err := databaseNow(tx)
			Ok(t, err)
			Assert(t, second.After(first), "database clock was frozen at transaction start")
			return nil
		}))
		tx := s.db.Begin()
		Ok(t, tx.Error)
		Ok(t, tx.Rollback().Error)
		_, err := databaseNow(tx)
		Assert(t, err != nil, "failed database clock silently used an application timestamp")
	})
}

func TestGeneratedStorageTimestamps(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		t.Run("sqlite", func(t *testing.T) {
			s := d.Fresh(t).Store(t)
			// Missing timestamps must not fall through to GORM's application clock.
			s.db.NowFunc = func() time.Time { return time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC) }
			before, err := databaseNow(s.db)
			Ok(t, err)
			p := claimPull()
			Ok(t, s.AcquireClaim(p, "owner", "plan"))
			p.Execution = &models.Execution{ID: "owner"}
			j := claimJob(p, "generated-times")
			j.StartedAt = time.Time{}
			Ok(t, s.StartJob(j))
			// Direct callers can omit lock time; the shared locking client supplies an event time.
			acquired, projectLock, err := s.TryLock(models.ProjectLock{Pull: p, Project: j.Project, Workspace: j.Workspace})
			Ok(t, err)
			Assert(t, acquired, "project lock unavailable")
			Ok(t, s.StartPlan(j.ID))
			snapshot := validSnapshot(j.ID)
			Ok(t, s.BeginSnapshot(snapshot))
			blobs := BlobStore{Store: s}
			meta, err := blobs.PutSnapshot(j.ID, strings.NewReader("output"))
			Ok(t, err)
			snapshot.Size, snapshot.SHA256 = meta.Size, meta.SHA256
			Ok(t, s.CommitSnapshot(snapshot))
			Ok(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", ""))
			job, err := s.Job(j.ID)
			Ok(t, err)
			Assert(t, job.FinishedAt != nil, "job did not finish")
			published, err := s.Snapshot(j.ID)
			Ok(t, err)
			Assert(t, published != nil, "snapshot is missing")
			after, err := databaseNow(s.db)
			Ok(t, err)
			for name, instant := range map[string]time.Time{
				"job start": job.StartedAt, "job finish": *job.FinishedAt, "snapshot": published.CreatedAt, "lock": projectLock.Time,
			} {
				Assert(t, !instant.Before(before) && !instant.After(after), "%s timestamp did not come from the database clock", name)
				Equals(t, 0, instant.Nanosecond()%1000)
			}
		})
	})
}

func TestRecoveryJobBreaksTimestampTiesByID(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	p.Num = -7
	Ok(t, s.AcquireClaim(p, "owner", "plan"))
	p.Execution = &models.Execution{ID: "owner"}
	for _, id := range []string{"b", "a"} {
		j := claimJob(p, id)
		j.StartedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		j.Project = models.NewProject(p.BaseRepo.FullName, ".", id)
		Ok(t, s.StartJob(j))
		Ok(t, s.FinishJob(id, p.ExecutionID(), "succeeded", ""))
	}
	id, err := s.RecoveryJob(p.BaseRepo, p.Num)
	Ok(t, err)
	Equals(t, "b", id)
}

func TestEqualPlanTimestampsHaveStableOrder(t *testing.T) {
	s := conformanceStore(t)
	p := claimPull()
	Ok(t, s.AcquireClaim(p, "owner", "plan"))
	p.Execution = &models.Execution{ID: "owner"}
	for _, id := range []string{"b", "a"} {
		j := claimJob(p, id)
		j.StartedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		j.Project = models.NewProject(p.BaseRepo.FullName, ".", id)
		Ok(t, s.StartJob(j))
		Ok(t, s.StartPlan(j.ID))
		a := validSnapshot(j.ID)
		Ok(t, s.BeginSnapshot(a))
		Ok(t, s.CommitSnapshot(a))
		Ok(t, s.FinishJob(id, p.ExecutionID(), "succeeded", ""))
	}
	plans, err := s.PendingPlans(p.BaseRepo, p.Num)
	Ok(t, err)
	Equals(t, []string{"a", "b"}, []string{plans[0].ID, plans[1].ID})
}
