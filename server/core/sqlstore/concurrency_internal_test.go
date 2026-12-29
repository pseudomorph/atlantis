// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/core/db"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Under READ COMMITTED, ReleaseClaim's count of running jobs would not see a
// job that StartJob has inserted but not committed. Both lock the governing
// pull row first, so exactly one wins each race: a job is never left running
// without the claim that admitted it.
func TestReleaseAndJobAdmissionSerialize(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		for round := range 40 {
			p := claimPull()
			p.Num = round + 1
			p = claimed(t, s, p)
			j := claimJob(p, uuid.NewString())
			var released, started error
			var ready, wg sync.WaitGroup
			ready.Add(2)
			start := make(chan struct{})
			wg.Go(func() { ready.Done(); <-start; released = s.ReleaseClaim(p) })
			wg.Go(func() { ready.Done(); <-start; started = s.StartJob(j) })
			ready.Wait()
			close(start)
			wg.Wait()
			Assert(t, (released == nil) != (started == nil), "round %d: release %v, start %v", round, released, started)
			var running, claims int64
			Ok(t, s.db.Model(&job{}).Where("id = ? AND state = ?", j.ID, "running").Count(&running).Error)
			Ok(t, s.db.Model(&executionClaim{}).Where("execution_id = ?", p.ExecutionID()).Count(&claims).Error)
			if started == nil {
				Equals(t, int64(1), claims)
				Ok(t, s.FinishJob(j.ID, p.ExecutionID(), "succeeded", ""))
				Ok(t, s.ReleaseClaim(p))
			} else {
				Assert(t, errors.Is(started, db.ErrExecutionClaimLost), "round %d: unexpected admission error %v", round, started)
				Equals(t, int64(0), running)
				Equals(t, int64(0), claims)
			}
		}
	})
}

// Several executions race for the same pull: one acquires the claim, the other is
// refused, and the loser never sees a claim that is half written.
func TestConcurrentClaimsOnOnePull(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimPull()
		const owners = 8
		errs := make([]error, owners)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range owners {
			wg.Go(func() { <-start; errs[i] = s.AcquireClaim(p, fmt.Sprintf("execution-%d", i), "plan") })
		}
		close(start)
		wg.Wait()
		winners := 0
		for _, err := range errs {
			if err == nil {
				winners++
			} else {
				Assert(t, errors.Is(err, db.ErrExecutionBusy), "unexpected claim error %v", err)
			}
		}
		Equals(t, 1, winners)
	})
}

// A transaction waiting on the pull row lock sees the state committed by the
// holder, not the state from before it waited.
func TestRowLockWaitSeesCommittedClaim(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimPull()
		holder := s.db.Begin()
		Ok(t, holder.Error)
		// Runs before the store closes, which waits for the open transaction.
		t.Cleanup(func() { holder.Rollback() })
		row, err := savePull(holder, p)
		Ok(t, err)
		_, err = lockPull(holder, row.ID)
		Ok(t, err)
		acquired := make(chan error, 1)
		go func() { acquired <- s.AcquireCloseClaim(p, "close-after-wait") }()
		select {
		case err := <-acquired:
			t.Fatalf("close did not wait for the pull row lock: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		now, err := databaseNow(holder)
		Ok(t, err)
		claim := s.newClaim(row.ID, "holder", "apply", p.HeadCommit, now)
		Ok(t, holder.Create(&claim).Error)
		Ok(t, holder.Commit().Error)
		Assert(t, errors.Is(<-acquired, db.ErrExecutionBusy), "close claimed a pull the holder owned")
		// The waiting close recorded its flag after the holder committed.
		p.Execution = &models.Execution{ID: "holder"}
		p.BaseRepo.Execution = p.Execution
		Assert(t, errors.Is(s.ReleaseClaim(p), db.ErrClosePending), "holder release missed the close recorded while it waited")
		Ok(t, s.FinishCloseCleanup(p))
	})
}

// When the session holding the PostgreSQL advisory lock ends, the server admits
// no new claims and stops refreshing heartbeats, so its claims expire. Another
// server can then start and must recover them with an attestation.
func TestLostPostgresServerLockStopsAdmission(t *testing.T) {
	d := PostgresDatabase(t)
	s := d.Store(t)
	Ok(t, s.VerifyServerLock())
	p := claimed(t, s, claimPull())
	var terminated bool
	Ok(t, s.db.Raw("SELECT pg_terminate_backend(?)", s.session.PgConn().PID()).Scan(&terminated).Error)
	Assert(t, terminated, "lock session was not terminated")
	var err error
	for range 50 {
		if err = s.VerifyServerLock(); err != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	Assert(t, errors.Is(err, ErrServerLockLost), "lost lock not detected: %v", err)
	other := claimPull()
	other.Num++
	Assert(t, errors.Is(s.AcquireClaim(other, "after-loss", "plan"), ErrServerLockLost), "claim admitted after the server lock was lost")
	Assert(t, errors.Is(s.AcquireCloseClaim(other, "close-after-loss"), ErrServerLockLost), "close admitted after the server lock was lost")
	_, err = s.RefreshClaimHeartbeats()
	Assert(t, errors.Is(err, ErrServerLockLost), "heartbeat refreshed after the server lock was lost")

	next := d.Store(t)
	Ok(t, next.MarkPreviousExecutionsUncertain())
	Equals(t, "uncertain", storedClaim(t, next, p.ExecutionID()).State)
	Assert(t, s.CheckClaim(p) != nil, "first server kept its claim after another server started")
	ErrContains(t, "--confirm-stopped", next.AcquireUnlockClaim(p, "recovery", "operator", false))
	Ok(t, next.AcquireUnlockClaim(p, "recovery", "operator", true))
}

// A metadata upsert (such as StartJob) holds the repository row before
// accessing the pull. Neither guarded writer may hold the pull while waiting
// for that repository row.
func TestPostgresClaimedWritesLockRepositoryBeforePull(t *testing.T) {
	for _, operation := range []string{"project lock", "pull status"} {
		t.Run(operation, func(t *testing.T) {
			s := PostgresDatabase(t).Store(t)
			p := claimed(t, s, claimPull())
			holder := s.db.Begin()
			Ok(t, holder.Error)
			t.Cleanup(func() { holder.Rollback() })
			Ok(t, holder.Model(&repository{}).Where("id IN (?)", repoIDs(holder, p.BaseRepo)).Update("clone_url", gorm.Expr("clone_url")).Error)
			var pid int
			Ok(t, holder.Raw("SELECT pg_backend_pid()").Scan(&pid).Error)

			done := make(chan error, 1)
			go func() {
				if operation == "project lock" {
					project := models.NewProject(p.BaseRepo.FullName, ".", "")
					_, _, err := s.TryLock(models.ProjectLock{Pull: p, Project: project, Workspace: "default"})
					done <- err
				} else {
					_, err := s.UpdatePullWithResults(p, nil)
					done <- err
				}
			}()

			deadline := time.Now().Add(5 * time.Second)
			for {
				var blocked bool
				Ok(t, s.db.Raw("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid)))", pid).Scan(&blocked).Error)
				if blocked {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("write finished before repository row was unlocked: %v", err)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatal("write did not reach the repository row lock")
				}
				time.Sleep(10 * time.Millisecond)
			}
			var row pull
			Ok(t, holder.Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).Where("id IN (?)", pullIDs(holder, p.BaseRepo, p.Num)).Take(&row).Error)
			Ok(t, holder.Commit().Error)
			Ok(t, <-done)
		})
	}
}
