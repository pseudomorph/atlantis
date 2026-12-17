// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"errors"
	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/core/db"
	"github.com/runatlantis/atlantis/server/events"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/logging"
	. "github.com/runatlantis/atlantis/testing"
	"sync"
	"testing"
	"time"
)

func storedClaim(t *testing.T, s *Store, executionID string) executionClaim {
	t.Helper()
	var claim executionClaim
	Ok(t, s.db.Where("execution_id = ?", executionID).Take(&claim).Error)
	return claim
}

// staleClaim moves a claim's heartbeat past the expiry, as if its server had
// stopped refreshing it, and attributes it to another instance.
func staleClaim(t *testing.T, s *Store, executionID, instance string) {
	t.Helper()
	old := databaseTime(time.Now().Add(-s.claimExpiry - time.Minute))
	result := s.db.Model(&executionClaim{}).Where("execution_id = ?", executionID).Updates(map[string]any{"heartbeat_at": old, "server_instance_id": instance})
	Ok(t, result.Error)
	Equals(t, int64(1), result.RowsAffected)
}

func TestServerInstancesAreDistinct(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		first, err := d.Open()
		Ok(t, err)
		Assert(t, first.InstanceID() != "", "store has no instance ID")
		Ok(t, first.Close())
		second, err := d.Open()
		Ok(t, err)
		defer second.Close()
		Assert(t, first.InstanceID() != second.InstanceID(), "restart reused instance %q", first.InstanceID())
	})
}

func TestClaimsAndJobsRecordInstance(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimed(t, s, claimPull())
		claim := storedClaim(t, s, p.ExecutionID())
		Equals(t, s.InstanceID(), claim.ServerInstanceID)
		Assert(t, claim.HeartbeatAt.Equal(claim.AcquiredAt), "first heartbeat %s differs from acquisition %s", claim.HeartbeatAt, claim.AcquiredAt)
		j := claimJob(p, uuid.NewString())
		Ok(t, s.StartJob(j))
		stored, err := s.Job(j.ID)
		Ok(t, err)
		Equals(t, s.InstanceID(), stored.ServerInstance)
	})
}

func TestHeartbeatRefreshesOnlyThisInstancesActiveClaims(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		mine := claimed(t, s, claimPull())
		other := claimPull()
		other.Num++
		other = claimed(t, s, other)
		uncertain := claimPull()
		uncertain.Num += 2
		uncertain = claimed(t, s, uncertain)
		defer s.TrackClaim(mine.ExecutionID())()
		defer s.TrackClaim(other.ExecutionID())()
		defer s.TrackClaim(uncertain.ExecutionID())()
		old := databaseTime(time.Now().Add(-time.Hour))
		Ok(t, s.db.Model(&executionClaim{}).Where("1 = 1").Update("heartbeat_at", old).Error)
		Ok(t, s.db.Model(&executionClaim{}).Where("execution_id = ?", other.ExecutionID()).Update("server_instance_id", "other-instance").Error)
		Ok(t, s.MarkUncertain(uncertain))

		refreshed, err := s.RefreshClaimHeartbeats()
		Ok(t, err)
		Equals(t, int64(1), refreshed)
		Assert(t, storedClaim(t, s, mine.ExecutionID()).HeartbeatAt.After(old), "own claim was not refreshed")
		Assert(t, storedClaim(t, s, other.ExecutionID()).HeartbeatAt.Equal(old), "another instance's claim was refreshed")
		got := storedClaim(t, s, uncertain.ExecutionID())
		Assert(t, got.HeartbeatAt.Equal(old) && got.State == "uncertain", "uncertain claim was revived: %+v", got)
	})
}

func TestExpirySweepMarksStaleClaimsUncertainAndNeverTransfers(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		live := claimed(t, s, claimPull())
		stale := claimPull()
		stale.Num++
		stale.URL = "https://git.example/team/infra/pulls/18"
		stale.Execution = &models.Execution{ID: uuid.NewString()}
		Ok(t, s.AcquireClaim(stale, stale.ExecutionID(), "apply"))
		liveJob, staleJob := claimJob(live, uuid.NewString()), claimJob(stale, uuid.NewString())
		Ok(t, s.StartJob(liveJob))
		Ok(t, s.StartJob(staleJob))
		Ok(t, s.AppendLogChunk(staleJob.ID, []byte("partial")))
		staleClaim(t, s, stale.ExecutionID(), "crashed-instance")

		expired, err := s.ExpireClaims()
		Ok(t, err)
		Equals(t, 1, len(expired))
		Equals(t, stale.BaseRepo.FullName, expired[0].Repo)
		Equals(t, stale.Num, expired[0].PullNumber)
		Equals(t, stale.URL, expired[0].PullURL)
		Equals(t, "apply", expired[0].Command)
		Equals(t, "crashed-instance", expired[0].ServerInstanceID)

		// The live claim keeps its state and its job keeps writing.
		Ok(t, s.CheckClaim(live))
		Ok(t, s.AppendLogChunk(liveJob.ID, []byte("still running")))
		stream, err := s.Log(liveJob.ID)
		Ok(t, err)
		Assert(t, stream.SealedAt == nil, "live job log was sealed")

		// The stale claim is uncertain with an interrupted log, and its job stays
		// running until an operator reconciles it.
		got := storedClaim(t, s, stale.ExecutionID())
		Equals(t, "uncertain", got.State)
		Equals(t, "crashed-instance", got.ServerInstanceID)
		Assert(t, expired[0].HeartbeatAt.Equal(got.HeartbeatAt), "logged heartbeat differs from the expired claim")
		Assert(t, errors.Is(s.CheckClaim(stale), db.ErrExecutionClaimLost), "expired claim still authorizes writes")
		stream, err = s.Log(staleJob.ID)
		Ok(t, err)
		Assert(t, stream.SealedAt != nil && stream.Interrupted, "stale job log was not sealed as interrupted: %+v", stream)
		var running job
		Ok(t, s.db.Where("id = ?", staleJob.ID).Take(&running).Error)
		Equals(t, "running", running.State)
		Assert(t, s.AcquireClaim(stale, uuid.NewString(), "plan") != nil, "command took over an expired claim")
		Assert(t, s.AcquireCloseClaim(stale, uuid.NewString()) != nil, "close cleanup took over an expired claim")
		Equals(t, "uncertain", storedClaim(t, s, stale.ExecutionID()).State)

		// A later heartbeat from the old owner cannot revive it, and a second sweep is a no-op.
		Ok(t, s.db.Model(&executionClaim{}).Where("execution_id = ?", stale.ExecutionID()).Update("server_instance_id", s.InstanceID()).Error)
		_, err = s.RefreshClaimHeartbeats()
		Ok(t, err)
		Equals(t, "uncertain", storedClaim(t, s, stale.ExecutionID()).State)
		expired, err = s.ExpireClaims()
		Ok(t, err)
		Equals(t, 0, len(expired))
	})
}

func TestLiveClaimIsNeverSwept(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		s.claimExpiry = 500 * time.Millisecond
		p := claimed(t, s, claimPull())
		defer s.TrackClaim(p.ExecutionID())()
		j := claimJob(p, uuid.NewString())
		Ok(t, s.StartJob(j))
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		errs := make(chan error, 2)
		loop := func(fn func() error, every time.Duration) {
			defer wg.Done()
			ticker := time.NewTicker(every)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					if err := fn(); err != nil {
						errs <- err
						return
					}
				}
			}
		}
		go loop(func() error { _, err := s.RefreshClaimHeartbeats(); return err }, 20*time.Millisecond)
		go loop(func() error {
			expired, err := s.ExpireClaims()
			if err == nil && len(expired) != 0 {
				err = errors.New("sweep expired a live claim")
			}
			return err
		}, 5*time.Millisecond)
		time.Sleep(3 * s.claimExpiry)
		close(stop)
		wg.Wait()
		close(errs)
		for err := range errs {
			Ok(t, err)
		}
		Ok(t, s.CheckClaim(p))
		Ok(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", ""))
		Ok(t, s.ReleaseClaim(p))
	})
}

func TestRecoveryOfExpiredClaimRequiresAttestation(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimPull()
		p.Execution = &models.Execution{ID: "crashed"}
		Ok(t, s.AcquireClaim(p, "crashed", "plan"))
		j := claimJob(p, uuid.NewString())
		Ok(t, s.StartJob(j))
		Ok(t, s.StartPlan(j.ID))

		// The claim is active in the database, but its heartbeat has expired and no
		// sweep has run yet. Recovery treats it as uncertain and still requires attestation.
		staleClaim(t, s, "crashed", "crashed-instance")
		ErrContains(t, "--confirm-stopped", s.AcquireUnlockClaim(p, "recovery", "operator", false))
		Ok(t, s.AcquireUnlockClaim(p, "recovery", "operator", true))

		got := storedClaim(t, s, "recovery")
		Equals(t, "active", got.State)
		Equals(t, s.InstanceID(), got.ServerInstanceID)
		Assert(t, got.HeartbeatAt.Equal(got.AcquiredAt), "recovery claim has a stale heartbeat")
		var interrupted job
		Ok(t, s.db.Where("id = ?", j.ID).Take(&interrupted).Error)
		Equals(t, "interrupted", interrupted.State)
		stream, err := s.Log(j.ID)
		Ok(t, err)
		Assert(t, stream.SealedAt != nil && stream.Interrupted, "recovered job log was not sealed as interrupted")
		var pending int64
		Ok(t, s.db.Table("pending_plans").Count(&pending).Error)
		Equals(t, int64(0), pending)
	})
}

func TestAPIRecoveryOfSweptClaim(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimPull()
		p.Num = -3
		p.Execution = &models.Execution{ID: "original"}
		Ok(t, s.AcquireClaim(p, "original", "plan"))
		source := claimJob(p, uuid.NewString())
		Ok(t, s.StartJob(source))
		staleClaim(t, s, "original", "crashed-instance")
		expired, err := s.ExpireClaims()
		Ok(t, err)
		Equals(t, 1, len(expired))

		recovered, err := s.AcquireAPIJobUnlock(source.ID, "recovery", "api-token", true)
		Ok(t, err)
		Equals(t, s.InstanceID(), storedClaim(t, s, "recovery").ServerInstanceID)
		Ok(t, s.ReleaseClaim(recovered))
	})
}

// With SQLite the data directory lock proves the earlier server exited, so
// startup marks its claims uncertain. With PostgreSQL another server may still
// hold them, so they stay active until the sweep finds their heartbeat expired.
func TestStartupMarksEarlierInstancesUncertain(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		first, err := d.Open()
		Ok(t, err)
		p := claimed(t, first, claimPull())
		Ok(t, first.Close())

		second, err := d.Open()
		Ok(t, err)
		defer second.Close()
		mine := claimPull()
		mine.Num++
		mine = claimed(t, second, mine)
		Ok(t, second.MarkPreviousExecutionsUncertain())
		earlier := storedClaim(t, second, p.ExecutionID())
		Equals(t, first.InstanceID(), earlier.ServerInstanceID)
		if d.Name == "postgres" {
			Equals(t, "active", earlier.State)
			expireOtherInstances(t, second)
			earlier = storedClaim(t, second, p.ExecutionID())
		}
		Equals(t, "uncertain", earlier.State)
		Ok(t, second.CheckClaim(mine))
	})
}

// These writes fail during the same outage, leaving the durable row active.
type unavailableClaimWrites struct{ *Store }

func (unavailableClaimWrites) ReleaseClaim(models.PullRequest) error {
	return errors.New("database unavailable")
}

func (unavailableClaimWrites) MarkUncertain(models.PullRequest) error {
	return errors.New("database unavailable")
}

func TestEndedWorkStopsRefreshingWhenClaimWritesFail(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		store := d.Fresh(t).Store(t)
		logger := logging.NewNoopLogger(t)
		execution := events.ExecutionCoordinator{Store: unavailableClaimWrites{store}}
		first := &command.Context{Log: logger, Pull: claimPull()}
		finishFirst, err := execution.Acquire(first, command.Plan)
		Ok(t, err)
		defer finishFirst()
		second := &command.Context{Log: logger, Pull: claimPull()}
		second.Pull.Num++
		finishSecond, err := execution.Acquire(second, command.Plan)
		Ok(t, err)
		defer finishSecond()

		refreshed, err := store.RefreshClaimHeartbeats()
		Ok(t, err)
		Equals(t, int64(2), refreshed)
		finishFirst()
		Equals(t, "active", storedClaim(t, store, first.Pull.ExecutionID()).State)

		staleClaim(t, store, first.Pull.ExecutionID(), store.InstanceID())
		staleClaim(t, store, second.Pull.ExecutionID(), store.InstanceID())
		refreshed, err = store.RefreshClaimHeartbeats()
		Ok(t, err)
		Equals(t, int64(1), refreshed)
		expired, err := store.ExpireClaims()
		Ok(t, err)
		Equals(t, 1, len(expired))
		Equals(t, "uncertain", storedClaim(t, store, first.Pull.ExecutionID()).State)
		Ok(t, store.CheckClaim(second.Pull))
	})
}

// expireOtherInstances moves the heartbeat of every active claim held by
// another instance past the expiry and runs the sweep, which is the state a
// PostgreSQL server reaches once the expiry has passed after a restart.
func expireOtherInstances(t *testing.T, s *Store) {
	t.Helper()
	old := databaseTime(time.Now().Add(-s.claimExpiry - time.Minute))
	Ok(t, s.db.Model(&executionClaim{}).Where("state = ? AND server_instance_id <> ?", "active", s.instance).Update("heartbeat_at", old).Error)
	_, err := s.ExpireClaims()
	Ok(t, err)
}
