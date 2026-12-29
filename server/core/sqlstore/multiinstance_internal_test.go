// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	. "github.com/runatlantis/atlantis/testing"
)

// Servers sharing a PostgreSQL schema each hold their own claims. Starting a
// second server leaves the first server's live claims alone, and its sweep
// marks them uncertain only after their heartbeat expires. Expiry never hands
// the claim over: recovery still needs the stopped-work attestation.
func TestServersSharePostgresSchema(t *testing.T) {
	d := PostgresDatabase(t)
	first := d.Store(t)
	p := claimed(t, first, claimPull())
	j := claimJob(p, uuid.NewString())
	Ok(t, first.StartJob(j))

	second := d.OtherServer(t).Store(t)
	Assert(t, first.InstanceID() != second.InstanceID(), "servers share an instance ID")
	Ok(t, second.MarkPreviousExecutionsUncertain())
	expired, err := second.ExpireClaims()
	Ok(t, err)
	Equals(t, 0, len(expired))
	Equals(t, "active", storedClaim(t, second, p.ExecutionID()).State)
	Ok(t, first.CheckClaim(p))
	ErrContains(t, "is currently locked by", second.AcquireClaim(p, "contender", "plan"))
	ErrContains(t, "execution is active", second.AcquireUnlockClaim(p, "recovery", "operator", true))

	// The first server stops refreshing its heartbeat.
	old := databaseTime(time.Now().Add(-first.claimExpiry - time.Minute))
	Ok(t, second.db.Model(&executionClaim{}).Where("execution_id = ?", p.ExecutionID()).Update("heartbeat_at", old).Error)
	expired, err = second.ExpireClaims()
	Ok(t, err)
	Equals(t, 1, len(expired))
	Assert(t, first.CheckClaim(p) != nil, "expired claim still authorized its owner")
	refreshed, err := first.RefreshClaimHeartbeats()
	Ok(t, err)
	Equals(t, int64(0), refreshed)
	Equals(t, "uncertain", storedClaim(t, second, p.ExecutionID()).State)
	Assert(t, first.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", "") != nil, "owner of an expired claim published completion")
	ErrContains(t, "is currently locked by", second.AcquireClaim(p, "contender", "plan"))

	ErrContains(t, "--confirm-stopped", second.AcquireUnlockClaim(p, "recovery", "operator", false))
	Ok(t, second.AcquireUnlockClaim(p, "recovery", "operator", true))
	Equals(t, second.InstanceID(), storedClaim(t, second, "recovery").ServerInstanceID)
	recovered, err := second.Job(j.ID)
	Ok(t, err)
	Equals(t, "interrupted", recovered.State)
}

// Servers starting together against an empty schema apply each migration once.
func TestConcurrentStartupMigratesOnce(t *testing.T) {
	d := PostgresDatabase(t)
	const servers = 4
	stores := make([]*Store, servers)
	errs := make([]error, servers)
	var wg sync.WaitGroup
	for i := range servers {
		wg.Go(func() { stores[i], errs[i] = d.OtherServer(t).Open() })
	}
	wg.Wait()
	for i := range servers {
		Ok(t, errs[i])
		t.Cleanup(func() { _ = stores[i].Close() })
	}
	var applied []int64
	Ok(t, stores[0].db.Raw("SELECT version_id FROM goose_db_version WHERE is_applied ORDER BY version_id").Scan(&applied).Error)
	files, err := migrationFiles.ReadDir("migrations")
	Ok(t, err)
	want := []int64{0}
	for i := range files {
		want = append(want, int64(i+1))
	}
	Equals(t, want, applied)
}
