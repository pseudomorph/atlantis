// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"context"
	"io/fs"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
	"gorm.io/gorm"
)

// databaseAt creates the database at an earlier schema version, as an older
// release would have left it, and runs fill against it before closing.
func databaseAt(t *testing.T, d TestDatabase, version int64, fill func(*gorm.DB)) {
	t.Helper()
	orm := openUnmanaged(t, d)
	conn, err := orm.DB()
	Ok(t, err)
	defer conn.Close()
	files, err := fs.Sub(migrationFiles, "migrations")
	Ok(t, err)
	provider, err := goose.NewProvider(d.gooseDialect(), conn, files)
	Ok(t, err)
	_, err = provider.UpTo(context.Background(), version)
	Ok(t, err)
	current, err := provider.GetDBVersion(context.Background())
	Ok(t, err)
	Equals(t, version, current)
	fill(orm)
}

// upgradePull is the pull every upgrade test writes with the older schema.
func upgradePull() models.PullRequest {
	p := claimPull()
	p.URL, p.Author = "https://git.example/team/infra/-/merge_requests/17", "author"
	return p
}

// writeLocksAndStatus inserts the rows version 1 stores for a locked project
// with a plan status: identity rows, a project lock, pull and project status,
// and a global command lock.
func writeLocksAndStatus(t *testing.T, db *gorm.DB, p models.PullRequest, lockedAt time.Time) {
	t.Helper()
	i := p.BaseRepo.StorageIdentity()
	Ok(t, db.Exec("INSERT INTO vcs_instances(id, host, port, base_path, provider) VALUES ('instance', ?, ?, ?, ?)", i.Host, i.Port, i.BasePath, p.BaseRepo.VCSHost.Type).Error)
	Ok(t, db.Exec("INSERT INTO repositories(id, instance_id, full_name, clone_url) VALUES ('repository', 'instance', ?, ?)", p.BaseRepo.FullName, p.BaseRepo.CloneURL).Error)
	Ok(t, db.Exec("INSERT INTO pulls(id, repository_id, number, head_commit, url, head_branch, base_branch, author, state) VALUES ('pull', 'repository', ?, ?, ?, ?, ?, ?, ?)",
		p.Num, p.HeadCommit, p.URL, p.HeadBranch, p.BaseBranch, p.Author, models.OpenPullState).Error)
	Ok(t, db.Exec("INSERT INTO projects(id, repository_id, directory, name, workspace) VALUES ('project', 'repository', '.', '', 'default')").Error)
	Ok(t, db.Exec("INSERT INTO locks(project_id, repository_id, pull_id, revision, username, teams, created_at) VALUES ('project', 'repository', 'pull', ?, 'locker', '[\"admins\"]', ?)", p.HeadCommit, databaseTime(lockedAt)).Error)
	Ok(t, db.Exec("INSERT INTO pull_statuses(pull_id, revision, base_branch) VALUES ('pull', ?, ?)", p.HeadCommit, p.BaseBranch).Error)
	Ok(t, db.Exec("INSERT INTO project_statuses(pull_id, project_id, repository_id, position, status, policies, plan_hash) VALUES ('pull', 'project', 'repository', 0, ?, 'null', 'hash')", models.PlannedPlanStatus).Error)
	Ok(t, db.Exec("INSERT INTO command_locks(command, unix_time) VALUES (1, 123)").Error)
}

func TestUpgradeFromLocksAndStatus(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		p := upgradePull()
		lockedAt := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
		databaseAt(t, d, 1, func(db *gorm.DB) { writeLocksAndStatus(t, db, p, lockedAt) })

		s, err := d.Open()
		Ok(t, err)
		defer s.Close()

		locks, err := s.List()
		Ok(t, err)
		Equals(t, 1, len(locks))
		Equals(t, p.Num, locks[0].Pull.Num)
		Equals(t, models.User{Username: "locker", Teams: []string{"admins"}}, locks[0].User)
		Assert(t, locks[0].Time.Equal(lockedAt), "lock time changed to %s", locks[0].Time)
		status, err := s.GetPullStatus(p)
		Ok(t, err)
		Equals(t, 1, len(status.Projects))
		Equals(t, models.PlannedPlanStatus, status.Projects[0].Status)
		Equals(t, "hash", status.Projects[0].PlanHash)

		cancelled, err := s.IsCancelled(p)
		Ok(t, err)
		Assert(t, !cancelled, "existing pull is marked cancelled")
		p = claimed(t, s, p)
		j := claimJob(p, "job")
		Ok(t, s.StartJob(j))
		Ok(t, s.FinishJob(j.ID, j.Pull.ExecutionID(), "succeeded", ""))
		checkViolation(t, s.db.Exec("UPDATE jobs SET project_id = NULL WHERE id = 'job'").Error)
		checkViolation(t, s.db.Exec("UPDATE jobs SET kind = 'other' WHERE id = 'job'").Error)
		Ok(t, s.ReleaseClaim(p))
		p.Execution = &models.Execution{ID: "next"}
		p.BaseRepo.Execution = p.Execution
		Ok(t, s.AcquireClaim(p, p.ExecutionID(), "plan"))
		released, err := s.UnlockByPullInRepo(p.BaseRepo, p.Num)
		Ok(t, err)
		Equals(t, 1, len(released))
		Ok(t, s.DeletePullStatus(p))
		Ok(t, s.ReleaseClaim(p))
	})
}

// A job recorded before version 4 has no journal. It reads as a job without
// output, and jobs started after the upgrade journal theirs.
func TestUpgradeFromPlanArtifacts(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		p := upgradePull()
		startedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		databaseAt(t, d, 3, func(db *gorm.DB) {
			writeLocksAndStatus(t, db, p, startedAt)
			Ok(t, db.Exec(`INSERT INTO jobs(id, repository_id, pull_id, project_id, command, sub_command, arguments, steps, issuer, trigger, revision, state, error, private, started_at, finished_at, execution_id)
			VALUES ('old-plan', 'repository', 'pull', 'project', 'plan', '', '[]', '[]', 'alice', 'comment', ?, 'succeeded', '', FALSE, ?, ?, 'old-execution')`, p.HeadCommit, databaseTime(startedAt), databaseTime(startedAt)).Error)
		})

		s, err := d.Open()
		Ok(t, err)
		defer s.Close()

		stream, err := s.Log("old-plan")
		Ok(t, err)
		Assert(t, stream == nil, "old job gained a log stream: %+v", stream)
		stream, data, err := s.ReadLogJournal("old-plan", 0, 10)
		Ok(t, err)
		Assert(t, stream == nil && data == nil, "old job returned log content")
		Ok(t, s.DeleteExpiredLogs(startedAt.Add(24*time.Hour), time.Hour))
		foreignKeyViolation(t, s.db.Create(&logStream{LogStream: models.LogStream{JobID: "missing"}}).Error)
		rows, err := s.OpenPullJobs()
		Ok(t, err)
		Equals(t, 1, len(rows))

		p = claimed(t, s, p)
		consumer := claimJob(p, "apply")
		consumer.Command = "apply"
		Ok(t, s.StartJob(consumer))
		Ok(t, s.AppendLogChunk(consumer.ID, []byte("applied")))
		checkViolation(t, s.db.Create(&logChunk{JobID: consumer.ID, StartOffset: 7, Content: []byte{}}).Error)
		Ok(t, s.FinishJob(consumer.ID, consumer.Pull.ExecutionID(), "succeeded", ""))
		stream, data, err = s.ReadLogJournal(consumer.ID, 0, 100)
		Ok(t, err)
		Assert(t, stream != nil && stream.SealedAt != nil, "consumer log was not sealed")
		Equals(t, "applied", string(data))
	})
}

func TestUpgradeFromJobLogs(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		p := upgradePull()
		startedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		databaseAt(t, d, 4, func(db *gorm.DB) {
			writeLocksAndStatus(t, db, p, startedAt)
			insert := "INSERT INTO jobs(id, repository_id, pull_id, project_id, command, sub_command, arguments, steps, issuer, issuer_teams, trigger, revision, state, error, private, started_at, finished_at, execution_id, kind) VALUES (?, 'repository', 'pull', 'project', 'plan', '', '[]', '[]', 'issuer', '[]', 'comment', 'revision', ?, '', FALSE, ?, ?, ?, 'command')"
			Ok(t, db.Exec(insert, "old-plan", "succeeded", databaseTime(startedAt), databaseTime(startedAt), "old-execution").Error)
			Ok(t, db.Exec(insert, "old-running", "running", databaseTime(startedAt.Add(4*time.Minute)), nil, "stopped-owner").Error)
			Ok(t, db.Exec("INSERT INTO job_logs(job_id, byte_length) VALUES ('old-running', 0)").Error)
			Ok(t, db.Exec("INSERT INTO execution_claims(pull_id, execution_id, state, acquired_at, command_name, revision) VALUES ('pull', 'stopped-owner', 'active', ?, 'plan', 'revision')", databaseTime(startedAt.Add(4*time.Minute))).Error)
		})

		s, err := d.Open()
		Ok(t, err)
		defer s.Close()

		// Existing rows have no instance, and a claim's heartbeat starts at acquisition.
		claim := storedClaim(t, s, "stopped-owner")
		Equals(t, "", claim.ServerInstanceID)
		Assert(t, claim.HeartbeatAt.Equal(startedAt.Add(4*time.Minute)), "heartbeat was not backfilled: %s", claim.HeartbeatAt)
		old, err := s.Job("old-plan")
		Ok(t, err)
		Equals(t, "", old.ServerInstance)

		// The upgraded claim's heartbeat is long expired; the sweep marks it uncertain
		// without transferring it, and attested recovery takes it for this instance.
		expired, err := s.ExpireClaims()
		Ok(t, err)
		Equals(t, 1, len(expired))
		Equals(t, "uncertain", storedClaim(t, s, "stopped-owner").State)
		stream, err := s.Log("old-running")
		Ok(t, err)
		Assert(t, stream.SealedAt != nil && stream.Interrupted, "upgraded running log was not interrupted")
		Ok(t, s.AcquireUnlockClaim(p, "recovery", "operator", true))
		Equals(t, s.InstanceID(), storedClaim(t, s, "recovery").ServerInstanceID)
	})
}
