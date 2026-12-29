// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package logs_test

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/core/logs"
	"github.com/runatlantis/atlantis/server/core/sqlstore"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
)

func runningJob(t *testing.T, store *sqlstore.Store, number int) models.Job {
	t.Helper()
	repo := models.Repo{FullName: "org/repo", VCSHost: models.VCSHost{Hostname: "git.example"}}
	pull := models.PullRequest{Num: number, BaseRepo: repo, HeadCommit: "revision", Execution: &models.Execution{ID: uuid.NewString()}}
	pull.BaseRepo.Execution = pull.Execution
	Ok(t, store.AcquireClaim(pull, pull.ExecutionID(), "plan"))
	job := models.Job{ID: uuid.NewString(), Kind: models.CommandJob, Command: "version", Pull: pull, Project: models.NewProject(repo.FullName, ".", ""), Workspace: "default"}
	Ok(t, store.StartJob(job))
	return job
}

func setup(t *testing.T) (*sqlstore.Store, *logs.Service, models.Job) {
	t.Helper()
	store, err := sqlstore.OpenServer(t.TempDir())
	Ok(t, err)
	t.Cleanup(func() { _ = store.Close() })
	job := runningJob(t, store, 1)
	return store, &logs.Service{Records: store}, job
}

func TestJournalOffsetsAndCompletion(t *testing.T) {
	store, journal, job := setup(t)
	Ok(t, journal.Append(job.ID, []byte("first\n")))
	Ok(t, journal.Append(job.ID, []byte("second\n")))
	data, offset, err := journal.ReadAfter(job.ID, 3)
	Ok(t, err)
	Equals(t, "st\nsecond\n", string(data))
	Equals(t, int64(13), offset)
	info, err := journal.Info(job.ID)
	Ok(t, err)
	Assert(t, info.SealedAt == nil, "running output sealed")
	Ok(t, store.FinishJob(job.ID, job.Pull.ExecutionID(), "succeeded", ""))
	info, err = journal.Info(job.ID)
	Ok(t, err)
	Assert(t, info.SealedAt != nil && !info.Interrupted, "completion did not seal output")
	Assert(t, journal.Append(job.ID, []byte("late")) != nil, "completed writer appended output")
}

func TestRestartSealsCapturedPrefixWithoutRecoveringExecution(t *testing.T) {
	directory := t.TempDir()
	store, err := sqlstore.OpenServer(directory)
	Ok(t, err)
	job := runningJob(t, store, -7)
	journal := &logs.Service{Records: store}
	Ok(t, journal.Append(job.ID, []byte("captured prefix\n")))
	Ok(t, store.Close())
	store, err = sqlstore.OpenServer(directory)
	Ok(t, err)
	defer store.Close()
	Ok(t, store.MarkPreviousExecutionsUncertain())
	journal = &logs.Service{Records: store}
	info, err := journal.Info(job.ID)
	Ok(t, err)
	Assert(t, info.Interrupted && info.SealedAt != nil, "old output stream was left writable")
	Assert(t, store.CheckClaim(job.Pull) != nil, "log recovery recovered execution ownership")
	data, err := journal.ReadAll(job.ID)
	Ok(t, err)
	Equals(t, "captured prefix\n", string(data))
	stored, err := store.Job(job.ID)
	Ok(t, err)
	Equals(t, "running", stored.State)
}

func TestRetentionPreservesUncertainLogsAndClosureAnchor(t *testing.T) {
	store, journal, job := setup(t)
	Ok(t, journal.Append(job.ID, []byte("kept")))
	Ok(t, store.MarkUncertain(job.Pull))
	Ok(t, store.DeleteExpiredLogs(time.Now().Add(24*time.Hour), time.Hour))
	data, err := journal.ReadAll(job.ID)
	Ok(t, err)
	Equals(t, "kept", string(data))
	Ok(t, store.AcquireUnlockClaim(job.Pull, "recovery", "operator", true))
	pull := job.Pull
	pull.Execution = &models.Execution{ID: "recovery"}
	// Close cleanup starts the retention clock of the recovered logs.
	Ok(t, store.FinishCloseCleanup(pull))
	Ok(t, store.DeleteExpiredLogs(time.Now().Add(24*time.Hour), time.Hour))
	data, err = journal.ReadAll(job.ID)
	Ok(t, err)
	Equals(t, "", string(data))
	info, err := journal.Info(job.ID)
	Ok(t, err)
	Assert(t, info.DeletedAt != nil, "expired log was not deleted")
}

func TestChunkOrphansRejected(t *testing.T) {
	_, journal, job := setup(t)
	Ok(t, journal.Append(job.ID, []byte(strings.Repeat("z", 1024))))
	Assert(t, journal.Append("missing", []byte("orphan")) != nil, "missing job accepted output")
}

func TestReadAfterSpansChunksAndBatches(t *testing.T) {
	_, journal, job := setup(t)
	first := bytes.Repeat([]byte("x"), 700*1024)
	second := bytes.Repeat([]byte("y"), 700*1024)
	Ok(t, journal.Append(job.ID, first))
	Ok(t, journal.Append(job.ID, second))
	prefix, cursor, err := journal.ReadAfter(job.ID, 0)
	Ok(t, err)
	suffix, end, err := journal.ReadAfter(job.ID, cursor)
	Ok(t, err)
	Equals(t, int64(len(first)+len(second)), end)
	Equals(t, append(first, second...), append(prefix, suffix...))
	data, offset, err := journal.ReadAfter(job.ID, int64(len(first)-3))
	Ok(t, err)
	Equals(t, "xxxy", string(data[:4]))
	Equals(t, int64(len(first)+len(second)), offset)
	all, err := journal.ReadAll(job.ID)
	Ok(t, err)
	Equals(t, append(first, second...), all)
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() (time.Time, error) { return c.now, nil }

func TestRetentionJobDeletesExpiredOutput(t *testing.T) {
	store, journal, job := setup(t)
	Ok(t, journal.Append(job.ID, []byte("output")))
	Ok(t, store.FinishJob(job.ID, job.Pull.ExecutionID(), "succeeded", ""))
	Ok(t, store.FinishCloseCleanup(job.Pull))
	retention := &logs.RetentionJob{Records: store, Now: store.Now, Retention: time.Hour}
	retention.Run()
	data, err := journal.ReadAll(job.ID)
	Ok(t, err)
	Equals(t, "output", string(data))
	retention.Now = fixedClock{time.Now().Add(24 * time.Hour)}.Now
	retention.Run()
	data, err = journal.ReadAll(job.ID)
	Ok(t, err)
	Equals(t, "", string(data))
}
