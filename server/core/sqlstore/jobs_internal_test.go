// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"testing"

	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
)

func TestOpenPullJobsListsVisibleJobsAndHooks(t *testing.T) {
	store := SQLiteDatabase(t).Store(t)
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
		Ok(t, store.FinishJob(job.ID, "succeeded", ""))
	}
	Ok(t, store.ReleaseClaim(closed))
	Ok(t, store.ClosePull(closed))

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
}

func TestWorkflowHooksHaveNoProject(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimPull()
		p.Execution = &models.Execution{Owner: "owner"}
		Ok(t, s.AcquireClaim(p, "owner"))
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
			"UPDATE jobs SET owner='' WHERE id=?",
		} {
			checkViolation(t, s.db.Exec(statement, command.ID).Error)
		}
		checkViolation(t, s.db.Create(&planBinding{JobID: row.ID, PlanJobID: row.ID, ProjectID: *row.ProjectID, PullID: row.PullID}).Error)
		checkViolation(t, s.db.Exec("UPDATE jobs SET project_id=? WHERE id=?", *row.ProjectID, hook.ID).Error)
		foreignKeyViolation(t, s.db.Create(&planBinding{JobID: hook.ID, PlanJobID: command.ID, ProjectID: *row.ProjectID, PullID: row.PullID}).Error)
		Ok(t, s.FinishJob(hook.ID, "succeeded", ""))
	})
}

func TestAdmissionRejectsInvalidReadyProducer(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		for _, kind := range []string{"apply", "unfinished-plan"} {
			t.Run(kind, func(t *testing.T) {
				d := d.Fresh(t)
				s := d.Store(t)
				p := claimPull()
				p.Execution = &models.Execution{Owner: "owner"}
				Ok(t, s.AcquireClaim(p, "owner"))
				producer := claimJob(p, uuid.NewString())
				if kind == "apply" {
					producer.Command = "apply"
				}
				Ok(t, s.StartJob(producer))
				if kind == "apply" {
					Ok(t, s.FinishJob(producer.ID, "succeeded", ""))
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
	})
}

func TestCompletionWriteFailureRetainsProjectReservation(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		s := d.Store(t)
		p := claimPull()
		p.Execution = &models.Execution{Owner: "apply-owner"}
		Ok(t, s.AcquireClaim(p, p.ExecutionOwner()))
		j := claimJob(p, uuid.NewString())
		j.Command = "apply"
		Ok(t, s.StartJob(j))
		acquired, _, err := s.TryLock(models.ProjectLock{Pull: p, Project: j.Project, Workspace: j.Workspace})
		Ok(t, err)
		Assert(t, acquired, "apply reservation missing")
		injectFailure(t, s, "BEFORE UPDATE OF state", "jobs", "database completion unavailable")
		Assert(t, s.FinishJob(j.ID, "succeeded", "") != nil, "completion failure was ignored")
		Assert(t, s.ReleaseClaim(p) != nil, "unknown outcome released its claim")
		Ok(t, s.MarkUncertain(p))
		other := p
		other.Num++
		other.Execution = &models.Execution{Owner: "other-pr"}
		Ok(t, s.AcquireClaim(other, other.ExecutionOwner()))
		acquired, _, err = s.TryLock(models.ProjectLock{Pull: other, Project: j.Project, Workspace: j.Workspace})
		Ok(t, err)
		Assert(t, !acquired, "another PR applied while the prior outcome was uncertain")
	})
}
