// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
	"testing"
)

func TestUnlockDiscardsUnappliedProjectStatuses(t *testing.T) {
	ForEachDatabase(t, func(t *testing.T, d TestDatabase) {
		for _, mode := range []struct {
			name    string
			confirm bool
		}{
			{name: "idle"},
			{name: "confirmed stopped", confirm: true},
		} {
			t.Run(mode.name, func(t *testing.T) {
				s := d.Fresh(t).Store(t)
				p := claimed(t, s, claimPull())
				plan := func(directory string) command.ProjectResult {
					producer := claimJob(p, uuid.NewString())
					producer.Project = models.NewProject(p.BaseRepo.FullName, directory, "")
					Ok(t, s.StartJob(producer))
					Ok(t, s.StartPlan(producer.ID))
					snapshot := validSnapshot(producer.ID)
					Ok(t, s.BeginSnapshot(snapshot))
					Ok(t, s.CommitSnapshot(snapshot))
					Ok(t, s.FinishJob(producer.ID, producer.Pull.ExecutionID(), "succeeded", ""))
					return command.ProjectResult{
						Command: command.Plan, RepoRelDir: directory, Workspace: producer.Workspace,
						ProjectCommandOutput: command.ProjectCommandOutput{PlanSuccess: &models.PlanSuccess{PlanHash: snapshot.SHA256}},
					}
				}
				first, second := plan("first"), plan("second")
				storedLock(t, s, p, first.RepoRelDir)
				applied := command.ProjectResult{Command: command.Apply, RepoRelDir: "applied", Workspace: "default"}
				storedLock(t, s, p, applied.RepoRelDir)
				_, err := s.UpdatePullWithResults(p, []command.ProjectResult{first, second, applied})
				Ok(t, err)

				second.Command = command.PolicyCheck
				second.ProjectCommandOutput = command.ProjectCommandOutput{
					Failure: "policy check failed",
					PolicyCheckResults: &models.PolicyCheckResults{PolicySetResults: []models.PolicySetResult{
						{PolicySetName: "security", Approvals: []models.PolicySetApproval{{Approver: "reviewer"}}},
					}},
				}
				missing := second
				missing.RepoRelDir = "missing"
				status, err := s.UpdatePullWithResults(p, []command.ProjectResult{second, missing})
				Ok(t, err)
				Equals(t, models.ErroredPolicyCheckStatus, status.Projects[1].Status)
				Assert(t, status.Projects[1].PlanHash != "", "policy-failed plan lost its hash before unlock")
				Equals(t, 1, len(status.Projects[1].PolicyStatus))

				if mode.confirm {
					Ok(t, s.MarkUncertain(p))
				} else {
					Ok(t, s.ReleaseClaim(p))
				}
				Ok(t, s.AcquireUnlockClaim(p, "unlock", "operator", mode.confirm))
				p.Execution = &models.Execution{ID: "unlock"}
				p.BaseRepo.Execution = p.Execution

				assertDiscarded := func() {
					t.Helper()
					pending, err := s.PendingPlans(p.BaseRepo, p.Num)
					Ok(t, err)
					Equals(t, 0, len(pending))
					status, err := s.GetPullStatus(p)
					Ok(t, err)
					for _, i := range []int{0, 1, 3} {
						Equals(t, models.DiscardedPlanStatus, status.Projects[i].Status)
						Equals(t, "", status.Projects[i].PlanHash)
						Equals(t, 0, len(status.Projects[i].PolicyStatus))
					}
					Equals(t, models.AppliedPlanStatus, status.Projects[2].Status)
				}
				if mode.confirm {
					assertDiscarded()
				}
				released, err := s.UnlockByPullInRepo(p.BaseRepo, p.Num)
				Ok(t, err)
				Equals(t, 2, len(released))
				assertDiscarded()
				locks, err := s.List()
				Ok(t, err)
				Equals(t, 0, len(locks))

				Ok(t, s.ReleaseClaim(p))
				p = claimed(t, s, p)
				status, err = s.UpdatePullWithResults(p, []command.ProjectResult{plan(first.RepoRelDir)})
				Ok(t, err)
				Equals(t, models.PlannedPlanStatus, status.Projects[0].Status)
				Equals(t, models.DiscardedPlanStatus, status.Projects[1].Status)
				pending, err := s.PendingPlans(p.BaseRepo, p.Num)
				Ok(t, err)
				Equals(t, 1, len(pending))
			})
		}
	})
}
