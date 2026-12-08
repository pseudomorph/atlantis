// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"errors"
	"fmt"

	"github.com/runatlantis/atlantis/server/events/models"
)

var ErrExecutionClaimLost = errors.New("execution claim lost")

// ErrSyntheticPullCollision rejects reuse of a historical API identity.
var ErrSyntheticPullCollision = errors.New("synthetic API pull number already reserved")

// ExecutionStore fences mutations while work owns a pull execution claim.
type ExecutionStore interface {
	AcquireClaim(models.PullRequest, string) error
	CheckClaim(models.PullRequest) error
	MarkUncertain(models.PullRequest) error
	ReleaseClaim(models.PullRequest) error
	CancelPull(models.PullRequest) error
	IsCancelled(models.PullRequest) (bool, error)
	ClosePull(models.PullRequest) error
	RequestReopen(models.PullRequest) error
	PullIdle(models.PullRequest) (bool, error)
	MarkClosedClean(models.PullRequest) error
}

// ExecutionClaimConflict reports why a new command cannot take ownership.
type ExecutionClaimConflict struct {
	Command   string
	Phase     models.ExecutionPhase
	Uncertain bool
}

func (e ExecutionClaimConflict) Error() string {
	if e.Uncertain {
		return "the previous execution's outcome is uncertain. Verify Terraform and workflow processes have stopped, then run atlantis unlock --confirm-stopped before retrying."
	}
	if e.Phase == models.ExecutionPRClose {
		return "pull request close cleanup is in progress. Retry after it finishes."
	}
	if e.Command == "" {
		return "another Atlantis execution is in progress. Retry after it finishes."
	}
	return fmt.Sprintf("atlantis %s is %s. Retry after it finishes.", e.Command, e.Phase.Activity())
}

// ExecutionPhaseStore updates the activity of an existing execution claim.
type ExecutionPhaseStore interface {
	SetClaimPhase(models.PullRequest, models.ExecutionPhase) error
}

type JobReader interface {
	Job(string) (*models.Job, error)
	Jobs() ([]models.Job, error)
}

type JobStore interface {
	JobReader
	OpenPullJobs() ([]models.JobSummary, error)
	StartJob(models.Job) error
	StartPlan(string) error
	MarkJobMutating(string) error
	FinishJob(id, state, message string) error
}
