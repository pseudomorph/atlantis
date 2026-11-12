// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package models

import "time"

type JobKind string

const (
	CommandJob      JobKind = "command"
	WorkflowHookJob JobKind = "workflow_hook"
)

type Job struct {
	ToolDistribution string
	ToolVersion      string
	Kind             JobKind
	ManagedPlan      bool
	ID               string
	Owner            string `json:"-"`
	ServerInstance   string `json:"-"`
	Pull             PullRequest
	Project          Project
	Workspace        string
	Command          string
	SubCommand       string
	Arguments        []string
	Steps            string
	Issuer           User
	Trigger          string
	Revision         string
	PlanJobID        string
	State            string
	Error            string
	Private          bool
	StartedAt        time.Time
	FinishedAt       *time.Time
}

// JobSummary is the information needed to link to a job from the home page.
type JobSummary struct {
	ID, Command, RepoFullName, ProjectName, Path, Workspace string
	PullNumber                                              int
	StartedAt                                               time.Time
}

// JobStep preserves workflow order without persisting commands or argument values.
type JobStep struct {
	Name         string `json:"name"`
	HasExtraArgs bool   `json:"has_extra_args,omitempty"`
}
