// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package models

import "sync"

// ExecutionPhase describes the activity of the current claim owner.
type ExecutionPhase string

const (
	ExecutionSetup   ExecutionPhase = "setup"
	ExecutionRunning ExecutionPhase = "running"
	ExecutionCleanup ExecutionPhase = "cleanup"
	ExecutionPRClose ExecutionPhase = "pr_close_cleanup"
)

func (p ExecutionPhase) Activity() string {
	switch p {
	case ExecutionSetup:
		return "preparing its workspaces"
	case ExecutionRunning:
		return "running"
	case ExecutionCleanup:
		return "cleaning up its checkout"
	default:
		return "in progress"
	}
}

// Execution is shared by command contexts and identity adapters; credentials are never serialized.
type Execution struct {
	Owner    string
	Command  string
	SetPhase func(ExecutionPhase)
	Release  func()
	once     sync.Once
}

// Close releases ownership once, including when nested API cleanup paths converge.
func (e *Execution) Close() {
	if e != nil {
		e.once.Do(func() {
			if e.Release != nil {
				e.Release()
			}
		})
	}
}
func (e *Execution) owner() string {
	if e == nil {
		return ""
	}
	return e.Owner
}
func (p PullRequest) ExecutionOwner() string { return p.Execution.owner() }
func (r Repo) ExecutionOwner() string        { return r.Execution.owner() }
