// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"

	"github.com/google/uuid"
	"github.com/runatlantis/atlantis/server/core/db"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/logging"
)

type ExecutionCoordinator struct {
	Store   db.ExecutionStore
	Drainer *Drainer
	// CloseCleanup runs close cleanup deferred by a busy claim. It runs under
	// the releasing execution's claim, so no other command can start first.
	CloseCleanup func(models.PullRequest, logging.SimpleLogging) error
	// WorkingDir holds this server's checkouts. Durable state lives in the
	// database and artifact storage, so a checkout lives for one command: it
	// is removed when the command takes ownership and again before it gives
	// ownership up. Any server may run the next command for the pull, and
	// nothing it reads can be left over from an earlier command.
	WorkingDir WorkingDir
	// newAPIPullNumber lets tests supply deterministic identity candidates.
	newAPIPullNumber func() int
}

// Acquire owns the whole command, including hooks, policy, publication and cleanup.
// name is recorded on the claim so a refused command can name the holder.
func (s *ExecutionCoordinator) Acquire(ctx *command.Context, name command.Name) (func(), error) {
	release, _, err := s.acquire(ctx, admitCommand, name.String(), false)
	return release, err
}

// AcquireUnlock gives reconciliation its own admission path, including closed PRs.
func (s *ExecutionCoordinator) AcquireUnlock(ctx *command.Context, confirmedStopped bool) (func(), error) {
	release, _, err := s.acquire(ctx, admitUnlock, command.Unlock.String(), confirmedStopped)
	return release, err
}

// AcquireClose records a close and claims the PR. It returns db.ErrExecutionBusy
// when another execution holds the claim; that holder's release runs the cleanup.
// The returned release runs the cleanup and reports its error.
func (s *ExecutionCoordinator) AcquireClose(ctx *command.Context) (func() error, error) {
	release, releaseErr, err := s.acquire(ctx, admitClose, "", false)
	if err != nil {
		return nil, err
	}
	return func() error {
		release()
		return *releaseErr
	}, nil
}

type admission int

const (
	admitCommand admission = iota
	admitUnlock
	admitClose
)

func (s *ExecutionCoordinator) acquire(ctx *command.Context, mode admission, commandName string, confirmedStopped bool) (func(), *error, error) {
	var noErr error
	if ctx.Pull.ExecutionID() != "" {
		if err := s.Store.CheckClaim(ctx.Pull); err != nil {
			return nil, nil, err
		}
		return func() {}, &noErr, nil
	}
	// Include API executions in the same shutdown drain as webhook commands.
	finishDrain := func() {}
	if s.Drainer != nil {
		if !s.Drainer.start(mode == admitClose) {
			return nil, nil, fmt.Errorf("server is shutting down")
		}
		finishDrain = s.Drainer.OpDone
	}
	handle := &models.Execution{ID: uuid.NewString()}
	ctx.Pull.Execution = handle
	ctx.Pull.BaseRepo.Execution = handle
	var claimErr error
	for range 8 {
		switch mode {
		case admitUnlock:
			recovery, ok := s.Store.(interface {
				AcquireUnlockClaim(models.PullRequest, string, string, bool) error
			})
			if !ok {
				claimErr = fmt.Errorf("execution recovery is unavailable")
			} else {
				claimErr = recovery.AcquireUnlockClaim(ctx.Pull, handle.ID, ctx.User.Username, confirmedStopped)
			}
		case admitClose:
			claimErr = s.Store.AcquireCloseClaim(ctx.Pull, handle.ID)
		default:
			claimErr = s.Store.AcquireClaim(ctx.Pull, handle.ID, commandName)
		}
		if !errors.Is(claimErr, db.ErrSyntheticPullCollision) || !ctx.API || ctx.Pull.Num >= 0 {
			break
		}
		ctx.Pull.Num = s.NextAPIPullNumber()
		if ctx.Pull.Num >= 0 {
			claimErr = fmt.Errorf("invalid synthetic API identity")
			break
		}
	}
	if claimErr != nil {
		finishDrain()
		ctx.Pull.Execution = nil
		ctx.Pull.BaseRepo.Execution = nil
		return nil, nil, claimErr
	}
	if err := s.removeCheckout(ctx.Log, ctx.Pull); err != nil {
		if releaseErr := s.Store.ReleaseClaim(ctx.Pull); releaseErr != nil {
			ctx.Log.Err("releasing execution claim: %v", releaseErr)
		}
		finishDrain()
		ctx.Pull.Execution = nil
		ctx.Pull.BaseRepo.Execution = nil
		return nil, nil, fmt.Errorf("removing previous checkout: %w", err)
	}
	releaseErr := s.attachRelease(ctx.Pull, ctx.Log, finishDrain)
	return handle.Close, releaseErr, nil
}

// attachRelease returns where the release records its error. The claim keeps
// its heartbeat until the release finishes, including deferred close cleanup.
func (s *ExecutionCoordinator) attachRelease(pull models.PullRequest, logger logging.SimpleLogging, finishDrain func()) *error {
	var releaseErr error
	stopHeartbeat := trackClaim(s.Store, pull.ExecutionID())
	pull.Execution.Release = func() {
		defer finishDrain()
		defer stopHeartbeat()
		releaseErr = s.release(pull, logger)
	}
	return &releaseErr
}

func trackClaim(store db.ExecutionStore, executionID string) func() {
	if tracker, ok := store.(interface{ TrackClaim(string) func() }); ok {
		return tracker.TrackClaim(executionID)
	}
	return func() {}
}

// removeCheckout deletes this server's checkout of the pull, if it has one.
func (s *ExecutionCoordinator) removeCheckout(logger logging.SimpleLogging, pull models.PullRequest) error {
	if s.WorkingDir == nil {
		return nil
	}
	if _, err := s.WorkingDir.GetPullDir(pull.BaseRepo, pull); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return s.WorkingDir.Delete(logger, pull.BaseRepo, pull)
}

func (s *ExecutionCoordinator) release(pull models.PullRequest, logger logging.SimpleLogging) error {
	if err := s.removeCheckout(logger, pull); err != nil {
		logger.Err("removing checkout: %v", err)
	}
	err := s.Store.ReleaseClaim(pull)
	if errors.Is(err, db.ErrClosePending) {
		return s.finishClose(pull, logger)
	}
	if err != nil {
		logger.Err("releasing execution claim: %v", err)
		s.markUncertain(pull, logger)
	}
	return err
}

// finishClose runs deferred close cleanup under the held claim, then clears the
// pending close and releases the claim.
func (s *ExecutionCoordinator) finishClose(pull models.PullRequest, logger logging.SimpleLogging) error {
	cleanupErr := errors.New("close cleanup is not configured")
	if s.CloseCleanup != nil {
		cleanupErr = s.CloseCleanup(pull, logger)
	}
	if cleanupErr != nil {
		logger.Err("close cleanup failed and will not be retried; run atlantis unlock or use the locks page to release locks and discard plans: %v", cleanupErr)
	}
	if err := s.Store.FinishCloseCleanup(pull); err != nil {
		logger.Err("releasing execution claim after close cleanup: %v", err)
		s.markUncertain(pull, logger)
		return errors.Join(cleanupErr, err)
	}
	return cleanupErr
}

func (s *ExecutionCoordinator) markUncertain(pull models.PullRequest, logger logging.SimpleLogging) {
	if err := s.Store.MarkUncertain(pull); err != nil {
		logger.Err("recording uncertain execution: %v", err)
	}
}

// NextAPIPullNumber generates a candidate identity for a non-PR API invocation.
func (s *ExecutionCoordinator) NextAPIPullNumber() int {
	if s.newAPIPullNumber != nil {
		return s.newAPIPullNumber()
	}
	id := uuid.New()
	return negativePullNumber(binary.BigEndian.Uint64(id[:8]))
}

func negativePullNumber(random uint64) int {
	n := int(random & uint64(math.MaxInt))
	if n == 0 {
		n = 1
	}
	return -n
}

// RecoverAPIJob addresses existing API ownership by job UUID. It never enters
// fresh-request allocation, including when the invocation has a negative PR ID.
func (s *ExecutionCoordinator) RecoverAPIJob(id, actor string, logger logging.SimpleLogging) (models.PullRequest, func(), error) {
	finish := func() {}
	if s.Drainer != nil {
		if !s.Drainer.StartOp() {
			return models.PullRequest{}, nil, fmt.Errorf("server is shutting down")
		}
		finish = s.Drainer.OpDone
	}
	store, ok := s.Store.(interface {
		AcquireAPIJobUnlock(string, string, string, bool) (models.PullRequest, error)
	})
	if !ok {
		finish()
		return models.PullRequest{}, nil, fmt.Errorf("API job recovery is unavailable")
	}
	pull, err := store.AcquireAPIJobUnlock(id, "recovery:"+uuid.NewString(), actor, true)
	if err != nil {
		finish()
		return models.PullRequest{}, nil, err
	}
	logger.With("actor", actor, "job", id).Info("Accepted stopped-work attestation for API recovery")
	_ = s.attachRelease(pull, logger, finish)
	return pull, pull.Execution.Close, nil
}
