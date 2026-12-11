// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"fmt"

	"github.com/runatlantis/atlantis/server/events/models"
	"gorm.io/gorm"
)

// QueueLifecycleCheck persists an unverified closure instead of losing it when
// the VCS API is unavailable. Admission stays blocked until verification succeeds.
func (s *Store) QueueLifecycleCheck(p models.PullRequest) error {
	return s.db.Transaction(func(tx *gorm.DB) error {
		row, err := savePull(tx, p)
		if err != nil {
			return err
		}
		// Admission counts pending checks under this lock.
		if _, err := lockPull(tx, row.ID); err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO pending_pull_lifecycles(pull_id, generation) VALUES (?, 1)
          ON CONFLICT(pull_id) DO UPDATE SET generation = pending_pull_lifecycles.generation + 1`, row.ID).Error
	})
}

func (s *Store) PendingLifecycleChecks() ([]models.PullRequest, error) {
	var rows []struct {
		PullID     string
		Generation int64
	}
	if err := s.db.Table("pending_pull_lifecycles").Find(&rows).Error; err != nil {
		return nil, err
	}
	var out []models.PullRequest
	for _, row := range rows {
		p, err := loadPull(s.db, row.PullID)
		if err != nil {
			return nil, err
		}
		p.LifecycleGeneration = row.Generation
		out = append(out, p)
	}
	return out, nil
}

// CloseDeletedPull records a provider-confirmed deletion and supersedes any
// pending verification. The normal closed-pull worker releases its locks.
func (s *Store) CloseDeletedPull(p models.PullRequest) error {
	p.State = models.ClosedPullState
	return s.db.Transaction(func(tx *gorm.DB) error {
		row, err := savePull(tx, p)
		if err != nil {
			return err
		}
		if _, err := lockPull(tx, row.ID); err != nil {
			return err
		}
		if err := recordPullClosure(tx, row.ID); err != nil {
			return err
		}
		return tx.Exec("DELETE FROM pending_pull_lifecycles WHERE pull_id = ?", row.ID).Error
	})
}

// ResolveLifecycleCheck applies a live VCS result only to the generation it
// verified. A terminal deletion can remove that generation while VCS is queried.
func (s *Store) ResolveLifecycleCheck(p models.PullRequest, state models.PullRequestState) error {
	if p.LifecycleGeneration == 0 {
		return fmt.Errorf("lifecycle verification generation is missing")
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		row, err := lockPull(tx, pullIDs(tx, p.BaseRepo, p.Num))
		if err != nil {
			return err
		}
		result := tx.Exec("DELETE FROM pending_pull_lifecycles WHERE pull_id = ? AND generation = ?", row.ID, p.LifecycleGeneration)
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		if state == models.ClosedPullState {
			return recordPullClosure(tx, row.ID)
		}
		return tx.Model(&pull{}).Where("id = ? AND closed = ?", row.ID, true).Update("reopen_requested", true).Error
	})
}
