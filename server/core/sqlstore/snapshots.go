// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/runatlantis/atlantis/server/core/db"
	"github.com/runatlantis/atlantis/server/events/models"
	"gorm.io/gorm"
)

var _ db.SnapshotStore = (*Store)(nil)

type planSnapshot struct {
	JobID                  string `gorm:"primaryKey"`
	Manifest               string
	Size                   int64
	SHA256                 string
	CreatedAt              time.Time
	Ready, Deleted, Purged bool
	UnreferencedAt         *time.Time
}

func (planSnapshot) TableName() string { return "plan_snapshots" }

func decodeSnapshot(row planSnapshot) (models.PlanSnapshot, error) {
	result := models.PlanSnapshot{JobID: row.JobID, Size: row.Size, SHA256: row.SHA256, CreatedAt: row.CreatedAt}
	err := json.Unmarshal([]byte(row.Manifest), &result.Manifest)
	if err == nil {
		err = result.Manifest.Validate()
	}
	return result, err
}

// BeginSnapshot reserves the producer identity before its single write starts.
func (s *Store) BeginSnapshot(want models.PlanSnapshot) error {
	if err := want.Manifest.Validate(); err != nil {
		return err
	}
	manifest, err := json.Marshal(want.Manifest)
	if err != nil {
		return err
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		j, err := s.artifactJob(tx, want.JobID)
		if err != nil {
			return err
		}
		if j.Kind != models.CommandJob || j.Command != "plan" {
			return fmt.Errorf("only plan jobs can publish snapshots")
		}
		if _, hasPlan := want.Manifest.File("plan"); j.ManagedPlan && !hasPlan {
			return fmt.Errorf("managed plan snapshot is missing its plan file")
		}
		created := databaseTime(want.CreatedAt)
		if want.CreatedAt.IsZero() {
			created, err = databaseNow(tx)
			if err != nil {
				return err
			}
		}
		return tx.Create(&planSnapshot{JobID: want.JobID, Manifest: string(manifest), CreatedAt: created}).Error
	})
}

// CommitSnapshot publishes only the reserved manifest while its producer owns execution.
func (s *Store) CommitSnapshot(want models.PlanSnapshot) error {
	if err := want.Manifest.Validate(); err != nil {
		return err
	}
	hash, err := hex.DecodeString(want.SHA256)
	if err != nil || len(hash) != 32 || want.Size <= 0 {
		return fmt.Errorf("invalid plan snapshot content metadata")
	}
	manifest, err := json.Marshal(want.Manifest)
	if err != nil {
		return err
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		if _, err := s.artifactJob(tx, want.JobID); err != nil {
			return err
		}
		result := tx.Model(&planSnapshot{}).Where("job_id = ? AND manifest = ? AND ready = ? AND deleted = ?", want.JobID, string(manifest), false, false).Updates(map[string]any{"size": want.Size, "sha256": want.SHA256, "ready": true})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return fmt.Errorf("snapshot publication intent is missing, changed, or already committed")
		}
		return nil
	})
}

func (s *Store) Snapshot(id string) (*models.PlanSnapshot, error) {
	var row planSnapshot
	err := s.db.Where("job_id = ? AND ready = ? AND deleted = ?", id, true, false).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result, err := decodeSnapshot(row)
	return &result, err
}

// InputSnapshot follows the immutable producer selected when the consumer was admitted.
func (s *Store) InputSnapshot(id string) (*models.PlanSnapshot, error) {
	var row planSnapshot
	producer := s.db.Model(&planBinding{}).Select("plan_job_id").Where("job_id = ?", id)
	err := s.db.Where("job_id IN (?) AND ready = ? AND deleted = ?", producer, true, false).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	result, err := decodeSnapshot(row)
	return &result, err
}

// expiringSnapshots selects work before taking pull locks and rechecks the same
// conditions while holding the producer's pull lock.
func expiringSnapshots(database *gorm.DB, cutoff time.Time) *gorm.DB {
	return database.Model(&planSnapshot{}).
		Joins("JOIN jobs AS producer ON producer.id = plan_snapshots.job_id").
		Where("plan_snapshots.purged = ? AND producer.state <> ?", false, "running").
		Where("(plan_snapshots.deleted = ? OR plan_snapshots.unreferenced_at IS NULL OR plan_snapshots.unreferenced_at <= ?)", true, cutoff).
		Where("NOT EXISTS (SELECT 1 FROM execution_claims WHERE pull_id = producer.pull_id)").
		Where("NOT EXISTS (SELECT 1 FROM pending_plans WHERE job_id = producer.id)").
		Where("(NOT plan_snapshots.ready OR NOT EXISTS (SELECT 1 FROM plan_bindings JOIN jobs AS consumer ON consumer.id = plan_bindings.job_id WHERE plan_bindings.plan_job_id = producer.id AND consumer.state = ?))", "running")
}

// ExpiredSnapshots preserves selected plans and every running or uncertain consumer.
func (s *Store) ExpiredSnapshots(now time.Time, ttl time.Duration) ([]models.PlanSnapshot, error) {
	now = databaseTime(now)
	cutoff := now.Add(-ttl)
	var pulls []string
	if err := expiringSnapshots(s.db, cutoff).Distinct("producer.pull_id").Order("producer.pull_id").Pluck("producer.pull_id", &pulls).Error; err != nil {
		return nil, err
	}
	var expired []models.PlanSnapshot
	var failures error
	for _, pullID := range pulls {
		var marked []models.PlanSnapshot
		err := s.db.Transaction(func(tx *gorm.DB) error {
			if _, err := lockPull(tx, pullID); err != nil {
				return err
			}
			var eligible []planSnapshot
			if err := expiringSnapshots(tx, cutoff).Where("producer.pull_id = ?", pullID).Order("plan_snapshots.job_id").Find(&eligible).Error; err != nil {
				return err
			}
			for _, snapshot := range eligible {
				if !snapshot.Deleted {
					deleteNow := snapshot.UnreferencedAt != nil || ttl <= 0
					updates := map[string]any{"deleted": deleteNow}
					if snapshot.UnreferencedAt == nil {
						updates["unreferenced_at"] = now
					}
					if err := tx.Model(&planSnapshot{}).Where("job_id = ?", snapshot.JobID).Updates(updates).Error; err != nil {
						return err
					}
					if !deleteNow {
						continue
					}
				}
				decoded, err := decodeSnapshot(snapshot)
				if err != nil {
					return err
				}
				marked = append(marked, decoded)
			}
			return nil
		})
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("expiring snapshots for pull %q: %w", pullID, err))
			continue
		}
		expired = append(expired, marked...)
	}
	return expired, failures
}

func (s *Store) MarkSnapshotPurged(id string) error {
	return s.db.Model(&planSnapshot{}).Where("job_id = ? AND deleted = ?", id, true).Update("purged", true).Error
}

// ReferencedSnapshots reads quiescence before references. Snapshot rows are never
// deleted, so every reservation committed before the ID read is listed, and an
// uncommitted one belongs to a job the running count already saw. Reading IDs
// first would miss a producer that started and finished between the reads.
func (s *Store) ReferencedSnapshots() (map[string]bool, bool, error) {
	var active, running int64
	if err := s.db.Model(&executionClaim{}).Count(&active).Error; err != nil {
		return nil, false, err
	}
	if err := s.db.Model(&job{}).Where("state = ?", "running").Count(&running).Error; err != nil {
		return nil, false, err
	}
	var ids []string
	if err := s.db.Model(&planSnapshot{}).Pluck("job_id", &ids).Error; err != nil {
		return nil, false, err
	}
	refs := make(map[string]bool, len(ids))
	for _, id := range ids {
		refs[id] = true
	}
	return refs, active == 0 && running == 0, nil
}
