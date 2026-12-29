// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"errors"
	"fmt"
	"time"

	"github.com/runatlantis/atlantis/server/core/db"
	"github.com/runatlantis/atlantis/server/events/models"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var _ db.LogStore = (*Store)(nil)

type logStream struct {
	models.LogStream `gorm:"embedded"`
}

func (logStream) TableName() string { return "job_logs" }

type logChunk struct {
	JobID       string `gorm:"primaryKey;autoIncrement:false"`
	StartOffset int64  `gorm:"primaryKey;autoIncrement:false"`
	Content     []byte
}

func (logChunk) TableName() string { return "job_log_chunks" }

// logReadLock holds the job_logs row while a reader takes its chunks. Retention
// updates that row before deleting chunks, so a reader either sees the full
// journal or waits and then sees the deletion marker. The SQLite dialector
// omits the clause; SQLite already serializes the writers.
var logReadLock = clause.Locking{Strength: clause.LockingStrengthShare}

func (s *Store) Log(id string) (*models.LogStream, error) {
	var row logStream
	err := s.db.Where("job_id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	return &row.LogStream, err
}

// AppendLogChunk stores content at the current end of the stream and advances
// the committed length in the same transaction.
func (s *Store) AppendLogChunk(id string, content []byte) error {
	if len(content) == 0 {
		return nil
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		if _, err := s.runningJob(tx, id); err != nil {
			return err
		}
		var stream logStream
		if err := tx.Clauses(rowLock).Where("job_id = ?", id).Take(&stream).Error; err != nil {
			return err
		}
		if stream.SealedAt != nil || stream.DeletedAt != nil {
			return fmt.Errorf("log stream is sealed")
		}
		length := int64(len(content))
		if length > int64(^uint64(0)>>1)-stream.ByteLength {
			return fmt.Errorf("invalid log append length")
		}
		if err := tx.Create(&logChunk{JobID: id, StartOffset: stream.ByteLength, Content: content}).Error; err != nil {
			return err
		}
		return tx.Model(&logStream{}).Where("job_id = ?", id).Update("byte_length", stream.ByteLength+length).Error
	})
}

// ReadLogJournal reads the stream row and bytes in one transaction that holds
// the job_logs row, so retention cannot delete chunks between the two queries.
func (s *Store) ReadLogJournal(id string, offset, limit int64) (*models.LogStream, []byte, error) {
	if offset < 0 || limit <= 0 {
		return nil, nil, fmt.Errorf("invalid log read range")
	}
	var stream logStream
	var data []byte
	err := s.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(logReadLock).Where("job_id = ?", id).Take(&stream).Error; err != nil {
			return err
		}
		if offset > stream.ByteLength {
			return fmt.Errorf("log offset exceeds committed output")
		}
		if stream.DeletedAt != nil || offset == stream.ByteLength {
			return nil
		}
		end := stream.ByteLength
		if limit < end-offset {
			end = offset + limit
		}
		var chunks []logChunk
		if err := tx.Raw(`SELECT
 CASE WHEN start_offset < @offset THEN @offset ELSE start_offset END AS start_offset,
 substr(content,
   CAST(CASE WHEN start_offset < @offset THEN @offset - start_offset + 1 ELSE 1 END AS INTEGER),
   CAST(@end - CASE WHEN start_offset < @offset THEN @offset ELSE start_offset END AS INTEGER)) AS content
 FROM job_log_chunks
 WHERE job_id = @job AND start_offset >= (
   SELECT COALESCE(MAX(start_offset), 0) FROM job_log_chunks WHERE job_id = @job AND start_offset <= @offset)
 AND start_offset < @end ORDER BY start_offset`, map[string]any{"offset": offset, "end": end, "job": id}).Scan(&chunks).Error; err != nil {
			return err
		}
		position := offset
		for _, chunk := range chunks {
			start := chunk.StartOffset
			chunkEnd := start + int64(len(chunk.Content))
			if start != position {
				return fmt.Errorf("log journal offsets are inconsistent")
			}
			if chunkEnd > end {
				chunkEnd = end
			}
			data = append(data, chunk.Content[position-start:chunkEnd-start]...)
			position = chunkEnd
		}
		return nil
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil, nil
	}
	return &stream.LogStream, data, err
}

func sealLog(tx *gorm.DB, id string, now time.Time, interrupted bool) error {
	return tx.Model(&logStream{}).Where("job_id = ? AND sealed_at IS NULL", id).Updates(map[string]any{"sealed_at": now, "interrupted": interrupted}).Error
}

func anchorLogRetention(tx *gorm.DB, pullID string) error {
	return tx.Exec(`UPDATE job_logs SET retention_started_at = (SELECT closed_at FROM pulls WHERE id = ?)
 WHERE retention_started_at IS NULL AND job_id IN (SELECT id FROM jobs WHERE pull_id = ?)`, pullID, pullID).Error
}

func expiringLogs(database *gorm.DB, cutoff time.Time) *gorm.DB {
	return database.Model(&logStream{}).
		Joins("JOIN jobs AS producer ON producer.id = job_logs.job_id").
		Where("job_logs.deleted_at IS NULL AND job_logs.sealed_at IS NOT NULL AND producer.state <> ?", "running").
		Where("job_logs.retention_started_at <= ?", cutoff).
		Where("NOT EXISTS (SELECT 1 FROM execution_claims WHERE pull_id = producer.pull_id)")
}

// DeleteExpiredLogs marks logs past their retention deleted and removes their
// chunks, one pull at a time so a failure on one pull does not block the rest.
func (s *Store) DeleteExpiredLogs(now time.Time, retention time.Duration) error {
	now = databaseTime(now)
	cutoff := now.Add(-retention)
	var pulls []string
	if err := expiringLogs(s.db, cutoff).Distinct("producer.pull_id").Order("producer.pull_id").Pluck("producer.pull_id", &pulls).Error; err != nil {
		return err
	}
	var failures error
	for _, pullID := range pulls {
		err := s.db.Transaction(func(tx *gorm.DB) error {
			if _, err := lockPull(tx, pullID); err != nil {
				return err
			}
			var ids []string
			if err := expiringLogs(tx, cutoff).Where("producer.pull_id = ?", pullID).Order("job_logs.job_id").Pluck("job_logs.job_id", &ids).Error; err != nil {
				return err
			}
			if len(ids) == 0 {
				return nil
			}
			if err := tx.Model(&logStream{}).Where("job_id IN (?)", ids).Update("deleted_at", now).Error; err != nil {
				return err
			}
			return tx.Where("job_id IN (?)", ids).Delete(&logChunk{}).Error
		})
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("expiring logs for pull %q: %w", pullID, err))
		}
	}
	return failures
}

func anchorFinishedLog(tx *gorm.DB, row job, now time.Time) error {
	var pull struct {
		Number   int
		ClosedAt *time.Time
	}
	if err := tx.Table("pulls").Where("id = ?", row.PullID).Take(&pull).Error; err != nil {
		return err
	}
	start := pull.ClosedAt
	if pull.Number < 0 {
		start = &now
	}
	if start == nil {
		return nil
	}
	return tx.Model(&logStream{}).Where("job_id = ? AND retention_started_at IS NULL", row.ID).Update("retention_started_at", *start).Error
}
