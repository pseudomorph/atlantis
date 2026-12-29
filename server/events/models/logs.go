// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package models

import "time"

// LogStream describes one job's output journal.
type LogStream struct {
	JobID              string `gorm:"primaryKey;autoIncrement:false"`
	ByteLength         int64
	SealedAt           *time.Time
	Interrupted        bool
	RetentionStartedAt *time.Time
	DeletedAt          *time.Time
}
