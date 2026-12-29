// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package db

import (
	"time"

	"github.com/runatlantis/atlantis/server/events/models"
)

// LogStore owns the byte-offset journal independently of job outcomes.
type LogStore interface {
	Log(string) (*models.LogStream, error)
	AppendLogChunk(string, []byte) error
	ReadLogJournal(jobID string, offset, limit int64) (*models.LogStream, []byte, error)
	// DeleteExpiredLogs removes the output of logs past their retention.
	DeleteExpiredLogs(time.Time, time.Duration) error
}
