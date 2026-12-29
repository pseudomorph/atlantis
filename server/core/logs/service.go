// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

// Package logs streams job output through the database journal.
package logs

import (
	"fmt"
	"time"

	"github.com/runatlantis/atlantis/server/core/db"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/logging"
)

const readBatch int64 = 1024 * 1024

// Service appends running output to the byte-offset journal in Records and
// reads it back by offset.
type Service struct {
	Records db.LogStore
}

func (s *Service) Info(id string) (*models.LogStream, error) { return s.Records.Log(id) }

func (s *Service) Append(id string, data []byte) error {
	return s.Records.AppendLogChunk(id, data)
}

// ReadAfter returns committed bytes after offset.
func (s *Service) ReadAfter(id string, offset int64) ([]byte, int64, error) {
	stream, data, err := s.Records.ReadLogJournal(id, offset, readBatch)
	if err != nil || stream == nil {
		return nil, offset, err
	}
	if stream.DeletedAt != nil || offset == stream.ByteLength {
		return nil, offset, nil
	}
	length := min(readBatch, stream.ByteLength-offset)
	if int64(len(data)) != length {
		return nil, offset, fmt.Errorf("log data differs from committed length")
	}
	return data, offset + length, nil
}

func (s *Service) ReadAll(id string) ([]byte, error) {
	var all []byte
	var offset int64
	for {
		data, next, err := s.ReadAfter(id, offset)
		if err != nil {
			return nil, err
		}
		all = append(all, data...)
		if next == offset {
			return all, nil
		}
		offset = next
	}
}

// RetentionJob deletes the output of logs past their retention. It runs on
// the scheduled executor.
type RetentionJob struct {
	Records   db.LogStore
	Now       func() (time.Time, error)
	Retention time.Duration
	Logger    logging.SimpleLogging
}

func (j *RetentionJob) Run() {
	now, err := j.Now()
	if err != nil {
		j.Logger.Err("reading retention clock: %v", err)
		return
	}
	if err := j.Records.DeleteExpiredLogs(now, j.Retention); err != nil {
		j.Logger.Err("deleting expired job output: %v", err)
	}
}
