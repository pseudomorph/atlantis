// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"slices"
	"time"

	"github.com/runatlantis/atlantis/server/core/artifacts"
	"github.com/runatlantis/atlantis/server/core/logs"
	"github.com/runatlantis/atlantis/server/core/sqlstore"
	"github.com/runatlantis/atlantis/server/events"
	"github.com/runatlantis/atlantis/server/jobs"
	"github.com/runatlantis/atlantis/server/logging"
)

// storageRuntime holds the services built on the durable store.
type storageRuntime struct {
	Store               *sqlstore.Store
	Execution           *events.ExecutionCoordinator
	Artifacts           *artifacts.Service
	Jobs                *jobs.Service
	Logs                *logs.Service
	logs, planArtifacts time.Duration
}

func newStorageRuntime(store *sqlstore.Store, config UserConfig) (*storageRuntime, error) {
	var raw artifacts.Store
	var blobs artifacts.SnapshotBackend
	var err error
	switch config.Storage.Artifacts.Type {
	case "", "database":
		blobs = sqlstore.BlobStore{Store: store}
	case "filesystem":
		raw, err = artifacts.NewFilesystem(config.Storage.ArtifactDirectory(config.DataDir))
	}
	if err != nil {
		return nil, fmt.Errorf("opening artifact storage: %w", err)
	}
	// Running output always goes to the database journal. An object store, when
	// configured, receives one write-once archive per sealed log under logs/v1,
	// outside the snapshot namespace that orphan collection sweeps.
	journal := &logs.Service{Records: store, Archive: raw}
	if raw != nil {
		blobs = artifacts.ObjectSnapshots{Store: raw}
	}
	if blobs == nil {
		return nil, fmt.Errorf("unsupported artifact storage type %q", config.Storage.Artifacts.Type)
	}
	// A previous server can leave Terraform children running.
	if err = store.MarkPreviousExecutionsUncertain(); err != nil {
		_ = blobs.Close()
		return nil, err
	}
	logRetention, planArtifacts, err := config.Storage.Durations()
	if err != nil {
		_ = blobs.Close()
		return nil, err
	}
	files := &artifacts.Service{Records: store, Blobs: blobs, WorkflowFiles: slices.Clone(config.Storage.WorkflowFiles)}
	return &storageRuntime{
		Store:         store,
		Execution:     &events.ExecutionCoordinator{Store: store},
		Artifacts:     files,
		Jobs:          &jobs.Service{Store: store, Logs: journal},
		Logs:          journal,
		logs:          logRetention,
		planArtifacts: planArtifacts,
	}, nil
}

// Heartbeat refreshes the claims this server instance holds, then marks claims
// whose heartbeat has expired uncertain. With SQLite the process lock already
// made earlier claims uncertain at startup, so the sweep only finds claims whose
// own refresh stopped.
func (s *storageRuntime) Heartbeat(logger logging.SimpleLogging) func() {
	return func() {
		if _, err := s.Store.RefreshClaimHeartbeats(); err != nil {
			logger.Err("refreshing execution claim heartbeats: %v", err)
		}
		expired, err := s.Store.ExpireClaims()
		if err != nil {
			logger.Err("sweeping expired execution claims: %v", err)
		}
		if expired > 0 {
			logger.Warn("marked %d expired execution claims uncertain, verify stopped work and recover with unlock --confirm-stopped", expired)
		}
	}
}

// Maintain archives sealed logs and expires logs and plan artifacts past their retention.
func (s *storageRuntime) Maintain(logger logging.SimpleLogging) func() {
	return func() {
		now, err := s.Store.Now()
		if err != nil {
			logger.Err("reading retention clock: %v", err)
			return
		}
		if err := s.Logs.ArchiveSealed(); err != nil {
			logger.Err("archiving completed job output: %v", err)
		}
		if err := s.Logs.Collect(now, s.logs); err != nil {
			logger.Err("collecting expired job output: %v", err)
		}
		if err := s.Artifacts.Collect(now, s.planArtifacts); err != nil {
			logger.Err("collecting expired artifacts: %v", err)
		}
	}
}
