// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"slices"
	"time"

	"github.com/runatlantis/atlantis/server/core/artifacts"
	"github.com/runatlantis/atlantis/server/core/sqlstore"
	"github.com/runatlantis/atlantis/server/events"
	"github.com/runatlantis/atlantis/server/jobs"
	"github.com/runatlantis/atlantis/server/logging"
)

// storageRuntime holds the services built on the durable store.
type storageRuntime struct {
	Store         *sqlstore.Store
	Execution     *events.ExecutionCoordinator
	Artifacts     *artifacts.Service
	Jobs          *jobs.Service
	planArtifacts time.Duration
}

func newStorageRuntime(store *sqlstore.Store, config UserConfig) (*storageRuntime, error) {
	planArtifacts, err := config.Storage.PlanArtifactRetention()
	if err != nil {
		return nil, err
	}
	var blobs artifacts.SnapshotBackend
	switch config.Storage.Artifacts.Type {
	case "", "database":
		blobs = sqlstore.BlobStore{Store: store}
	case "filesystem":
		raw, err := artifacts.NewFilesystem(config.Storage.ArtifactDirectory(config.DataDir))
		if err != nil {
			return nil, fmt.Errorf("opening artifact storage: %w", err)
		}
		blobs = artifacts.ObjectSnapshots{Store: raw}
	default:
		return nil, fmt.Errorf("unsupported artifact storage type %q", config.Storage.Artifacts.Type)
	}
	// A previous server can leave Terraform children running.
	if err := store.MarkPreviousExecutionsUncertain(); err != nil {
		_ = blobs.Close()
		return nil, err
	}
	return &storageRuntime{
		Store:         store,
		Execution:     &events.ExecutionCoordinator{Store: store},
		Artifacts:     &artifacts.Service{Records: store, Blobs: blobs, WorkflowFiles: slices.Clone(config.Storage.WorkflowFiles)},
		Jobs:          &jobs.Service{Store: store},
		planArtifacts: planArtifacts,
	}, nil
}

// Maintain expires plan artifacts past their retention.
func (s *storageRuntime) Maintain(logger logging.SimpleLogging) func() {
	return func() {
		now, err := s.Store.Now()
		if err != nil {
			logger.Err("reading retention clock: %v", err)
			return
		}
		if err := s.Artifacts.Collect(now, s.planArtifacts); err != nil {
			logger.Err("collecting expired artifacts: %v", err)
		}
	}
}
