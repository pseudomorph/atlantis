// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"time"
)

// defaultLogRetention is how long job logs are kept when storage.retention.logs is unset.
const defaultLogRetention = 7 * 24 * time.Hour

// StorageConfig is the structured storage section of the server config file.
type StorageConfig struct {
	Database  StorageDatabaseConfig  `mapstructure:"database"`
	Retention StorageRetentionConfig `mapstructure:"retention"`
}

// StorageDatabaseConfig selects the database that owns application records.
type StorageDatabaseConfig struct {
	Type string `mapstructure:"type"`
}

// StorageRetentionConfig sets how long finished records are kept.
type StorageRetentionConfig struct {
	// Logs is measured from PR closure, or completion for jobs without a PR.
	Logs string `mapstructure:"logs"`
}

// Validate rejects unsupported or conflicting storage settings.
func (c StorageConfig) Validate() error {
	if c.Database.Type != "sqlite" {
		return fmt.Errorf("storage.database.type must be sqlite")
	}
	_, err := c.LogRetention()
	return err
}

// LogRetention returns how long job logs are kept.
func (c StorageConfig) LogRetention() (time.Duration, error) {
	if c.Retention.Logs == "" {
		return defaultLogRetention, nil
	}
	retention, err := time.ParseDuration(c.Retention.Logs)
	if err != nil || retention <= 0 {
		return 0, fmt.Errorf("storage.retention.logs must be a positive duration")
	}
	return retention, nil
}
