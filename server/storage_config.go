// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"os"
	"strings"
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
// The PostgreSQL connection string never appears in the config file: it is read
// from the named environment variable or file.
type StorageDatabaseConfig struct {
	Type string `mapstructure:"type"`
	// ConnectionStringEnv names the environment variable holding the PostgreSQL connection string.
	ConnectionStringEnv string `mapstructure:"connection_string_env"`
	// ConnectionStringFile is a file whose contents are the PostgreSQL connection string.
	ConnectionStringFile string `mapstructure:"connection_string_file"`
}

// ConnectionString reads the PostgreSQL connection string from its environment
// variable or file.
func (c StorageDatabaseConfig) ConnectionString() (string, error) {
	var value string
	switch {
	case c.ConnectionStringEnv != "":
		value = os.Getenv(c.ConnectionStringEnv)
		if strings.TrimSpace(value) == "" {
			return "", fmt.Errorf("storage.database.connection_string_env: environment variable %q is empty", c.ConnectionStringEnv)
		}
	case c.ConnectionStringFile != "":
		contents, err := os.ReadFile(c.ConnectionStringFile)
		if err != nil {
			return "", fmt.Errorf("reading storage.database.connection_string_file: %w", err)
		}
		value = string(contents)
		if strings.TrimSpace(value) == "" {
			return "", fmt.Errorf("storage.database.connection_string_file %q is empty", c.ConnectionStringFile)
		}
	default:
		return "", fmt.Errorf("storage.database: postgres requires connection_string_env or connection_string_file")
	}
	return strings.TrimSpace(value), nil
}

// StorageRetentionConfig sets how long finished records are kept.
type StorageRetentionConfig struct {
	// Logs is measured from PR closure, or completion for jobs without a PR.
	Logs string `mapstructure:"logs"`
}

// Validate rejects unsupported or conflicting storage settings.
func (c StorageConfig) Validate() error {
	hasEnv, hasFile := c.Database.ConnectionStringEnv != "", c.Database.ConnectionStringFile != ""
	switch c.Database.Type {
	case "sqlite":
		if hasEnv || hasFile {
			return fmt.Errorf("storage.database: sqlite does not accept a connection string")
		}
	case "postgres":
		if hasEnv == hasFile {
			return fmt.Errorf("storage.database: postgres requires exactly one of connection_string_env or connection_string_file")
		}
	default:
		return fmt.Errorf("storage.database.type must be sqlite or postgres")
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
