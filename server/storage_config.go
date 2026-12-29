// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// defaultLogRetention is how long job logs are kept when storage.retention.logs is unset.
const defaultLogRetention = 7 * 24 * time.Hour

// StorageConfig is the structured storage section of the server config file.
type StorageConfig struct {
	Database  StorageDatabaseConfig  `mapstructure:"database"`
	Artifacts StorageArtifactsConfig `mapstructure:"artifacts"`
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

// StorageArtifactsConfig selects where new plan archives are stored. The
// database always holds their records.
type StorageArtifactsConfig struct {
	// Type is database (the default), directory, or s3.
	Type string `mapstructure:"type"`
	// Directory is an absolute path. Several servers must share it.
	Directory string          `mapstructure:"directory"`
	S3        StorageS3Config `mapstructure:"s3"`
}

// StorageS3Config selects an S3-compatible bucket. Credentials come from the
// AWS SDK default chain.
type StorageS3Config struct {
	Bucket         string `mapstructure:"bucket"`
	Region         string `mapstructure:"region"`
	Prefix         string `mapstructure:"prefix"`
	Endpoint       string `mapstructure:"endpoint"`
	ForcePathStyle bool   `mapstructure:"force_path_style"`
}

func (c StorageArtifactsConfig) validate() error {
	hasS3 := c.S3 != (StorageS3Config{})
	switch c.Type {
	case "", "database":
		if c.Directory != "" || hasS3 {
			return fmt.Errorf("storage.artifacts: database does not accept directory or s3 settings")
		}
	case "directory":
		if hasS3 {
			return fmt.Errorf("storage.artifacts: directory does not accept s3 settings")
		}
		if !filepath.IsAbs(c.Directory) {
			return fmt.Errorf("storage.artifacts.directory must be an absolute path")
		}
	case "s3":
		if c.Directory != "" {
			return fmt.Errorf("storage.artifacts: s3 does not accept directory")
		}
		if c.S3.Bucket == "" || c.S3.Region == "" {
			return fmt.Errorf("storage.artifacts.s3 requires bucket and region")
		}
	default:
		return fmt.Errorf("storage.artifacts.type must be database, directory, or s3")
	}
	return nil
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
	if err := c.Artifacts.validate(); err != nil {
		return err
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
