-- Copyright 2026 The Atlantis Authors
-- SPDX-License-Identifier: Apache-2.0

-- +goose Up

-- An archive lives in content or in the artifact store under storage_key.
ALTER TABLE plan_artifacts ADD COLUMN storage_key TEXT NOT NULL DEFAULT '';
