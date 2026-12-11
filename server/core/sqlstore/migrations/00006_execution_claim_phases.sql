-- Copyright 2026 The Atlantis Authors
-- SPDX-License-Identifier: Apache-2.0

-- +goose Up
ALTER TABLE execution_claims ADD COLUMN command_name TEXT NOT NULL DEFAULT '';
ALTER TABLE execution_claims ADD COLUMN phase TEXT NOT NULL DEFAULT '';
