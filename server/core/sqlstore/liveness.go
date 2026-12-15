// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"
)

const (
	// ClaimHeartbeatInterval is how often a server refreshes the claims it holds.
	ClaimHeartbeatInterval = 15 * time.Second
	// ClaimExpiry is how long an active claim may go without a heartbeat before
	// the sweep marks it uncertain. It spans several missed heartbeats so that a
	// slow transaction or a busy database does not expire a live claim.
	ClaimExpiry = 2 * time.Minute
	// Leave time for both refresh and expiry before the next heartbeat.
	claimDatabaseTimeout = ClaimHeartbeatInterval / 3
)

// InstanceID identifies this server process in the claims, jobs and recovery
// audits it writes. Each process that opens the store gets a new ID.
func (s *Store) InstanceID() string { return s.instance }

// claimExpired reports whether an active claim's heartbeat is older than the expiry.
func claimExpired(claim executionClaim, now time.Time, expiry time.Duration) bool {
	return claim.State == "active" && claim.HeartbeatAt.Before(now.Add(-expiry))
}

// TrackClaim keeps an admitted owner eligible for heartbeats while it is in
// use. The caller must stop tracking when work ends, even if the final write fails.
func (s *Store) TrackClaim(owner string) func() {
	s.claimMu.Lock()
	if s.liveClaims == nil {
		s.liveClaims = make(map[string]struct{})
	}
	s.liveClaims[owner] = struct{}{}
	s.claimMu.Unlock()
	return func() {
		s.claimMu.Lock()
		delete(s.liveClaims, owner)
		s.claimMu.Unlock()
	}
}

// RefreshClaimHeartbeats refreshes only active claims with live work in this
// process. A sweep or recovery can change a claim without it being revived.
func (s *Store) RefreshClaimHeartbeats() (int64, error) {
	s.claimMu.Lock()
	owners := slices.Collect(maps.Keys(s.liveClaims))
	s.claimMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), claimDatabaseTimeout)
	defer cancel()
	database := s.db.WithContext(ctx)
	// Idle servers also check connectivity because they sweep peer claims.
	now, err := databaseNow(database)
	if err != nil {
		return 0, err
	}
	var count int64
	for batch := range slices.Chunk(owners, 500) {
		result := database.Model(&executionClaim{}).Where("server_instance_id = ? AND state = ? AND owner IN ?", s.instance, "active", batch).Update("heartbeat_at", now)
		if result.Error != nil {
			return count, result.Error
		}
		count += result.RowsAffected
	}
	return count, nil
}

// ExpiredClaim identifies a claim the sweep committed as uncertain.
type ExpiredClaim struct {
	Repo             string
	PullNumber       int
	PullURL          string
	Command          string
	ServerInstanceID string
	HeartbeatAt      time.Time
}

// ExpireClaims marks active claims whose heartbeat is older than the expiry
// uncertain and seals their open logs as interrupted. It never transfers a
// claim: an expired claim requires the audited stopped-work recovery, because a
// missing heartbeat does not prove that Terraform children stopped.
// It returns every committed transition, including when a later one fails.
func (s *Store) ExpireClaims() ([]ExpiredClaim, error) {
	ctx, cancel := context.WithTimeout(context.Background(), claimDatabaseTimeout)
	defer cancel()
	database := s.db.WithContext(ctx)
	now, err := databaseNow(database)
	if err != nil {
		return nil, err
	}
	var candidates []struct {
		PullID, Owner, Repo, PullURL string
		PullNumber                   int
	}
	if err := database.Table("execution_claims").
		Select("execution_claims.pull_id, execution_claims.owner, repositories.full_name AS repo, pulls.number AS pull_number, pulls.url AS pull_url").
		Joins("JOIN pulls ON pulls.id = execution_claims.pull_id JOIN repositories ON repositories.id = pulls.repository_id").
		Where("execution_claims.state = ? AND execution_claims.heartbeat_at < ?", "active", now.Add(-s.claimExpiry)).
		Order("execution_claims.pull_id").Find(&candidates).Error; err != nil {
		return nil, err
	}
	var expired []ExpiredClaim
	for _, candidate := range candidates {
		var swept *ExpiredClaim
		err := database.Transaction(func(tx *gorm.DB) error {
			claim, err := lockClaim(tx, candidate.PullID)
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			now, err := databaseNow(tx)
			if err != nil {
				return err
			}
			// A heartbeat or release may have landed before the lock was taken.
			if claim.Owner != candidate.Owner || !claimExpired(claim, now, s.claimExpiry) {
				return nil
			}
			if err := expireClaim(tx, claim, now); err != nil {
				return err
			}
			swept = &ExpiredClaim{
				Repo:             candidate.Repo,
				PullNumber:       candidate.PullNumber,
				PullURL:          candidate.PullURL,
				Command:          claim.CommandName,
				ServerInstanceID: claim.ServerInstanceID,
				HeartbeatAt:      claim.HeartbeatAt,
			}
			return nil
		})
		if err != nil {
			return expired, fmt.Errorf("expiring execution claim: %w", err)
		}
		if swept != nil {
			expired = append(expired, *swept)
		}
	}
	return expired, nil
}

// expireClaim runs with the claim locked and marks it uncertain, sealing the
// owner's open logs as interrupted.
func expireClaim(tx *gorm.DB, claim executionClaim, now time.Time) error {
	result := tx.Model(&executionClaim{}).Where("pull_id = ? AND owner = ? AND state = ?", claim.PullID, claim.Owner, "active").Update("state", "uncertain")
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("execution claim changed while expiring")
	}
	return tx.Model(&logStream{}).Where("sealed_at IS NULL AND job_id IN (?)", tx.Model(&job{}).Select("id").Where("pull_id = ? AND owner = ?", claim.PullID, claim.Owner)).
		Updates(map[string]any{"sealed_at": now, "interrupted": true}).Error
}
