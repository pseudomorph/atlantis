// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package planstore_test

import (
	"testing"

	"github.com/runatlantis/atlantis/server/core/planstore"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
)

type legacyRecorder struct{ calls []string }

func (r *legacyRecorder) Save(command.ProjectContext, string) error   { return nil }
func (r *legacyRecorder) Load(command.ProjectContext, string) error   { return nil }
func (r *legacyRecorder) Remove(command.ProjectContext, string) error { return nil }
func (r *legacyRecorder) ListWorkspaces(owner, repo string, _ int) ([]string, error) {
	r.calls = append(r.calls, "list "+owner+" "+repo)
	return nil, nil
}
func (r *legacyRecorder) RestorePlans(_, owner, repo string, _ int) error {
	r.calls = append(r.calls, "restore "+owner+" "+repo)
	return nil
}
func (r *legacyRecorder) DeleteForPull(owner, repo string, _ int) error {
	r.calls = append(r.calls, "delete "+owner+" "+repo)
	return nil
}
func (r *legacyRecorder) DeletePlanForProject(owner, repo string, _ int, _, _, _ string) error {
	r.calls = append(r.calls, "delete-project "+owner+" "+repo)
	return nil
}

type scopedRecorder struct {
	legacyRecorder
	repos []models.Repo
}

func (r *scopedRecorder) DeleteForPullInRepo(repo models.Repo, _ int) error {
	r.repos = append(r.repos, repo)
	return nil
}
func (r *scopedRecorder) DeletePlanForProjectInRepo(repo models.Repo, _ int, _, _, _ string) error {
	r.repos = append(r.repos, repo)
	return nil
}

func callAll(t *testing.T, s planstore.PlanStore, repo models.Repo) {
	Ok(t, planstore.DeleteForPullInRepo(s, repo, 1))
	Ok(t, planstore.DeletePlanForProjectInRepo(s, repo, 1, "default", ".", ""))
}

// Legacy stores keep receiving owner and name exactly as before.
func TestRepoScopedHelpersFallBackToLegacyMethods(t *testing.T) {
	store := &legacyRecorder{}
	callAll(t, store, models.Repo{FullName: "group/sub/repo", Owner: "group/sub", Name: "repo"})
	Equals(t, []string{"delete group/sub repo", "delete-project group/sub repo"}, store.calls)
}

func TestRepoScopedHelpersPreferRepositoryIdentity(t *testing.T) {
	store := &scopedRecorder{}
	repo := models.Repo{FullName: "org/repo", Owner: "org", Name: "repo", VCSHost: models.VCSHost{Hostname: "git.example", Type: models.Gitlab}}
	callAll(t, store, repo)
	Equals(t, 0, len(store.calls))
	Equals(t, []models.Repo{repo, repo}, store.repos)
}
