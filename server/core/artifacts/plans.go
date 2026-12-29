// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package artifacts

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
)

// PlanArtifact is one project's completed plan. The ZIP archive is in Content
// when the database holds it, or in the store under StorageKey.
// PlanHash is empty when the workflow wrote no plan file to the archive.
type PlanArtifact struct {
	Directory, ProjectName, Workspace string
	Revision, BaseBranch, BaseCommit  string
	BuiltInPlan                       bool
	PlanHash                          string
	PlanJobID, ArchiveHash            string
	Content                           []byte
	StorageKey                        string
}

// PlanRecords stores saved plans.
type PlanRecords interface {
	SavePlanArtifact(models.PullRequest, models.Project, string, PlanArtifact) error
	PlanArtifact(models.PullRequest, models.Project, string) (*PlanArtifact, error)
	PendingPlanArtifacts(models.Repo, int, *models.PullRequest) ([]PlanArtifact, error)
	DiscardPlansForReplan(models.Repo, int) error
	DeletePlanArtifact(models.Repo, int, models.Project, string) error
}

// PlanService saves completed plans for durable storage. Workflow steps still
// read and write local files. The project runner saves the plan at the end of
// the plan stage and restores it before apply.
type PlanService struct {
	Records PlanRecords
	// Store holds new archives outside the database. Nil keeps them in the
	// database.
	Store Store
}

// Save captures only the producing job's artifact directory.
func (s *PlanService) Save(ctx command.ProjectContext, planPath, hash string) error {
	dir, name := filepath.Dir(planPath), filepath.Base(planPath)
	content, err := packArtifacts(dir, name, hash)
	if err != nil {
		return err
	}
	artifact := PlanArtifact{
		Revision: ctx.Pull.HeadCommit, BaseBranch: ctx.Pull.BaseBranch, BaseCommit: ctx.PlanBaseCommit,
		BuiltInPlan: ctx.BuiltInPlan, PlanJobID: ctx.JobID,
		PlanHash: hash, Content: content, ArchiveHash: sha256Hex(content),
	}
	if s.Store == nil {
		return s.Records.SavePlanArtifact(ctx.Pull, ctxProject(ctx), ctx.Workspace, artifact)
	}
	// The object goes first, so a row never names a missing archive.
	artifact.StorageKey, artifact.Content = planKey(ctx.JobID), nil
	if err := s.Store.Put(artifact.StorageKey, content); err != nil {
		return err
	}
	if err := s.Records.SavePlanArtifact(ctx.Pull, ctxProject(ctx), ctx.Workspace, artifact); err != nil {
		// CleanupJob removes the object if this delete fails.
		if deleteErr := s.Store.Delete(artifact.StorageKey); deleteErr != nil {
			ctx.Log.Warn("deleting plan archive after a failed save: %s", deleteErr)
		}
		return err
	}
	return nil
}

// Load returns the project's saved plan with its archive, or nil when there
// is none. RestorePlan checks the archive against the recorded hash.
func (s *PlanService) Load(ctx command.ProjectContext) (*PlanArtifact, error) {
	artifact, err := s.Records.PlanArtifact(ctx.Pull, ctxProject(ctx), ctx.Workspace)
	if err != nil || artifact == nil || artifact.StorageKey == "" {
		return artifact, err
	}
	if s.Store == nil {
		return nil, errors.New("the saved plan is in an artifact store that is no longer configured; run `atlantis plan` again")
	}
	artifact.Content, err = s.Store.Get(artifact.StorageKey)
	if err != nil {
		return nil, err
	}
	return artifact, nil
}

// RestorePlan replaces the local artifact directory with the saved plan. A nil
// artifact means no plan is saved, which leaves the directory empty.
func RestorePlan(ctx command.ProjectContext, artifact *PlanArtifact, planPath string) error {
	dir, name := filepath.Dir(planPath), filepath.Base(planPath)
	if ctx.ArtifactsDir == "" || dir != ctx.ArtifactsDir {
		return errors.New("unexpected plan directory")
	}
	// A new checkout can hold a committed file or symlink at this path.
	// RemoveAll deletes a symlink without following it.
	if artifact == nil {
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
		// Custom apply steps can still write here, for example to $SHOWFILE.
		return os.Mkdir(dir, 0700)
	}
	if artifact.Revision != ctx.Pull.HeadCommit || artifact.BaseBranch != ctx.Pull.BaseBranch {
		return errors.New("saved plan is from another commit; run `atlantis plan` again")
	}
	if sha256Hex(artifact.Content) != artifact.ArchiveHash {
		return errors.New("saved archive does not match its recorded hash; run `atlantis plan` again")
	}
	project := filepath.Dir(dir)
	stage, err := os.MkdirTemp(project, ".atlantis-restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	if err := unpackArtifacts(artifact.Content, stage); err != nil {
		return fmt.Errorf("restoring plan artifacts: %w", err)
	}
	if artifact.PlanHash != "" {
		plan, err := readPlanFile(stage, name)
		if err != nil {
			return err
		}
		if sha256Hex(plan) != artifact.PlanHash {
			return errors.New("saved plan does not match its recorded hash; run `atlantis plan` again")
		}
	}
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return os.Rename(stage, dir)
}

// Discard deletes the project's saved plan. Local files are left in place.
func (s *PlanService) Discard(ctx command.ProjectContext) error {
	repo := ctx.Pull.BaseRepo
	repo.Execution = ctx.Pull.Execution
	return s.Records.DeletePlanArtifact(repo, ctx.Pull.Num, ctxProject(ctx), ctx.Workspace)
}

func ctxProject(ctx command.ProjectContext) models.Project {
	return models.NewProject(ctx.BaseRepo.FullName, ctx.RepoRelDir, ctx.ProjectName)
}

func sha256Hex(content []byte) string {
	digest := sha256.Sum256(content)
	return hex.EncodeToString(digest[:])
}

func readPlanFile(dir, name string) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if info.Size() > maxArchiveBytes {
		return nil, errors.New("plan exceeds archive size limit")
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q is not a regular file", name)
	}
	return root.ReadFile(name)
}
