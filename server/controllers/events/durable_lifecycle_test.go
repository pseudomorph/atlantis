// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package events_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	. "github.com/petergtz/pegomock/v4"
	events_controllers "github.com/runatlantis/atlantis/server/controllers/events"
	"github.com/runatlantis/atlantis/server/core/locking"
	"github.com/runatlantis/atlantis/server/core/sqlstore"
	"github.com/runatlantis/atlantis/server/events"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/events/vcs/bitbucketserver"
	vcsmocks "github.com/runatlantis/atlantis/server/events/vcs/mocks"
	"github.com/runatlantis/atlantis/server/logging"
	"github.com/runatlantis/atlantis/server/metrics/metricstest"
	. "github.com/runatlantis/atlantis/testing"
)

type missingBitbucketPull struct {
	calls int
}

func (m *missingBitbucketPull) GetLivePullIdentity(command.ProjectContext) (models.PullRequest, error) {
	m.calls++
	return models.PullRequest{}, errors.New("pull request lookup returned 404")
}

func TestSignedBitbucketDeletionReleasesLocksAfterExecution(t *testing.T) {
	RegisterMockTestingT(t)
	dataDir := t.TempDir()
	store, err := sqlstore.OpenServer(dataDir)
	Ok(t, err)
	t.Cleanup(func() { Ok(t, store.Close()) })
	logger := logging.NewNoopLogger(t)
	allowlist, err := events.NewRepoAllowlistChecker("*")
	Ok(t, err)
	reader := &missingBitbucketPull{}
	cleaner := &events.PullClosedExecutor{
		Executions: store, Database: store, Locker: locking.NewClient(store),
		WorkingDir: &events.FileWorkspace{DataDir: dataDir}, VCSClient: vcsmocks.NewMockClient(),
	}
	controller := events_controllers.VCSEventsController{
		Parser: &events.EventParser{
			BitbucketUser: "bb-user", BitbucketToken: "bb-token", BitbucketServerURL: "https://bbserver.com",
		},
		Logger: logger, Scope: metricstest.NewLoggingScope(t, logger, "null"),
		SupportedVCSHosts: []models.VCSHostType{models.BitbucketServer}, RepoAllowlistChecker: allowlist,
		BitbucketWebhookSecret: secret, PullReopener: store, LivePullHeadFetcher: reader, PullCleaner: cleaner,
	}
	body, err := os.ReadFile(filepath.Join("testdata", "bb-server-pull-deleted-event.json"))
	Ok(t, err)
	pull, repo, _, _, err := controller.Parser.ParseBitbucketServerPullEvent(body)
	Ok(t, err)
	pull.Execution = &models.Execution{Owner: "running-command"}
	Ok(t, store.AcquireClaim(pull, pull.ExecutionOwner()))
	project := models.NewProject(repo.FullName, ".", "")
	acquired, _, err := store.TryLock(models.ProjectLock{Pull: pull, Project: project, Workspace: "default"})
	Ok(t, err)
	Assert(t, acquired, "expected the original PR to hold the project lock")

	post := func(payload []byte) *httptest.ResponseRecorder {
		mac := hmac.New(sha256.New, secret)
		_, err := mac.Write(payload)
		Ok(t, err)
		request := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(payload))
		request.Header.Set("X-Event-Key", bitbucketserver.PullDeletedHeader)
		request.Header.Set("X-Request-ID", "deletion-event")
		request.Header.Set("X-Hub-Signature", fmt.Sprintf("sha256=%x", mac.Sum(nil)))
		w := httptest.NewRecorder()
		controller.Post(w, request)
		return w
	}
	// A signed non-deletion cannot become terminal by changing its header.
	mismatched := bytes.Replace(body, []byte(`"eventKey":"pr:deleted"`), []byte(`"eventKey":"pr:declined"`), 1)
	ResponseContains(t, post(mismatched), http.StatusServiceUnavailable, "pull request lookup returned 404")
	Equals(t, 1, reader.calls)
	pending, err := store.PendingLifecycleChecks()
	Ok(t, err)
	Equals(t, 1, len(pending))

	ResponseContains(t, post(body), http.StatusOK, "Pull request deletion recorded for cleanup")
	Equals(t, 1, reader.calls)
	// A live lookup that started before the delete must not reopen the PR.
	Ok(t, store.ResolveLifecycleCheck(pending[0], models.OpenPullState))
	pending, err = store.PendingLifecycleChecks()
	Ok(t, err)
	Equals(t, 0, len(pending))
	ready, err := store.ClosedPullsReady()
	Ok(t, err)
	Equals(t, 0, len(ready))

	other := pull
	other.Num++
	other.Execution = &models.Execution{Owner: "another-command"}
	Ok(t, store.AcquireClaim(other, other.ExecutionOwner()))
	acquired, _, err = store.TryLock(models.ProjectLock{Pull: other, Project: project, Workspace: "default"})
	Ok(t, err)
	Assert(t, !acquired, "project lock was released while the deleted PR still owned execution")

	Ok(t, store.ReleaseClaim(pull))
	ready, err = store.ClosedPullsReady()
	Ok(t, err)
	Equals(t, 1, len(ready))
	Ok(t, cleaner.CleanUpPull(logger, repo, ready[0]))
	ErrContains(t, "pull request is closed", store.AcquireClaim(pull, "unexpected-reopen"))
	acquired, _, err = store.TryLock(models.ProjectLock{Pull: other, Project: project, Workspace: "default"})
	Ok(t, err)
	Assert(t, acquired, "another PR should acquire the project lock after deferred cleanup")
}
