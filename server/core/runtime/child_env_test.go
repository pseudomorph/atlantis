// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package runtime_test

import (
	"testing"

	"github.com/hashicorp/go-version"
	. "github.com/petergtz/pegomock/v4"
	"github.com/runatlantis/atlantis/server/core/execenv"
	"github.com/runatlantis/atlantis/server/core/runtime"
	runtimemodels "github.com/runatlantis/atlantis/server/core/runtime/models"
	"github.com/runatlantis/atlantis/server/core/terraform"
	tfclientmocks "github.com/runatlantis/atlantis/server/core/terraform/tfclient/mocks"
	"github.com/runatlantis/atlantis/server/events/command"
	"github.com/runatlantis/atlantis/server/events/models"
	"github.com/runatlantis/atlantis/server/logging"
	. "github.com/runatlantis/atlantis/testing"
)

func TestWorkflowChildEnvExcludesServerCredential(t *testing.T) {
	t.Setenv("ATLANTIS_TEST_CHILD_DSN", "test-dsn")
	t.Setenv("ATLANTIS_TEST_CHILD_DSN_OTHER", "preserved")
	childEnv := execenv.Filter{"ATLANTIS_TEST_CHILD_DSN"}
	checkEnv := `test -z "${ATLANTIS_TEST_CHILD_DSN+x}" && test "$ATLANTIS_TEST_CHILD_DSN_OTHER" = preserved`
	log := logging.NewNoopLogger(t)
	dir := t.TempDir()
	hookCtx := models.WorkflowHookCommandContext{Log: log, SuppressJobOutput: true}
	customEnv := map[string]string{"ATLANTIS_TEST_CHILD_DSN": "workflow override"}

	t.Run("run step", func(t *testing.T) {
		RegisterMockTestingT(t)
		tf := tfclientmocks.NewMockClient()
		When(tf.EnsureVersion(Any[logging.SimpleLogging](), Any[terraform.Distribution](), Any[*version.Version]())).ThenReturn(nil)
		runner := runtime.RunStepRunner{
			ChildEnv:              childEnv,
			TerraformExecutor:     tf,
			DefaultTFDistribution: terraform.NewDistributionTerraformWithDownloader(nil),
			DefaultTFVersion:      version.Must(version.NewVersion("1.2.3")),
		}
		_, err := runner.Run(command.ProjectContext{Log: log, Workspace: "default"}, nil, checkEnv, dir, customEnv, false, nil, nil)
		Ok(t, err)
	})
	t.Run("restored init", func(t *testing.T) {
		t.Setenv("ATLANTIS_TEST_CHILD_DSN", "upgrade")
		executor := &restoredInitExecutor{}
		runner := runtime.InitStepRunner{
			ChildEnv:              childEnv,
			TerraformExecutor:     executor,
			DefaultTFDistribution: terraform.NewDistributionTerraformWithDownloader(nil),
			DefaultTFVersion:      version.Must(version.NewVersion("1.2.3")),
		}
		ctx := command.ProjectContext{Log: log, Workspace: "default", RestoredDataDirectory: ".terraform"}
		// Expanding the server credential here would make restored init reject -upgrade.
		_, err := runner.Run(ctx, []string{"-${ATLANTIS_TEST_CHILD_DSN}"}, dir, nil)
		Ok(t, err)
		Equals(t, 1, executor.calls)
	})

	t.Run("pre-workflow hook", func(t *testing.T) {
		runner := runtime.DefaultPreWorkflowHookRunner{ChildEnv: childEnv}
		_, _, err := runner.Run(hookCtx, checkEnv, "sh", "-c", dir)
		Ok(t, err)
	})
	t.Run("post-workflow hook", func(t *testing.T) {
		runner := runtime.DefaultPostWorkflowHookRunner{ChildEnv: childEnv}
		_, _, err := runner.Run(hookCtx, checkEnv, "sh", "-c", dir)
		Ok(t, err)
	})
	t.Run("policy command", func(t *testing.T) {
		runner := runtimemodels.LocalExec{ChildEnv: childEnv}
		_, err := runner.CombinedOutput([]string{"sh", "-c", checkEnv}, customEnv, dir)
		Ok(t, err)
	})
}
