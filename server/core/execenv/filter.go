// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package execenv

import (
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
)

// Filter lists server-only environment variables by name.
type Filter []string

// Excludes reports whether a variable is reserved for the server.
func (f Filter) Excludes(name string) bool {
	return slices.ContainsFunc(f, func(excluded string) bool {
		return name == excluded || (runtime.GOOS == "windows" && strings.EqualFold(name, excluded))
	})
}

// Apply removes the listed variables from the complete child environment.
// A nil environment means the child would inherit the server environment.
func (f Filter) Apply(env []string) []string {
	if len(f) == 0 {
		return env
	}
	if env == nil {
		env = os.Environ()
	}
	return slices.DeleteFunc(slices.Clone(env), func(entry string) bool {
		name, _, _ := strings.Cut(entry, "=")
		return f.Excludes(name)
	})
}

// Set filters a command's environment once the command is configured.
func (f Filter) Set(cmd *exec.Cmd) {
	if len(f) != 0 {
		cmd.Env = f.Apply(cmd.Environ())
	}
}
