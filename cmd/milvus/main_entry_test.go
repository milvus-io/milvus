// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package milvus

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/cmd/roles"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
)

// Main must return normally on too few arguments, taking the usage branch
// rather than panicking or exiting. That is the contract a distribution's own
// main relies on.
func TestMainWithoutSubcommandReturns(t *testing.T) {
	Main([]string{"milvus"})
}

// Main must leave the caller's argument vector as it found it: a distribution
// may keep using its own os.Args after the call.
func TestMainDoesNotModifyCallerArgs(t *testing.T) {
	args := []string{"milvus", "unknown-command"}
	want := append([]string(nil), args...)
	Main(args)
	assert.Equal(t, want, args)
}

// The one in-place change Main used to make - deleting the subprocess marker -
// now lives in a pure helper, so it is tested here without exec'ing a
// subprocess: the marker is stripped from a copy, and the caller's vector is
// returned untouched.
func TestSubprocessArgsStripsTheMarker(t *testing.T) {
	args := []string{"milvus", "--run-with-subprocess", "run", "--config", "x"}
	want := append([]string(nil), args...)

	subArgs, ok := subprocessArgs(args)
	assert.True(t, ok)
	assert.Equal(t, []string{"milvus", "run", "--config", "x"}, subArgs)
	assert.Equal(t, want, args, "the caller's vector must be untouched")
}

func TestSubprocessArgsWithoutTheMarker(t *testing.T) {
	args := []string{"milvus", "run"}
	subArgs, ok := subprocessArgs(args)
	assert.False(t, ok)
	assert.Equal(t, args, subArgs, "no marker means no strip")
}

func TestMainSubprocessHelper(t *testing.T) {
	code := os.Getenv("MILVUS_TEST_MAIN_CHILD_EXIT")
	if code == "" {
		return
	}
	exitCode, err := strconv.Atoi(code)
	require.NoError(t, err)
	os.Exit(exitCode)
}

func TestMainSubprocessReturnsAndPreservesArgs(t *testing.T) {
	for _, exitCode := range []int{0, 1} {
		t.Run(strconv.Itoa(exitCode), func(t *testing.T) {
			t.Setenv("MILVUS_TEST_MAIN_CHILD_EXIT", strconv.Itoa(exitCode))
			// The child is only a test helper; it owns no coordinator sessions.
			sessions := mockey.Mock(sessionutil.GetSessions).Return([]string{"test-child"}).Build()
			defer sessions.UnPatch()
			cleaned := false
			cleanup := mockey.Mock(CleanSession).To(func(_ string, _ []string, suffixes []string) error {
				assert.Equal(t, []string{"test-child"}, suffixes)
				cleaned = true
				if exitCode != 0 {
					return context.Canceled
				}
				return nil
			}).Build()
			defer cleanup.UnPatch()
			args := []string{os.Args[0], "-test.run=^TestMainSubprocessHelper$", "-test.count=1", "--run-with-subprocess"}
			want := append([]string(nil), args...)
			Main(args)
			assert.True(t, cleaned)
			assert.Equal(t, want, args)
		})
	}
}

func TestSupervisedRunPropagatesStartupFailureAfterCleanup(t *testing.T) {
	child := filepath.Join(t.TempDir(), "milvus")
	require.NoError(t, os.WriteFile(child, []byte("#!/bin/sh\nexit 1\n"), 0o700)) // #nosec G306 -- The temporary test child must be executable.
	// A failed startup has not registered a session yet.
	sessions := mockey.Mock(sessionutil.GetSessions).Return([]string(nil)).Build()
	defer sessions.UnPatch()
	cleaned := false
	cleanup := mockey.Mock(CleanSession).To(func(_ string, _ []string, suffixes []string) error {
		assert.Empty(t, suffixes)
		cleaned = true
		return nil
	}).Build()
	defer cleanup.UnPatch()

	assert.Equal(t, 1, runMain([]string{child, "run", "standalone", "--run-with-subprocess"}))
	assert.True(t, cleaned)
}

func TestRunMainPropagatesStartupErrorAndEmbeddedIgnoresIt(t *testing.T) {
	runtimeDir := t.TempDir()
	dirMock := mockey.Mock(createRuntimeDir).Return(runtimeDir).Build()
	defer dirMock.UnPatch()

	var runErr error
	rolesMock := mockey.Mock((*roles.MilvusRoles).Run).To(func(_ *roles.MilvusRoles) error {
		return runErr
	}).Build()
	defer rolesMock.UnPatch()

	runErr = errors.New("synthetic startup failure")
	assert.Equal(t, 1, runMain([]string{"milvus", "run", "standalone"}))
	// Embedded entry point must not exit on startup failure.
	assert.NotPanics(t, func() {
		RunMilvus([]string{"milvus", "run", "embedded"})
	})

	runErr = nil
	assert.Equal(t, 0, runMain([]string{"milvus", "run", "standalone"}))
}
