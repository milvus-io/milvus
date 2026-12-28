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

package cmek

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { os.Exit(RunFixtureTestMain(m)) }

func TestFixturePluginPathsUseBuiltArtifactDirectory(t *testing.T) {
	directory := t.TempDir()
	for _, name := range []string{
		"libGoCipherPlugin.so",
		"libGoCipherPluginRace.so",
		"libCipherPlugin.so",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(directory, name), []byte("fixture"), 0o600))
	}

	goPlugin, racePlugin, cppPlugin, err := fixturePluginPaths(directory)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(directory, "libGoCipherPlugin.so"), goPlugin)
	require.Equal(t, filepath.Join(directory, "libGoCipherPluginRace.so"), racePlugin)
	require.Equal(t, filepath.Join(directory, "libCipherPlugin.so"), cppPlugin)
}

func TestFixtureResolveRepoRoot(t *testing.T) {
	root := t.TempDir()
	nested := filepath.Join(root, "tests", "integration", "cmek", "propagation_import")
	require.NoError(t, os.MkdirAll(nested, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(nested, "go.mod"), nil, 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(root, "configs"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "configs", "milvus.yaml"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "go.mod"), nil, 0o600))
	got, err := resolveRepoRoot(nested)
	require.NoError(t, err)
	require.Equal(t, root, got)

	// TMPDIR can itself be inside a checkout. Start at the filesystem root
	// to exercise exhaustion without discovering the real repository.
	_, err = resolveRepoRoot(filepath.VolumeName(root) + string(filepath.Separator))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFixtureEnsureEC2MetadataDisabled(t *testing.T) {
	const key = "AWS_EC2_METADATA_DISABLED"
	t.Run("unset", func(t *testing.T) {
		t.Setenv(key, "")
		require.NoError(t, os.Unsetenv(key))
		require.NoError(t, ensureEC2MetadataDisabled())
		require.Equal(t, "true", os.Getenv(key))
	})
	for _, value := range []string{"false", ""} {
		t.Run("explicit_"+value, func(t *testing.T) {
			t.Setenv(key, value)
			require.NoError(t, ensureEC2MetadataDisabled())
			got, ok := os.LookupEnv(key)
			require.True(t, ok)
			require.Equal(t, value, got)
		})
	}
}
