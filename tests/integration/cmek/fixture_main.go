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

//go:build test && dynamic

package cmek

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const fixturePluginEnv = "MILVUS_CMEK_FIXTURE_DIR"

var (
	fixtureGoPluginPath     string
	fixtureGoPluginRacePath string
	fixtureCppPluginPath    string
)

// RunFixtureTestMain installs the cipher configuration inherited by MiniCluster processes.
func RunFixtureTestMain(m *testing.M) int {
	repoRoot, err := resolveRepoRoot(".")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := ensureEC2MetadataDisabled(); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fixtureDir := os.Getenv(fixturePluginEnv)
	if fixtureDir == "" {
		fixtureDir = filepath.Join(repoRoot, "bin", "cmek-fixtures")
	}
	fixtureGoPluginPath, fixtureGoPluginRacePath, fixtureCppPluginPath, err = fixturePluginPaths(fixtureDir)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	tmpDir, err := os.MkdirTemp("", "milvus-cmek-fixture-")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	if err := configureFixtureConfig(tmpDir, repoRoot, fixtureGoPluginPath, fixtureCppPluginPath); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if _, err := os.Stat(filepath.Join(os.Getenv("MILVUSCONF"), "hook.yaml")); err != nil { //nolint:gosec // MILVUSCONF is the test-owned fixture directory.
		_, _ = fmt.Fprintln(os.Stderr, "fixture hook config is not visible:", err)
		return 1
	}
	return m.Run()
}

func resolveRepoRoot(start string) (string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	for {
		module, modErr := os.Stat(filepath.Join(dir, "go.mod"))
		config, configErr := os.Stat(filepath.Join(dir, "configs", "milvus.yaml"))
		if modErr == nil && configErr == nil && module.Mode().IsRegular() && config.Mode().IsRegular() {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", merr.Wrapf(os.ErrNotExist, "no ancestor of %s contains go.mod and configs/milvus.yaml", start)
		}
		dir = parent
	}
}

func ensureEC2MetadataDisabled() error {
	const key = "AWS_EC2_METADATA_DISABLED"
	if _, ok := os.LookupEnv(key); ok {
		return nil
	}
	return os.Setenv(key, "true")
}

func configureFixtureConfig(tmpDir, repoRoot, goPluginPath, cppPluginPath string) error {
	configDir := filepath.Join(tmpDir, "configs")
	if err := os.Mkdir(configDir, 0o755); err != nil {
		return merr.Wrap(err, "create fixture config directory")
	}

	for _, configFile := range []string{"milvus.yaml", "glog.conf"} {
		defaultConfig, err := os.ReadFile(filepath.Join(repoRoot, "configs", configFile))
		if err != nil {
			return merr.Wrapf(err, "read default %s", configFile)
		}
		if err := os.WriteFile(filepath.Join(configDir, configFile), defaultConfig, 0o600); err != nil { //nolint:gosec // configFile is selected from a fixed test-owned list.
			return merr.Wrapf(err, "write fixture %s", configFile)
		}
	}

	hookConfig := fmt.Sprintf("cipherPlugin:\n  soPathGo: %q\n  soPathCpp: %q\n", goPluginPath, cppPluginPath)
	if err := os.WriteFile(filepath.Join(configDir, "hook.yaml"), []byte(hookConfig), 0o600); err != nil {
		return merr.Wrap(err, "write fixture hook config")
	}
	return os.Setenv("MILVUSCONF", configDir)
}

func fixturePluginPaths(directory string) (string, string, string, error) {
	goPlugin := filepath.Join(directory, "libGoCipherPlugin.so")
	goRacePlugin := filepath.Join(directory, "libGoCipherPluginRace.so")
	cppPlugin := filepath.Join(directory, "libCipherPlugin.so")
	for _, artifact := range []string{goPlugin, goRacePlugin, cppPlugin} {
		info, err := os.Stat(artifact) //nolint:gosec // The path selects test-only artifacts built by the repository target.
		if err != nil {
			return "", "", "", merr.Wrapf(err, "CMEK fixture artifact %s is unavailable; run make build-cmek-fixtures", artifact)
		}
		if !info.Mode().IsRegular() {
			return "", "", "", merr.WrapErrServiceInternalMsg("CMEK fixture artifact %s is not a regular file; run make build-cmek-fixtures", artifact)
		}
	}
	return goPlugin, goRacePlugin, cppPlugin, nil
}
