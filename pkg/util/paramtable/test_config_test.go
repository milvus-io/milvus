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

package paramtable

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/spf13/cast"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v2"
	yamlv3 "gopkg.in/yaml.v3"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRepositoryTestConfig(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "configs")
	t.Setenv("MILVUSCONF", dir)
	t.Setenv("MILVUS_ENABLE_TEST_CONFIG", "true")
	data, err := os.ReadFile(filepath.Join(dir, TestConfigFile))
	require.NoError(t, err)
	overrides, err := decodeRepositoryOverrides(data)
	require.NoError(t, err)

	// Use the same isolated baseline as the release configuration generator.
	defaults := loadReleaseDefaults(t)
	for key, value := range overrides {
		require.False(t, matchesReleaseDefault(t, defaults, key, fmt.Sprint(value)),
			"remove %q from %s: it already matches the release default", key, TestConfigFile)
	}

	// Local deployment files must not mask a stale target in the shared profile.
	base := NewBaseTable(Files([]string{"milvus.yaml", TestConfigFile}), SkipRemote(true), SkipEnv(true), Interval(0))
	t.Cleanup(base.Manager().Close)
	params := NewComponentParamForConfigGeneration(base)

	// With forced rebuilds DataCoord uses the target even when it is older
	// than the current engine. Keep downgrade tests in job-specific values.
	coord := &params.DataCoordCfg
	if target := coord.TargetScalarIndexVersion.GetAsInt32(); target != -1 && coord.ForceRebuildScalarSegmentIndex.GetAsBool() {
		require.GreaterOrEqual(t, target, common.CurrentScalarIndexEngineVersion,
			"shared test configuration must not force a scalar index downgrade")
	}
}

// Exercise the real startup file selection without local deployment overrides.
func TestSharedConfigStartup(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	for _, name := range []string{"milvus.yaml", TestConfigFile} {
		data, err := os.ReadFile(filepath.Join("..", "..", "..", "configs", name))
		require.NoError(t, err)
		require.NoError(t, root.WriteFile(name, data, 0o600))
	}
	t.Setenv("MILVUSCONF", dir)
	load := func() *ComponentParam {
		base := NewBaseTable(SkipRemote(true), SkipEnv(true), Interval(0))
		t.Cleanup(base.Manager().Close)
		return NewComponentParamForConfigGeneration(base)
	}

	const toggle = "MILVUS_ENABLE_TEST_CONFIG"
	t.Setenv(toggle, "")
	require.NoError(t, os.Unsetenv(toggle))
	defaults := loadReleaseDefaults(t)
	release := load()
	want, got := &defaults.DataCoordCfg, &release.DataCoordCfg
	require.Equal(t, want.TargetVecIndexVersion.GetAsInt32(), got.TargetVecIndexVersion.GetAsInt32())
	require.Equal(t, want.BumpSchemaVersionCompactionEnabled.GetAsBool(), got.BumpSchemaVersionCompactionEnabled.GetAsBool())
	require.Equal(t, defaults.CommonCfg.UseLoonFFI.GetAsBool(), release.CommonCfg.UseLoonFFI.GetAsBool())

	t.Setenv(toggle, "true")
	enabled := load()
	require.Equal(t, int32(11), enabled.DataCoordCfg.TargetVecIndexVersion.GetAsInt32())
	require.True(t, enabled.DataCoordCfg.BumpSchemaVersionCompactionEnabled.GetAsBool())
	require.True(t, enabled.CommonCfg.UseLoonFFI.GetAsBool())
}

// Run the actual repository check in a temporary tree so we can assert both
// success and failure without modifying the checked-in configuration.
func TestRepositoryTestConfigFiles(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "configs")
	workDir := filepath.Join(root, "pkg", "util", "paramtable")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.MkdirAll(workDir, 0o700))
	executable, err := os.Executable()
	require.NoError(t, err)

	const vortex = "dataNode: {storage: {format: vortex}}"
	for _, tc := range []struct {
		name, release, profile, wantErr string
	}{
		{"before promotion", "dataNode.storage.format: parquet", vortex, ""},
		{"stale after promotion", vortex, vortex, "already matches the release default"},
		{"removed after promotion", vortex, "# no overrides", ""},
		{"no vector target", "dataCoord.targetVecIndexVersion: 10", "dataCoord.targetVecIndexVersion: -1", ""},
		{"negative vector target", "dataCoord.targetVecIndexVersion: 10", "dataCoord.targetVecIndexVersion: -2", "must be -1 or non-negative"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, "milvus.yaml"), []byte(tc.release), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, TestConfigFile), []byte(tc.profile), 0o600))
			cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestRepositoryTestConfig$") // #nosec G204 -- Re-exec this test binary with a fixed filter.
			cmd.Dir = workDir
			output, err := cmd.CombinedOutput()
			if tc.wantErr == "" {
				require.NoError(t, err, "%s", output)
				return
			}
			require.Error(t, err)
			require.Contains(t, string(output), tc.wantErr)
		})
	}
}

func loadReleaseDefaults(t *testing.T) *ComponentParam {
	t.Helper()
	base, err := LoadRequiredYAML("milvus.yaml")
	require.NoError(t, err)
	t.Cleanup(base.Manager().Close)
	return NewComponentParamForConfigGeneration(base)
}

// Validate each override before comparing it using the parameter's value type.
func matchesReleaseDefault(t *testing.T, defaults *ComponentParam, key, raw string) bool {
	t.Helper()
	require.True(t, isConfigRegistered(defaults.baseTable.Manager(), key), "unknown setting %q", key)
	name := config.FormatKey(key)
	switch name {
	case config.FormatKey(defaults.LogCfg.Level.Key):
		require.Contains(t, []string{"trace", "debug", "info", "warn", "error", "panic", "fatal"}, strings.ToLower(raw), key)
		return strings.EqualFold(raw, defaults.LogCfg.Level.GetValue())
	case config.FormatKey(defaults.DataNodeCfg.StorageFormat.Key):
		require.Contains(t, []string{specutil.FormatParquet, specutil.FormatVortex}, raw, key)
		return raw == defaults.DataNodeCfg.StorageFormat.GetValue()
	}

	coord := &defaults.DataCoordCfg
	for _, item := range []*ParamItem{
		&defaults.CommonCfg.UseLoonFFI,
		&coord.ForceRebuildScalarSegmentIndex,
		&coord.BumpSchemaVersionCompactionEnabled,
		&coord.EnableAutoCompaction,
	} {
		if name == config.FormatKey(item.Key) {
			value, err := strconv.ParseBool(raw)
			require.NoError(t, err, key)
			return value == item.GetAsBool()
		}
	}
	for _, item := range []*ParamItem{&coord.TargetVecIndexVersion, &coord.TargetScalarIndexVersion} {
		if name == config.FormatKey(item.Key) {
			version, err := strconv.ParseInt(raw, 10, 32)
			require.NoError(t, err, key)
			// QueryNode checks the vector range against the linked index engine.
			require.GreaterOrEqual(t, version, int64(-1), "%s must be -1 or non-negative", key)
			if item == &coord.TargetScalarIndexVersion && version != -1 {
				require.GreaterOrEqual(t, version, int64(common.MinimalScalarIndexEngineVersion), key)
				require.LessOrEqual(t, version, int64(common.MaximumScalarIndexEngineVersion), key)
			}
			return version == item.GetAsInt64()
		}
	}
	t.Fatalf("add a value check for shared test setting %q in matchesReleaseDefault", key)
	return false
}

func TestSharedOverrideReleaseDefaults(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	t.Setenv("MILVUS_ENABLE_TEST_CONFIG", "true")
	for name, data := range map[string]string{
		"milvus.yaml":  "dataCoord: {targetVecIndexVersion: 10}\nlog: {level: warn}",
		TestConfigFile: "dataCoord: {targetVecIndexVersion: 11}",
		"user.yaml":    "log: {level: debug}",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600))
	}
	defaults := loadReleaseDefaults(t)
	require.True(t, matchesReleaseDefault(t, defaults, "dataCoord.targetVecIndexVersion", "010"))
	require.False(t, matchesReleaseDefault(t, defaults, "dataCoord.targetVecIndexVersion", "11"))
	require.True(t, matchesReleaseDefault(t, defaults, "log.level", "WARN"))
	require.False(t, matchesReleaseDefault(t, defaults, "log.level", "debug"))

	// Keys omitted from milvus.yaml use their built-in defaults.
	item := &defaults.CommonCfg.UseLoonFFI
	require.True(t, matchesReleaseDefault(t, defaults, item.Key, strings.ToUpper(item.DefaultValue)))
	require.False(t, matchesReleaseDefault(t, defaults, item.Key, strconv.FormatBool(!item.GetAsBool())))
}

// Check the authored document before the deployment decoder can discard duplicate
// keys or trailing documents. Runtime files keep the usual deployment semantics.
func decodeRepositoryOverrides(data []byte) (map[string]any, error) {
	decoder := yamlv3.NewDecoder(bytes.NewReader(data))
	var doc, trailing yamlv3.Node
	if err := decoder.Decode(&doc); err != nil {
		if err == io.EOF {
			return nil, nil
		}
		return nil, err
	}
	switch err := decoder.Decode(&trailing); err {
	case nil:
		return nil, fmt.Errorf("expected a single YAML document")
	case io.EOF:
	default:
		return nil, err
	}
	root := doc.Content[0]
	if root.Kind == yamlv3.ScalarNode && root.Tag == "!!null" && root.Value == "" && root.Style == 0 && root.Anchor == "" {
		return nil, nil // A document marker with no content.
	}
	if root.Kind != yamlv3.MappingNode {
		return nil, fmt.Errorf("expected a configuration mapping at line %d", root.Line)
	}
	if err := validateRepositoryYAMLNode(root, true); err != nil {
		return nil, err
	}

	var values map[string]any
	if err := yaml.Unmarshal(data, &values); err != nil {
		return nil, err
	}
	overrides := make(map[string]any)
	seen := typeutil.NewSet[string]()
	for key, value := range values {
		if err := collectRepositoryOverride(key, value, overrides, seen); err != nil {
			return nil, err
		}
	}
	return overrides, nil
}

func collectRepositoryOverride(key string, value any, overrides map[string]any, seen typeutil.Set[string]) error {
	if children, ok := value.(map[any]any); ok {
		if len(children) == 0 {
			return fmt.Errorf("empty configuration section %q", key)
		}
		names := typeutil.NewSet[string]()
		for child, item := range children {
			name := cast.ToString(child)
			if names.Contain(name) {
				return fmt.Errorf("multiple YAML keys resolve to %q under %q", name, key)
			}
			names.Insert(name)
			if err := collectRepositoryOverride(key+"."+name, item, overrides, seen); err != nil {
				return err
			}
		}
		return nil
	}
	identity := config.FormatKey(key)
	if seen.Contain(identity) {
		return fmt.Errorf("conflicting configuration key %q", key)
	}
	seen.Insert(identity)
	overrides[key] = value
	return nil
}

func validateRepositoryYAMLNode(node *yamlv3.Node, topLevel bool) error {
	if node.Style&yamlv3.TaggedStyle != 0 && strings.HasPrefix(node.Tag, "!!") {
		kind := yamlv3.ScalarNode
		switch node.Tag {
		case "!!map", "!!set":
			kind = yamlv3.MappingNode
		case "!!seq", "!!omap", "!!pairs":
			kind = yamlv3.SequenceNode
		}
		if node.Kind != kind {
			return fmt.Errorf("YAML tag %s does not match the node kind at line %d", node.Tag, node.Line)
		}
	}

	var keys typeutil.Set[string]
	if node.Kind == yamlv3.MappingNode {
		keys = typeutil.NewSet[string]()
	}
	for i, child := range node.Content {
		// Walk definitions once. The deployment decoder validates merge sources
		// and resolves aliases when it reads the original document.
		if err := validateRepositoryYAMLNode(child, false); err != nil {
			return err
		}
		if keys == nil || i%2 != 0 {
			continue
		}
		key, err := repositoryYAMLKey(child, topLevel)
		if err != nil {
			return err
		}
		if keys.Contain(key) {
			return fmt.Errorf("duplicate configuration key at line %d", child.Line)
		}
		keys.Insert(key)
	}
	return nil
}

func repositoryYAMLKey(node *yamlv3.Node, topLevel bool) (string, error) {
	key := node
	if key.Kind == yamlv3.AliasNode {
		key = key.Alias
	}
	if key.Kind != yamlv3.ScalarNode {
		return "", fmt.Errorf("expected a scalar configuration key at line %d", node.Line)
	}
	if key.Tag == "!!str" && (topLevel || key.Style != 0) {
		return key.Value, nil
	}

	// A top-level map has string keys. Nested maps resolve scalar types before
	// flattening. Use that decoder to check the spelling of keys such as on and 01.
	encoded, err := yamlv3.Marshal(key)
	if err != nil {
		return "", err
	}
	var value any
	if err := yaml.Unmarshal(encoded, &value); err != nil {
		return "", err
	}
	name := key.Value
	switch decoded := value.(type) {
	case string:
		name = decoded // Includes decoded binary strings.
	case nil:
		name = ""
	}
	if !topLevel && (value == nil || cast.ToString(value) != name) {
		return "", fmt.Errorf("quote the configuration key at line %d to preserve its spelling", node.Line)
	}
	return name, nil
}

func TestRepositoryOverrideYAML(t *testing.T) {
	for _, data := range []string{
		"log: {level: debug, level: warn}",
		"log.level: warn\nlog: {level: debug}",
		"log: {level: debug}\n---\nlog: {level: warn}",
		"null",
		"log: !!seq {level: debug}",
		"proxy: {accessLog: {formatters: {01: {format: value}}}}",
		"proxy.accessLog.formatters: {<<: {1: {format: inherited}}, '1': {format: explicit}}",
	} {
		_, err := decodeRepositoryOverrides([]byte(data))
		require.Error(t, err, data)
	}
	for _, data := range []string{"", "# no overrides", "---\n", "{}"} {
		overrides, err := decodeRepositoryOverrides([]byte(data))
		require.NoError(t, err)
		require.Empty(t, overrides)
	}
	overrides, err := decodeRepositoryOverrides([]byte("log: {<<: {level: info}, level: debug}\nfeature: !!bool yes"))
	require.NoError(t, err)
	require.Equal(t, map[string]any{"log.level": "debug", "feature": true}, overrides)
}
