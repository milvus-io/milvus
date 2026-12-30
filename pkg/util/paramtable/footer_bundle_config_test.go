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
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
)

const (
	footerBundleWriteEnabledKey = "common.storage.footerBundle.writeEnabled"
	footerBundleReadEnabledKey  = "common.storage.footerBundle.readEnabled"
)

// findCommonParamItemByKey locates a ParamItem under ComponentParam.CommonCfg
// strictly by its plain config key string, without coupling to Go field names.
func findCommonParamItemByKey(params *ComponentParam, key string) *ParamItem {
	want := config.FormatKey(key)
	v := reflect.ValueOf(&params.CommonCfg).Elem()
	paramItemType := reflect.TypeOf(ParamItem{})
	for i := 0; i < v.NumField(); i++ {
		field := v.Field(i)
		if field.Type() == paramItemType && field.CanAddr() {
			item := field.Addr().Interface().(*ParamItem)
			if config.FormatKey(item.Key) == want {
				return item
			}
		}
	}
	return nil
}

// TestF2_FooterBundleConfigDefaultsAndIndependence verifies F2 config registration,
// exact release defaults (writeEnabled=false, readEnabled=true), independence of
// both switches, and that configs/_test.yaml does not carry a broad override.
func TestF2_FooterBundleConfigDefaultsAndIndependence(t *testing.T) {
	configsDir := filepath.Join("..", "..", "..", "configs")
	t.Setenv("MILVUSCONF", configsDir)

	defaults := loadReleaseDefaults(t)
	mgr := defaults.baseTable.Manager()

	require.True(t, isConfigRegistered(mgr, footerBundleWriteEnabledKey),
		"%s must be registered in paramtable", footerBundleWriteEnabledKey)
	require.True(t, isConfigRegistered(mgr, footerBundleReadEnabledKey),
		"%s must be registered in paramtable", footerBundleReadEnabledKey)

	writeItem := findCommonParamItemByKey(defaults, footerBundleWriteEnabledKey)
	require.NotNil(t, writeItem, "CommonCfg must define ParamItem for %s", footerBundleWriteEnabledKey)
	readItem := findCommonParamItemByKey(defaults, footerBundleReadEnabledKey)
	require.NotNil(t, readItem, "CommonCfg must define ParamItem for %s", footerBundleReadEnabledKey)

	require.False(t, writeItem.GetAsBool(), "%s must default to false", footerBundleWriteEnabledKey)
	require.True(t, readItem.GetAsBool(), "%s must default to true", footerBundleReadEnabledKey)

	// Verify both switches are independent across all 4 boolean combinations.
	for _, tc := range []struct {
		write     string
		read      string
		wantWrite bool
		wantRead  bool
	}{
		{"true", "true", true, true},
		{"true", "false", true, false},
		{"false", "false", false, false},
		{"false", "true", false, true},
	} {
		require.NoError(t, defaults.Save(footerBundleWriteEnabledKey, tc.write))
		require.NoError(t, defaults.Save(footerBundleReadEnabledKey, tc.read))
		require.Equal(t, tc.wantWrite, writeItem.GetAsBool())
		require.Equal(t, tc.wantRead, readItem.GetAsBool())
	}

	// Reset restores each switch's default independently.
	require.NoError(t, defaults.Save(footerBundleWriteEnabledKey, "true"))
	require.NoError(t, defaults.Save(footerBundleReadEnabledKey, "false"))
	require.NoError(t, defaults.Reset(footerBundleWriteEnabledKey))
	require.False(t, writeItem.GetAsBool())
	require.False(t, readItem.GetAsBool(), "resetting writeEnabled must not change readEnabled")

	require.NoError(t, defaults.Reset(footerBundleReadEnabledKey))
	require.True(t, readItem.GetAsBool())

	// Verify configs/_test.yaml does NOT broadly override either footerBundle key.
	testConfigBytes, err := os.ReadFile(filepath.Join(configsDir, TestConfigFile))
	require.NoError(t, err)
	overrides, err := decodeRepositoryOverrides(testConfigBytes)
	require.NoError(t, err)
	for key := range overrides {
		formatted := config.FormatKey(key)
		require.NotEqual(t, config.FormatKey(footerBundleWriteEnabledKey), formatted,
			"configs/_test.yaml must not carry a broad override for %s", footerBundleWriteEnabledKey)
		require.NotEqual(t, config.FormatKey(footerBundleReadEnabledKey), formatted,
			"configs/_test.yaml must not carry a broad override for %s", footerBundleReadEnabledKey)
	}
}
