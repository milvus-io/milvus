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
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	footerBundleWriteEnabledKey = "common.storage.footerBundle.writeEnabled"
	footerBundleReadEnabledKey  = "common.storage.footerBundle.readEnabled"
)

func TestFooterBundleConfigDefaultsAndRestart(t *testing.T) {
	// 1) Release defaults and independent toggling.
	t.Setenv("MILVUSCONF", filepath.Join("..", "..", "..", "configs"))
	defaults := loadReleaseDefaults(t)
	writeItem := &defaults.CommonCfg.FooterBundleWriteEnabled
	readItem := &defaults.CommonCfg.FooterBundleReadEnabled
	require.False(t, writeItem.GetAsBool())
	require.True(t, readItem.GetAsBool())

	require.NoError(t, defaults.Save(footerBundleWriteEnabledKey, "true"))
	require.NoError(t, defaults.Save(footerBundleReadEnabledKey, "false"))
	require.True(t, writeItem.GetAsBool())
	require.False(t, readItem.GetAsBool())
	require.NoError(t, defaults.Reset(footerBundleWriteEnabledKey))
	require.False(t, writeItem.GetAsBool())
	require.False(t, readItem.GetAsBool())

	// 2) Forbidden: true freezes file reloads until restart.
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	writeYAML := func(write, read bool) {
		data := fmt.Sprintf("%s: %t\n%s: %t\n", footerBundleWriteEnabledKey, write, footerBundleReadEnabledKey, read)
		tmp := filepath.Join(dir, "next.yaml")
		require.NoError(t, os.WriteFile(tmp, []byte(data), 0o600))
		require.NoError(t, os.Rename(tmp, filepath.Join(dir, "milvus.yaml")))
	}
	start := func() *ComponentParam {
		base := NewBaseTable(SkipRemote(true), SkipEnv(true), Interval(20*time.Millisecond))
		t.Cleanup(base.Manager().Close)
		return NewComponentParamForConfigGeneration(base)
	}

	writeYAML(false, true)
	params := start()
	writeYAML(true, false)
	require.Eventually(t, func() bool {
		return params.GetWithDefault(footerBundleWriteEnabledKey, "") == "true" &&
			params.GetWithDefault(footerBundleReadEnabledKey, "") == "false"
	}, 5*time.Second, 10*time.Millisecond)
	require.False(t, params.CommonCfg.FooterBundleWriteEnabled.GetAsBool())
	require.True(t, params.CommonCfg.FooterBundleReadEnabled.GetAsBool())

	restarted := start()
	require.True(t, restarted.CommonCfg.FooterBundleWriteEnabled.GetAsBool())
	require.False(t, restarted.CommonCfg.FooterBundleReadEnabled.GetAsBool())
}
