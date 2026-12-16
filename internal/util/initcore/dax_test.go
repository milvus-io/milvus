// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package initcore

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDaxMmapConfiguration(t *testing.T) {
	params := &paramtable.ComponentParam{}
	base := paramtable.NewBaseTable(paramtable.SkipRemote(true))
	t.Cleanup(base.Manager().Close)
	params.Init(base)
	cfg := &params.QueryNodeCfg
	role := paramtable.GetRole()
	t.Cleanup(func() { paramtable.SetRole(role) })
	for _, tc := range []struct {
		name, role, device, eviction string
		valid                        bool
	}{
		{"querynode", typeutil.QueryNodeRole, "/dev/dax0.0", "false", true},
		{"standalone", typeutil.StandaloneRole, "/dev/dax0.0", "false", true},
		{"standalone eviction", typeutil.StandaloneRole, "/dev/dax0.0", "true", false},
		{"streaming", typeutil.StreamingNodeRole, "/dev/dax0.0", "false", false},
		{"datanode", typeutil.DataNodeRole, "/dev/dax0.0", "false", false},
		{"relative device", typeutil.QueryNodeRole, "dax0.0", "false", false},
		{"missing device", typeutil.QueryNodeRole, "", "false", false},
		{"NUL device", typeutil.QueryNodeRole, "/dev/dax0.0\x00suffix", "false", false},
		{"eviction", typeutil.QueryNodeRole, "/dev/dax0.0", "true", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, params.Save(cfg.MmapDaxDevicePath.Key, tc.device))
			require.NoError(t, params.Save(cfg.TieredEvictionEnabled.Key, tc.eviction))
			err := validateDaxMmapConfig(params, tc.role)
			if tc.valid && runtime.GOOS == "linux" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				paramtable.SetRole(tc.role)
				require.NoError(t, params.Save(cfg.MmapDaxEnabled.Key, "true"))
				require.ErrorIs(t, InitDaxMmap(params), merr.ErrParameterInvalid)
			}
			// Disabled DAX must not inspect devices, roles or incompatible settings.
			require.NoError(t, params.Save(cfg.MmapDaxEnabled.Key, "false"))
			require.NoError(t, InitDaxMmap(params))
		})
	}
}

func TestDaxMmapNativeStartupFailure(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Device DAX requires Linux")
	}
	base := paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true))
	t.Cleanup(base.Manager().Close)
	params := &paramtable.ComponentParam{}
	params.Init(base)
	cfg := &params.QueryNodeCfg
	role := paramtable.GetRole()
	paramtable.SetRole(typeutil.QueryNodeRole)
	t.Cleanup(func() { paramtable.SetRole(role) })
	require.NoError(t, params.Save(cfg.MmapDaxEnabled.Key, "true"))
	require.NoError(t, params.Save(cfg.TieredEvictionEnabled.Key, "false"))

	dir := t.TempDir()
	regular := filepath.Join(dir, "ordinary-file")
	contents := []byte("failed DAX initialization must not modify this file")
	require.NoError(t, os.WriteFile(regular, contents, 0o600))
	for _, tc := range []struct {
		path string
		code merr.SegcoreCode
	}{
		{filepath.Join(dir, "missing-device"), merr.CodeFileOpenFailed},
		{regular, merr.CodeConfigInvalid},
		{"/dev/zero", merr.CodeConfigInvalid}, // character device, but not DAX
	} {
		t.Run(filepath.Base(tc.path), func(t *testing.T) {
			require.NoError(t, params.Save(cfg.MmapDaxDevicePath.Key, tc.path))
			for i := 0; i < 4; i++ {
				err := InitDaxMmap(params)
				require.EqualValues(t, tc.code, merr.Code(err), "%v", err)
			}
			fds, err := os.ReadDir("/proc/self/fd")
			require.NoError(t, err)
			for _, fd := range fds {
				target, _ := os.Readlink(filepath.Join("/proc/self/fd", fd.Name()))
				require.NotEqual(t, tc.path, target, "failed init retained fd %s", fd.Name())
			}
		})
	}
	actual, err := os.ReadFile(regular)
	require.NoError(t, err)
	require.Equal(t, contents, actual)
}
