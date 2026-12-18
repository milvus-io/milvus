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

package roles

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/cmd/components"
	"github.com/milvus-io/milvus/internal/storagev2"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/fips"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestStartupPasswordHashAlgorithm(t *testing.T) {
	require.NoError(t, checkStartupPasswordHashAlgorithm("pbkdf2-sha512"))
	for _, algorithm := range []string{"bcrypt", "pbkdf2-sha51", ""} {
		err := checkStartupPasswordHashAlgorithm(algorithm)
		if fips.Enabled {
			require.ErrorContains(t, err, "common.security.passwordHashAlgorithm=pbkdf2-sha512")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestRoles(t *testing.T) {
	ss := strings.SplitN("abcdef", "=", 2)
	assert.Equal(t, len(ss), 1)
	ss = strings.SplitN("adb=def", "=", 2)
	assert.Equal(t, len(ss), 2)

	paramtable.Init()
	rootPath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	localPath := filepath.Join(rootPath, "test-dir")

	err := os.RemoveAll(localPath)
	assert.NoError(t, err)

	err = os.MkdirAll(localPath, os.ModeDir)
	assert.NoError(t, err)
	_, err = os.Create(filepath.Join(localPath, "child"))
	assert.NoError(t, err)

	err = os.RemoveAll(localPath)
	assert.NoError(t, err)
	_, err = os.Stat(localPath)
	assert.Error(t, err)
	assert.Equal(t, true, os.IsNotExist(err))
}

func TestFilesystemMetricsRegisteredWithRolesRegistry(t *testing.T) {
	dir := t.TempDir()
	_, err := storagev2.GetFilesystemMetricsWithConfig(&indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    dir,
	})
	require.NoError(t, err)

	gathered, err := Registry.GoRegistry.Gather()
	require.NoError(t, err)

	missingFamilies := map[string]struct{}{
		"milvus_storage_filesystem_read_count":                 {},
		"milvus_storage_filesystem_write_count":                {},
		"milvus_storage_filesystem_read_bytes":                 {},
		"milvus_storage_filesystem_write_bytes":                {},
		"milvus_storage_filesystem_get_file_info_count":        {},
		"milvus_storage_filesystem_failed_count":               {},
		"milvus_storage_filesystem_multi_part_upload_created":  {},
		"milvus_storage_filesystem_multi_part_upload_finished": {},
	}
	// Local storage shares one loon filesystem rooted at "/", whatever the
	// configured localStorage.path is (see storagev2.LoonFSRootPath).
	expectedDisplayKeyPrefix := "file://" + storagev2.LoonLocalFSRootPath + "#fs:"
	for _, family := range gathered {
		if _, ok := missingFamilies[family.GetName()]; !ok {
			continue
		}
		for _, metric := range family.GetMetric() {
			var matchesFilesystem, matchesSource bool
			for _, label := range metric.GetLabel() {
				switch label.GetName() {
				case "fs":
					matchesFilesystem = strings.HasPrefix(label.GetValue(), expectedDisplayKeyPrefix)
				case "source":
					matchesSource = label.GetValue() == "origin"
				}
			}
			if matchesFilesystem && matchesSource {
				delete(missingFamilies, family.GetName())
				break
			}
		}
	}
	require.Empty(t, missingFamilies)
}

func TestResolveFileResourceMode(t *testing.T) {
	params := paramtable.Get()
	setMode := func(item *paramtable.ParamItem, value string) {
		t.Helper()
		assert.NoError(t, params.Save(item.Key, value))
		t.Cleanup(func() { params.Reset(item.Key) })
	}
	setMode(&params.CommonCfg.QNFileResourceMode, "sync")
	setMode(&params.CommonCfg.DNFileResourceMode, "ref")
	params.Reset(params.CommonCfg.ProxyFileResourceMode.Key)
	assert.Equal(t, "close", params.CommonCfg.ProxyFileResourceMode.GetValue())

	tests := []struct {
		name          string
		queryNode     bool
		dataNode      bool
		proxy         bool
		streamingNode bool
		mixCoord      bool
		expected      fileresource.Mode
	}{
		{name: "query node wins", queryNode: true, dataNode: true, expected: fileresource.SyncMode},
		{name: "data node ref", dataNode: true, proxy: true, expected: fileresource.RefMode},
		{name: "proxy close", proxy: true, expected: fileresource.CloseMode},
		{name: "streaming follows query node", streamingNode: true, expected: fileresource.SyncMode},
		{name: "no file resource role", mixCoord: true, expected: fileresource.CloseMode},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			roles := MilvusRoles{
				EnableQueryNode:     test.queryNode,
				EnableDataNode:      test.dataNode,
				EnableProxy:         test.proxy,
				EnableStreamingNode: test.streamingNode,
				EnableMixCoord:      test.mixCoord,
			}
			assert.Equal(t, test.expected, roles.resolveFileResourceMode())
		})
	}

	t.Run("proxy sync opt-in", func(t *testing.T) {
		setMode(&params.CommonCfg.ProxyFileResourceMode, "sync")
		roles := MilvusRoles{EnableProxy: true}
		assert.Equal(t, fileresource.SyncMode, roles.resolveFileResourceMode())
	})
}

func TestCleanLocalDir(t *testing.T) {
	paramtable.Init()
	rootPath := paramtable.Get().LocalStorageCfg.Path.GetValue()
	localPath := filepath.Join(rootPath, "test-dir")

	// clean data
	assert.NotPanics(t, func() {
		cleanLocalDir(localPath)
	})

	// create dir and file
	err := os.MkdirAll(localPath, os.ModeDir)
	assert.NoError(t, err)
	_, err = os.Create(filepath.Join(localPath, "child"))
	assert.NoError(t, err)

	// clean with path exist
	assert.NotPanics(t, func() {
		cleanLocalDir(localPath)
	})

	_, err = os.Stat(localPath)
	assert.Error(t, err)
	assert.Equal(t, true, os.IsNotExist(err))
	// clean with path not exist
	assert.NotPanics(t, func() {
		cleanLocalDir(localPath)
	})
}

func TestComponentNum(t *testing.T) {
	tests := []struct {
		name  string
		roles MilvusRoles
		count int
	}{
		{name: "empty"},
		{name: "proxy", roles: MilvusRoles{EnableProxy: true}, count: 1},
		{name: "querynode", roles: MilvusRoles{EnableQueryNode: true}, count: 1},
		{name: "datanode", roles: MilvusRoles{EnableDataNode: true}, count: 1},
		{name: "streamingnode with embedded querynode", roles: MilvusRoles{EnableStreamingNode: true, EnableQueryNode: true}, count: 2},
		{name: "mixcoord", roles: MilvusRoles{EnableMixCoord: true}, count: 1},
		{name: "cdc", roles: MilvusRoles{EnableCDC: true}, count: 1},
		{name: "standalone", roles: MilvusRoles{EnableMixCoord: true, EnableProxy: true, EnableQueryNode: true, EnableDataNode: true, EnableStreamingNode: true}, count: 5},
		{name: "legacy mixture coordinators", roles: MilvusRoles{EnableRootCoord: true, EnableQueryCoord: true, EnableDataCoord: true}, count: 1},
		{name: "overlapping coordinator flags", roles: MilvusRoles{EnableMixCoord: true, EnableRootCoord: true, EnableQueryCoord: true, EnableDataCoord: true}, count: 1},
		{name: "partial legacy coordinator flags do not start a component", roles: MilvusRoles{EnableRootCoord: true, EnableQueryCoord: true, EnableProxy: true}, count: 1},
	}
	for i := range tests {
		test := &tests[i]
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.count, test.roles.componentNum())
		})
	}
}

func TestWaitForAllComponentsReadyLogsBeforeCancel(t *testing.T) {
	t.Run("component failure", func(t *testing.T) {
		sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info", Format: "text", Stdout: false})
		mr := &MilvusRoles{closed: make(chan struct{})}
		sentinelErr := errors.New("boom-init-error")

		var loggedBeforeCancel string
		cancel := func() {
			loggedBeforeCancel = sink.String()
		}

		futures := map[string]*conc.Future[component]{
			typeutil.DataNodeRole: conc.Go(func() (component, error) {
				return nil, sentinelErr
			}),
		}

		_, err := mr.waitForAllComponentsReady(cancel, futures)
		require.ErrorIs(t, err, sentinelErr)
		assert.False(t, mr.startupCanceledBySignal.Load())
		assert.Contains(t, loggedBeforeCancel, "component is not ready before closing")
		assert.Contains(t, loggedBeforeCancel, typeutil.DataNodeRole)
		assert.Contains(t, loggedBeforeCancel, "boom-init-error")
	})

	t.Run("signal close", func(t *testing.T) {
		sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info", Format: "text", Stdout: false})
		mr := &MilvusRoles{closed: make(chan struct{})}
		close(mr.closed)

		var loggedBeforeCancel string
		cancel := func() {
			loggedBeforeCancel = sink.String()
		}

		_, err := mr.waitForAllComponentsReady(cancel, map[string]*conc.Future[component]{})
		require.ErrorIs(t, err, context.Canceled)
		assert.True(t, mr.startupCanceledBySignal.Load())
		assert.Contains(t, loggedBeforeCancel, "components are not ready before closing")
	})
}

func TestShouldInitCipherAtStartup(t *testing.T) {
	testCases := []struct {
		name  string
		roles *MilvusRoles
		want  bool
	}{
		{
			name:  "standalone local",
			roles: &MilvusRoles{Local: true, EnableMixCoord: true},
			want:  true,
		},
		{
			name:  "querynode",
			roles: &MilvusRoles{EnableQueryNode: true},
			want:  true,
		},
		{
			name:  "streamingnode",
			roles: &MilvusRoles{EnableStreamingNode: true},
			want:  true,
		},
		{
			name:  "proxy",
			roles: &MilvusRoles{EnableProxy: true},
			want:  true,
		},
		{
			name:  "datanode",
			roles: &MilvusRoles{EnableDataNode: true},
			want:  true,
		},
		{
			name:  "pure mixcoord stays lazy for standby",
			roles: &MilvusRoles{EnableMixCoord: true},
			want:  false,
		},
		{
			name:  "coords only mixture stays lazy",
			roles: &MilvusRoles{EnableRootCoord: true, EnableDataCoord: true, EnableQueryCoord: true},
			want:  false,
		},
		{
			name:  "cdc only stays lazy",
			roles: &MilvusRoles{EnableCDC: true},
			want:  false,
		},
		{
			name:  "mixcoord with proxy initializes eagerly",
			roles: &MilvusRoles{EnableMixCoord: true, EnableProxy: true},
			want:  true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.roles.shouldInitCipherAtStartup())
		})
	}
}

func TestStreamingNodeRootCacheCleanup(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	old := cfg.LocalStorageCfg.Path.SwapTempValue(t.TempDir())
	defer cfg.LocalStorageCfg.Path.SwapTempValue(old)
	defer mockey.Mock(components.NewStreamingNode).Return(nil, context.Canceled).Build().UnPatch()
	for _, tc := range []struct {
		posix       string
		query, keep bool
	}{
		{"false", false, false}, {"true", false, true}, {"false", true, true},
	} {
		oldMode := cfg.CommonCfg.EnablePosixMode.SwapTempValue(tc.posix)
		dir := pathutil.GetPath(pathutil.WALReadAheadPath, 10)
		other := pathutil.GetPath(pathutil.LocalChunkPath, 10)
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, os.MkdirAll(other, 0o700))
		roles := &MilvusRoles{EnableQueryNode: tc.query}
		_, err := roles.runStreamingNode(t.Context(), true).Await()
		cfg.CommonCfg.EnablePosixMode.SwapTempValue(oldMode)
		require.ErrorIs(t, err, context.Canceled)
		require.DirExists(t, other)
		if tc.keep {
			require.DirExists(t, dir)
		} else {
			require.NoDirExists(t, dir)
		}
	}
}

func TestStreamingNodeRootCacheCleanupBestEffort(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	oldPath := cfg.LocalStorageCfg.Path.SwapTempValue(t.TempDir())
	defer cfg.LocalStorageCfg.Path.SwapTempValue(oldPath)
	oldMode := cfg.CommonCfg.EnablePosixMode.SwapTempValue("false")
	defer cfg.CommonCfg.EnablePosixMode.SwapTempValue(oldMode)
	oldCap := cfg.StreamingCfg.WALReplicaReadAheadBufferDiskCapacity.SwapTempValue("0")
	defer cfg.StreamingCfg.WALReplicaReadAheadBufferDiskCapacity.SwapTempValue(oldCap)
	defer mockey.Mock(components.NewStreamingNode).Return(nil, context.Canceled).Build().UnPatch()

	// 1. ReadDir permission error must not panic startup (even when disk capacity is 0).
	mockey.PatchConvey("ReadDir failure logs and continues startup", t, func() {
		mockey.Mock(os.ReadDir).Return(nil, os.ErrPermission).Build()
		roles := &MilvusRoles{EnableQueryNode: false}
		_, err := roles.runStreamingNode(t.Context(), true).Await()
		require.ErrorIs(t, err, context.Canceled)
	})

	// 2. Stat / RemoveAll failure on one node dir must not panic and still cleans sibling dirs.
	root := pathutil.GetPath(pathutil.RootCachePath, 0)
	require.NoError(t, os.MkdirAll(root, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "marker.txt"), []byte("ok"), 0o600))

	dir10 := pathutil.GetPath(pathutil.WALReadAheadPath, 10)
	dir20 := pathutil.GetPath(pathutil.WALReadAheadPath, 20)
	require.NoError(t, os.MkdirAll(dir10, 0o700))
	require.NoError(t, os.MkdirAll(dir20, 0o700))

	mockey.PatchConvey("Stat failure on one dir continues cleaning sibling", t, func() {
		origStat := os.Stat
		var statMock *mockey.Mocker
		statMock = mockey.Mock(os.Stat).To(func(name string) (os.FileInfo, error) {
			if name == dir10 {
				return nil, os.ErrPermission
			}
			statMock.UnPatch()
			defer statMock.Patch()
			return origStat(name)
		}).Build()
		roles := &MilvusRoles{EnableQueryNode: false}
		_, err := roles.runStreamingNode(t.Context(), true).Await()
		require.ErrorIs(t, err, context.Canceled)
		require.DirExists(t, dir10)
		require.NoDirExists(t, dir20)
	})

	require.NoError(t, os.MkdirAll(dir20, 0o700))
	mockey.PatchConvey("RemoveAll failure on one dir continues cleaning sibling", t, func() {
		origRemoveAll := os.RemoveAll
		var removeMock *mockey.Mocker
		removeMock = mockey.Mock(os.RemoveAll).To(func(path string) error {
			if path == dir10 {
				return os.ErrPermission
			}
			removeMock.UnPatch()
			defer removeMock.Patch()
			return origRemoveAll(path)
		}).Build()
		roles := &MilvusRoles{EnableQueryNode: false}
		_, err := roles.runStreamingNode(t.Context(), true).Await()
		require.ErrorIs(t, err, context.Canceled)
		require.DirExists(t, dir10)
		require.NoDirExists(t, dir20)
	})
}
