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

package pkindex

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestOpenFileLimitShort(t *testing.T) {
	need, short := openFileLimitShort(14095, 4096)
	assert.Equal(t, uint64(14096), need)
	assert.True(t, short)

	_, short = openFileLimitShort(14096, 4096)
	assert.False(t, short)

	need, _ = openFileLimitShort(0, 0)
	assert.Equal(t, uint64(engine.DefaultMaxOpenFiles+openFileReserve), need)
}

func TestOpenIgnoresPKIndexEnabledFlag(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	localRoot := t.TempDir()
	params.Save(params.StreamingCfg.PKIndexEnabled.Key, "false")
	defer params.Reset(params.StreamingCfg.PKIndexEnabled.Key)
	params.Save(params.LocalStorageCfg.Path.Key, localRoot)
	defer params.Reset(params.LocalStorageCfg.Path.Key)

	mgr := Open(context.Background(), OpenDeps{
		Store:           newFakeStore(),
		StorageRootPath: fakeStorageRoot,
		AllocID:         func(context.Context) (int64, error) { return 1, nil },
		Committer:       newFakeCommitter(),
	})
	require.NotNil(t, mgr)
	mgr.Close()
}

func TestOpenOnPanicsWithoutCommitter(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.StreamingCfg.PKIndexEnabled.Key, "true")
	defer params.Reset(params.StreamingCfg.PKIndexEnabled.Key)
	params.Save(params.LocalStorageCfg.Path.Key, t.TempDir())
	defer params.Reset(params.LocalStorageCfg.Path.Key)

	assert.Panics(t, func() {
		Open(context.Background(), OpenDeps{
			Store:           newFakeStore(),
			StorageRootPath: fakeStorageRoot,
		})
	})
}

func TestOpenOnBuildsAndClosesOwnShared(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	localRoot := t.TempDir()
	params.Save(params.StreamingCfg.PKIndexEnabled.Key, "true")
	defer params.Reset(params.StreamingCfg.PKIndexEnabled.Key)
	params.Save(params.LocalStorageCfg.Path.Key, localRoot)
	defer params.Reset(params.LocalStorageCfg.Path.Key)

	mgr := Open(context.Background(), OpenDeps{
		Store:           newFakeStore(),
		StorageRootPath: fakeStorageRoot,
		AllocID:         func(context.Context) (int64, error) { return 1, nil },
		Committer:       newFakeCommitter(),
	})
	require.NotNil(t, mgr)
	assert.True(t, mgr.ownShared)
	assert.Equal(t, filepath.Join(localRoot, common.PKIndexPath, "_streaming"), mgr.cfg.Root)
	mgr.Close()
}

func TestOpenBlockCacheSizeUsesCgroupAutoAndExplicitOverride(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	localRoot := t.TempDir()
	params.Save(params.LocalStorageCfg.Path.Key, localRoot)
	defer params.Reset(params.LocalStorageCfg.Path.Key)

	runOpenCapturingCacheBytes := func() int64 {
		var gotCacheBytes int64
		var sharedPatch *mockey.Mocker
		sharedPatch = mockey.Mock(engine.NewSharedResources).To(func(cfg engine.SharedConfig) *engine.SharedResources {
			gotCacheBytes = cfg.CacheBytes
			sharedPatch.UnPatch()
			// Use a tiny real cache in tests so we don't reserve large test cache metadata.
			cfg.CacheBytes = 8 << 20
			return engine.NewSharedResources(cfg)
		}).Build()
		defer sharedPatch.UnPatch()

		mgr := Open(context.Background(), OpenDeps{
			Store:           newFakeStore(),
			StorageRootPath: fakeStorageRoot,
			AllocID:         func(context.Context) (int64, error) { return 1, nil },
			Committer:       newFakeCommitter(),
		})
		mgr.Close()
		return gotCacheBytes
	}

	// Auto-size: 8% of 32 GiB cgroup memory.
	memPatch := mockey.Mock(hardware.GetMemoryCount).Return(uint64(32) << 30).Build()
	params.Save(params.StreamingCfg.PKIndexBlockCacheSize.Key, "0")
	gotAuto := runOpenCapturingCacheBytes()
	memPatch.UnPatch()
	assert.Equal(t, int64(2748779069), gotAuto)

	// Explicit override respected.
	params.Save(params.StreamingCfg.PKIndexBlockCacheSize.Key, "256m")
	defer params.Reset(params.StreamingCfg.PKIndexBlockCacheSize.Key)
	gotExplicit := runOpenCapturingCacheBytes()
	assert.Equal(t, int64(256<<20), gotExplicit)
}
