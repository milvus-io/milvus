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

	"golang.org/x/sys/unix"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// openFileReserve is the number of file descriptors kept for everything other
// than the primary key index table cache, such as network connections.
const openFileReserve = 10000

// OpenDeps holds the external node-level dependencies injected when opening the
// primary key index Manager from node configuration.
type OpenDeps struct {
	Store           pkroot.Store
	StorageRootPath string
	AllocID         func(ctx context.Context) (int64, error)
	SyncIDAllocator func()
	Committer       Committer
}

// Open builds the streaming node primary key index Manager from paramtable
// configuration. It always returns a non-nil Manager regardless of
// streaming.pkindex.enabled so existing indexes keep recovering and
// deduplicating even when new index creation is disabled. The returned Manager
// owns its shared engine caches and releases them in Close.
func Open(ctx context.Context, deps OpenDeps) *Manager {
	cfg := &paramtable.Get().StreamingCfg
	if deps.Committer == nil {
		panic("the primary key index manager needs a Committer")
	}
	// pk_index is reserved against ordinary local import sources; keep
	// streaming node local state under _streaming, separate from _compaction
	// and numeric collection directories used by local object storage.
	root := filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), common.PKIndexPath, "_streaming")
	maxOpenFiles := cfg.PKIndexMaxOpenFiles.GetAsInt()
	checkOpenFileLimit(ctx, maxOpenFiles)

	blockCacheBytes := cfg.PKIndexBlockCacheSize.GetAsSize()
	shared := engine.NewSharedResources(engine.SharedConfig{
		CacheBytes:   blockCacheBytes,
		MaxOpenFiles: maxOpenFiles,
	})
	store := deps.Store
	if scoped, ok := store.(pkroot.ScopedStore); ok {
		store = scoped.WithCipherProvider(defaultCipherProvider)
	}
	mgr := NewManager(ManagerConfig{
		Root:            root,
		Shared:          shared,
		AllocID:         deps.AllocID,
		SyncIDAllocator: deps.SyncIDAllocator,
		Store:           store,
		StorageRootPath: deps.StorageRootPath,
		Committer:       deps.Committer,
		Sched:           nodescheduler.Get(),
		Params:          ParamsFromConfig,
	})
	mgr.ownShared = true
	mlog.Info(ctx, "primary key index manager created",
		mlog.String("root", root),
		mlog.Int64("blockCacheBytes", blockCacheBytes),
		mlog.Int("maxOpenFiles", maxOpenFiles))
	return mgr
}

// defaultCipherProvider resolves the process-wide Milvus hook.Cipher lazily
// so Open does not eagerly initialize the cipher plugin during startup.
func defaultCipherProvider() pkroot.Cipher {
	return pkroot.AdaptHookCipher(hookutil.GetCipher())
}

// checkOpenFileLimit logs a warning when the soft limit of open files is too
// low for the table cache plus a reserve. It never fails the start, because
// the number of vchannels is unknown at start.
func checkOpenFileLimit(ctx context.Context, maxOpenFiles int) {
	var rlim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &rlim); err != nil {
		mlog.Warn(ctx, "read the open file limit failed", mlog.Err(err))
		return
	}
	if need, short := openFileLimitShort(rlim.Cur, maxOpenFiles); short {
		mlog.Warn(ctx, "the soft open file limit is lower than the primary key index needs, raise it with ulimit -n",
			mlog.Uint64("softLimit", rlim.Cur), mlog.Uint64("need", need),
			mlog.Int("maxOpenFiles", maxOpenFiles), mlog.Int("reserve", openFileReserve))
	}
}

// openFileLimitShort returns the number of open files that the node needs and
// whether soft is below it. A maxOpenFiles of 0 or less means the engine default.
func openFileLimitShort(soft uint64, maxOpenFiles int) (uint64, bool) {
	if maxOpenFiles <= 0 {
		maxOpenFiles = engine.DefaultMaxOpenFiles
	}
	need := uint64(maxOpenFiles) + openFileReserve
	return need, soft < need
}
