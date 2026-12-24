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

package gc

import (
	"context"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// lobManifestCache caches LOB file information from Segment Manifests
// to avoid repeated FFI calls during GC cycles.
type lobManifestCache struct {
	mu    sync.RWMutex
	cache map[string]*lobManifestCacheEntry // key: manifestPath, value: cache entry

	// configuration
	ttl time.Duration // cache entry TTL
}

type lobManifestCacheEntry struct {
	lobFiles []packed.LobFileInfo
	cachedAt time.Time
}

func newLOBManifestCache(ttl time.Duration) *lobManifestCache {
	return &lobManifestCache{
		cache: make(map[string]*lobManifestCacheEntry),
		ttl:   ttl,
	}
}

// Get retrieves LOB files from cache or fetches from storage
func (c *lobManifestCache) Get(ctx context.Context, io *packed.ManifestIOContext, manifestPath string, storageConfig *indexpb.StorageConfig) ([]packed.LobFileInfo, error) {
	c.mu.RLock()
	entry, ok := c.cache[manifestPath]
	if ok && time.Since(entry.cachedAt) < c.ttl {
		c.mu.RUnlock()
		return entry.lobFiles, nil
	}
	c.mu.RUnlock()

	// cache miss or expired, fetch from storage
	lobFiles, err := packed.GetManifestLobFilesAsync(ctx, io, manifestPath, storageConfig)
	if err != nil {
		return nil, err
	}

	// update cache
	c.mu.Lock()
	c.cache[manifestPath] = &lobManifestCacheEntry{
		lobFiles: lobFiles,
		cachedAt: time.Now(),
	}
	c.mu.Unlock()

	return lobFiles, nil
}

// Invalidate removes a specific entry from cache
func (c *lobManifestCache) Invalidate(manifestPath string) {
	c.mu.Lock()
	delete(c.cache, manifestPath)
	c.mu.Unlock()
}

// InvalidateAll clears the entire cache
func (c *lobManifestCache) InvalidateAll() {
	c.mu.Lock()
	c.cache = make(map[string]*lobManifestCacheEntry)
	c.mu.Unlock()
}

// Cleanup removes expired entries from cache
func (c *lobManifestCache) Cleanup() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	for key, entry := range c.cache {
		if now.Sub(entry.cachedAt) > c.ttl {
			delete(c.cache, key)
		}
	}
}

// Size returns the number of cached entries
func (c *lobManifestCache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.cache)
}

// lobGCContext holds context for LOB garbage collection
type lobGCContext struct {
	gc                 *GarbageCollector
	cache              *lobManifestCache
	storageConfig      *indexpb.StorageConfig
	snapshotGeneration uint64
}

// newLOBGCContext creates a new LOB GC context
func newLOBGCContext(gc *GarbageCollector) *lobGCContext {
	// cache TTL: 10 minutes (longer than GC interval to benefit from caching)
	cacheTTL := 10 * time.Minute
	return &lobGCContext{
		gc:    gc,
		cache: newLOBManifestCache(cacheTTL),
	}
}

// recycleUnusedLOBFiles performs garbage collection for LOB (TEXT column) files.
// This function:
// 1. Collects all LOB file references from active Segment Manifests
// 2. Scans LOB directories for actual files on storage
// 3. Deletes orphan files that are not referenced and older than safety window
func (gc *GarbageCollector) recycleUnusedLOBFiles(ctx context.Context) {
	if !Params.DataCoordCfg.GCLOBEnabled.GetAsBool() {
		return
	}

	start := time.Now()
	logger := mlog.With(mlog.String("gcName", "recycleUnusedLOBFiles"), mlog.Time("startAt", start))
	logger.Info(ctx, "start recycleUnusedLOBFiles...")
	defer func() {
		logger.Info(ctx, "recycleUnusedLOBFiles done", mlog.Duration("timeCost", time.Since(start)))
	}()

	lobCtx := newLOBGCContext(gc)
	// Same builder as every other primary-storage caller: under local storage
	// the key prefix is localStorage.path, not minio.rootPath.
	lobCtx.storageConfig = meta.CreateStorageConfig()

	// Step 1: Collect all used LOB files from active segments.
	// If any manifest read fails, abort the entire GC run to avoid
	// deleting LOB files that may still be referenced.
	usedLOBFiles, err := lobCtx.collectUsedLOBFiles(ctx)
	if err != nil {
		logger.Warn(ctx, "abort LOB GC: failed to collect used LOB files", mlog.Err(err))
		return
	}
	logger.Info(ctx, "collected used LOB files",
		mlog.Int("usedFileCount", len(usedLOBFiles)),
		mlog.Int("cacheSize", lobCtx.cache.Size()))

	// Step 2: Scan LOB directories and find orphan files
	orphanFiles := lobCtx.scanOrphanLOBFiles(ctx, usedLOBFiles)
	logger.Info(ctx, "found orphan LOB files", mlog.Int("orphanCount", len(orphanFiles)))

	// Step 3: Delete orphan files
	if len(orphanFiles) > 0 {
		lobCtx.removeOrphanLOBFiles(ctx, orphanFiles)
	}

	lobCtx.cache.Cleanup()
}

// collectUsedLOBFiles collects all LOB file paths that are referenced by active segments
// and by dropped segments that are protected by DataViews or snapshots.
// Returns a set of LOB file paths (relative paths within LOB directory).
// Returns error if any segment's manifest cannot be read, to prevent
// orphan deletion from removing files that are still in use.
func (lobCtx *lobGCContext) collectUsedLOBFiles(ctx context.Context) (typeutil.Set[string], error) {
	// This scan reads manifests sequentially and owns one executor until it ends.
	io := packed.NewManifestIOContext(1)
	defer io.Close()
	usedFiles := typeutil.NewSet[string]()

	gc := lobCtx.gc
	segments := gc.Meta.SelectSegments(ctx)
	children := make(map[int64][]int64)
	for _, segment := range segments {
		for _, parent := range segment.GetCompactionFrom() {
			children[parent] = append(children[parent], segment.GetID())
		}
	}
	protected := gc.dataViewCompactionProtection(children)
	// Published snapshots can outlive their DataViews. Lagging DataViews
	// are checked per collection at deletion time without reading old manifests.
	if sm := gc.Option.SnapshotMeta; sm != nil {
		manifests, generation, complete := sm.RetainedManifests()
		if !complete {
			return nil, merr.WrapErrServiceNotReadyMsg("snapshot manifests unavailable during LOB GC")
		}
		lobCtx.snapshotGeneration = generation
		for id, paths := range manifests {
			for _, manifest := range paths {
				if manifest == "" {
					return nil, merr.WrapErrDataIntegrityMsg("empty snapshot LOB manifest for segment %d", id)
				}
				if local, ok := gc.Option.Cli.(*storage.LocalChunkManager); ok {
					seg := gc.Meta.GetSegment(ctx, id)
					if seg == nil {
						return nil, merr.WrapErrServiceNotReadyMsg("missing local snapshot segment %d", id)
					}
					var err error
					manifest, err = meta.NormalizeLocalManifestPath(manifest, local.RootPath(), Params.MinioCfg.RootPath.GetValue(),
						seg.GetCollectionID(), seg.GetPartitionID(), id)
					if err != nil {
						return nil, merr.Wrapf(err, "normalize snapshot LOB manifest for segment %d", id)
					}
				}
				if err := lobCtx.collectManifestLOBs(ctx, io, id, manifest, usedFiles); err != nil {
					return nil, err
				}
			}
		}
	}
	for _, segment := range segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if segment.GetManifestPath() == "" {
			continue
		}
		if segment.GetState() == commonpb.SegmentState_Dropped && !gc.retainedByDataView(segment, protected) {
			snapshots := gc.Option.SnapshotMeta
			if snapshots == nil || !snapshots.IsSegmentGCBlocked(segment.GetCollectionID(), segment.GetID()) {
				continue
			}
		}
		if err := lobCtx.collectLOBFilesFromSegment(ctx, io, segment, usedFiles); err != nil {
			return nil, err
		}
	}

	return usedFiles, nil
}

// collectLOBFilesFromSegment extracts LOB file paths from a segment's manifest
// and adds them to the usedFiles set.
// Returns error if the manifest cannot be read, so the caller can abort GC
// and avoid deleting files that may still be referenced.
func (lobCtx *lobGCContext) collectLOBFilesFromSegment(ctx context.Context, io *packed.ManifestIOContext, segment *meta.SegmentInfo, usedFiles typeutil.Set[string]) error {
	return lobCtx.collectManifestLOBs(ctx, io, segment.GetID(), segment.GetManifestPath(), usedFiles)
}

func (lobCtx *lobGCContext) collectManifestLOBs(ctx context.Context, io *packed.ManifestIOContext, segmentID int64, manifestPath string, usedFiles typeutil.Set[string]) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if manifestPath == "" {
		return nil
	}

	lobFiles, err := lobCtx.cache.Get(ctx, io, manifestPath, lobCtx.storageConfig)
	if err != nil {
		return merr.Wrapf(err, "failed to get LOB files from manifest for segment %d (path=%s)", segmentID, manifestPath)
	}

	for _, lobFile := range lobFiles {
		if lobFile.Path != "" {
			normalized := extractLOBRelativePath(lobFile.Path)
			usedFiles.Insert(normalized)
		}
	}
	return nil
}

// scanOrphanLOBFiles scans LOB directories and returns files that are not in usedFiles.
// Only files older than the safety window are considered orphans.
func (lobCtx *lobGCContext) scanOrphanLOBFiles(ctx context.Context, usedFiles typeutil.Set[string]) []*storage.ChunkObjectInfo {
	orphanFiles := make([]*storage.ChunkObjectInfo, 0)
	safetyWindow := Params.DataCoordCfg.GCLOBSafetyWindow.GetAsDuration(time.Second)

	// LOB files are stored at: {root_path}/insert_log/{coll}/{part}/lobs/{field_id}/_data/{file_id}.vx
	// TODO: Cover the legacy local namespace when upgrading from 3.0.0/3.0.1
	// with LOB enabled. Files under localStorage.path/minio.rootPath/insert_log
	// remain readable in place, but this scan misses their partition-level LOBs,
	// so unreferenced LOB files there are not reclaimed.
	lobBasePath := path.Join(lobCtx.gc.Option.Cli.RootPath(), common.SegmentInsertLogPath)

	// Walk through all files under insert_log to find LOB files
	// LOB files are identified by being in a "lobs" directory with .vx extension
	err := lobCtx.gc.Option.Cli.WalkWithPrefix(ctx, lobBasePath, true, func(info *storage.ChunkObjectInfo) bool {
		if ctx.Err() != nil {
			return false
		}

		if !isLOBFile(info.FilePath) {
			return true
		}

		// check if file is in used set
		// Both sides are normalized to relative paths starting from "lobs/"
		relativePath := extractLOBRelativePath(info.FilePath)
		if usedFiles.Contain(relativePath) {
			return true
		}

		// check safety window - only delete files older than safety window
		if time.Since(info.ModifyTime) < safetyWindow {
			mlog.Debug(ctx, "LOB file within safety window, skip",
				mlog.String("filePath", info.FilePath),
				mlog.Time("modifyTime", info.ModifyTime),
				mlog.Duration("safetyWindow", safetyWindow))
			return true
		}

		// this is an orphan file
		orphanFiles = append(orphanFiles, info)
		return true
	})
	if err != nil {
		mlog.Warn(ctx, "failed to scan LOB files", mlog.Err(err))
	}

	return orphanFiles
}

const lobRemoveBatchSize = 64

// removeOrphanLOBFiles deletes orphan LOB files from storage in bounded
// per-collection batches so DataView convergence is checked once per batch.
func (lobCtx *lobGCContext) removeOrphanLOBFiles(ctx context.Context, orphanFiles []*storage.ChunkObjectInfo) {
	logger := mlog.With(mlog.Int("orphanCount", len(orphanFiles)))
	logger.Info(ctx, "removing orphan LOB files...")

	removed := atomic.NewInt32(0)
	failed := atomic.NewInt32(0)

	rootPath := lobCtx.gc.Option.Cli.RootPath()
	byCollection := make(map[int64][]string)
	collectionOrder := make([]int64, 0)
	for _, file := range orphanFiles {
		collectionID := lobCollectionID(rootPath, file.FilePath)
		if _, exists := byCollection[collectionID]; !exists {
			collectionOrder = append(collectionOrder, collectionID)
		}
		byCollection[collectionID] = append(byCollection[collectionID], file.FilePath)
	}

	futures := make([]*conc.Future[struct{}], 0, len(collectionOrder))
	for _, collectionID := range collectionOrder {
		files := byCollection[collectionID]
		for start := 0; start < len(files); start += lobRemoveBatchSize {
			end := min(start+lobRemoveBatchSize, len(files))
			cid := collectionID
			batch := files[start:end]
			future := lobCtx.gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
				release, ok := lobCtx.gc.guardIndexGC(cid)
				if !ok {
					return struct{}{}, nil
				}
				defer release()
				if lobCtx.gc.dataViewHasLaggingManifest(ctx, cid) {
					return struct{}{}, nil
				}
				if sm := lobCtx.gc.Option.SnapshotMeta; sm != nil && !sm.ManifestGenerationMatches(lobCtx.snapshotGeneration) {
					return struct{}{}, nil
				}
				var lastErr error
				for _, filePath := range batch {
					if ctx.Err() != nil {
						return struct{}{}, ctx.Err()
					}
					if err := lobCtx.gc.Option.Cli.Remove(ctx, filePath); err != nil {
						mlog.Warn(ctx, "failed to remove orphan LOB file",
							mlog.String("filePath", filePath),
							mlog.Err(err))
						failed.Inc()
						lastErr = err
						continue
					}
					mlog.Info(ctx, "removed orphan LOB file", mlog.String("filePath", filePath))
					removed.Inc()
				}
				return struct{}{}, lastErr
			})
			futures = append(futures, future)
		}
	}

	// wait for all deletions to complete
	if err := conc.BlockOnAll(futures...); err != nil {
		logger.Warn(ctx, "some LOB file deletions failed", mlog.Err(err))
	}

	logger.Info(ctx, "orphan LOB files removal completed",
		mlog.Int32("removed", removed.Load()),
		mlog.Int32("failed", failed.Load()))
}

// Unknown layouts require the cluster-wide guard.
func lobCollectionID(root, file string) int64 {
	rel, ok := strings.CutPrefix(file, path.Join(root, common.SegmentInsertLogPath)+"/")
	parts := strings.SplitN(rel, "/", 4)
	if !ok || len(parts) != 4 || parts[2] != "lobs" {
		return -1
	}
	id, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || id < 0 {
		return -1
	}
	if _, err := strconv.ParseInt(parts[1], 10, 64); err != nil {
		return -1
	}
	return id
}

// isLOBFile checks if a file path is a LOB file
// LOB files are stored in "lobs" directory with .vx extension
func isLOBFile(filePath string) bool {
	// path format: {root}/insert_log/{coll}/{part}/lobs/{field_id}/_data/{file_id}.vx
	return strings.HasSuffix(filePath, ".vx") && strings.Contains(filePath, "/lobs/")
}

// extractLOBRelativePath extracts the relative path for LOB file comparison
// This handles the case where LOB file paths in manifest might be stored differently
func extractLOBRelativePath(fullPath string) string {
	if idx := strings.Index(fullPath, "lobs/"); idx >= 0 {
		return fullPath[idx:]
	}
	return fullPath
}
