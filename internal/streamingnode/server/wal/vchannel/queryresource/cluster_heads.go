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

package queryresource

import (
	"container/list"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	defaultClusterHeadCacheCapacity = 256
	defaultClusterHeadMaxBytes      = 512 << 20 // 512 MiB
	clusterHeadLoadTimeout          = 30 * time.Second
)

type headSnapshotKey struct {
	collectionID int64
	partitionID  int64
	fieldID      int64
	channel      string
	version      int64
	path         string
}

func makeHeadSnapshotKey(ref *clusteringpb.ClusterSnapshotRef) (headSnapshotKey, bool) {
	scope := ref.GetScope()
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 ||
		scope.GetFieldId() <= 0 || scope.GetChannel() == "" ||
		ref.GetVersion() <= 0 || ref.GetPath() == "" {
		return headSnapshotKey{}, false
	}
	return headSnapshotKey{
		collectionID: scope.GetCollectionId(),
		partitionID:  scope.GetPartitionId(),
		fieldID:      scope.GetFieldId(),
		channel:      scope.GetChannel(),
		version:      ref.GetVersion(),
		path:         ref.GetPath(),
	}, true
}

// HeadSnapshotBinding holds one immutable snapshot (Scalar inline or Vector 2-column topology + Knowhere HeadIndex)
// shared across DataVersion bumps via active reference pinning (refs > 0).
// When refs drops to 0 on QueryView Release(), the binding enters the bounded unpinned LRU (256 entries / 512 MiB).
type HeadSnapshotBinding struct {
	key           headSnapshotKey
	Snapshot      *clusteringpb.ClusterStatsSnapshot
	Topology      *clusterutil.VectorTopology
	KnownClusters map[int64]map[int32]struct{}
	Head          *clusteringindex.Index
	sample        []byte // Optional compressed scalar projection shared across prepared views.
	Bytes         int64

	// Protected by headSnapshotCache.mu:
	refs    int
	lruElem *list.Element
}

type inflightSnapshotLoad struct {
	done     chan struct{}
	loaded   *HeadSnapshotBinding
	err      error
	waiters  int
	finished bool
}

type headSnapshotCache struct {
	mu            sync.Mutex
	cm            storage.ChunkManager
	baseCtx       context.Context
	baseCancel    context.CancelFunc
	customLimits  bool
	maxEntries    int
	maxBytes      int64
	limitWatcher  config.EventHandler
	unpinnedBytes int64
	items         map[headSnapshotKey]*HeadSnapshotBinding
	unpinnedLRU   *list.List
	inflight      map[headSnapshotKey]*inflightSnapshotLoad
	closed        bool
}

func newHeadSnapshotCache(cm storage.ChunkManager, maxEntries int, maxBytes int64) *headSnapshotCache {
	return newHeadSnapshotCacheWithConfig(cm, maxEntries > 0 || maxBytes > 0, maxEntries, maxBytes)
}

func newHeadSnapshotCacheWithConfig(cm storage.ChunkManager, customLimits bool, maxEntries int, maxBytes int64) *headSnapshotCache {
	if customLimits {
		if p := paramtable.GetIfInitialized(); p != nil {
			if maxEntries <= 0 {
				maxEntries = p.StreamingCfg.ClusterHeadCacheCapacity.GetAsInt()
			}
			if maxBytes <= 0 {
				if mb := p.StreamingCfg.ClusterHeadMaxMemoryMB.GetAsInt64(); mb > 0 {
					maxBytes = mb << 20
				}
			}
		}
		if maxEntries <= 0 {
			maxEntries = defaultClusterHeadCacheCapacity
		}
		if maxBytes <= 0 {
			maxBytes = defaultClusterHeadMaxBytes
		}
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	c := &headSnapshotCache{
		cm:           cm,
		baseCtx:      baseCtx,
		baseCancel:   baseCancel,
		customLimits: customLimits,
		maxEntries:   maxEntries,
		maxBytes:     maxBytes,
		items:        make(map[headSnapshotKey]*HeadSnapshotBinding),
		unpinnedLRU:  list.New(),
		inflight:     make(map[headSnapshotKey]*inflightSnapshotLoad),
	}
	if !customLimits {
		if p := paramtable.GetIfInitialized(); p != nil {
			c.limitWatcher = config.NewHandler(fmt.Sprintf("cluster-head-cache-%p", c), func(*config.Event) {
				c.evictUnpinnedNow()
			})
			p.Watch(p.StreamingCfg.ClusterHeadCacheCapacity.Key, c.limitWatcher)
			p.Watch(p.StreamingCfg.ClusterHeadMaxMemoryMB.Key, c.limitWatcher)
		}
	}
	return c
}

func (c *headSnapshotCache) effectiveLimitsLocked() (int, int64) {
	if c.customLimits {
		return c.maxEntries, c.maxBytes
	}
	var maxEntries int
	var maxBytes int64
	if p := paramtable.GetIfInitialized(); p != nil {
		maxEntries = p.StreamingCfg.ClusterHeadCacheCapacity.GetAsInt()
		if mb := p.StreamingCfg.ClusterHeadMaxMemoryMB.GetAsInt64(); mb > 0 {
			maxBytes = mb << 20
		}
	}
	if maxEntries <= 0 {
		maxEntries = defaultClusterHeadCacheCapacity
	}
	if maxBytes <= 0 {
		maxBytes = defaultClusterHeadMaxBytes
	}
	return maxEntries, maxBytes
}

func (c *headSnapshotCache) evictUnpinnedNow() {
	if c == nil {
		return
	}
	c.mu.Lock()
	var toClose []*clusteringindex.Index
	if !c.closed {
		toClose = c.evictUnpinnedLocked()
	}
	c.mu.Unlock()
	for _, idx := range toClose {
		idx.Close()
	}
}

// Acquire pins (Refs++) or synchronously loads the HeadSnapshotBinding for (ClusterScope, version, snap_ref.Path).
// Shared singleflight loads run under a detached context tied to the cache lifecycle so canceling
// one superseded preparing view never poisons a concurrent live view sharing the same snapshot.
// While pinned (Refs > 0), the binding is removed from unpinnedLRU and can never be evicted.
func (c *headSnapshotCache) Acquire(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*HeadSnapshotBinding, error) {
	if c == nil || c.cm == nil {
		return nil, merr.WrapErrParameterInvalidMsg("cluster head cache chunk manager is nil")
	}
	key, ok := makeHeadSnapshotKey(ref)
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("invalid cluster snapshot reference")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, context.Canceled
	}
	if existing, hit := c.items[key]; hit {
		if err := clusterutil.ValidateSnapshotBinding(existing.Snapshot, ref); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		if existing.refs == 0 && existing.lruElem != nil {
			c.unpinnedLRU.Remove(existing.lruElem)
			existing.lruElem = nil
			c.unpinnedBytes -= existing.Bytes
		}
		existing.refs++
		toClose := c.evictUnpinnedLocked()
		c.mu.Unlock()
		for _, idx := range toClose {
			idx.Close()
		}
		return existing, nil
	}

	wait, loading := c.inflight[key]
	if !loading {
		wait = &inflightSnapshotLoad{done: make(chan struct{})}
		c.inflight[key] = wait
	}
	wait.waiters++
	c.mu.Unlock()

	if !loading {
		refCopy := ref
		go c.runInflightLoad(context.WithoutCancel(ctx), key, refCopy, wait)
	}

	select {
	case <-wait.done:
		if wait.err != nil {
			return nil, wait.err
		}
		return wait.loaded, nil
	case <-ctx.Done():
		var toClose []*clusteringindex.Index
		c.mu.Lock()
		if !wait.finished {
			wait.waiters--
		} else if wait.loaded != nil {
			toClose = c.releaseLocked(wait.loaded)
		}
		c.mu.Unlock()
		for _, idx := range toClose {
			idx.Close()
		}
		return nil, ctx.Err()
	}
}

func (c *headSnapshotCache) runInflightLoad(
	detachedCtx context.Context,
	key headSnapshotKey,
	ref *clusteringpb.ClusterSnapshotRef,
	call *inflightSnapshotLoad,
) {
	loaded, loadErr := c.loadBinding(detachedCtx, key, ref)

	var toClose []*clusteringindex.Index
	c.mu.Lock()
	delete(c.inflight, key)
	call.finished = true
	if loadErr != nil {
		call.err = loadErr
		close(call.done)
		c.mu.Unlock()
		return
	}
	if c.closed {
		call.err = context.Canceled
		close(call.done)
		c.mu.Unlock()
		if loaded.Head != nil {
			loaded.Head.Close()
		}
		return
	}
	loaded.refs = call.waiters
	c.items[key] = loaded
	call.loaded = loaded
	if loaded.refs == 0 {
		loaded.lruElem = c.unpinnedLRU.PushFront(loaded)
		c.unpinnedBytes += loaded.Bytes
	}
	toClose = c.evictUnpinnedLocked()
	close(call.done)
	c.mu.Unlock()

	for _, idx := range toClose {
		idx.Close()
	}
}

func (c *headSnapshotCache) loadBinding(
	detachedCtx context.Context,
	key headSnapshotKey,
	ref *clusteringpb.ClusterSnapshotRef,
) (*HeadSnapshotBinding, error) {
	flightCtx, cancelFlight := context.WithCancel(detachedCtx)
	stopWatch := context.AfterFunc(c.baseCtx, cancelFlight)
	defer func() {
		stopWatch()
		cancelFlight()
	}()
	loadCtx, cancelTimeout := context.WithTimeout(flightCtx, clusterHeadLoadTimeout)
	defer cancelTimeout()

	snapBytes, err := c.cm.Read(loadCtx, ref.GetPath())
	if err != nil {
		return nil, err
	}
	parsed, err := clusterutil.UnmarshalSnapshot(snapBytes)
	if err != nil {
		return nil, err
	}
	meta := parsed.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(meta, ref); err != nil {
		return nil, err
	}

	// Scalar fast path: 0 external Parquet / HeadIndex reads, 0 C++ index memory.
	if clusterutil.IsScalarSnapshot(meta) {
		return &HeadSnapshotBinding{
			key:      key,
			Snapshot: meta,
		}, nil
	}
	if !clusterutil.IsVectorSnapshot(meta) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster snapshot %q has neither vector nor scalar spec", ref.GetPath())
	}

	vec := meta.GetVector()
	centroidsSize := vec.GetCentroidsFileSize()
	if centroidsSize <= 0 {
		centroidsSize, err = c.cm.Size(loadCtx, vec.GetCentroidsFile())
		if err != nil {
			return nil, err
		}
	}
	seeker, err := clusterparquet.NewSizedReaderAtSeeker(
		loadCtx,
		centroidsSize,
		clusterparquet.NewChunkRangeReadFunc(c.cm, vec.GetCentroidsFile()),
	)
	if err != nil {
		return nil, err
	}
	// Project ONLY columns 0..1 (group_id, cluster_local_id) from centroids.parquet.
	gids, cids, err := clusterparquet.ReadCentroidsRoutingColumns(loadCtx, seeker, int(vec.GetNumCentroids()))
	if err != nil {
		return nil, err
	}
	topo, err := clusterutil.NewVectorTopology(gids, cids, nil)
	if err != nil {
		return nil, err
	}
	knownClusters := make(map[int64]map[int32]struct{}, len(meta.GetGroups()))
	for i, gid := range gids {
		m := knownClusters[gid]
		if m == nil {
			m = make(map[int32]struct{})
			knownClusters[gid] = m
		}
		m[cids[i]] = struct{}{}
	}

	headIdx, err := clusteringindex.Load(loadCtx, c.cm, meta)
	if err != nil {
		return nil, err
	}
	sample := readScalarSample(loadCtx, c.cm, vec)
	topoBytes := int64(len(gids)*8 + len(cids)*4)
	return &HeadSnapshotBinding{
		key:           key,
		Snapshot:      meta,
		Topology:      topo,
		KnownClusters: knownClusters,
		Head:          headIdx,
		sample:        sample,
		Bytes:         headIdx.ByteSize() + topoBytes + int64(len(sample)),
	}, nil
}

// Release decrements Refs on view Release(). When Refs drops to 0, the binding moves into the
// unpinned LRU (256 entries / 512 MiB), and any evicted C++ HeadIndex handles are closed OUTSIDE c.mu.
func (c *headSnapshotCache) Release(binding *HeadSnapshotBinding) {
	if c == nil || binding == nil {
		return
	}
	c.mu.Lock()
	toClose := c.releaseLocked(binding)
	c.mu.Unlock()

	for _, idx := range toClose {
		idx.Close()
	}
}

func (c *headSnapshotCache) releaseLocked(binding *HeadSnapshotBinding) []*clusteringindex.Index {
	var toClose []*clusteringindex.Index
	cur := c.items[binding.key]
	if cur != binding || binding.refs <= 0 {
		return nil
	}
	binding.refs--
	if binding.refs == 0 {
		if c.closed {
			delete(c.items, binding.key)
			if binding.Head != nil {
				toClose = append(toClose, binding.Head)
			}
		} else {
			binding.lruElem = c.unpinnedLRU.PushFront(binding)
			c.unpinnedBytes += binding.Bytes
			toClose = c.evictUnpinnedLocked()
		}
	}
	return toClose
}

func (c *headSnapshotCache) evictUnpinnedLocked() []*clusteringindex.Index {
	maxEntries, maxBytes := c.effectiveLimitsLocked()
	var toClose []*clusteringindex.Index
	for c.unpinnedLRU.Len() > 0 && (c.unpinnedLRU.Len() > maxEntries || c.unpinnedBytes > maxBytes) {
		back := c.unpinnedLRU.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*HeadSnapshotBinding)
		c.unpinnedLRU.Remove(back)
		victim.lruElem = nil
		c.unpinnedBytes -= victim.Bytes
		delete(c.items, victim.key)
		if victim.Head != nil {
			toClose = append(toClose, victim.Head)
		}
	}
	return toClose
}

func (c *headSnapshotCache) Close() {
	if c == nil {
		return
	}
	var toClose []*clusteringindex.Index
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	watcher := c.limitWatcher
	c.limitWatcher = nil
	if c.baseCancel != nil {
		c.baseCancel()
	}
	for elem := c.unpinnedLRU.Front(); elem != nil; elem = elem.Next() {
		victim := elem.Value.(*HeadSnapshotBinding)
		victim.lruElem = nil
		delete(c.items, victim.key)
		if victim.Head != nil {
			toClose = append(toClose, victim.Head)
		}
	}
	c.unpinnedLRU.Init()
	c.unpinnedBytes = 0
	c.mu.Unlock()

	if watcher != nil {
		if p := paramtable.GetIfInitialized(); p != nil {
			p.Unwatch(p.StreamingCfg.ClusterHeadCacheCapacity.Key, watcher)
			p.Unwatch(p.StreamingCfg.ClusterHeadMaxMemoryMB.Key, watcher)
		}
	}
	for _, idx := range toClose {
		idx.Close()
	}
}
