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
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type headKey struct {
	collection, partition, field, version int64
	channel                               string
}

const (
	defaultClusterHeadCacheCapacity = 256
	defaultClusterHeadMaxBytes      = 512 << 20
	clusterHeadRouteWaitWindow      = 100 * time.Millisecond
	clusterHeadLoadTimeout          = 30 * time.Second
)

type sharedHeadIndex struct {
	index     *clusteringindex.Index
	bytes     int64
	refs      int64 // guarded by vectorClusterHeads.mu
	cacheRefs int64 // number of LRU cache entries referencing this shared index
}

type cachedHead struct {
	owner   *vectorClusterHeads
	binding clusterquery.Binding
	shared  *sharedHeadIndex
	files   string
	refs    atomic.Int64
}

func (h *cachedHead) release() {
	if h.refs.Add(-1) != 0 {
		return
	}
	if h.shared == nil {
		return
	}
	var toClose *clusteringindex.Index
	s := h.owner
	s.mu.Lock()
	h.shared.refs--
	if h.shared.refs == 0 {
		if s.byFiles[h.files] == h.shared {
			delete(s.byFiles, h.files)
		}
		toClose = h.shared.index
	}
	s.mu.Unlock()
	if toClose != nil {
		toClose.Close()
	}
}

// A vchannel keeps a bounded set of immutable versions bounded by both entry
// count and total native memory bytes. Cold scopes warm asynchronously in the
// background so the search hot path never stalls on object-storage downloads.
type vectorClusterHeads struct {
	mu          sync.Mutex
	cm          storage.ChunkManager
	capacity    int
	maxBytes    int64
	cachedBytes int64
	cache       *lru.Cache[headKey, *cachedHead]
	byFiles     map[string]*sharedHeadIndex
	pending     map[headKey]chan struct{}
	toClose     []*clusteringindex.Index
	loadCtx     context.Context
	loadCancel  context.CancelFunc
	loadWg      sync.WaitGroup
	closed      bool
}

func headFilesKey(files []string) string { return strings.Join(files, "\x00") }

func (s *vectorClusterHeads) effectiveLimitsLocked() (int, int64) {
	capSize := s.capacity
	maxBytes := s.maxBytes
	if p := paramtable.GetIfInitialized(); p != nil {
		if capSize <= 0 {
			capSize = p.StreamingCfg.ClusterHeadCacheCapacity.GetAsInt()
		}
		if maxBytes <= 0 {
			if mb := p.StreamingCfg.ClusterHeadMaxMemoryMB.GetAsInt64(); mb > 0 {
				maxBytes = mb << 20
			}
		}
	}
	if capSize <= 0 {
		capSize = defaultClusterHeadCacheCapacity
	}
	if maxBytes <= 0 {
		maxBytes = defaultClusterHeadMaxBytes
	}
	return capSize, maxBytes
}

func (s *vectorClusterHeads) initLocked() {
	if s.cache != nil {
		return
	}
	capSize, maxBytes := s.effectiveLimitsLocked()
	s.capacity = capSize
	s.maxBytes = maxBytes
	s.byFiles = make(map[string]*sharedHeadIndex)
	s.cache, _ = lru.NewWithEvict(capSize, func(_ headKey, h *cachedHead) {
		if h.shared != nil && h.shared.cacheRefs > 0 {
			h.shared.cacheRefs--
			if h.shared.cacheRefs == 0 {
				s.cachedBytes -= h.shared.bytes
			}
		}
		s.releaseHeadLocked(h)
	})
	s.pending = make(map[headKey]chan struct{})
	s.loadCtx, s.loadCancel = context.WithCancel(context.Background())
}

func (s *vectorClusterHeads) releaseHeadLocked(h *cachedHead) {
	if h.refs.Add(-1) != 0 {
		return
	}
	if h.shared == nil {
		return
	}
	h.shared.refs--
	if h.shared.refs == 0 {
		if s.byFiles[h.files] == h.shared {
			delete(s.byFiles, h.files)
		}
		s.toClose = append(s.toClose, h.shared.index)
	}
}

func (s *vectorClusterHeads) drainToCloseLocked() []*clusteringindex.Index {
	if len(s.toClose) == 0 {
		return nil
	}
	out := s.toClose
	s.toClose = nil
	return out
}

func closeHeadIndexes(indexes []*clusteringindex.Index) {
	for _, idx := range indexes {
		if idx != nil {
			idx.Close()
		}
	}
}

func (s *vectorClusterHeads) retainLocked(key headKey) (*clusterquery.Binding, func()) {
	if head, ok := s.cache.Get(key); ok {
		head.refs.Add(1)
		return &head.binding, head.release
	}
	return nil, nil
}

func (s *vectorClusterHeads) validateRef(ref *clusteringpb.ClusterSnapshotRef) (headKey, bool) {
	if s == nil || s.cm == nil || !metautil.MatchesClusterStatsSnapshotPath(ref) {
		return headKey{}, false
	}
	if _, _, ok := metautil.ParseClusterStatsSnapshotPath(s.cm.RootPath(), ref.GetPath()); !ok {
		return headKey{}, false
	}
	scope := ref.GetScope()
	return headKey{scope.GetCollectionId(), scope.GetPartitionId(), scope.GetFieldId(), ref.GetVersion(), scope.GetChannel()}, true
}

func (s *vectorClusterHeads) ensureLoadingLocked(key headKey, ref *clusteringpb.ClusterSnapshotRef) chan struct{} {
	if ready, ok := s.pending[key]; ok {
		return ready
	}
	ready := make(chan struct{})
	s.pending[key] = ready
	clonedRef := proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
	parentCtx := s.loadCtx
	s.loadWg.Add(1)
	go func() {
		defer s.loadWg.Done()
		loadCtx, cancel := context.WithTimeout(parentCtx, clusterHeadLoadTimeout)
		head := s.load(loadCtx, clonedRef)
		cancel()

		s.mu.Lock()
		delete(s.pending, key)
		var toClose []*clusteringindex.Index
		if head != nil {
			if s.closed {
				s.releaseHeadLocked(head)
			} else {
				if head.shared != nil {
					s.byFiles[head.files] = head.shared
					if head.shared.cacheRefs == 0 {
						s.cachedBytes += head.shared.bytes
					}
					head.shared.cacheRefs++
				}
				s.cache.Add(key, head)
				for s.cache.Len() > 1 && s.maxBytes > 0 && s.cachedBytes > s.maxBytes {
					s.cache.RemoveOldest()
				}
			}
			toClose = s.drainToCloseLocked()
		}
		close(ready)
		s.mu.Unlock()
		closeHeadIndexes(toClose)
	}()
	return ready
}

// tryAcquire returns a cached head binding immediately without blocking I/O.
// On a cache miss it schedules a deduplicated background load and returns nil
// so the search hot path falls back cleanly with zero tail-latency stall.
func (s *vectorClusterHeads) tryAcquire(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterquery.Binding, func()) {
	key, ok := s.validateRef(ref)
	if !ok || ctx.Err() != nil {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil
	}
	s.initLocked()
	if binding, release := s.retainLocked(key); binding != nil {
		return binding, release
	}
	s.ensureLoadingLocked(key, ref)
	return nil, nil
}

func (s *vectorClusterHeads) acquire(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterquery.Binding, func()) {
	key, ok := s.validateRef(ref)
	if !ok {
		return nil, nil
	}
	s.mu.Lock()
	if s.closed || ctx.Err() != nil {
		s.mu.Unlock()
		return nil, nil
	}
	s.initLocked()
	if binding, release := s.retainLocked(key); binding != nil {
		s.mu.Unlock()
		return binding, release
	}
	ready := s.ensureLoadingLocked(key, ref)
	s.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, nil
	case <-ready:
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed {
			return nil, nil
		}
		return s.retainLocked(key)
	}
}

func (s *vectorClusterHeads) load(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) *cachedHead {
	blob, err := s.cm.Read(ctx, ref.GetPath())
	var snapshot clusteringpb.ClusterStatsSnapshot
	if err != nil || proto.Unmarshal(blob, &snapshot) != nil || clusterutil.ValidateSnapshotBinding(&snapshot, ref) != nil {
		return nil
	}
	// Scalar Cluster Index stores ranges inline and requires no head index or MCCC files.
	if clusterutil.IsScalarSnapshot(&snapshot) {
		head := &cachedHead{
			owner:   s,
			binding: clusterquery.Binding{Snapshot: &snapshot},
		}
		head.refs.Store(1)
		return head
	}
	vec := snapshot.GetVector()
	if vec == nil {
		return nil
	}
	fk := headFilesKey(vec.GetHeadIndexFiles())
	s.mu.Lock()
	var shared *sharedHeadIndex
	if existing := s.byFiles[fk]; existing != nil && !s.closed && existing.refs > 0 {
		existing.refs++
		shared = existing
	}
	s.mu.Unlock()
	if shared == nil {
		index, loadErr := clusteringindex.Load(ctx, s.cm, &snapshot)
		if loadErr != nil {
			return nil
		}
		shared = &sharedHeadIndex{index: index, bytes: index.ByteSize(), refs: 1}
	}
	var counts []int64
	if countFile := vec.GetClusterCountFile(); countFile != "" {
		if rawCounts, err := s.cm.Read(ctx, countFile); err == nil {
			if decoded, err := clusterutil.UnmarshalVectorClusterCounts(rawCounts, len(vec.GetClusterIds())); err == nil {
				counts = decoded
			}
		}
	}
	head := &cachedHead{
		owner:   s,
		binding: clusterquery.Binding{Snapshot: &snapshot, Head: shared.index, ClusterCounts: counts},
		shared:  shared,
		files:   fk,
	}
	head.refs.Store(1)
	return head
}

func (s *vectorClusterHeads) close() {
	s.mu.Lock()
	s.closed = true
	cancel := s.loadCancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.loadWg.Wait()

	s.mu.Lock()
	if s.cache != nil {
		s.cache.Purge()
	}
	clear(s.byFiles)
	s.cachedBytes = 0
	toClose := s.drainToCloseLocked()
	s.mu.Unlock()
	closeHeadIndexes(toClose)
}

func (r *ReadRuntime) RouteClusterSearch(ctx context.Context, plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard) {
	if r.vectorClusterHeads != nil {
		// Wait at most a tiny bounded window on cold cache misses; background head
		// loads continue asynchronously under vectorClusterHeads.loadCtx even if routeCtx expires.
		routeCtx, cancel := context.WithTimeout(ctx, clusterHeadRouteWaitWindow)
		defer cancel()
		routed, fallback := clusterquery.RoutePinned(routeCtx, plan, view, r.vectorClusterHeads.acquire)
		if routed > 0 {
			metrics.StreamingNodeClusterHeadScopes.WithLabelValues(paramtable.GetStringNodeID(), "routed").Add(float64(routed))
		}
		if fallback > 0 {
			metrics.StreamingNodeClusterHeadScopes.WithLabelValues(paramtable.GetStringNodeID(), "fallback").Add(float64(fallback))
		}
	}
}
