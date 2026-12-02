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
	clusterHeadCacheCapacity = 64
	clusterHeadAcquireWindow = 2 * time.Second
)

type sharedHeadIndex struct {
	index *clusteringindex.Index
	refs  int64 // guarded by clusterHeads.mu
}

type cachedHead struct {
	owner   *clusterHeads
	binding clusterquery.Binding
	shared  *sharedHeadIndex
	files   string
	refs    atomic.Int64
}

func (h *cachedHead) release() {
	if h.refs.Add(-1) != 0 {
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

// A vchannel keeps a bounded set of immutable versions. Manifest partial updates
// that preserve head_index_files share the same native sharedHeadIndex without reload.
type clusterHeads struct {
	mu       sync.Mutex
	cm       storage.ChunkManager
	capacity int
	cache    *lru.Cache[headKey, *cachedHead]
	byFiles  map[string]*sharedHeadIndex
	pending  map[headKey]chan struct{}
	toClose  []*clusteringindex.Index
	closed   bool
}

func headFilesKey(files []string) string { return strings.Join(files, "\x00") }

func (s *clusterHeads) releaseHeadLocked(h *cachedHead) {
	if h.refs.Add(-1) != 0 {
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

func (s *clusterHeads) drainToCloseLocked() []*clusteringindex.Index {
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

func (s *clusterHeads) retainLocked(key headKey) (*clusterquery.Binding, func()) {
	if head, ok := s.cache.Get(key); ok {
		head.refs.Add(1)
		return &head.binding, head.release
	}
	return nil, nil
}

func (s *clusterHeads) acquire(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterquery.Binding, func()) {
	if s == nil || s.cm == nil {
		return nil, nil
	}
	if !metautil.MatchesClusterStatsSnapshotPath(ref) {
		return nil, nil
	}
	if _, _, ok := metautil.ParseClusterStatsSnapshotPath(s.cm.RootPath(), ref.GetPath()); !ok {
		return nil, nil
	}
	scope := ref.GetScope()
	key := headKey{scope.GetCollectionId(), scope.GetPartitionId(), scope.GetFieldId(), ref.GetVersion(), scope.GetChannel()}
	s.mu.Lock()
	if s.closed || ctx.Err() != nil {
		s.mu.Unlock()
		return nil, nil
	}
	if s.cache == nil {
		capSize := s.capacity
		if capSize <= 0 {
			capSize = clusterHeadCacheCapacity
		}
		s.byFiles = make(map[string]*sharedHeadIndex)
		s.cache, _ = lru.NewWithEvict(capSize, func(_ headKey, h *cachedHead) {
			s.releaseHeadLocked(h)
		})
		s.pending = make(map[headKey]chan struct{})
	}
	if binding, release := s.retainLocked(key); binding != nil {
		s.mu.Unlock()
		return binding, release
	}
	if ready, ok := s.pending[key]; ok {
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil
		case <-ready:
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.retainLocked(key)
		}
	}
	ready := make(chan struct{})
	s.pending[key] = ready
	s.mu.Unlock()

	head := s.load(ctx, ref)
	s.mu.Lock()
	delete(s.pending, key)
	close(ready)
	if head == nil {
		s.mu.Unlock()
		return nil, nil
	}
	if s.closed {
		s.releaseHeadLocked(head)
		toClose := s.drainToCloseLocked()
		s.mu.Unlock()
		closeHeadIndexes(toClose)
		return nil, nil
	}
	s.byFiles[head.files] = head.shared
	s.cache.Add(key, head)
	binding, release := s.retainLocked(key)
	toClose := s.drainToCloseLocked()
	s.mu.Unlock()
	closeHeadIndexes(toClose)
	return binding, release
}

func (s *clusterHeads) load(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) *cachedHead {
	blob, err := s.cm.Read(ctx, ref.GetPath())
	var snapshot clusteringpb.ClusterStatsSnapshot
	if err != nil || proto.Unmarshal(blob, &snapshot) != nil || clusterutil.ValidateSnapshotBinding(&snapshot, ref) != nil {
		return nil
	}
	fk := headFilesKey(snapshot.GetHeadIndexFiles())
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
		shared = &sharedHeadIndex{index: index, refs: 1}
	}
	head := &cachedHead{
		owner:   s,
		binding: clusterquery.Binding{Snapshot: &snapshot, Head: shared.index},
		shared:  shared,
		files:   fk,
	}
	head.refs.Store(1)
	return head
}

func (s *clusterHeads) close() {
	s.mu.Lock()
	s.closed = true
	if s.cache != nil {
		s.cache.Purge()
	}
	clear(s.byFiles)
	toClose := s.drainToCloseLocked()
	s.mu.Unlock()
	closeHeadIndexes(toClose)
}

func (r *ReadRuntime) RouteClusterSearch(ctx context.Context, plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard) {
	if r.clusterHeads != nil {
		routeCtx, cancel := context.WithTimeout(ctx, clusterHeadAcquireWindow)
		defer cancel()
		routed, fallback := clusterquery.RoutePinned(routeCtx, plan, view, r.clusterHeads.acquire)
		if routed > 0 {
			metrics.StreamingNodeClusterHeadScopes.WithLabelValues(paramtable.GetStringNodeID(), "routed").Add(float64(routed))
		}
		if fallback > 0 {
			metrics.StreamingNodeClusterHeadScopes.WithLabelValues(paramtable.GetStringNodeID(), "fallback").Add(float64(fallback))
		}
	}
}
