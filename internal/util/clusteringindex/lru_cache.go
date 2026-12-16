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

package clusteringindex

import (
	"container/list"
	"context"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

const (
	defaultProcessHeadCacheEntries   = 64
	defaultProcessHeadCacheMaxMemory = 512 * 1024 * 1024 // 512 MiB
)

// CachedHeadLease holds one reference-counted pin on a cached Knowhere HeadIndex.
// Call Release() when the compaction or refresh task finishes.
type CachedHeadLease struct {
	entry *cachedHeadEntry
	done  atomic.Bool
}

func (l *CachedHeadLease) Index() *Index {
	if l == nil || l.entry == nil {
		return nil
	}
	return l.entry.idx
}

func (l *CachedHeadLease) Release() {
	if l == nil || l.entry == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	l.entry.release()
}

type cachedHeadEntry struct {
	cache  *ProcessHeadCache
	key    string
	idx    *Index
	bytes  int64
	elem   *list.Element
	leases int
}

func (e *cachedHeadEntry) release() {
	if e.cache != nil {
		e.cache.releaseEntry(e)
		return
	}
	if e.idx != nil {
		e.idx.Close()
		e.idx = nil
	}
}

type inflightHeadLoad struct {
	done          chan struct{}
	cancelLoad    context.CancelFunc
	activeWaiters int
	completed     bool
	entry         *cachedHeadEntry
	err           error
}

// ProcessHeadCache is a thread-safe, singleflight, reference-counted LRU cache of Knowhere HeadIndex
// instances keyed by immutable head_index_files paths. Eviction decrements the cache's own reference
// and destroys the native C++ index outside the mutex once all in-flight leases release.
type ProcessHeadCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	usedBytes  int64
	lru        *list.List
	items      map[string]*list.Element
	inflight   map[string]*inflightHeadLoad
}

var defaultDataNodeHeadCache = NewProcessHeadCache(defaultProcessHeadCacheEntries, defaultProcessHeadCacheMaxMemory)

// DefaultProcessHeadCache returns the DataNode process-wide shared HeadIndex LRU cache.
func DefaultProcessHeadCache() *ProcessHeadCache {
	return defaultDataNodeHeadCache
}

func NewProcessHeadCache(maxEntries int, maxBytes int64) *ProcessHeadCache {
	if maxEntries <= 0 {
		maxEntries = defaultProcessHeadCacheEntries
	}
	if maxBytes <= 0 {
		maxBytes = defaultProcessHeadCacheMaxMemory
	}
	return &ProcessHeadCache{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		lru:        list.New(),
		items:      make(map[string]*list.Element),
		inflight:   make(map[string]*inflightHeadLoad),
	}
}

func headFilesCacheKey(snapshot *clusteringpb.ClusterStatsSnapshot) string {
	vec := snapshot.GetVector()
	if vec == nil {
		return ""
	}
	return strings.Join(vec.GetHeadIndexFiles(), "\x00")
}

// Acquire returns a pinned CachedHeadLease for snapshot.Vector.HeadIndexFiles,
// loading from cm at most once on concurrent misses. Individual caller context
// cancellations do not abort a shared load while at least one waiter remains active.
func (c *ProcessHeadCache) Acquire(
	ctx context.Context,
	cm storage.ChunkManager,
	snapshot *clusteringpb.ClusterStatsSnapshot,
) (*CachedHeadLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := headFilesCacheKey(snapshot)
	c.mu.Lock()
	if elem, ok := c.items[key]; ok {
		c.lru.MoveToFront(elem)
		entry := elem.Value.(*cachedHeadEntry)
		entry.leases++
		c.mu.Unlock()
		return &CachedHeadLease{entry: entry}, nil
	}
	call, ok := c.inflight[key]
	if ok {
		call.activeWaiters++
		c.mu.Unlock()
	} else {
		loadCtx, cancelLoad := context.WithCancel(context.WithoutCancel(ctx))
		call = &inflightHeadLoad{
			done:          make(chan struct{}),
			cancelLoad:    cancelLoad,
			activeWaiters: 1,
		}
		c.inflight[key] = call
		c.mu.Unlock()
		go func() {
			defer cancelLoad()
			c.runSingleflightLoad(loadCtx, key, call, cm, snapshot)
		}()
	}

	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		return &CachedHeadLease{entry: call.entry}, nil
	case <-ctx.Done():
		var cancel context.CancelFunc
		var extraEntry *cachedHeadEntry
		c.mu.Lock()
		if !call.completed {
			call.activeWaiters--
			if call.activeWaiters == 0 {
				if c.inflight[key] == call {
					delete(c.inflight, key)
				}
				cancel = call.cancelLoad
			}
		} else if call.err == nil {
			extraEntry = call.entry
		}
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		if extraEntry != nil {
			extraEntry.release()
		}
		return nil, ctx.Err()
	}
}

func (c *ProcessHeadCache) runSingleflightLoad(
	loadCtx context.Context,
	key string,
	call *inflightHeadLoad,
	cm storage.ChunkManager,
	snapshot *clusteringpb.ClusterStatsSnapshot,
) {
	idx, err := Load(loadCtx, cm, snapshot)
	if err != nil {
		c.mu.Lock()
		call.completed = true
		if c.inflight[key] == call {
			delete(c.inflight, key)
		}
		call.err = err
		close(call.done)
		c.mu.Unlock()
		return
	}

	entry := &cachedHeadEntry{
		cache: c,
		key:   key,
		idx:   idx,
		bytes: max(int64(1), idx.ByteSize()),
	}

	var toClose []*Index
	c.mu.Lock()
	call.completed = true
	if c.inflight[key] == call {
		delete(c.inflight, key)
	}
	var target *cachedHeadEntry
	if existingElem, ok := c.items[key]; ok {
		c.lru.MoveToFront(existingElem)
		target = existingElem.Value.(*cachedHeadEntry)
		target.leases += call.activeWaiters
		toClose = append(toClose, idx)
		c.evictIdleLocked(&toClose)
	} else if call.activeWaiters == 0 && entry.bytes > c.maxBytes {
		// Do not retain an unleased oversized head index.
		entry.idx = nil
		toClose = append(toClose, idx)
		target = entry
	} else {
		entry.leases = call.activeWaiters
		entry.elem = c.lru.PushFront(entry)
		c.items[key] = entry.elem
		c.usedBytes += entry.bytes
		c.evictIdleLocked(&toClose)
		target = entry
	}
	call.entry = target
	close(call.done)
	c.mu.Unlock()

	// Destroy evicted/duplicate native C++ heads outside mutex so destructors never hold c.mu.
	for _, stale := range toClose {
		stale.Close()
	}
}

func (c *ProcessHeadCache) evictEntryLocked(victim *cachedHeadEntry, toClose *[]*Index) {
	if victim.elem != nil {
		c.lru.Remove(victim.elem)
		victim.elem = nil
		delete(c.items, victim.key)
		c.usedBytes -= victim.bytes
	}
	if victim.idx != nil {
		*toClose = append(*toClose, victim.idx)
		victim.idx = nil
	}
}

func (c *ProcessHeadCache) evictIdleLocked(toClose *[]*Index) {
	for elem := c.lru.Back(); elem != nil && (c.lru.Len() > c.maxEntries || c.usedBytes > c.maxBytes); {
		prev := elem.Prev()
		victim := elem.Value.(*cachedHeadEntry)
		if victim.leases > 0 {
			elem = prev
			continue
		}
		c.evictEntryLocked(victim, toClose)
		elem = prev
	}
}

func (c *ProcessHeadCache) releaseEntry(e *cachedHeadEntry) {
	var toClose []*Index
	c.mu.Lock()
	if e.leases > 0 {
		e.leases--
	}
	if e.leases == 0 {
		if e.elem == nil {
			if e.idx != nil {
				toClose = append(toClose, e.idx)
				e.idx = nil
			}
		} else if e.bytes > c.maxBytes {
			c.evictEntryLocked(e, &toClose)
		}
	}
	c.evictIdleLocked(&toClose)
	c.mu.Unlock()
	for _, idx := range toClose {
		idx.Close()
	}
}
