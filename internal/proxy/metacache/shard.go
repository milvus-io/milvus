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

package metacache

import (
	"container/list"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	metaCacheShardCount = 64
	fibonacciHash64Mult = uint64(11400714819323198485)
	s3fifoMaxFreq       = uint32(3)
	queueSmall          = uint8(0)
	queueMain           = uint8(1)
	lowWatermarkPct     = int64(95)
	mapShrinkMinPeak    = 4096
	minGhostCapacity    = 64
	maxGhostCapacity    = 65536
	evictBatchLimit     = 64
	evictScanBudget     = 1024
)

func shardIndex(id typeutil.UniqueID) int {
	return int((uint64(id) * fibonacciHash64Mult) >> 58)
}

func (m *MetaCache) shardFor(id typeutil.UniqueID) *metaCacheShard {
	return &m.shards[shardIndex(id)]
}

type cacheNode struct {
	info      *CollectionInfo
	freq      atomic.Uint32
	queueKind uint8
	elem      *list.Element
}

func (n *cacheNode) touch() {
	if cur := n.freq.Load(); cur < s3fifoMaxFreq {
		n.freq.CompareAndSwap(cur, cur+1)
	}
}

// ghostQueue is a bounded FIFO ring buffer with O(1) membership lookup that
// stores only 8-byte CollectionIDs for S3-FIFO ghost tracking.
// set maps each live ID to its current ring slot index so that overwriting a
// stale slot left behind by remove() never deletes a newer live entry for the
// same ID.
type ghostQueue struct {
	ring  []typeutil.UniqueID
	head  int
	count int
	set   map[typeutil.UniqueID]int
}

func (g *ghostQueue) contains(id typeutil.UniqueID) bool {
	if g.set == nil {
		return false
	}
	_, ok := g.set[id]
	return ok
}

func (g *ghostQueue) remove(id typeutil.UniqueID) {
	if g.set == nil {
		return
	}
	delete(g.set, id)
}

func (g *ghostQueue) add(id typeutil.UniqueID, capacity int) {
	if capacity <= 0 {
		return
	}
	if g.set == nil {
		g.set = make(map[typeutil.UniqueID]int)
	}
	if _, exists := g.set[id]; exists {
		return
	}
	if len(g.ring) != capacity {
		g.resize(capacity)
	}
	if g.count == len(g.ring) {
		slot := g.head
		oldest := g.ring[slot]
		if idx, ok := g.set[oldest]; ok && idx == slot {
			delete(g.set, oldest)
		}
		g.ring[slot] = id
		g.set[id] = slot
		g.head = (g.head + 1) % len(g.ring)
	} else {
		slot := (g.head + g.count) % len(g.ring)
		g.ring[slot] = id
		g.set[id] = slot
		g.count++
	}
}

func (g *ghostQueue) resize(newCap int) {
	newRing := make([]typeutil.UniqueID, newCap)
	newSet := make(map[typeutil.UniqueID]int, min(len(g.set), newCap))
	copied := 0
	if len(g.ring) > 0 && g.count > 0 && newCap > 0 {
		// Walk backward from the most recent slot so shrinking skips removed
		// holes and retains up to newCap newest live IDs.
		for i := g.count - 1; i >= 0 && copied < newCap; i-- {
			oldSlot := (g.head + i) % len(g.ring)
			id := g.ring[oldSlot]
			if idx, live := g.set[id]; !live || idx != oldSlot {
				continue
			}
			newRing[copied] = id
			copied++
		}
		// Reverse into FIFO order (oldest first) and rebuild slot indices.
		for l, r := 0, copied-1; l < r; l, r = l+1, r-1 {
			newRing[l], newRing[r] = newRing[r], newRing[l]
		}
		for slot := 0; slot < copied; slot++ {
			newSet[newRing[slot]] = slot
		}
	}
	g.ring = newRing
	g.head = 0
	g.count = copied
	g.set = newSet
}

type metaCacheShard struct {
	mu             sync.RWMutex
	collections    map[typeutil.UniqueID]*cacheNode
	partitionCache map[typeutil.UniqueID]*PartitionInfos

	// S3-FIFO queues
	smallQueue list.List
	mainQueue  list.List
	ghost      ghostQueue

	// Map shrink peak watermarks
	peakCollLen int
	peakPartLen int
}

func (s *metaCacheShard) ensureInitLocked() {
	if s.collections == nil {
		s.collections = make(map[typeutil.UniqueID]*cacheNode)
	}
	if s.partitionCache == nil {
		s.partitionCache = make(map[typeutil.UniqueID]*PartitionInfos)
	}
}

func (s *metaCacheShard) maybeShrinkMapsLocked() {
	if s.peakCollLen >= mapShrinkMinPeak && len(s.collections) < s.peakCollLen/4 {
		rebuilt := make(map[typeutil.UniqueID]*cacheNode, len(s.collections)*2)
		for k, v := range s.collections {
			rebuilt[k] = v
		}
		s.collections = rebuilt
		s.peakCollLen = len(rebuilt)
	}
	if s.peakPartLen >= mapShrinkMinPeak && len(s.partitionCache) < s.peakPartLen/4 {
		rebuilt := make(map[typeutil.UniqueID]*PartitionInfos, len(s.partitionCache)*2)
		for k, v := range s.partitionCache {
			rebuilt[k] = v
		}
		s.partitionCache = rebuilt
		s.peakPartLen = len(rebuilt)
	}
}

type metaCachePolicy struct {
	evictionEnabled bool
	shardMaxEntries int64
}

func loadMetaCachePolicy() metaCachePolicy {
	cfg := &paramtable.Get().ProxyCfg
	enabled1 := cfg.MetaCacheEvictionEnabled.GetAsBool()
	if !enabled1 {
		return metaCachePolicy{}
	}
	maxColls1 := cfg.MetaCacheMaxCollections.GetAsInt64()
	enabled2 := cfg.MetaCacheEvictionEnabled.GetAsBool()
	maxColls2 := cfg.MetaCacheMaxCollections.GetAsInt64()
	if !enabled2 || maxColls1 != maxColls2 {
		// Mid-transition config change observed; skip eviction on this write
		// rather than evicting with a torn pair.
		return metaCachePolicy{}
	}

	var shardMaxEntries int64
	if maxColls1 > 0 {
		shardMaxEntries = max(int64(1), maxColls1/metaCacheShardCount)
	}

	return metaCachePolicy{
		evictionEnabled: true,
		shardMaxEntries: shardMaxEntries,
	}
}

func lowWatermark(limit int64) int64 {
	if limit <= 0 {
		return 0
	}
	wm := limit * lowWatermarkPct / 100
	if wm < 1 {
		wm = 1
	}
	return wm
}

func computeGhostCapacity(shardMaxEntries int64) int {
	if shardMaxEntries > 0 {
		return int(max(int64(minGhostCapacity), min(shardMaxEntries, int64(maxGhostCapacity))))
	}
	return minGhostCapacity
}

func (m *MetaCache) reportSizeMetrics() {
	nodeID := paramtable.GetStringNodeID()
	m.metricsMu.Lock()
	metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection).Set(float64(m.totalEntries.Load()))
	metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypePartition).Set(float64(m.totalPartEntries.Load()))
	m.metricsMu.Unlock()
}

func recordEvictionMetric(cacheType, reason string) {
	metrics.ProxyMetaCacheEvictionsTotal.WithLabelValues(paramtable.GetStringNodeID(), cacheType, reason).Inc()
}

// evictShardBoundedLocked enforces the per-shard collection-count cap with 95%
// low-watermark hysteresis, self-eviction protection for keepID, and bounded
// per-call work (at most maxEvict evictions and maxScanSteps queue steps) so
// idxMu + shard.mu are never held for long even under large backlogs.
// Returns the number of evicted collections and whether the shard still exceeds
// its configured cap with evictable entries remaining for background trimming.
// Caller must hold idxMu.Lock() and shard.mu.Lock() (in that exact order).
func (m *MetaCache) evictShardBoundedLocked(
	shard *metaCacheShard,
	keepID typeutil.UniqueID,
	maxEvict int,
	maxScanSteps int,
) (evictedCount int, remaining bool) {
	policy := loadMetaCachePolicy()
	if !policy.evictionEnabled || policy.shardMaxEntries <= 0 {
		return 0, false
	}
	if int64(len(shard.collections)) <= policy.shardMaxEntries {
		return 0, false
	}

	targetEntries := lowWatermark(policy.shardMaxEntries)
	ghostCap := computeGhostCapacity(policy.shardMaxEntries)
	targetSmallEntries := max(int64(1), targetEntries/10)
	scanSteps := 0

	hasEvictable := func() bool {
		return len(shard.collections) > 0 && (keepID == 0 || len(shard.collections) != 1 || shard.collections[keepID] == nil)
	}

	for evictedCount < maxEvict && scanSteps < maxScanSteps && int64(len(shard.collections)) > targetEntries {
		if !hasEvictable() {
			break
		}

		preferSmall := shard.smallQueue.Len() > 0 && (shard.mainQueue.Len() == 0 || int64(shard.smallQueue.Len()) > targetSmallEntries)

		var evicted bool
		if preferSmall {
			evicted, _ = m.evictOneFromSmallLocked(shard, keepID, ghostCap, &scanSteps, maxScanSteps)
			if !evicted && scanSteps < maxScanSteps {
				evicted = m.evictOneFromMainLocked(shard, keepID, &scanSteps, maxScanSteps)
			}
		} else {
			evicted = m.evictOneFromMainLocked(shard, keepID, &scanSteps, maxScanSteps)
			if !evicted && scanSteps < maxScanSteps {
				var promoted bool
				evicted, promoted = m.evictOneFromSmallLocked(shard, keepID, ghostCap, &scanSteps, maxScanSteps)
				if !evicted && promoted && scanSteps < maxScanSteps {
					evicted = m.evictOneFromMainLocked(shard, keepID, &scanSteps, maxScanSteps)
				}
			}
		}
		if !evicted {
			break
		}
		evictedCount++
	}

	shard.maybeShrinkMapsLocked()
	remaining = int64(len(shard.collections)) > policy.shardMaxEntries && hasEvictable()
	return evictedCount, remaining
}

func (m *MetaCache) evictOneFromSmallLocked(
	shard *metaCacheShard,
	keepID typeutil.UniqueID,
	ghostCap int,
	scanSteps *int,
	maxScanSteps int,
) (evicted bool, promoted bool) {
	skippedKeep := false
	for shard.smallQueue.Len() > 0 && *scanSteps < maxScanSteps {
		elem := shard.smallQueue.Front()
		node := elem.Value.(*cacheNode)
		if node.info.CollID == keepID {
			if skippedKeep || shard.smallQueue.Len() == 1 {
				return false, promoted
			}
			skippedKeep = true
			*scanSteps++
			shard.smallQueue.MoveToBack(elem)
			continue
		}
		*scanSteps++
		if node.freq.Load() > 0 {
			shard.smallQueue.Remove(elem)
			node.freq.Store(0)
			node.queueKind = queueMain
			node.elem = shard.mainQueue.PushBack(node)
			promoted = true
			continue
		}
		victimID := node.info.CollID
		shard.ghost.add(victimID, ghostCap)
		m.evictCollectionEntryLocked(shard, victimID, metrics.MetaCacheEvictReasonCap)
		return true, promoted
	}
	return false, promoted
}

func (m *MetaCache) evictOneFromMainLocked(
	shard *metaCacheShard,
	keepID typeutil.UniqueID,
	scanSteps *int,
	maxScanSteps int,
) bool {
	if shard.mainQueue.Len() == 0 {
		return false
	}
	if shard.mainQueue.Len() == 1 && shard.mainQueue.Front().Value.(*cacheNode).info.CollID == keepID {
		return false
	}
	maxMainSteps := (int(s3fifoMaxFreq) + 1) * shard.mainQueue.Len()
	for step := 0; step < maxMainSteps && *scanSteps < maxScanSteps && shard.mainQueue.Len() > 0; step++ {
		*scanSteps++
		elem := shard.mainQueue.Front()
		node := elem.Value.(*cacheNode)
		if node.info.CollID == keepID {
			shard.mainQueue.MoveToBack(elem)
			continue
		}
		if freq := node.freq.Load(); freq > 0 {
			node.freq.Store(freq - 1)
			shard.mainQueue.MoveToBack(elem)
			continue
		}
		m.evictCollectionEntryLocked(shard, node.info.CollID, metrics.MetaCacheEvictReasonCap)
		return true
	}
	return false
}

// scheduleTrim triggers an on-demand, self-terminating background trimmer that
// converges all 64 shards in bounded batches without holding idxMu for long.
// Zero goroutines run when idle; safe to call from paramtable watchers.
func (m *MetaCache) scheduleTrim() {
	m.trimMu.Lock()
	if m.closed {
		m.trimMu.Unlock()
		return
	}
	if m.trimRunning {
		m.trimPending = true
		m.trimMu.Unlock()
		return
	}
	m.trimRunning = true
	m.trimPending = false
	m.trimWG.Add(1)
	m.trimMu.Unlock()

	go m.runTrimLoop()
}

func (m *MetaCache) runTrimLoop() {
	defer m.trimWG.Done()
	exitStopped := func() {
		m.trimMu.Lock()
		m.trimRunning = false
		m.trimPending = false
		m.trimMu.Unlock()
	}

	for {
		more := false
		for i := range m.shards {
			select {
			case <-m.stopCh:
				exitStopped()
				return
			default:
			}

			policy := loadMetaCachePolicy()
			if !policy.evictionEnabled || policy.shardMaxEntries <= 0 {
				more = false
				break
			}

			shard := &m.shards[i]
			// O(1) fast path: skip shards already within cap without touching idxMu.
			shard.mu.RLock()
			overCap := int64(len(shard.collections)) > policy.shardMaxEntries
			shard.mu.RUnlock()
			if !overCap {
				continue
			}

			// Strict global lock order: idxMu.Lock() -> shard.mu.Lock().
			m.idxMu.Lock()
			shard.mu.Lock()
			evicted, remaining := m.evictShardBoundedLocked(shard, 0, evictBatchLimit, evictScanBudget)
			shard.mu.Unlock()
			m.idxMu.Unlock()

			if evicted > 0 {
				m.reportSizeMetrics()
			}
			if remaining {
				more = true
			}
		}

		if more {
			select {
			case <-m.stopCh:
				exitStopped()
				return
			default:
				runtime.Gosched()
			}
			continue
		}

		m.trimMu.Lock()
		if m.trimPending && !m.closed {
			m.trimPending = false
			m.trimMu.Unlock()
			continue
		}
		m.trimRunning = false
		m.trimMu.Unlock()
		return
	}
}
