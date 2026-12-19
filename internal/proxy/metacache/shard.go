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
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	metaCacheShardCount   = 64
	fibonacciHash64Mult   = uint64(11400714819323198485)
	s3fifoMaxFreq         = uint32(3)
	queueSmall            = uint8(0)
	queueMain             = uint8(1)
	lowWatermarkPct       = int64(95)
	mapShrinkMinPeak      = 4096
	maxTTLEvictPerShard   = 64
	minCleanupInterval    = 100 * time.Millisecond
	maxCleanupInterval    = 2 * time.Minute
	minGhostCapacity      = 64
	maxGhostCapacity      = 65536
	estBytesPerGhostEntry = 1024
)

func shardIndex(id typeutil.UniqueID) int {
	return int((uint64(id) * fibonacciHash64Mult) >> 58)
}

func (m *MetaCache) shardFor(id typeutil.UniqueID) *metaCacheShard {
	return &m.shards[shardIndex(id)]
}

type cacheNode struct {
	info           *CollectionInfo
	estBytes       int64
	freq           atomic.Uint32
	lastAccessUnix atomic.Int64
	queueKind      uint8
	elem           *list.Element
}

func (n *cacheNode) touch(nowUnix int64) {
	if cur := n.freq.Load(); cur < s3fifoMaxFreq {
		n.freq.CompareAndSwap(cur, cur+1)
	}
	if n.lastAccessUnix.Load() != nowUnix {
		n.lastAccessUnix.Store(nowUnix)
	}
}

type partCacheNode struct {
	collID         typeutil.UniqueID
	infos          *PartitionInfos
	estBytes       int64
	lastAccessUnix atomic.Int64
	elem           *list.Element
}

func (n *partCacheNode) touch(nowUnix int64) {
	if n.lastAccessUnix.Load() != nowUnix {
		n.lastAccessUnix.Store(nowUnix)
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
	newSet := make(map[typeutil.UniqueID]int, min(g.count, newCap))
	copied := 0
	// Keep the most recent live entries when shrinking.
	startOffset := 0
	if g.count > newCap {
		startOffset = g.count - newCap
	}
	for i := startOffset; i < g.count; i++ {
		oldSlot := (g.head + i) % len(g.ring)
		id := g.ring[oldSlot]
		if idx, live := g.set[id]; !live || idx != oldSlot {
			continue
		}
		if copied == newCap {
			break
		}
		newRing[copied] = id
		newSet[id] = copied
		copied++
	}
	g.ring = newRing
	g.head = 0
	g.count = copied
	g.set = newSet
}

type metaCacheShard struct {
	mu             sync.RWMutex
	collections    map[typeutil.UniqueID]*cacheNode
	partitionCache map[typeutil.UniqueID]*partCacheNode

	// S3-FIFO queues
	smallQueue list.List
	mainQueue  list.List
	smallBytes int64
	ghost      ghostQueue

	// Partition cache FIFO for priority degrade eviction
	partQueue list.List

	// Accounting and map shrink watermarks
	usedCollBytes int64
	usedPartBytes int64
	peakCollLen   int
	peakPartLen   int

	// Shadow S3-FIFO simulator (allocated lazily only when shadowMode is active)
	shadow *shadowShard
}

func (s *metaCacheShard) ensureInitLocked() {
	if s.collections == nil {
		s.collections = make(map[typeutil.UniqueID]*cacheNode)
	}
	if s.partitionCache == nil {
		s.partitionCache = make(map[typeutil.UniqueID]*partCacheNode)
	}
}

func (s *metaCacheShard) usedBytes() int64 {
	return s.usedCollBytes + s.usedPartBytes
}

func (s *metaCacheShard) needsMapShrink() bool {
	return (s.peakCollLen >= mapShrinkMinPeak && len(s.collections) < s.peakCollLen/4) ||
		(s.peakPartLen >= mapShrinkMinPeak && len(s.partitionCache) < s.peakPartLen/4)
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
		rebuilt := make(map[typeutil.UniqueID]*partCacheNode, len(s.partitionCache)*2)
		for k, v := range s.partitionCache {
			rebuilt[k] = v
		}
		s.partitionCache = rebuilt
		s.peakPartLen = len(rebuilt)
	}
}

type metaCachePolicy struct {
	evictionEnabled bool
	shadowMode      bool
	shardMaxBytes   int64
	shardMaxEntries int64
	idleTTLSec      int64
}

func loadMetaCachePolicy() metaCachePolicy {
	cfg := &paramtable.Get().ProxyCfg
	evictionEnabled := cfg.MetaCacheEvictionEnabled.GetAsBool()
	shadowMode := cfg.MetaCacheShadowMode.GetAsBool()
	maxMem := cfg.MetaCacheMaxMemoryBytes.GetAsInt64()
	maxColls := cfg.MetaCacheMaxCollections.GetAsInt64()
	idleTTL := cfg.MetaCacheIdleTTL.GetAsInt64()

	var shardMaxBytes int64
	if maxMem > 0 {
		shardMaxBytes = max(int64(1), maxMem/metaCacheShardCount)
	}
	var shardMaxEntries int64
	if maxColls > 0 {
		shardMaxEntries = max(int64(1), maxColls/metaCacheShardCount)
	}

	return metaCachePolicy{
		evictionEnabled: evictionEnabled,
		shadowMode:      shadowMode,
		shardMaxBytes:   shardMaxBytes,
		shardMaxEntries: shardMaxEntries,
		idleTTLSec:      idleTTL,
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

func computeGhostCapacity(shardBudgetBytes, shardMaxEntries int64) int {
	if shardMaxEntries > 0 {
		return int(max(int64(minGhostCapacity), min(shardMaxEntries, int64(maxGhostCapacity))))
	}
	if shardBudgetBytes > 0 {
		est := shardBudgetBytes / estBytesPerGhostEntry
		return int(max(int64(minGhostCapacity), min(est, int64(maxGhostCapacity))))
	}
	return minGhostCapacity
}

func (m *MetaCache) nowUnix() int64 {
	if m.nowFunc != nil {
		return m.nowFunc()
	}
	return time.Now().Unix()
}

func (m *MetaCache) reportSizeMetrics() {
	nodeID := paramtable.GetStringNodeID()
	metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection).Set(float64(m.totalEntries.Load()))
	metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypePartition).Set(float64(m.totalPartEntries.Load()))
	metrics.ProxyMetaCacheEstimatedBytes.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection).Set(float64(m.totalUsedBytes.Load()))
	metrics.ProxyMetaCacheEstimatedBytes.WithLabelValues(nodeID, metrics.MetaCacheTypePartition).Set(float64(m.totalPartBytes.Load()))
}

func recordEvictionMetric(cacheType, reason string) {
	metrics.ProxyMetaCacheEvictionsTotal.WithLabelValues(paramtable.GetStringNodeID(), cacheType, reason).Inc()
}

// evictPartitionNodeLocked removes a single partitionCache entry while keeping
// its owning CollectionInfo intact. Caller must hold shard.mu.Lock().
func (m *MetaCache) evictPartitionNodeLocked(shard *metaCacheShard, pn *partCacheNode, reason string) {
	if pn == nil {
		return
	}
	if pn.elem != nil {
		shard.partQueue.Remove(pn.elem)
		pn.elem = nil
	}
	delete(shard.partitionCache, pn.collID)
	m.sfPartitionCache.Forget(buildPartitionCacheKey(pn.collID))
	shard.usedPartBytes -= pn.estBytes
	m.totalPartEntries.Add(-1)
	m.totalPartBytes.Add(-pn.estBytes)
	recordEvictionMetric(metrics.MetaCacheTypePartition, reason)
}

// evictColdPartitionsLocked performs Step 1 priority degrade eviction inside a
// single shard when the byte budget is exceeded. Caller must hold shard.mu.Lock().
func (m *MetaCache) evictColdPartitionsLocked(shard *metaCacheShard, keepID typeutil.UniqueID, targetBytes int64) {
	for e := shard.partQueue.Front(); e != nil && shard.usedBytes() > targetBytes; {
		next := e.Next()
		pn := e.Value.(*partCacheNode)
		if pn.collID != keepID {
			m.evictPartitionNodeLocked(shard, pn, metrics.MetaCacheEvictReasonMemory)
		}
		e = next
	}
}

// evictShardLocked enforces per-shard memory and collection-count budgets with
// 95% low-watermark hysteresis and self-eviction protection for keepID.
// Caller must hold idxMu.Lock() and shard.mu.Lock() (in that exact order).
func (m *MetaCache) evictShardLocked(shard *metaCacheShard, keepID typeutil.UniqueID, policy metaCachePolicy) {
	if !policy.evictionEnabled {
		return
	}
	overMem := policy.shardMaxBytes > 0 && shard.usedBytes() > policy.shardMaxBytes
	overCap := policy.shardMaxEntries > 0 && int64(len(shard.collections)) > policy.shardMaxEntries
	if !overMem && !overCap {
		return
	}

	targetBytes := lowWatermark(policy.shardMaxBytes)
	targetEntries := lowWatermark(policy.shardMaxEntries)

	// Step 1: prioritize evicting cold partitionCache entries when over memory budget.
	if overMem {
		m.evictColdPartitionsLocked(shard, keepID, targetBytes)
	}

	// Step 2: S3-FIFO whole-collection eviction if still above low watermark.
	stillOver := func() (bool, string) {
		if overMem && policy.shardMaxBytes > 0 && shard.usedBytes() > targetBytes {
			return true, metrics.MetaCacheEvictReasonMemory
		}
		if overCap && policy.shardMaxEntries > 0 && int64(len(shard.collections)) > targetEntries {
			return true, metrics.MetaCacheEvictReasonCap
		}
		return false, ""
	}

	ghostCap := computeGhostCapacity(policy.shardMaxBytes, policy.shardMaxEntries)
	targetSmallEntries := max(int64(1), targetEntries/10)
	targetSmallBytes := max(int64(1), targetBytes/10)

	for {
		need, reason := stillOver()
		if !need {
			break
		}
		if len(shard.collections) == 0 || (keepID != 0 && len(shard.collections) == 1 && shard.collections[keepID] != nil) {
			break
		}

		preferSmall := shard.smallQueue.Len() > 0 && (shard.mainQueue.Len() == 0 ||
			(policy.shardMaxEntries > 0 && int64(shard.smallQueue.Len()) > targetSmallEntries) ||
			(policy.shardMaxBytes > 0 && shard.smallBytes > targetSmallBytes))

		var evicted bool
		if preferSmall {
			evicted = m.evictOneFromSmallLocked(shard, keepID, ghostCap, reason)
			if !evicted {
				evicted = m.evictOneFromMainLocked(shard, keepID, reason)
			}
		} else {
			evicted = m.evictOneFromMainLocked(shard, keepID, reason)
			if !evicted {
				evicted = m.evictOneFromSmallLocked(shard, keepID, ghostCap, reason)
			}
		}
		if !evicted {
			break
		}
	}

	shard.maybeShrinkMapsLocked()
}

func (m *MetaCache) evictOneFromSmallLocked(
	shard *metaCacheShard,
	keepID typeutil.UniqueID,
	ghostCap int,
	reason string,
) bool {
	skippedKeep := false
	for shard.smallQueue.Len() > 0 {
		elem := shard.smallQueue.Front()
		node := elem.Value.(*cacheNode)
		if node.info.CollID == keepID {
			if skippedKeep || shard.smallQueue.Len() == 1 {
				return false
			}
			skippedKeep = true
			shard.smallQueue.MoveToBack(elem)
			continue
		}
		if node.freq.Load() > 0 {
			shard.smallQueue.Remove(elem)
			shard.smallBytes -= node.estBytes
			node.freq.Store(0)
			node.queueKind = queueMain
			node.elem = shard.mainQueue.PushBack(node)
			continue
		}
		victimID := node.info.CollID
		shard.ghost.add(victimID, ghostCap)
		m.evictCollectionEntryLocked(shard, victimID, reason)
		return true
	}
	return false
}

func (m *MetaCache) evictOneFromMainLocked(
	shard *metaCacheShard,
	keepID typeutil.UniqueID,
	reason string,
) bool {
	skippedKeep := false
	for shard.mainQueue.Len() > 0 {
		elem := shard.mainQueue.Front()
		node := elem.Value.(*cacheNode)
		if node.info.CollID == keepID {
			if skippedKeep || shard.mainQueue.Len() == 1 {
				return false
			}
			skippedKeep = true
			shard.mainQueue.MoveToBack(elem)
			continue
		}
		if freq := node.freq.Load(); freq > 0 {
			node.freq.Store(freq - 1)
			shard.mainQueue.MoveToBack(elem)
			continue
		}
		m.evictCollectionEntryLocked(shard, node.info.CollID, reason)
		return true
	}
	return false
}

func cleanupInterval(ttlSec int64) time.Duration {
	if ttlSec <= 0 {
		return maxCleanupInterval
	}
	interval := time.Duration(ttlSec) * time.Second / 4
	if interval < minCleanupInterval {
		return minCleanupInterval
	}
	if interval > maxCleanupInterval {
		return maxCleanupInterval
	}
	return interval
}

func (m *MetaCache) ensureCleanupLoop() {
	policy := loadMetaCachePolicy()
	if !policy.evictionEnabled || policy.idleTTLSec <= 0 {
		return
	}
	m.cleanupMu.Lock()
	defer m.cleanupMu.Unlock()
	if m.closed || m.cleanupStarted {
		return
	}
	m.cleanupStarted = true
	m.cleanupWG.Add(1)
	go m.cleanupLoop()
}

func (m *MetaCache) cleanupLoop() {
	defer m.cleanupWG.Done()
	for {
		policy := loadMetaCachePolicy()
		if !policy.evictionEnabled || policy.idleTTLSec <= 0 {
			select {
			case <-m.stopCh:
				return
			case <-m.cleanupWakeCh:
				continue
			}
		}

		timer := time.NewTimer(cleanupInterval(policy.idleTTLSec))
		select {
		case <-m.stopCh:
			timer.Stop()
			return
		case <-m.cleanupWakeCh:
			timer.Stop()
			continue
		case <-timer.C:
			m.cleanupIdleOnce()
		}
	}
}

func (m *MetaCache) cleanupIdleOnce() {
	policy := loadMetaCachePolicy()
	if !policy.evictionEnabled || policy.idleTTLSec <= 0 {
		return
	}
	cutoff := m.nowUnix() - policy.idleTTLSec
	anyEvicted := false

	for i := range m.shards {
		select {
		case <-m.stopCh:
			return
		default:
		}

		shard := &m.shards[i]
		var expiredColls []typeutil.UniqueID
		var expiredParts []typeutil.UniqueID
		var needShrink bool

		shard.mu.RLock()
		for e := shard.smallQueue.Front(); e != nil && len(expiredColls) < maxTTLEvictPerShard; e = e.Next() {
			node := e.Value.(*cacheNode)
			if node.lastAccessUnix.Load() <= cutoff {
				expiredColls = append(expiredColls, node.info.CollID)
			}
		}
		for e := shard.mainQueue.Front(); e != nil && len(expiredColls) < maxTTLEvictPerShard; e = e.Next() {
			node := e.Value.(*cacheNode)
			if node.lastAccessUnix.Load() <= cutoff {
				expiredColls = append(expiredColls, node.info.CollID)
			}
		}
		for e := shard.partQueue.Front(); e != nil && len(expiredParts) < maxTTLEvictPerShard; e = e.Next() {
			pn := e.Value.(*partCacheNode)
			if pn.lastAccessUnix.Load() <= cutoff {
				expiredParts = append(expiredParts, pn.collID)
			}
		}
		needShrink = shard.needsMapShrink()
		shard.mu.RUnlock()

		if len(expiredColls) > 0 {
			// Strict lock order: idxMu -> shard.mu
			m.idxMu.Lock()
			shard.mu.Lock()
			for _, id := range expiredColls {
				if node, ok := shard.collections[id]; ok && node.lastAccessUnix.Load() <= cutoff {
					m.evictCollectionEntryLocked(shard, id, metrics.MetaCacheEvictReasonTTL)
					anyEvicted = true
				}
			}
			for _, id := range expiredParts {
				if pn, ok := shard.partitionCache[id]; ok && pn.lastAccessUnix.Load() <= cutoff {
					m.evictPartitionNodeLocked(shard, pn, metrics.MetaCacheEvictReasonTTL)
					anyEvicted = true
				}
			}
			shard.maybeShrinkMapsLocked()
			shard.mu.Unlock()
			m.idxMu.Unlock()
		} else if len(expiredParts) > 0 || needShrink {
			shard.mu.Lock()
			for _, id := range expiredParts {
				if pn, ok := shard.partitionCache[id]; ok && pn.lastAccessUnix.Load() <= cutoff {
					m.evictPartitionNodeLocked(shard, pn, metrics.MetaCacheEvictReasonTTL)
					anyEvicted = true
				}
			}
			shard.maybeShrinkMapsLocked()
			shard.mu.Unlock()
		}
	}

	if anyEvicted {
		m.reportSizeMetrics()
	}
}
