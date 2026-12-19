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
	"sync/atomic"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type shadowNode struct {
	id        typeutil.UniqueID
	collBytes int64
	partBytes int64
	freq      atomic.Uint32
	queueKind uint8
	elem      *list.Element
	partElem  *list.Element
}

func (n *shadowNode) touch() {
	if cur := n.freq.Load(); cur < s3fifoMaxFreq {
		n.freq.CompareAndSwap(cur, cur+1)
	}
}

// shadowShard runs a lightweight ID-only S3-FIFO simulation when
// evictionEnabled == false && shadowMode == true. It tracks projected evictions
// without mutating any real cache entries. All methods are guarded by the
// owning metaCacheShard.mu (touch is safe under RLock).
type shadowShard struct {
	entries    map[typeutil.UniqueID]*shadowNode
	smallQueue list.List
	mainQueue  list.List
	partQueue  list.List
	ghost      ghostQueue
	smallBytes int64
	usedBytes  int64
}

func newShadowShard() *shadowShard {
	return &shadowShard{
		entries: make(map[typeutil.UniqueID]*shadowNode),
	}
}

func (s *shadowShard) putCollection(
	id typeutil.UniqueID,
	collBytes int64,
	budgetBytes int64,
	maxEntries int64,
	onEvict func(cacheType string),
) {
	if node, ok := s.entries[id]; ok {
		delta := collBytes - node.collBytes
		node.collBytes = collBytes
		s.usedBytes += delta
		if node.queueKind == queueSmall {
			s.smallBytes += delta
		}
		node.touch()
	} else {
		node = &shadowNode{
			id:        id,
			collBytes: collBytes,
		}
		if s.ghost.contains(id) {
			s.ghost.remove(id)
			node.queueKind = queueMain
			node.elem = s.mainQueue.PushBack(node)
		} else {
			node.queueKind = queueSmall
			node.elem = s.smallQueue.PushBack(node)
			s.smallBytes += collBytes
		}
		s.entries[id] = node
		s.usedBytes += collBytes
	}

	s.evict(id, budgetBytes, maxEntries, onEvict)
}

func (s *shadowShard) putPartition(
	id typeutil.UniqueID,
	partBytes int64,
	budgetBytes int64,
	maxEntries int64,
	onEvict func(cacheType string),
) {
	node, ok := s.entries[id]
	if !ok {
		return
	}
	delta := partBytes - node.partBytes
	node.partBytes = partBytes
	s.usedBytes += delta
	if node.partElem != nil {
		s.partQueue.MoveToBack(node.partElem)
	} else {
		node.partElem = s.partQueue.PushBack(node)
	}
	s.evict(id, budgetBytes, maxEntries, onEvict)
}

func (s *shadowShard) remove(id typeutil.UniqueID) {
	node, ok := s.entries[id]
	if !ok {
		return
	}
	if node.elem != nil {
		if node.queueKind == queueSmall {
			s.smallQueue.Remove(node.elem)
			s.smallBytes -= node.collBytes
		} else {
			s.mainQueue.Remove(node.elem)
		}
		node.elem = nil
	}
	if node.partElem != nil {
		s.partQueue.Remove(node.partElem)
		node.partElem = nil
	}
	s.usedBytes -= node.collBytes + node.partBytes
	delete(s.entries, id)
}

func (s *shadowShard) evict(
	keepID typeutil.UniqueID,
	budgetBytes int64,
	maxEntries int64,
	onEvict func(cacheType string),
) {
	overMem := budgetBytes > 0 && s.usedBytes > budgetBytes
	overCap := maxEntries > 0 && int64(len(s.entries)) > maxEntries
	if !overMem && !overCap {
		return
	}

	targetBytes := lowWatermark(budgetBytes)
	targetEntries := lowWatermark(maxEntries)

	// Step 1: prioritize evicting cold shadow partition caches when over memory budget.
	if overMem {
		for e := s.partQueue.Front(); e != nil && s.usedBytes > targetBytes; {
			next := e.Next()
			node := e.Value.(*shadowNode)
			if node.id != keepID {
				s.partQueue.Remove(e)
				node.partElem = nil
				s.usedBytes -= node.partBytes
				node.partBytes = 0
				if onEvict != nil {
					onEvict(metrics.MetaCacheTypePartition)
				}
			}
			e = next
		}
	}

	// Step 2: shadow S3-FIFO whole-collection eviction if still above low watermark.
	stillOver := func() bool {
		if overMem && budgetBytes > 0 && s.usedBytes > targetBytes {
			return true
		}
		if overCap && maxEntries > 0 && int64(len(s.entries)) > targetEntries {
			return true
		}
		return false
	}

	ghostCap := computeGhostCapacity(budgetBytes, maxEntries)
	targetSmallEntries := max(int64(1), targetEntries/10)
	targetSmallBytes := max(int64(1), targetBytes/10)

	for stillOver() {
		if len(s.entries) == 0 || (keepID != 0 && len(s.entries) == 1 && s.entries[keepID] != nil) {
			break
		}

		preferSmall := s.smallQueue.Len() > 0 && (s.mainQueue.Len() == 0 ||
			(maxEntries > 0 && int64(s.smallQueue.Len()) > targetSmallEntries) ||
			(budgetBytes > 0 && s.smallBytes > targetSmallBytes))

		var evicted bool
		if preferSmall {
			evicted = s.evictOneFromSmall(keepID, ghostCap, onEvict)
			if !evicted {
				evicted = s.evictOneFromMain(keepID, onEvict)
			}
		} else {
			evicted = s.evictOneFromMain(keepID, onEvict)
			if !evicted {
				evicted = s.evictOneFromSmall(keepID, ghostCap, onEvict)
			}
		}
		if !evicted {
			break
		}
	}
}

func (s *shadowShard) evictOneFromSmall(keepID typeutil.UniqueID, ghostCap int, onEvict func(cacheType string)) bool {
	skippedKeep := false
	for s.smallQueue.Len() > 0 {
		elem := s.smallQueue.Front()
		node := elem.Value.(*shadowNode)
		if node.id == keepID {
			if skippedKeep || s.smallQueue.Len() == 1 {
				return false
			}
			skippedKeep = true
			s.smallQueue.MoveToBack(elem)
			continue
		}
		if node.freq.Load() > 0 {
			s.smallQueue.Remove(elem)
			s.smallBytes -= node.collBytes
			node.freq.Store(0)
			node.queueKind = queueMain
			node.elem = s.mainQueue.PushBack(node)
			continue
		}
		hadPart := node.partBytes > 0
		s.ghost.add(node.id, ghostCap)
		s.remove(node.id)
		if onEvict != nil {
			onEvict(metrics.MetaCacheTypeCollection)
			if hadPart {
				onEvict(metrics.MetaCacheTypePartition)
			}
		}
		return true
	}
	return false
}

func (s *shadowShard) evictOneFromMain(keepID typeutil.UniqueID, onEvict func(cacheType string)) bool {
	skippedKeep := false
	for s.mainQueue.Len() > 0 {
		elem := s.mainQueue.Front()
		node := elem.Value.(*shadowNode)
		if node.id == keepID {
			if skippedKeep || s.mainQueue.Len() == 1 {
				return false
			}
			skippedKeep = true
			s.mainQueue.MoveToBack(elem)
			continue
		}
		if freq := node.freq.Load(); freq > 0 {
			node.freq.Store(freq - 1)
			s.mainQueue.MoveToBack(elem)
			continue
		}
		hadPart := node.partBytes > 0
		s.remove(node.id)
		if onEvict != nil {
			onEvict(metrics.MetaCacheTypeCollection)
			if hadPart {
				onEvict(metrics.MetaCacheTypePartition)
			}
		}
		return true
	}
	return false
}
