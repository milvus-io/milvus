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

package proxy

import (
	"hash/maphash"
	"sync/atomic"
	"time"
)

// Only retain a fingerprint and a size hint. A collision, eviction or stale
// observation can affect cost, never visibility, limits or returned rows.
type neighborGroupHistory [256]atomic.Pointer[neighborGroupHint]

type neighborGroupHint struct {
	key      uint64
	size     int
	overflow bool
	expires  time.Time
}

var neighborSeed = maphash.MakeSeed()

func neighborGroupKey(collectionID int64, p neighborPlan, group int64) uint64 {
	key := maphash.Comparable(neighborSeed, struct {
		collection, group int64
		field, scope      string
		budget            int
	}{collectionID, group, p.group, p.scope, p.maxScan})
	for _, name := range p.partitions {
		key = maphash.Comparable(neighborSeed, struct {
			parent    uint64
			partition string
		}{key, name})
	}
	return key
}

func (h *neighborGroupHistory) observe(key uint64, size int, overflow bool) {
	if h == nil {
		return
	}
	slot := &h[key%uint64(len(h))]
	old := slot.Load()
	if old != nil && old.key == key && old.size == size && old.overflow == overflow && time.Until(old.expires) > 0 {
		return
	}
	slot.Store(&neighborGroupHint{key: key, size: size, overflow: overflow, expires: time.Now().Add(30 * time.Second)})
}

// On the two-worker benchmark four range queries were enough to justify
// a small group read. Near the scan cap the crossover was eight queries.
// Count only requested sides and distinct visible anchors.
func (h *neighborGroupHistory) preferGroup(key uint64, anchors, before, after int) bool {
	sides := 0
	if before > 0 {
		sides++
	}
	if after > 0 {
		sides++
	}
	if sides == 0 || anchors < 4/sides {
		return false
	}
	if h == nil {
		return true
	}
	hint := h[key%uint64(len(h))].Load()
	if hint == nil || hint.key != key || time.Now().After(hint.expires) {
		return true
	}
	if hint.overflow {
		return false
	}
	return hint.size <= 4096 || anchors >= 8/sides
}
