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

package moduleapi

import (
	"math"
	"sync"
)

// FlushBarrier holds back L1/L0 output after an observed broadcast until its
// consuming ACK succeeds. The zero value is ready to use.
type FlushBarrier struct {
	mu             sync.RWMutex
	pchannelFences map[uint64]uint64
	vchannelFences map[string]map[uint64]uint64
}

func (b *FlushBarrier) BlockAfter(vchannel string, id, tick uint64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if vchannel == "" {
		if b.pchannelFences == nil {
			b.pchannelFences = make(map[uint64]uint64)
		}
		b.pchannelFences[id] = tick
		return
	}
	if b.vchannelFences == nil {
		b.vchannelFences = make(map[string]map[uint64]uint64)
	}
	if b.vchannelFences[vchannel] == nil {
		b.vchannelFences[vchannel] = make(map[uint64]uint64)
	}
	b.vchannelFences[vchannel][id] = tick
}

func (b *FlushBarrier) BlockPChannelAfter(id, tick uint64) {
	b.BlockAfter("", id, tick)
}

func (b *FlushBarrier) Release(vchannel string, id uint64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if vchannel == "" {
		delete(b.pchannelFences, id)
		return
	}
	fences := b.vchannelFences[vchannel]
	delete(fences, id)
	if len(fences) == 0 {
		delete(b.vchannelFences, vchannel)
	}
}

func (b *FlushBarrier) ReleasePChannel(id uint64) {
	b.Release("", id)
}

// Allows includes the fence tick itself so the broadcast's own dependencies can finish.
func (b *FlushBarrier) Allows(vchannel string, through uint64) bool {
	return through <= b.AllowedUpperBound(vchannel)
}

// AllowedUpperBound is the inclusive cut shared by all applicable fences.
func (b *FlushBarrier) AllowedUpperBound(vchannel string) uint64 {
	bound := uint64(math.MaxUint64)
	if b == nil {
		return bound
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, tick := range b.pchannelFences {
		bound = min(bound, tick)
	}
	for _, tick := range b.vchannelFences[vchannel] {
		bound = min(bound, tick)
	}
	return bound
}
