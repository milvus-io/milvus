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

package delegator

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/milvus-io/milvus/pkg/v2/log"
)

// growingTombstones protects retired IDs until the insert stage has applied the
// WAL through their retirement. A zero fence means allocation is still pending.
type growingTombstones struct {
	mu          sync.RWMutex
	fences      map[int64]uint64
	targetKnown map[int64]struct{}
}

func (t *growingTombstones) retire(ids []int64) {
	if len(ids) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.fences == nil {
		t.fences = make(map[int64]uint64, len(ids))
	}
	for _, id := range ids {
		if _, exists := t.fences[id]; !exists {
			t.fences[id] = 0
		}
	}
}

// retireTarget records retired IDs from a target snapshot, skipping IDs already
// seen in the previous target so steady-state syncs do not re-trigger TSO RPCs.
func (t *growingTombstones) retireTarget(sealed, dropped []int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(sealed) == 0 && len(dropped) == 0 {
		t.targetKnown = nil
		return
	}
	next := make(map[int64]struct{}, len(sealed)+len(dropped))
	add := func(ids []int64) {
		for _, id := range ids {
			next[id] = struct{}{}
			if _, seen := t.targetKnown[id]; seen {
				continue
			}
			if t.fences == nil {
				t.fences = make(map[int64]uint64, len(ids))
			}
			if _, exists := t.fences[id]; !exists {
				t.fences[id] = 0
			}
		}
	}
	add(sealed)
	add(dropped)
	t.targetKnown = next
}

func (t *growingTombstones) contains(id int64) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, exists := t.fences[id]
	return exists
}

// maintain is called by a single worker. Snapshot pending IDs before requesting
// a fresh TSO: retirements concurrent with the RPC need a later fence.
func (t *growingTombstones) maintain(ctx context.Context, applied uint64, allocate func(context.Context) (uint64, error)) error {
	var pending []int64
	t.mu.Lock()
	for id, fence := range t.fences {
		switch {
		case fence == 0:
			pending = append(pending, id)
		case applied > fence:
			delete(t.fences, id)
		}
	}
	t.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}

	fence, err := allocate(ctx)
	if err != nil {
		return err
	}
	t.mu.Lock()
	for _, id := range pending {
		t.fences[id] = fence
	}
	t.mu.Unlock()
	return nil
}

func (t *growingTombstones) start(ctx context.Context, channel string, interval time.Duration, applied func() uint64, allocate func(context.Context) (uint64, error)) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(max(time.Second, interval))
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := t.maintain(ctx, applied(), allocate); err != nil && ctx.Err() == nil {
					log.Ctx(ctx).Warn("failed to allocate growing segment retirement timestamp", zap.String("channel", channel), zap.Error(err))
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
