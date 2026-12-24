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

package idempotency

import (
	"container/heap"
	"container/list"
	"context"
	"sort"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency/spill"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type cachedRecord struct {
	spill.Record
	window      *Window
	key         IdempotencyKey
	expiryIndex int
	size        int
	seq         uint64
	global      *list.Element
	local       *list.Element
}

// windowManager owns one PChannel's committed records. Pending owners remain
// VChannel-scoped and never participate in TTL or capacity eviction.
type windowManager struct {
	mu           sync.Mutex
	config       WindowConfig
	windows      map[string]*Window
	idleCounters map[string]struct{} // live VChannels with counters but no window
	order        list.List
	eligible     windowHeap
	bytes        int
	sequence     uint64
	expiry       expiryHeap
	spill        *spill.Store
	metrics      *spillMetrics
	storageErr   error
	onFatal      func(error)
	stop         chan struct{}
	done         chan struct{}
	close        sync.Once
}

func newWindowManager(config WindowConfig) *windowManager {
	if config.Now == nil {
		config.Now = time.Now
	}
	return &windowManager{config: config, windows: make(map[string]*Window), idleCounters: make(map[string]struct{})}
}

func (m *windowManager) newWindow(vchannel string) *Window {
	return &Window{
		mu: &m.mu, manager: m, vchannel: vchannel, heapIndex: -1,
		entries:  make(map[IdempotencyKey]*cachedRecord),
		inflight: make(map[IdempotencyKey]*PendingEntry),
	}
}

// Callers retain the window through their last access, including any wait for
// a concurrent owner. Eviction can then retire an idle VChannel without a
// second window being created while an append still holds the first one.
func (m *windowManager) acquireWindow(vc string) *Window {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := m.windows[vc]
	if w == nil {
		w = m.newWindow(vc)
		_, w.hadRecords = m.idleCounters[vc]
		delete(m.idleCounters, vc)
		m.windows[vc] = w
	}
	w.users++
	return w
}

func (w *Window) release() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.users--
	w.manager.removeEmptyWindowLocked(w)
}

func (m *windowManager) removeEmptyWindowLocked(w *Window) {
	if w.users == 0 && len(w.entries) == 0 && len(w.inflight) == 0 && m.windows[w.vchannel] == w {
		delete(m.windows, w.vchannel)
		deleteWindowGauges(w.vchannel)
		if w.dropped {
			deleteWindowCounters(w.vchannel)
		} else if w.hadRecords {
			m.idleCounters[w.vchannel] = struct{}{}
		}
	}
}

// Drop preserves cached retry results until normal eviction. Once the window
// drains there is no live collection left to report cumulative counters for.
func (m *windowManager) dropVChannel(vc string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if w := m.windows[vc]; w != nil {
		w.dropped = true
	} else {
		delete(m.idleCounters, vc)
		deleteWindowCounters(vc)
	}
}

func (m *windowManager) registerRecoveredWindow(vc string, w *Window) {
	if len(w.entries) == 0 {
		deleteWindowMetrics(vc)
		return
	}
	m.windows[vc] = w
	observeWindowEntries(vc, len(w.entries))
}

func (m *windowManager) ttl() time.Duration {
	if m.config.ttlNow != nil {
		return m.config.ttlNow()
	}
	return m.config.TTL
}

func (m *windowManager) expired(tt uint64, now time.Time) bool {
	ttl := m.ttl()
	return ttl > 0 && tt <= idempotencyview.Cutoff(now, ttl)
}

func (m *windowManager) expireLocked(now time.Time, limit int) int {
	if len(m.expiry) == 0 {
		return 0
	}
	ttl := m.ttl()
	if ttl <= 0 {
		return 0
	}
	cutoff := idempotencyview.Cutoff(now, ttl)
	removed := 0
	for len(m.expiry) > 0 && removed < limit && m.expiry[0].SourceTimeTick <= cutoff {
		m.removeLocked(m.expiry[0])
		removed++
	}
	return removed
}

func (m *windowManager) touchLocked(record *cachedRecord) {
	m.sequence++
	record.seq = m.sequence
	m.order.MoveToBack(record.global)
	record.window.order.MoveToBack(record.local)
	m.updateEligibleLocked(record.window)
}

func (m *windowManager) addLocked(w *Window, record *idempotencyview.Record) *cachedRecord {
	w.hadRecords = true
	key := IdempotencyKey(record.IdempotencyKey)
	if old := w.entries[key]; old != nil {
		m.removeLocked(old)
	}
	m.sequence++
	packed := spill.Pack(record)
	item := &cachedRecord{Record: packed, window: w, key: key, size: packed.Size(), seq: m.sequence}
	heap.Push(&m.expiry, item)
	item.global = m.order.PushBack(item)
	item.local = w.order.PushBack(item)
	w.entries[key] = item
	w.bytes += item.size
	m.bytes += item.size
	if m.metrics != nil {
		m.metrics.hotBytes.Set(float64(m.bytes))
	}
	m.updateEligibleLocked(w)
	return item
}

func (m *windowManager) removeLocked(record *cachedRecord) {
	w := record.window
	heap.Remove(&m.expiry, record.expiryIndex)
	delete(w.entries, record.key)
	w.order.Remove(record.local)
	m.order.Remove(record.global)
	w.bytes -= record.size
	m.bytes -= record.size
	if m.metrics != nil {
		m.metrics.hotBytes.Set(float64(m.bytes))
	}
	m.updateEligibleLocked(w)
	observeWindowEviction(w.vchannel, 1)
	observeWindowEntries(w.vchannel, len(w.entries))
	m.removeEmptyWindowLocked(w)
}

func (m *windowManager) storageFailure(err error) {
	if err != nil && m.storageErr == nil {
		m.storageErr = merr.Wrap(err, "idempotency spill")
		if m.onFatal != nil {
			m.onFatal(m.storageErr)
		}
	}
}

func (m *windowManager) admitLocked(w *Window, r *idempotencyview.Record, now time.Time) int {
	item := m.addLocked(w, r)
	// An indivisible oversized response goes directly to disk without displacing
	// smaller hot records. Keep it in memory if writing the pair fails.
	if m.config.MaxSize > 0 && item.size > m.config.MaxSize {
		if m.spillLocked(item, now) {
			return 1
		}
		return 0
	}
	removed := 0
	for m.config.MaxCount > 0 && len(w.entries) > m.config.MaxCount {
		if !m.spillLocked(w.order.Front().Value.(*cachedRecord), now) {
			return removed
		}
		removed++
	}
	return removed + m.evictLocked(now)
}

func (m *windowManager) spillLocked(r *cachedRecord, now time.Time) bool {
	if m.spill != nil && !m.expired(r.SourceTimeTick, now) {
		if m.storageErr != nil {
			return false
		}
		if err := m.spill.Put(r.window.vchannel, r.Record); err != nil {
			m.storageFailure(err)
			return false
		}
		if m.metrics != nil {
			m.metrics.writes.Inc()
		}
	}
	m.removeLocked(r)
	return true
}

func (m *windowManager) evictLocked(now time.Time) int {
	removed := 0
	for m.config.MaxSize > 0 && m.bytes > m.config.MaxSize {
		oldest := m.order.Front().Value.(*cachedRecord)
		// TTL always overrides minCount. Otherwise prefer an over-quota
		// VChannel, falling back to global LRU when all soft floors bind.
		if !m.expired(oldest.SourceTimeTick, now) && len(m.eligible) > 0 {
			oldest = m.eligible[0].order.Front().Value.(*cachedRecord)
		}
		if !m.spillLocked(oldest, now) {
			break
		}
		removed++
	}
	return removed
}

func (m *windowManager) updateEligibleLocked(w *Window) {
	if m.config.MinCount <= 0 {
		return
	}
	if len(w.entries) > m.config.MinCount {
		if w.heapIndex < 0 {
			heap.Push(&m.eligible, w)
		} else {
			heap.Fix(&m.eligible, w.heapIndex)
		}
	} else if w.heapIndex >= 0 {
		heap.Remove(&m.eligible, w.heapIndex)
	}
}

// restore is the compatibility path for unordered caller-provided snapshots.
// It preserves original commit age, without extending it to WAL-open time.
// Production WAL startup streams directly into the prepared window.
func (m *windowManager) restore(snapshots map[string]*idempotencyview.Snapshot) map[string]*Window {
	type recovered struct {
		window *Window
		record *idempotencyview.Record
	}
	windows := make(map[string]*Window, len(snapshots))
	var records []recovered
	now := m.config.Now()
	for vc, snapshot := range snapshots {
		w := m.newWindow(vc)
		windows[vc] = w
		for _, record := range snapshot.Records {
			if record == nil || record.IdempotencyKey == "" {
				continue
			}
			if m.expired(record.SourceTimeTick, now) {
				continue
			}
			records = append(records, recovered{window: w, record: record})
		}
	}
	sort.Slice(records, func(i, j int) bool { return records[i].record.SourceTimeTick < records[j].record.SourceTimeTick })
	for _, item := range records {
		m.admitLocked(item.window, item.record, now)
	}
	return windows
}

// restoreOrdered consumes Summary's chronological chunks directly. The generic
// map-based restore above still accepts unordered caller-provided snapshots.
func (m *windowManager) restoreOrdered(snapshot *idempotencyview.RecoverySnapshot) map[string]*Window {
	windows := make(map[string]*Window, len(snapshot.VChannels))
	now := m.config.Now()
	snapshot.Range(func(vc string, record *idempotencyview.Record) bool {
		if m.expired(record.SourceTimeTick, now) {
			return true
		}
		w := windows[vc]
		if w == nil {
			w = m.newWindow(vc)
			windows[vc] = w
		}
		m.admitLocked(w, record, now)
		return true
	})
	return windows
}

func (m *windowManager) start() {
	m.stop, m.done = make(chan struct{}), make(chan struct{})
	var failed <-chan struct{}
	if m.spill != nil {
		failed = m.spill.Failed()
	}
	if m.config.TTL <= 0 && failed == nil {
		close(m.done)
		return
	}
	go func() {
		defer close(m.done)
		var ticks <-chan time.Time
		if m.config.TTL > 0 {
			ticker := time.NewTicker(min(time.Second, m.config.TTL))
			defer ticker.Stop()
			ticks = ticker.C
		}
		var nextDiskSweep time.Time
		for {
			select {
			case <-m.stop:
				return
			case <-failed:
				m.mu.Lock()
				m.storageFailure(m.spill.Err())
				m.mu.Unlock()
				return
			case <-ticks:
				now := m.config.Now()
				scanDisk := m.spill != nil && !now.Before(nextDiskSweep)
				if scanDisk {
					nextDiskSweep = now.Add(max(time.Second, min(m.ttl()/4, time.Minute)))
				}
				for {
					m.mu.Lock()
					removed := m.expireLocked(now, 256)
					if m.storageErr != nil {
						scanDisk = false
					}
					if scanDisk {
						var err error
						scanDisk, err = m.spill.Sweep(idempotencyview.Cutoff(now, m.ttl()), 256)
						m.storageFailure(err)
					}
					m.mu.Unlock()
					if removed < 256 && !scanDisk {
						break
					}
					select {
					case <-m.stop:
						return
					default:
					}
				}
			}
		}
	}()
}

func (m *windowManager) shutdown() {
	m.close.Do(func() {
		if m.stop != nil {
			close(m.stop)
			<-m.done
		}
		if m.spill != nil {
			if err := m.spill.Close(); err != nil {
				mlog.Warn(context.TODO(), "close idempotency spill", mlog.Err(err))
			}
		}
		// Drop the per-vchannel window metric series so they do not linger in the
		// registry after this interceptor (one per pchannel WAL) tears down.
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.metrics != nil {
			m.metrics.close()
		}
		for vc := range m.windows {
			deleteWindowMetrics(vc)
		}
		for vc := range m.idleCounters {
			deleteWindowCounters(vc)
		}
	})
}

// Only channels above their soft count enter this heap. Its root identifies
// the oldest evictable entry without scanning protected VChannels.
type windowHeap []*Window

func (h windowHeap) Len() int { return len(h) }

func (h windowHeap) Less(i, j int) bool {
	return h[i].order.Front().Value.(*cachedRecord).seq < h[j].order.Front().Value.(*cachedRecord).seq
}

func (h windowHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex, h[j].heapIndex = i, j
}

func (h *windowHeap) Push(value any) {
	w := value.(*Window)
	w.heapIndex = len(*h)
	*h = append(*h, w)
}

func (h *windowHeap) Pop() any {
	last := len(*h) - 1
	w := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	w.heapIndex = -1
	return w
}

// Commit timestamps need not follow append completion or last-access order.
type expiryHeap []*cachedRecord

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].SourceTimeTick < h[j].SourceTimeTick }
func (h expiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].expiryIndex = i
	h[j].expiryIndex = j
}

func (h *expiryHeap) Push(x any) { r := x.(*cachedRecord); r.expiryIndex = len(*h); *h = append(*h, r) }

func (h *expiryHeap) Pop() any {
	n := len(*h) - 1
	r := (*h)[n]
	(*h)[n] = nil
	*h = (*h)[:n]
	return r
}
