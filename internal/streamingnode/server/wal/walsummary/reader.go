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

package walsummary

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

// ReadLimits bounds a batch. Zero disables a limit; one whole Entry may exceed it.
type ReadLimits struct{ MaxRows, MaxBytes uint64 }

// TransformBatch proves complete coverage of (max(after, FastForwardTimeTick),
// CoveredThrough]; any earlier interval is explicitly skipped. Entries
// belong to the caller and include whole transactions only. Changed is captured
// atomically with coverage: a reader waiting at the tail cannot lose a wakeup.
type TransformBatch struct {
	Entries         []*streamingpb.TransformLogEntry
	CoveredThrough  uint64
	ReadableThrough uint64
	// SplitSwitchCap is the VChannel's split-source T_switch ceiling captured
	// atomically with ReadableThrough under Manager.mu (0 if uncapped).
	SplitSwitchCap uint64
	// FastForwardTimeTick explicitly identifies retired history skipped by this read.
	FastForwardTimeTick uint64
	Changed             <-chan struct{}
	// TransformChanged is captured with the same snapshot when WatchTransform
	// is active for this VChannel. It omits unrelated PChannel coverage updates.
	TransformChanged <-chan struct{}
}

// TransformReader is the storage contract shared by L0 and future subscriptions.
type TransformReader interface {
	ReadTransform(context.Context, string, uint64, uint64, ReadLimits) (TransformBatch, error)
	TransformStats(string, uint64, uint64) TransformStats
}

// TransformChangeWatcher optionally supplies scoped notifications for live
// subscriptions. Readers without it retain global coverage notifications.
type TransformChangeWatcher interface {
	// WatchTransform retains notification state until the returned release is called.
	WatchTransform(vchannel string) (release func())
}

// SplitSwitchCapReader optionally reports a split-source VChannel's T_switch
// ceiling so unbounded TransformLog subscriptions never emit SyncUp past T_switch.
type SplitSwitchCapReader interface {
	SplitSwitchCap(vchannel string) uint64
}

// SplitSwitchCap returns the split-source switch ceiling for vchannel, or 0 if uncapped.
func (m *Manager) SplitSwitchCap(vchannel string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.splitSwitchCap[vchannel]
}

func (m *Manager) advanceReadableLocked(tt uint64) {
	if tt <= m.readableThrough {
		return
	}
	m.readableThrough = tt
	m.notifyReadersLocked()
}

func (m *Manager) notifyReadersLocked() {
	// Allocate a new token only when a reader captures it. With no readers,
	// ordered WAL observation must not allocate one channel per message.
	if m.readableChanged != nil {
		close(m.readableChanged)
		m.readableChanged = nil
	}
}

// InitialCoverageFloor returns the replay floor before Summary's first chunk.
// GC advances per-channel fast-forward positions but never changes this floor.
func (m *Manager) InitialCoverageFloor() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.initialCoverageFloorLocked()
}

func (m *Manager) initialCoverageFloorLocked() uint64 {
	coverage := m.manifest.GetCoverage()
	if coverage == nil {
		return m.restoredTimeTick
	}
	if start := coverage.GetStartTimeTick(); start > 0 {
		return start - 1
	}
	return 0
}

// ReadTransform reads a complete, bounded prefix of (after, through]. The
// snapshot includes durable chunks, sealed records and the pending tail exactly
// once, even if a writer moves records between these states during the read.
// Local physical GC is pinned only for this call. Chunk buffers use the shared
// byte-budgeted cache; decoding adds one section in addition to the batch.
func (m *Manager) ReadTransform(ctx context.Context, vchannel string, after, through uint64, limits ReadLimits) (TransformBatch, error) {
	defer m.pinRead()()
	m.mu.Lock()
	if m.readableChanged == nil {
		m.readableChanged = make(chan struct{})
	}
	readableThrough := max(m.readableThrough, m.queryBarriers[vchannel])
	batch := TransformBatch{
		CoveredThrough:  after,
		ReadableThrough: readableThrough,
		SplitSwitchCap:  m.splitSwitchCap[vchannel],
		Changed:         m.readableChanged,
	}
	if notifier := m.transformNotifiers[vchannel]; notifier != nil {
		if notifier.changed == nil {
			notifier.changed = make(chan struct{})
		}
		batch.TransformChanged = notifier.changed
	}
	terminal := m.terminalErr
	fastForward := max(m.manifest.GetTransformFastForwardTimeTick()[vchannel], m.initialCoverageFloorLocked())
	chunks := m.chunkIndex.snapshot(after, min(through, batch.ReadableThrough))
	// Only copy slice descriptors, never the unmaterialized payload window.
	sealed := make([][]*stagedRecord, 0, len(m.pendingSealed))
	for _, chunk := range m.pendingSealed {
		sealed = append(sealed, chunk.RecordsByVChannel[vchannel])
	}
	pending := m.pending
	m.mu.Unlock()
	if terminal != nil {
		return batch, terminal
	}
	target := min(through, batch.ReadableThrough)
	if after < fastForward {
		batch.FastForwardTimeTick = fastForward
	}
	if target <= after {
		return batch, ctx.Err()
	}
	after = min(target, max(after, fastForward))
	batch.CoveredThrough = after

	var rows, bytes uint64
	appendEntry := func(entry *streamingpb.TransformLogEntry, shared bool) bool {
		if entry == nil || entry.GetTimeTick() <= after || entry.GetTimeTick() > target {
			return true
		}
		n, size := transformEntrySize(entry)
		if len(batch.Entries) > 0 && ((limits.MaxRows > 0 && rows+n > limits.MaxRows) || (limits.MaxBytes > 0 && bytes+size > limits.MaxBytes)) {
			return false
		}
		if shared {
			entry = proto.Clone(entry).(*streamingpb.TransformLogEntry)
		}
		batch.Entries = append(batch.Entries, entry)
		batch.CoveredThrough = entry.GetTimeTick()
		rows += n
		bytes += size
		return true
	}
	for _, chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return TransformBatch{}, err
		}
		if chunk.GetEndTimetick() <= after {
			continue
		}
		if chunk.GetStartTimeTick() > target {
			break
		}
		index := vchannelChunkIndex(chunk.PChannelSummaryChunkIndexEntry, vchannel)
		if index == nil || index.GetTransform() == nil || index.GetTransform().GetEndTimeTick() <= after || index.GetTransform().GetStartTimeTick() > target {
			continue
		}
		// Once a batch is full, do not fetch the next object just to reject
		// its first entry. Coverage remains at the last complete entry.
		if len(batch.Entries) > 0 && ((limits.MaxRows > 0 && rows >= limits.MaxRows) || (limits.MaxBytes > 0 && bytes >= limits.MaxBytes)) {
			return batch, nil
		}
		payload, err := m.chunkIndex.cache.read(ctx, m.cfg.Store, chunk)
		if err != nil {
			return TransformBatch{}, err
		}
		records, err := unmarshalTransformSection(payload.bytes, payload.footerStart, index)
		if err != nil {
			return TransformBatch{}, err
		}
		for _, record := range records {
			if !appendEntry(&streamingpb.TransformLogEntry{TimeTick: record.GetTimeTick(), Entry: &streamingpb.TransformLogEntry_Delete{Delete: record.GetDelete()}}, false) {
				return batch, nil
			}
		}
	}
	for _, records := range sealed {
		for _, record := range records {
			if err := ctx.Err(); err != nil {
				return TransformBatch{}, err
			}
			if !appendEntry(record.entry, true) {
				return batch, nil
			}
		}
	}
	for _, record := range pending {
		if err := ctx.Err(); err != nil {
			return TransformBatch{}, err
		}
		if record.vchannel == vchannel && !appendEntry(record.entry, true) {
			return batch, nil
		}
	}
	batch.CoveredThrough = target
	return batch, nil
}
