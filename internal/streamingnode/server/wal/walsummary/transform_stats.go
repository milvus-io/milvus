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
	"slices"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// TransformStats bounds logical bytes in (after,through]. Fully included
// sections contribute to both bounds; intersected sections only to UpperBytes.
// Boundary sections need an asynchronous read to establish exact capacity.
type TransformStats struct {
	Bytes, UpperBytes           uint64
	FirstTimeTick, LastTimeTick uint64
}

func transformEntrySize(entry *streamingpb.TransformLogEntry) (uint64, uint64) {
	var rows uint64
	for _, block := range entry.GetDelete().GetBlocks() {
		rows += uint64(messageutil.PrimaryKeyCount(block.GetPrimaryKeys()))
	}
	for _, block := range entry.GetUpdate().GetBlocks() {
		rows += uint64(messageutil.PrimaryKeyCount(block.GetPrimaryKeys()))
	}
	return rows, uint64(proto.Size(entry))
}

func addTransformSize(indexes map[string]*streamingpb.VChannelSummaryTransformIndex, vc string, timeTick, size uint64) {
	index := indexes[vc]
	if index == nil {
		index = &streamingpb.VChannelSummaryTransformIndex{StartTimeTick: timeTick}
		indexes[vc] = index
	}
	index.EndTimeTick = timeTick
	index.TotalSize += size
}

func (stats *TransformStats) add(index *streamingpb.VChannelSummaryTransformIndex, after, through uint64) {
	if index == nil || through <= after || index.GetEndTimeTick() <= after || index.GetStartTimeTick() > through {
		return
	}
	if index.GetStartTimeTick() > after && index.GetEndTimeTick() <= through {
		stats.Bytes += index.GetTotalSize()
	}
	stats.UpperBytes += index.GetTotalSize()
	start := max(index.GetStartTimeTick(), after+1)
	if stats.FirstTimeTick == 0 || start < stats.FirstTimeTick {
		stats.FirstTimeTick = start
	}
	stats.LastTimeTick = max(stats.LastTimeTick, min(index.GetEndTimeTick(), through))
}

// Only the continuous durable prefix is indexed. Its disjoint chunk ranges
// keep each VChannel's sections sorted by both start and end TimeTick.
func (m *Manager) indexChunkTransformsLocked(chunk *streamingpb.PChannelSummaryChunkIndexEntry) {
	for _, index := range chunk.GetVchannels() {
		if transform := index.GetTransform(); transform != nil {
			vc := index.GetVchannel()
			m.durableTransforms[vc] = append(m.durableTransforms[vc], transform)
		}
	}
}

// Retire sections and advance their fast-forward boundaries together, before
// deleting the manifest prefix. Shift each affected VChannel's slice only once.
func (m *Manager) removeDurableTransformsPrefixLocked(chunks []*streamingpb.PChannelSummaryChunkIndexEntry) {
	counts := make(map[string]int)
	for _, chunk := range chunks {
		for _, index := range chunk.GetVchannels() {
			if index.GetTransform() == nil {
				continue
			}
			if m.manifest.TransformFastForwardTimeTick == nil {
				m.manifest.TransformFastForwardTimeTick = make(map[string]uint64)
			}
			vc := index.GetVchannel()
			counts[vc]++
			m.manifest.TransformFastForwardTimeTick[vc] = max(m.manifest.TransformFastForwardTimeTick[vc], index.GetTransform().GetEndTimeTick())
			m.notifyTransformLocked(vc)
		}
	}
	for vc, count := range counts {
		sections := slices.Delete(m.durableTransforms[vc], 0, count)
		if len(sections) == 0 {
			delete(m.durableTransforms, vc)
		} else {
			m.durableTransforms[vc] = sections
		}
	}
}

// visitTransformsLocked visits each immutable or pending section exactly once.
func (m *Manager) visitTransformsLocked(visit func(string, *streamingpb.VChannelSummaryTransformIndex)) {
	for vc, sections := range m.durableTransforms {
		for _, index := range sections {
			visit(vc, index)
		}
	}
	for _, chunk := range m.pendingSealed {
		for vc, index := range chunk.Transforms {
			visit(vc, index)
		}
	}
	for vc, index := range m.pendingTransforms {
		visit(vc, index)
	}
}

// TransformStats does no object I/O and retains no per-entry index.
func (m *Manager) TransformStats(vc string, after, through uint64) TransformStats {
	if through <= after {
		return TransformStats{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	upper := min(through, m.readableThrough)
	if upper <= after {
		return TransformStats{}
	}
	var stats TransformStats
	sections := m.durableTransforms[vc]
	first := sort.Search(len(sections), func(i int) bool {
		return sections[i].GetEndTimeTick() > after
	})
	for _, index := range sections[first:] {
		if index.GetStartTimeTick() > upper {
			break
		}
		stats.add(index, after, upper)
	}
	for _, chunk := range m.pendingSealed {
		if chunk.Coverage.End <= after {
			continue
		}
		if chunk.Coverage.Start > upper {
			break
		}
		if index := chunk.Transforms[vc]; index != nil {
			stats.add(index, after, upper)
		}
	}
	stats.add(m.pendingTransforms[vc], after, upper)
	return stats
}

// ReportMaterialized suppresses redundant backlog work but never authorizes GC.
func (m *Manager) ReportMaterialized(vc string, through uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.materializedFrontiers[vc] = max(m.materializedFrontiers[vc], through)
}

// requestMaterializationBacklog runs in Summary's existing background worker.
// A partial section's oldest remaining mutation is resolved by a bounded read,
// never by an object read from ObserveMessage or a per-materializer timer.
func (m *Manager) requestMaterializationBacklog(ctx context.Context, now time.Time, maxAge time.Duration) {
	if m.cfg.RequestMaterialization == nil {
		return
	}
	type candidate struct {
		after uint64
		stats TransformStats
	}
	candidates := make(map[string]candidate)
	requests := make(map[string]uint64)
	m.mu.Lock()
	if m.terminalErr != nil {
		m.mu.Unlock()
		return
	}
	m.visitTransformsLocked(func(vc string, index *streamingpb.VChannelSummaryTransformIndex) {
		c := candidates[vc]
		c.after = max(m.gcFrontiers[vc], m.materializedFrontiers[vc])
		c.stats.add(index, c.after, m.readableThrough)
		candidates[vc] = c
	})
	if len(m.manifest.Chunks) > 0 && m.retainedBytesLocked() > m.cfg.MaxRetentionBytes {
		for _, index := range m.manifest.Chunks[0].GetVchannels() {
			vc, through := index.GetVchannel(), index.GetTransform().GetEndTimeTick()
			if through > max(m.gcFrontiers[vc], m.materializedFrontiers[vc]) {
				requests[vc] = through
			}
		}
	}
	m.mu.Unlock()
	for vc, c := range candidates {
		if c.stats.LastTimeTick == 0 || maxAge <= 0 || now.Sub(tsoutil.PhysicalTime(c.stats.FirstTimeTick)) < maxAge {
			continue
		}
		first := c.stats.FirstTimeTick
		if c.stats.Bytes != c.stats.UpperBytes {
			batch, err := m.ReadTransform(ctx, vc, c.after, c.stats.LastTimeTick, ReadLimits{MaxRows: 1, MaxBytes: 1})
			if err != nil || len(batch.Entries) == 0 {
				continue
			}
			first = batch.Entries[0].GetTimeTick()
		}
		if now.Sub(tsoutil.PhysicalTime(first)) >= maxAge {
			requests[vc] = max(requests[vc], c.stats.LastTimeTick)
		}
	}
	// VChannel callbacks must never execute while holding the Summary lock.
	for vc, target := range requests {
		m.cfg.RequestMaterialization(vc, target)
	}
}

func validateTransformIndex(index *streamingpb.VChannelSummaryChunkIndex) error {
	transform := index.GetTransform()
	if transform == nil {
		return nil
	}
	if transform.GetRef() == nil || transform.GetRef().GetRecordCount() == 0 || transform.GetTotalSize() == 0 ||
		transform.GetStartTimeTick() < index.GetStartTimetick() || transform.GetEndTimeTick() > index.GetEndTimetick() ||
		transform.GetStartTimeTick() > transform.GetEndTimeTick() {
		return storeCorruptedf("invalid transform index for %s", index.GetVchannel())
	}
	return nil
}
