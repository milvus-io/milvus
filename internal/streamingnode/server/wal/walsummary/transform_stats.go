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

// TransformStats bounds Delete rows and serialized bytes in (after,through].
// Staged ranges are exact. Partial durable sections need a bounded probe.
type TransformStats struct {
	Bytes, UpperBytes           uint64
	Rows, UpperRows             uint64
	FirstTimeTick, LastTimeTick uint64
}

type transformPrefixPoint struct {
	timeTick, cumBytes, cumRows uint64
}

type backlogProbe struct {
	after, first uint64
}

func transformEntryRows(entry *streamingpb.TransformLogEntry) uint64 {
	var rows uint64
	for _, block := range entry.GetDelete().GetBlocks() {
		rows += uint64(messageutil.PrimaryKeyCount(block.GetPrimaryKeys()))
	}
	for _, block := range entry.GetUpdate().GetBlocks() {
		rows += uint64(messageutil.PrimaryKeyCount(block.GetPrimaryKeys()))
	}
	return rows
}

func transformEntrySize(entry *streamingpb.TransformLogEntry) (uint64, uint64) {
	return transformEntryRows(entry), uint64(proto.Size(entry))
}

func addTransformSize(points []transformPrefixPoint, timeTick, size, rows uint64) []transformPrefixPoint {
	if n := len(points); n > 0 {
		size += points[n-1].cumBytes
		rows += points[n-1].cumRows
	}
	return append(points, transformPrefixPoint{timeTick, size, rows})
}

func (s *TransformStats) addRange(first, last uint64) {
	if s.FirstTimeTick == 0 || first < s.FirstTimeTick {
		s.FirstTimeTick = first
	}
	s.LastTimeTick = max(s.LastTimeTick, last)
}

func (s *TransformStats) addPrefix(points []transformPrefixPoint, after, through uint64) {
	lo := sort.Search(len(points), func(i int) bool { return points[i].timeTick > after })
	hi := sort.Search(len(points), func(i int) bool { return points[i].timeTick > through })
	if lo >= hi {
		return
	}
	end := points[hi-1]
	size, rows := end.cumBytes, end.cumRows
	if lo > 0 {
		size -= points[lo-1].cumBytes
		rows -= points[lo-1].cumRows
	}
	s.Bytes += size
	s.UpperBytes += size
	s.Rows += rows
	s.UpperRows += rows
	s.addRange(points[lo].timeTick, end.timeTick)
}

func (s *TransformStats) add(index *streamingpb.VChannelSummaryTransformIndex, after, through uint64) {
	if index == nil || through <= after || index.GetEndTimeTick() <= after || index.GetStartTimeTick() > through {
		return
	}
	if index.GetStartTimeTick() > after && index.GetEndTimeTick() <= through {
		s.Bytes += index.GetTotalSize()
		s.Rows += index.GetTotalRows()
	}
	s.UpperBytes += index.GetTotalSize()
	s.UpperRows += index.GetTotalRows()
	s.addRange(max(index.GetStartTimeTick(), after+1), min(index.GetEndTimeTick(), through))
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
		delete(m.backlogProbes, vc)
		sections := slices.Delete(m.durableTransforms[vc], 0, count)
		if len(sections) == 0 {
			delete(m.durableTransforms, vc)
		} else {
			m.durableTransforms[vc] = sections
		}
	}
}

// TransformStats does no object I/O. Durable sections use per-vchannel binary
// search; in-memory pending and sealed ranges use exact prefix sums.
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
		stats.addPrefix(chunk.TransformPrefix[vc], after, upper)
	}
	stats.addPrefix(m.pendingTransformPrefix[vc], after, upper)
	return stats
}

// ReportMaterialized suppresses redundant backlog work but never authorizes GC.
func (m *Manager) ReportMaterialized(vc string, through uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if through > m.materializedFrontiers[vc] {
		m.materializedFrontiers[vc] = through
		delete(m.backlogProbes, vc)
	}
}

func (m *Manager) hasDurableTransformLocked(vc string, tt uint64) bool {
	sections := m.durableTransforms[vc]
	i := sort.Search(len(sections), func(i int) bool { return sections[i].GetEndTimeTick() >= tt })
	return i < len(sections) && tt >= sections[i].GetStartTimeTick()
}

type backlogCandidate struct {
	after uint64
	stats TransformStats
	first uint64
}

// Collect all channels in one pass. A cached oldest Delete is stable until
// the consumer moves, even if the outstanding suffix keeps growing.
func (m *Manager) backlogCandidatesLocked() map[string]*backlogCandidate {
	candidates := make(map[string]*backlogCandidate)
	candidate := func(vc string) *backlogCandidate {
		if c := candidates[vc]; c != nil {
			return c
		}
		c := &backlogCandidate{after: max(m.gcFrontiers[vc], m.materializedFrontiers[vc])}
		if probe := m.backlogProbes[vc]; probe.after == c.after {
			c.first = probe.first
		}
		candidates[vc] = c
		return c
	}
	for vc, sections := range m.durableTransforms {
		c := candidate(vc)
		for _, index := range sections {
			c.stats.add(index, c.after, m.readableThrough)
		}
	}
	add := func(prefix map[string][]transformPrefixPoint) {
		for vc, points := range prefix {
			c := candidate(vc)
			c.stats.addPrefix(points, c.after, m.readableThrough)
		}
	}
	for _, chunk := range m.pendingSealed {
		add(chunk.TransformPrefix)
	}
	add(m.pendingTransformPrefix)
	return candidates
}

func (m *Manager) oldestDelete(ctx context.Context, vc string, c *backlogCandidate) uint64 {
	if c.stats.Bytes == c.stats.UpperBytes {
		return c.stats.FirstTimeTick
	}
	if c.first != 0 {
		return c.first
	}
	batch, err := m.ReadTransform(ctx, vc, c.after, c.stats.LastTimeTick, ReadLimits{MaxRows: 1, MaxBytes: 1})
	if err != nil || len(batch.Entries) == 0 {
		return 0
	}
	first := batch.Entries[0].GetTimeTick()
	m.mu.Lock()
	if max(m.gcFrontiers[vc], m.materializedFrontiers[vc]) == c.after && m.hasDurableTransformLocked(vc, first) {
		m.backlogProbes[vc] = backlogProbe{c.after, first}
	}
	m.mu.Unlock()
	return first
}

// requestMaterializationBacklog runs in Summary's existing background worker.
// Read probes and callbacks may re-enter Summary and must run outside m.mu.
func (m *Manager) requestMaterializationBacklog(ctx context.Context, now time.Time, maxAge time.Duration) {
	if m.cfg.RequestMaterialization == nil && m.cfg.EvaluateMaterialization == nil {
		return
	}
	m.mu.Lock()
	if m.terminalErr != nil {
		m.mu.Unlock()
		return
	}
	candidates := m.backlogCandidatesLocked()
	requests := make(map[string]uint64)
	if len(m.manifest.Chunks) > 0 && m.retainedBytesLocked() > m.cfg.MaxRetentionBytes {
		for _, index := range m.manifest.Chunks[0].GetVchannels() {
			vc, through := index.GetVchannel(), index.GetTransform().GetEndTimeTick()
			if through > max(m.gcFrontiers[vc], m.materializedFrontiers[vc]) {
				requests[vc] = through
			}
		}
	}
	m.mu.Unlock()
	if m.cfg.RequestMaterialization != nil {
		for vc, c := range candidates {
			if c.stats.LastTimeTick == 0 || maxAge <= 0 || now.Sub(tsoutil.PhysicalTime(c.stats.FirstTimeTick)) < maxAge {
				continue
			}
			if first := m.oldestDelete(ctx, vc, c); first != 0 && now.Sub(tsoutil.PhysicalTime(first)) >= maxAge {
				requests[vc] = max(requests[vc], c.stats.LastTimeTick)
			}
		}
		for vc, target := range requests {
			m.cfg.RequestMaterialization(vc, target)
		}
	}
	if m.cfg.EvaluateMaterialization != nil {
		for vc, c := range candidates {
			if c.stats.LastTimeTick > 0 {
				m.cfg.EvaluateMaterialization(vc, now)
			}
		}
	}
}

func validateTransformIndex(index *streamingpb.VChannelSummaryChunkIndex) error {
	transform := index.GetTransform()
	if transform == nil {
		return nil
	}
	if transform.GetRef() == nil || transform.GetRef().GetRecordCount() == 0 ||
		transform.GetTotalSize() == 0 || transform.GetTotalRows() == 0 ||
		transform.GetStartTimeTick() < index.GetStartTimetick() || transform.GetEndTimeTick() > index.GetEndTimetick() ||
		transform.GetStartTimeTick() > transform.GetEndTimeTick() {
		return storeCorruptedf("invalid transform index for %s", index.GetVchannel())
	}
	return nil
}
