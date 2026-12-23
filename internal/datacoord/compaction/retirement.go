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

package compaction

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// Use the existing L0 tick even when policy thresholds suppress a new task.
// The first pass is only a hint. Rebuild authoritative inventory after M.
func (c *Inspector) maintainCoverage(ctx context.Context) {
	m, ok := c.meta.(*meta.Meta)
	if !ok || !coverageEnabled() {
		return
	}
	blocked := c.segmentChangeL0Exclusions()
	for collection, files := range m.GetCompactableSegmentGroupByCollection() {
		seen := make(map[string]bool)
		for _, f := range files {
			if ctx.Err() != nil {
				return
			}
			ch := f.GetInsertChannel()
			if seen[ch] || blocked.Contain(ch) {
				continue
			}
			seen[ch] = true
			if err := c.maintainShard(ctx, m, collection, ch); err != nil {
				mlog.Warn(ctx, "defer L0 retirement", mlog.String("channel", ch), mlog.Err(err))
			}
		}
	}
}

func (c *Inspector) maintainShard(ctx context.Context, m *meta.Meta, collection int64, ch string) error {
	c.coverageMu.Lock()
	defer c.coverageMu.Unlock()
	if m.IsCollectionCompactionBlocked(collection) || c.segmentChangeL0Exclusions().Contain(ch) {
		return nil
	}
	snap, err := c.captureCoverage(ctx, collection, ch)
	if err != nil {
		return err
	}
	return c.applyCoverage(ctx, m, collection, ch, snap)
}

func (c *Inspector) applyCoverage(ctx context.Context, m *meta.Meta, collection int64, ch string, snap *coverageSnapshot) error {
	// A partition without a matching file must not stall retirement of
	// another partition. Absence is meaningful only in a certified inventory.
	changed := false
	defer func() {
		if changed {
			m.RecomputeCompactionDataView(ctx, collection)
		}
	}()
	for partition, bases := range snap.bases {
		for id, start := range bases {
			if start >= snap.materialized || m.IsSegmentCompactionProtected(id) {
				continue
			}
			w, ok := snap.window(partition, start)
			if !ok || len(w.IDs) != 0 {
				continue
			}
			guard := func(pack *meta.UpdateSegmentPack) bool {
				s := pack.Peek(id)
				return s != nil && meta.IsFlushed(s) && !s.GetIsInvisible() && !s.GetIsImporting() && s.GetPartitionID() == partition && s.GetCollectionID() == collection && s.GetInsertChannel() == ch && s.GetTransformStartAfterTimetick() == start &&
					meta.AdvanceL0TransformCursor(id, w.Through)(pack)
			}
			if err := m.UpdateSegmentsInfo(ctx, guard); err != nil {
				return err
			}
			changed = true
		}
	}
	// An operator returning false does not stop subsequent operators. Execute
	// the mutations inside the same guard while holding the segment lock.
	// Never anticipate a new DataView. Any cursor changes above can affect
	// retirement only after projection and a subsequent scan.
	g := min(snap.frontier, snap.materialized)
	for _, f := range snap.files {
		if f.First == 0 || f.Last < f.First || f.Last > g || c.compactionTaskMeta.PinsL0(f.ID) || m.IsSegmentCompactionProtected(f.ID) {
			continue
		}
		guard := func(pack *meta.UpdateSegmentPack) bool {
			s := pack.Peek(f.ID)
			return s != nil && !s.IsCompacting && meta.IsFlushed(s) && !s.GetIsImporting() && !s.GetIsInvisible() && s.GetLevel() == datapb.SegmentLevel_L0 && s.GetCollectionID() == collection && s.GetInsertChannel() == ch && s.GetPartitionID() == f.Partition && meta.SegmentEffectiveTs(s.SegmentInfo) == f.First && meta.SegmentEffectiveDmlTs(s.SegmentInfo) == f.Last &&
				meta.UpdateStatusOperator(f.ID, commonpb.SegmentState_Dropped)(pack) && meta.UpdateCompactedOperator(f.ID)(pack)
		}
		if err := m.UpdateSegmentsInfo(ctx, guard); err != nil {
			return err
		}
	}
	return nil
}
