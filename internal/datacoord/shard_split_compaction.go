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

package datacoord

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *Server) sourceSegments(ctx context.Context, t *datapb.ShardSplitTaskInfo) []*meta.SegmentInfo {
	return s.meta.SelectSegments(ctx, meta.WithCollection(t.GetCollectionId()), meta.WithChannel(t.GetSourceVchannel()), meta.SegmentFilterFunc(meta.IsSegmentHealthy))
}

func (s *Server) hasSplitImports(ctx context.Context, t *datapb.ShardSplitTaskInfo) bool {
	for _, j := range s.importMeta.GetJobBy(ctx, bulkimport.WithCollectionID(t.GetCollectionId()), bulkimport.WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)) {
		if slices.Contains(j.GetVchannels(), t.GetSourceVchannel()) || slices.ContainsFunc(t.GetTargetVchannels(), func(target string) bool { return slices.Contains(j.GetVchannels(), target) }) {
			return true
		}
	}
	return false
}

func (s *Server) hasSourceSplitImports(ctx context.Context, t *datapb.ShardSplitTaskInfo) bool {
	for _, j := range s.importMeta.GetJobBy(ctx, bulkimport.WithCollectionID(t.GetCollectionId()), bulkimport.WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)) {
		if slices.Contains(j.GetVchannels(), t.GetSourceVchannel()) {
			return true
		}
	}
	return false
}

func (s *Server) inFlightHashSplitCompactions(t *datapb.ShardSplitTaskInfo) int {
	count := 0
	for _, tasks := range s.compactionTaskMeta.GetCompactionTasksByCollection(t.GetCollectionId()) {
		for _, job := range tasks {
			if job.GetChannel() != t.GetSourceVchannel() || job.GetType() != datapb.CompactionType_HashSplitCompaction {
				continue
			}
			switch job.GetState() {
			case datapb.CompactionTaskState_completed, datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout, datapb.CompactionTaskState_cleaned:
			default:
				count++
			}
		}
	}
	return count
}

func (s *Server) hasSplitCompactions(t *datapb.ShardSplitTaskInfo) bool {
	for _, tasks := range s.compactionTaskMeta.GetCompactionTasksByCollection(t.GetCollectionId()) {
		for _, job := range tasks {
			if job.GetChannel() != t.GetSourceVchannel() {
				continue
			}
			switch job.GetState() {
			case datapb.CompactionTaskState_completed, datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout, datapb.CompactionTaskState_cleaned:
			default:
				return true
			}
		}
	}
	return false
}

func (s *Server) LocalShardSplitPrecondition(ctx context.Context, t *datapb.ShardSplitTaskInfo) (int64, bool, error) {
	var mixed int64
	for _, seg := range s.sourceSegments(ctx, t) {
		if seg.GetLevel() != datapb.SegmentLevel_L0 && seg.GetSplitTargetVchannel() == "" {
			mixed++
		}
	}
	if mixed > 0 {
		return mixed, false, nil
	}
	if s.hasSplitImports(ctx, t) {
		return 0, false, nil
	}
	ready, err := s.splitTargetsReady(ctx, t)
	if err != nil {
		return 0, false, err
	}
	return 0, ready, nil
}

const maxInFlightHashSplitCompactionsPerSplit = 16

func (s *Server) compactMixedSourceSegments(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	coll, err := s.meta.GetCollectionOrNotFound(t.GetCollectionId())
	if err != nil {
		return false, err
	}
	expected := policy.GetExpectedSegmentSize(s.indexMeta, coll.ID, coll.Schema)
	maxRows := policy.GetSegmentMaxRows()
	excluded := s.meta.SegmentChangeCompactionExclusions(coll.ID)
	segments := s.sourceSegments(ctx, t)
	slices.SortFunc(segments, func(a, b *meta.SegmentInfo) int {
		if a.GetID() < b.GetID() {
			return -1
		}
		if a.GetID() > b.GetID() {
			return 1
		}
		return 0
	})

	type splitBatch struct {
		partition int64
		ids       []int64
		rows      int64
		bytes     int64
	}
	mixed := false
	var eligible []*meta.SegmentInfo
	for _, seg := range segments {
		if seg.GetLevel() == datapb.SegmentLevel_L0 || seg.GetSplitTargetVchannel() != "" {
			continue
		}
		mixed = true
		if seg.IsCompacting || excluded.Contain(seg.GetID()) || seg.GetIsImporting() || !meta.IsFlushState(seg.GetState()) || s.meta.IsSegmentCompactionProtected(seg.GetID()) {
			continue
		}
		eligible = append(eligible, seg)
	}
	if len(eligible) == 0 {
		return !mixed, nil
	}
	inFlight := s.inFlightHashSplitCompactions(t)
	budget := maxInFlightHashSplitCompactionsPerSplit - inFlight
	if budget <= 0 {
		return false, nil
	}

	// Build parallel batches per partition:
	// - Large already-sorted segments (>= expected/2 or >= maxRows/2) run 1-by-1 so
	//   hashSplit preserves IsSorted=true and avoids redundant downstream SortCompaction.
	// - Smaller or unsorted segments batch up to expected bytes / 2*maxRows / 128 segments
	//   so multiple DataNode workers split in parallel without fragmenting tiny inputs.
	var batches []splitBatch
	byPartition := make(map[int64]*splitBatch)
	var partitionOrder []int64
	flushPartition := func(partID int64) {
		b := byPartition[partID]
		if b != nil && len(b.ids) > 0 {
			batches = append(batches, *b)
			delete(byPartition, partID)
		}
	}
	for _, seg := range eligible {
		largeSorted := seg.GetIsSorted() &&
			(seg.GetSegmentSize() >= expected/2 || (maxRows > 0 && seg.GetNumOfRows() >= maxRows/2))
		if largeSorted {
			batches = append(batches, splitBatch{
				partition: seg.GetPartitionID(),
				ids:       []int64{seg.GetID()},
				rows:      seg.GetNumOfRows(),
				bytes:     seg.GetSegmentSize(),
			})
			continue
		}
		b := byPartition[seg.GetPartitionID()]
		if b == nil {
			b = &splitBatch{partition: seg.GetPartitionID()}
			byPartition[seg.GetPartitionID()] = b
			partitionOrder = append(partitionOrder, seg.GetPartitionID())
		}
		b.ids = append(b.ids, seg.GetID())
		b.rows += seg.GetNumOfRows()
		b.bytes += seg.GetSegmentSize()
		if b.bytes >= expected || (maxRows > 0 && b.rows >= 2*maxRows) || len(b.ids) >= 128 {
			flushPartition(seg.GetPartitionID())
		}
	}
	for _, partID := range partitionOrder {
		flushPartition(partID)
	}
	if len(batches) > budget {
		batches = batches[:budget]
	}

	ttl, err := common.GetCollectionTTL(coll.Properties)
	if err != nil {
		return false, err
	}
	splitRouting, err := hashSplitRouting(coll, t)
	if err != nil {
		return false, err
	}
	for _, b := range batches {
		// Each target can end a partial segment. Match the ordinary compactor's
		// estimate headroom for compression and uneven row sizes.
		estimated := int64(policy.RowCappedSize(float64(b.bytes), b.rows, expected, maxRows)/float64(expected)) + 1
		planID, end, err := allocator.AllocNWithContext(ctx, s.allocator, 1+2+2*estimated)
		if err != nil {
			return false, err
		}
		job := &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              t.GetTaskId(),
			State:                  datapb.CompactionTaskState_pipelining,
			Type:                   datapb.CompactionType_HashSplitCompaction,
			CollectionID:           coll.ID,
			PartitionID:            b.partition,
			Channel:                t.GetSourceVchannel(),
			Schema:                 coll.Schema,
			InputSegments:          b.ids,
			TotalRows:              b.rows,
			MaxSize:                expected,
			MaxSegmentRows:         maxRows,
			CollectionTtl:          ttl.Nanoseconds(),
			SplitRouting:           splitRouting,
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: planID + 1, End: end},
		}
		if err := s.compactionInspector.EnqueueCompaction(job); err != nil {
			return false, err
		}
	}
	return false, nil
}

// drainSplitSource runs asynchronously during ShardSplitDraining after
// SwitchShardSplit has already switched live reads and writes to T1/T2:
//  1. Wait for S's residual <= T_switch growing segments to flush and L0
//     materialization to cover T_switch.
//  2. If live L0 segments exist on S, dispatch Level0DeleteCompaction to bake
//     them into S's target-pure base segments through T_switch.
//  3. If zero live L0 segments exist on S and TransformMaterializedTimeTick >=
//     T_switch, advance TransformStartAfterTimetick locally in DataCoord
//     without dispatching an empty DataNode L0 compaction job.
func (s *Server) drainSplitSource(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	tick := t.GetSwitchTimeTick()
	ready, err := s.meta.ShardSplitSwitchReady(ctx, t)
	if err != nil || !ready {
		return false, err
	}
	if s.hasSourceSplitImports(ctx, t) || s.hasSplitCompactions(t) {
		return false, nil
	}
	src := t.GetSourceVchannel()
	excluded := s.meta.SegmentChangeCompactionExclusions(t.GetCollectionId())
	var l0 []int64
	var partition int64
	var target string
	needCertificate := false
	for _, seg := range s.sourceSegments(ctx, t) {
		if seg.IsCompacting || seg.GetIsImporting() || excluded.Contain(seg.GetID()) || !meta.IsFlushState(seg.GetState()) {
			return false, nil
		}
		if seg.GetLevel() == datapb.SegmentLevel_L0 {
			if len(l0) == 0 {
				partition, target = seg.GetPartitionID(), seg.GetSplitTargetVchannel()
			}
			if partition == seg.GetPartitionID() && target == seg.GetSplitTargetVchannel() {
				l0 = append(l0, seg.GetID())
			}
			continue
		}
		if !slices.Contains(t.GetTargetVchannels(), seg.GetSplitTargetVchannel()) {
			return false, merr.WrapErrDataIntegrityMsg("split %d reached draining with mixed segment %d", t.GetTaskId(), seg.GetID())
		}
		needCertificate = needCertificate || seg.GetTransformStartAfterTimetick() < tick
	}
	if len(l0) == 0 {
		if needCertificate {
			if err := s.meta.AdvanceSplitSourceTransformStart(ctx, t); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	for _, tasks := range s.compactionTaskMeta.GetCompactionTasksByCollection(t.GetCollectionId()) {
		for _, job := range tasks {
			if job.GetSplitRouting().GetTaskId() != t.GetTaskId() || job.GetType() != datapb.CompactionType_Level0DeleteCompaction || job.GetPos().GetTimestamp() != tick {
				continue
			}
			switch job.GetState() {
			case datapb.CompactionTaskState_pipelining, datapb.CompactionTaskState_executing, datapb.CompactionTaskState_meta_saved:
				return false, nil
			}
		}
	}
	c, err := s.meta.GetCollectionOrNotFound(t.GetCollectionId())
	if err != nil {
		return false, err
	}
	splitRouting, err := hashSplitRouting(c, t)
	if err != nil {
		return false, err
	}
	id, _, err := allocator.AllocNWithContext(ctx, s.allocator, 1)
	if err != nil {
		return false, err
	}
	return false, s.compactionInspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID:              id,
		TriggerID:           t.GetTaskId(),
		CollectionID:        t.GetCollectionId(),
		PartitionID:         partition,
		Channel:             src,
		Schema:              c.Schema,
		State:               datapb.CompactionTaskState_pipelining,
		Type:                datapb.CompactionType_Level0DeleteCompaction,
		Pos:                 &msgpb.MsgPosition{ChannelName: src, Timestamp: tick},
		InputSegments:       l0,
		SplitRouting:        splitRouting,
		SplitTargetVchannel: target,
		SplitSwitchTimeTick: tick,
	})
}
