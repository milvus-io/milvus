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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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
	return mixed, mixed == 0 && s.splitTargetsReady(t, true), nil
}

func (s *Server) rewriteSplitSource(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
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
	var mixed bool
	var ids []int64
	var partition, rows, bytes int64
	for _, seg := range segments {
		if seg.GetLevel() == datapb.SegmentLevel_L0 || seg.GetSplitTargetVchannel() != "" {
			continue
		}
		mixed = true
		if seg.IsCompacting || excluded.Contain(seg.GetID()) || seg.GetIsImporting() || !meta.IsFlushState(seg.GetState()) || s.meta.IsSegmentCompactionProtected(seg.GetID()) {
			continue
		}
		if len(ids) > 0 && seg.GetPartitionID() != partition {
			continue
		}
		partition = seg.GetPartitionID()
		rows += seg.GetNumOfRows()
		bytes += seg.GetSegmentSize()
		ids = append(ids, seg.GetID())
		// Bound one job but keep typical small source segments together.
		if bytes >= 4*expected || maxRows > 0 && rows >= 4*maxRows || len(ids) >= 128 {
			break
		}
	}
	if len(ids) == 0 {
		return !mixed, nil
	}
	// Each target can end a partial segment. Match the ordinary compactor's
	// estimate headroom for compression and uneven row sizes.
	estimated := int64(policy.RowCappedSize(float64(bytes), rows, expected, maxRows)/float64(expected)) + 1
	planID, end, err := allocator.AllocNWithContext(ctx, s.allocator, 1+2+2*estimated)
	if err != nil {
		return false, err
	}
	ttl, err := common.GetCollectionTTL(coll.Properties)
	if err != nil {
		return false, err
	}
	job := &datapb.CompactionTask{PlanID: planID, TriggerID: t.GetTaskId(), State: datapb.CompactionTaskState_pipelining, Type: datapb.CompactionType_HashSplitCompaction, CollectionID: coll.ID, PartitionID: partition, Channel: t.GetSourceVchannel(), Schema: coll.Schema, InputSegments: ids, TotalRows: rows, MaxSize: expected, MaxSegmentRows: maxRows, CollectionTtl: ttl.Nanoseconds(), ShardSplit: metautil.HashSplitRoutingFromTask(t), PreAllocatedSegmentIDs: &datapb.IDRange{Begin: planID + 1, End: end}}
	return false, s.compactionInspector.EnqueueCompaction(job)
}

func (s *Server) bakeSplitDeletes(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	tick := t.GetFenceTimeTick()
	ready, err := s.meta.ShardSplitFenceReady(ctx, t)
	if err != nil || !ready {
		return false, err
	}
	if s.hasSplitImports(ctx, t) || s.hasSplitCompactions(t) {
		return false, nil
	}
	return s.foldSplitDeletes(ctx, t, tick, nil)
}

func (s *Server) completeSplitPreflush(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	loaded := s.splitQueryViews.SplitCollectionLoaded(t.GetCollectionId())
	if pinned := t.GetPreflushDataviewVersion(); pinned != nil {
		return !loaded || s.splitQueryViews.SplitViewsReady(t.GetCollectionId(), t.GetTargetVchannels(), qviews.FromProtoDataVersion(pinned), true), nil
	}
	src := t.GetSourceVchannel()
	base, err := s.meta.StreamingNodeCatalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(src), src)
	if err != nil {
		return false, err
	}
	r := base.GetSplit().GetPreflush()
	tick := t.GetPreflushTimeTick()
	if tick == 0 || base.GetSplit().GetSplitTaskId() != t.GetTaskId() || r.GetRound() != t.GetPreflushCount() || r.GetTimeTick() != tick || base.GetTransformMaterializedTimeTick() < tick {
		return false, nil
	}
	sealed := typeutil.NewSet(r.GetSealedSegmentIds()...)
	ready, err := s.foldSplitDeletes(ctx, t, tick, sealed)
	if err != nil || !ready {
		return false, err
	}
	if !loaded {
		return true, nil
	}
	// Pin exactly one version containing this batch. A later flush may publish
	// other data while QueryCoord makes this version (or a successor) Up.
	v, err := s.meta.PublishShardSplitPreflush(ctx, t, sealed)
	if err != nil {
		return false, err
	}
	next := proto.CloneOf(t)
	next.TargetDataviewVersion, next.PreflushDataviewVersion = v.IntoProto(), v.IntoProto()
	return false, s.meta.SaveShardSplitTask(ctx, t, next)
}

func (s *Server) foldSplitDeletes(ctx context.Context, t *datapb.ShardSplitTaskInfo, tick uint64, sealed typeutil.UniqueSet) (bool, error) {
	src := t.GetSourceVchannel()
	excluded := s.meta.SegmentChangeCompactionExclusions(t.GetCollectionId())
	var l0 []int64
	var partition int64
	var target string
	needCertificate := false
	for _, seg := range s.sourceSegments(ctx, t) {
		if sealed != nil && !meta.InSplitPreflush(seg, tick, sealed) {
			continue
		}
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
			return false, merr.WrapErrDataIntegrityMsg("split %d reached fence with mixed segment %d", t.GetTaskId(), seg.GetID())
		}
		needCertificate = needCertificate || seg.GetTransformStartAfterTimetick() < tick
	}
	if len(l0) == 0 && !needCertificate {
		return true, nil
	}
	if len(l0) == 0 {
		partition = common.AllPartitionsID
	}
	// Each asynchronous round owns a single worker at a time. Other work on
	// newly created post-flush segments does not delay this receipt.
	for _, tasks := range s.compactionTaskMeta.GetCompactionTasksByCollection(t.GetCollectionId()) {
		for _, job := range tasks {
			if job.GetShardSplit().GetTaskId() != t.GetTaskId() || job.GetType() != datapb.CompactionType_Level0DeleteCompaction || job.GetPos().GetTimestamp() != tick {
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
	id, _, err := allocator.AllocNWithContext(ctx, s.allocator, 1)
	if err != nil {
		return false, err
	}
	return false, s.compactionInspector.EnqueueCompaction(&datapb.CompactionTask{
		PlanID:                id,
		TriggerID:             t.GetTaskId(),
		CollectionID:          t.GetCollectionId(),
		PartitionID:           partition,
		Channel:               src,
		Schema:                c.Schema,
		State:                 datapb.CompactionTaskState_pipelining,
		Type:                  datapb.CompactionType_Level0DeleteCompaction,
		Pos:                   &msgpb.MsgPosition{ChannelName: src, Timestamp: tick},
		InputSegments:         l0,
		ShardSplit:            metautil.HashSplitRoutingFromTask(t),
		SplitTargetVchannel:   target,
		SplitPreflushCount:    t.GetPreflushCount(),
		SplitPreflushTimeTick: t.GetPreflushTimeTick(),
		SplitFenceTimeTick:    t.GetFenceTimeTick(),
	})
}
