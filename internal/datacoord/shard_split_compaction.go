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

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const maxInFlightHashSplitCompactionsPerSplit = 16

type contextCompactionEnqueuer interface {
	EnqueueCompactionWithContext(ctx context.Context, task *datapb.CompactionTask) error
}

func buildHashSplitRouting(taskID int64, source string, targets []string, modulus uint32, owners map[string][]uint32) *datapb.HashSplitRouting {
	entries := make([]*datapb.ShardResidues, len(targets))
	for i, target := range targets {
		entries[i] = &datapb.ShardResidues{
			Vchannel: target,
			Residues: slices.Clone(owners[target]),
		}
	}
	return &datapb.HashSplitRouting{
		TaskId:          taskID,
		SourceVchannel:  source,
		NewShardModulus: modulus,
		Targets:         entries,
	}
}

func validateHashSplitRouting(splitRouting *datapb.HashSplitRouting) error {
	if splitRouting == nil || splitRouting.GetTaskId() <= 0 {
		return merr.WrapErrServiceInternalMsg("hash split routing requires a positive split task ID")
	}
	source := splitRouting.GetSourceVchannel()
	targets := splitRouting.GetTargets()
	if source == "" || len(targets) != 2 ||
		targets[0].GetVchannel() == "" || targets[1].GetVchannel() == "" ||
		targets[0].GetVchannel() == targets[1].GetVchannel() ||
		targets[0].GetVchannel() == source || targets[1].GetVchannel() == source {
		return merr.WrapErrServiceInternalMsg("invalid source or target vchannels for hash split task %d", splitRouting.GetTaskId())
	}
	if _, err := routing.CompileSplitTargets(splitRouting.GetNewShardModulus(), targets[0].GetResidues(), targets[1].GetResidues()); err != nil {
		return err
	}
	return nil
}

// BuildHashSplitRouting derives and validates the immutable per-plan HashSplitRouting
// projection from collection shard metadata and a ShardSplitTaskInfo descriptor.
func BuildHashSplitRouting(
	vchannels []string,
	shardInfos []*etcdpb.CollectionShardInfo,
	shardModulus uint32,
	t *datapb.ShardSplitTaskInfo,
) (*datapb.HashSplitRouting, error) {
	if t == nil || t.GetTaskId() <= 0 || t.GetSourceVchannel() == "" {
		return nil, merr.WrapErrDataIntegrityMsg("shard split task %d is missing task ID or source vchannel", t.GetTaskId())
	}
	targets := t.GetTargetVchannels()
	if len(targets) != 2 || targets[0] == "" || targets[1] == "" ||
		targets[0] == targets[1] || targets[0] == t.GetSourceVchannel() || targets[1] == t.GetSourceVchannel() {
		return nil, merr.WrapErrDataIntegrityMsg("split %d has invalid targets", t.GetTaskId())
	}
	rt, err := routing.Compile(vchannels, shardInfos, shardModulus)
	if err != nil {
		return nil, err
	}
	srcIdx := slices.Index(vchannels, t.GetSourceVchannel())
	if srcIdx < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("unknown split source channel %s", t.GetSourceVchannel())
	}
	idx0 := slices.Index(vchannels, targets[0])
	idx1 := slices.Index(vchannels, targets[1])
	if idx0 >= 0 || idx1 >= 0 {
		if idx0 < 0 || idx1 < 0 || idx0 >= idx1 || len(shardInfos) != len(vchannels) ||
			shardInfos[srcIdx].GetState() != etcdpb.ShardState_ShardSplitSourcePreparing ||
			shardInfos[idx0].GetState() != etcdpb.ShardState_ShardSplitTargetPreparing ||
			shardInfos[idx1].GetState() != etcdpb.ShardState_ShardSplitTargetPreparing {
			return nil, merr.WrapErrDataIntegrityMsg("split %d metadata is inconsistent with prepared shard states", t.GetTaskId())
		}
		r0 := shardInfos[idx0].GetResidues()
		r1 := shardInfos[idx1].GetResidues()
		if _, err := routing.CompileSplitTargets(shardModulus, r0, r1); err != nil {
			return nil, err
		}
		return buildHashSplitRouting(t.GetTaskId(), t.GetSourceVchannel(), targets, shardModulus, map[string][]uint32{
			targets[0]: r0,
			targets[1]: r1,
		}), nil
	}
	modulus, owners, err := rt.SplitResidues(t.GetSourceVchannel(), [2]string{targets[0], targets[1]})
	if err != nil {
		return nil, err
	}
	return buildHashSplitRouting(t.GetTaskId(), t.GetSourceVchannel(), targets, modulus, owners), nil
}

func (s *Server) sourceSegmentsByChannel(ctx context.Context, collectionID int64, sourceVchannel string) []*meta.SegmentInfo {
	return s.meta.SelectSegments(ctx, meta.WithCollection(collectionID), meta.WithChannel(sourceVchannel), meta.SegmentFilterFunc(meta.IsSegmentHealthy))
}

// InFlightHashSplitCompactions returns the number of active HashSplitCompaction
// tasks currently queued or executing on sourceVchannel for collectionID.
func (s *Server) InFlightHashSplitCompactions(collectionID int64, sourceVchannel string) int {
	count := 0
	for _, tasks := range s.compactionTaskMeta.GetCompactionTasksByCollection(collectionID) {
		for _, job := range tasks {
			if job.GetChannel() != sourceVchannel || job.GetType() != datapb.CompactionType_HashSplitCompaction {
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

func isMixedSourceSegment(seg *meta.SegmentInfo) bool {
	if seg.GetIsFake() || seg.GetLevel() == datapb.SegmentLevel_L0 || seg.GetSplitTargetVchannel() != "" {
		return false
	}
	// Unpublished compaction intermediates (e.g., ClusteringCompaction L2 outputs
	// in statistic/indexing or staged SegmentChangeGroup outputs) always have live
	// visible parents keeping the source shard mixed; exclude them here so they are
	// neither double-counted nor mistaken for published source segments.
	if seg.GetIsInvisible() && seg.GetCreatedByCompaction() {
		return false
	}
	return true
}

// CountMixedSourceSegments returns the number of healthy non-L0 segments on
// sourceVchannel that have not yet been split into target-pure segments.
func (s *Server) CountMixedSourceSegments(ctx context.Context, collectionID int64, sourceVchannel string) int64 {
	var mixed int64
	for _, seg := range s.sourceSegmentsByChannel(ctx, collectionID, sourceVchannel) {
		if isMixedSourceSegment(seg) {
			mixed++
		}
	}
	return mixed
}

// HasMixedSourceSegments reports whether sourceVchannel still has healthy non-L0
// mixed segments awaiting HashSplitCompaction or SegmentChangeGroup publication.
func (s *Server) HasMixedSourceSegments(ctx context.Context, collectionID int64, sourceVchannel string) bool {
	return s.CountMixedSourceSegments(ctx, collectionID, sourceVchannel) > 0
}

// CompactMixedSourceSegments asynchronously batches and enqueues HashSplitCompaction
// tasks for historical mixed segments on splitRouting.SourceVchannel. It returns
// done=true only when zero healthy non-L0 mixed segments remain on the source shard
// (including parents of staged-but-unpublished SegmentChangeGroups).
func (s *Server) CompactMixedSourceSegments(ctx context.Context, collectionID int64, splitRouting *datapb.HashSplitRouting) (bool, error) {
	if err := validateHashSplitRouting(splitRouting); err != nil {
		return false, err
	}
	coll, err := s.meta.GetCollectionOrNotFound(collectionID)
	if err != nil {
		return false, err
	}
	sourceVchannel := splitRouting.GetSourceVchannel()
	expected := policy.GetExpectedSegmentSize(s.indexMeta, coll.ID, coll.Schema)
	maxRows := policy.GetSegmentMaxRows()
	excluded := s.meta.SegmentChangeCompactionExclusions(coll.ID)
	admitted, dataViewManaged, err := s.meta.DataViewAdmittedSegments(ctx, coll.ID)
	if err != nil {
		return false, err
	}
	segments := s.sourceSegmentsByChannel(ctx, coll.ID, sourceVchannel)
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
		if !isMixedSourceSegment(seg) {
			continue
		}
		mixed = true
		if seg.IsCompacting ||
			excluded.Contain(seg.GetID()) ||
			seg.GetIsImporting() ||
			seg.GetIsInvisible() ||
			!meta.IsFlushed(seg) ||
			s.meta.IsSegmentCompactionProtected(seg.GetID()) ||
			(dataViewManaged && meta.RequiresDataViewAdmission(seg) && !admitted.Contain(seg.GetID())) {
			continue
		}
		eligible = append(eligible, seg)
	}
	if len(eligible) == 0 {
		return !mixed, nil
	}
	if policy.HasPendingTruncateOrSnapshot(coll.ID) || s.meta.IsCollectionCompactionBlocked(coll.ID) {
		return false, nil
	}
	inFlight := s.InFlightHashSplitCompactions(coll.ID, sourceVchannel)
	budget := maxInFlightHashSplitCompactionsPerSplit - inFlight
	if budget <= 0 {
		return false, nil
	}

	// Build parallel batches per (partition, sortedness) targeting ~1 expected-size
	// output segment per split target (at most 2 expected-size output segments per
	// task across T1 + T2):
	// - Sorted segments batch separately from unsorted segments (up to
	//   MaxSegmentMergeSort inputs when UseMergeSort is enabled, otherwise 1) so
	//   DataNode K-way merge sort preserves IsSorted=true across multiple sorted
	//   inputs without emitting half-sized 0.5*expected segments or triggering
	//   downstream SortCompaction / MixCompaction.
	// - Target batch input is 2*expected bytes / 2*maxRows rows; non-empty batches
	//   allow SegmentExpansionRate byte slack so two ~expected segments pair into
	//   one batch, and seal immediately once >= 2*expected or >= 2*maxRows.
	expansion := max(1.0, Params.DataCoordCfg.SegmentExpansionRate.GetAsFloat())
	targetBatchBytes := 2 * expected
	maxBatchBytes := int64(float64(targetBatchBytes) * expansion)
	targetBatchRows := 2 * maxRows
	maxSortedSegs := 1
	if Params.DataNodeCfg.UseMergeSort.GetAsBool() {
		maxSortedSegs = min(128, max(1, Params.DataNodeCfg.MaxSegmentMergeSort.GetAsInt()))
	}
	const maxUnsortedSegs = 128

	type bucketKey struct {
		partition int64
		sorted    bool
	}
	var batches []splitBatch
	byBucket := make(map[bucketKey]*splitBatch)
	var bucketOrder []bucketKey
	flushBucket := func(k bucketKey) {
		b := byBucket[k]
		if b != nil && len(b.ids) > 0 {
			batches = append(batches, *b)
			delete(byBucket, k)
		}
	}
	for _, seg := range eligible {
		k := bucketKey{
			partition: seg.GetPartitionID(),
			sorted:    seg.GetIsSorted(),
		}
		capSegs := maxUnsortedSegs
		if k.sorted {
			capSegs = maxSortedSegs
		}
		segBytes := seg.GetSegmentSize()
		segRows := seg.GetNumOfRows()
		if b := byBucket[k]; b != nil && len(b.ids) > 0 {
			exceedsBytes := expected > 0 && b.bytes+segBytes > maxBatchBytes
			exceedsRows := maxRows > 0 && b.rows+segRows > targetBatchRows
			if exceedsBytes || exceedsRows || len(b.ids) >= capSegs {
				flushBucket(k)
			}
		}
		b := byBucket[k]
		if b == nil {
			b = &splitBatch{partition: seg.GetPartitionID()}
			byBucket[k] = b
			bucketOrder = append(bucketOrder, k)
		}
		b.ids = append(b.ids, seg.GetID())
		b.rows += segRows
		b.bytes += segBytes
		if (expected > 0 && b.bytes >= targetBatchBytes) || (maxRows > 0 && b.rows >= targetBatchRows) || len(b.ids) >= capSegs {
			flushBucket(k)
		}
	}
	for _, k := range bucketOrder {
		flushBucket(k)
	}
	if len(batches) > budget {
		batches = batches[:budget]
	}

	ttl, err := common.GetCollectionTTL(coll.Properties)
	if err != nil {
		return false, err
	}
	planMaxSize := int64(float64(expected) * expansion)
	for _, b := range batches {
		// Each target can end a partial segment. Match the ordinary compactor's
		// estimate headroom for compression and uneven row sizes.
		estimated := int64(1)
		if expected > 0 {
			estimated = int64(policy.RowCappedSize(float64(b.bytes), b.rows, expected, maxRows)/float64(expected)) + 1
		}
		planID, end, err := allocator.AllocNWithContext(ctx, s.allocator, 1+2+2*estimated)
		if err != nil {
			return false, err
		}
		job := &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              splitRouting.GetTaskId(),
			State:                  datapb.CompactionTaskState_pipelining,
			Type:                   datapb.CompactionType_HashSplitCompaction,
			CollectionID:           coll.ID,
			PartitionID:            b.partition,
			Channel:                sourceVchannel,
			Schema:                 coll.Schema,
			InputSegments:          b.ids,
			TotalRows:              b.rows,
			MaxSize:                planMaxSize,
			MaxSegmentRows:         maxRows,
			CollectionTtl:          ttl.Nanoseconds(),
			SplitRouting:           proto.CloneOf(splitRouting),
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: planID + 1, End: end},
		}
		var enqueueErr error
		if enqueuer, ok := s.compactionInspector.(contextCompactionEnqueuer); ok {
			enqueueErr = enqueuer.EnqueueCompactionWithContext(ctx, job)
		} else {
			enqueueErr = s.compactionInspector.EnqueueCompaction(job)
		}
		if enqueueErr != nil {
			return false, enqueueErr
		}
	}
	return false, nil
}
