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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type recordingHashSplitInspector struct {
	compaction.CompactionInspector
	jobs []*datapb.CompactionTask
	err  error
}

func (r *recordingHashSplitInspector) EnqueueCompaction(task *datapb.CompactionTask) error {
	if r.err != nil {
		return r.err
	}
	r.jobs = append(r.jobs, task)
	return nil
}

func (r *recordingHashSplitInspector) EnqueueCompactionWithContext(_ context.Context, task *datapb.CompactionTask) error {
	return r.EnqueueCompaction(task)
}

type plainHashSplitInspector struct {
	compaction.CompactionInspector
	jobs []*datapb.CompactionTask
	err  error
}

func (r *plainHashSplitInspector) EnqueueCompaction(task *datapb.CompactionTask) error {
	if r.err != nil {
		return r.err
	}
	r.jobs = append(r.jobs, task)
	return nil
}

func newHashSplitServerFixture(t *testing.T) (*Server, *datapb.HashSplitRouting, *recordingHashSplitInspector) {
	t.Helper()
	paramtable.Init()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	coll := &meta.CollectionInfo{
		ID:            100,
		Schema:        newHashSplitTestSchema(),
		Partitions:    []int64{10, 20},
		VChannelNames: []string{"p0_100v0", "p1_100v1"},
		Properties:    []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}},
	}
	mt.AddCollection(coll)

	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
	mockAlloc := allocator.NewMockAllocator(t)
	rec := &recordingHashSplitInspector{CompactionInspector: compaction.NewMockCompactionInspector(t)}

	s := &Server{
		ctx:                 t.Context(),
		meta:                mt,
		allocator:           mockAlloc,
		domainMetas:         domainMetas{compactionTaskMeta: taskMeta},
		compactionInspector: rec,
	}
	splitRouting := &datapb.HashSplitRouting{
		TaskId:          55,
		SourceVchannel:  "p0_100v0",
		NewShardModulus: 4,
		Targets: []*datapb.ShardResidues{
			{Vchannel: "p2_100v2", Residues: []uint32{0}},
			{Vchannel: "p3_100v3", Residues: []uint32{2}},
		},
	}
	return s, splitRouting, rec
}

func TestBuildHashSplitRouting(t *testing.T) {
	task := &datapb.ShardSplitTaskInfo{
		TaskId:          55,
		CollectionId:    100,
		SourceVchannel:  "p0_100v0",
		TargetVchannels: []string{"p2_100v2", "p3_100v3"},
	}

	// 1. Pre-Prepare collection (unsplit 2 shards -> modulus doubles to 4).
	unsplit, err := BuildHashSplitRouting([]string{"p0_100v0", "p1_100v1"}, nil, 0, task)
	require.NoError(t, err)
	require.Equal(t, int64(55), unsplit.GetTaskId())
	require.Equal(t, "p0_100v0", unsplit.GetSourceVchannel())
	require.Equal(t, uint32(4), unsplit.GetNewShardModulus())
	require.Equal(t, []uint32{0}, unsplit.GetTargets()[0].GetResidues())
	require.Equal(t, []uint32{2}, unsplit.GetTargets()[1].GetResidues())

	// 2. Prepared collection (targets already present in vchannels & shardInfos).
	prepared, err := BuildHashSplitRouting(
		[]string{"p0_100v0", "p1_100v1", "p2_100v2", "p3_100v3"},
		[]*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
		},
		4,
		task,
	)
	require.NoError(t, err)
	require.True(t, proto.Equal(unsplit, prepared))

	// 3. Invalid task / metadata cases.
	_, err = BuildHashSplitRouting([]string{"p0_100v0"}, nil, 0, nil)
	require.Error(t, err)
	for name, mutate := range map[string]func(*datapb.ShardSplitTaskInfo){
		"zero task ID":         func(ti *datapb.ShardSplitTaskInfo) { ti.TaskId = 0 },
		"empty source":         func(ti *datapb.ShardSplitTaskInfo) { ti.SourceVchannel = "" },
		"single target":        func(ti *datapb.ShardSplitTaskInfo) { ti.TargetVchannels = []string{"p2_100v2"} },
		"duplicate target":     func(ti *datapb.ShardSplitTaskInfo) { ti.TargetVchannels = []string{"p2_100v2", "p2_100v2"} },
		"target equals source": func(ti *datapb.ShardSplitTaskInfo) { ti.TargetVchannels = []string{"p0_100v0", "p2_100v2"} },
		"unknown source":       func(ti *datapb.ShardSplitTaskInfo) { ti.SourceVchannel = "missing" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := proto.CloneOf(task)
			mutate(bad)
			_, err := BuildHashSplitRouting([]string{"p0_100v0", "p1_100v1"}, nil, 0, bad)
			require.Error(t, err)
		})
	}
	// Corrupt prepared residues or shard states are rejected.
	for name, tc := range map[string]struct {
		vchannels  []string
		shardInfos []*etcdpb.CollectionShardInfo
		modulus    uint32
	}{
		"overlapping target residues": {
			vchannels: []string{"p0_100v0", "p2_100v2", "p3_100v3"},
			shardInfos: []*etcdpb.CollectionShardInfo{
				{State: etcdpb.ShardState_ShardSplitSourcePreparing},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			},
			modulus: 2,
		},
		"partial target presence": {
			vchannels: []string{"p0_100v0", "p1_100v1", "p2_100v2"},
			shardInfos: []*etcdpb.CollectionShardInfo{
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0}},
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{2}},
			},
			modulus: 4,
		},
		"reversed target order": {
			vchannels: []string{"p0_100v0", "p1_100v1", "p3_100v3", "p2_100v2"},
			shardInfos: []*etcdpb.CollectionShardInfo{
				{State: etcdpb.ShardState_ShardSplitSourcePreparing},
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			},
			modulus: 4,
		},
		"source not in preparing state": {
			vchannels: []string{"p0_100v0", "p1_100v1", "p2_100v2", "p3_100v3"},
			shardInfos: []*etcdpb.CollectionShardInfo{
				{State: etcdpb.ShardState_ShardFenced},
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{0}},
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{2}},
			},
			modulus: 4,
		},
		"unknown source on prepared image": {
			vchannels: []string{"p9_100v9", "p1_100v1", "p2_100v2", "p3_100v3"},
			shardInfos: []*etcdpb.CollectionShardInfo{
				{State: etcdpb.ShardState_ShardSplitSourcePreparing},
				{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1, 3}},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
				{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
			},
			modulus: 4,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := BuildHashSplitRouting(tc.vchannels, tc.shardInfos, tc.modulus, task)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
}

func TestCompactMixedSourceSegmentsBatchingBudgetsAndGuards(t *testing.T) {
	s, splitRouting, queue := newHashSplitServerFixture(t)
	ctx := t.Context()

	// Invalid routing or missing collection is rejected before scanning segments.
	_, err := s.CompactMixedSourceSegments(ctx, 100, nil)
	require.Error(t, err)
	_, err = s.CompactMixedSourceSegments(ctx, 999, splitRouting)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)

	// Only L0 and already-pure segments on source -> done=true, 0 jobs enqueued.
	s.meta.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0, NumOfRows: 5,
	}))
	s.meta.Segments.SetSegment(2, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
		SplitTargetVchannel: "p2_100v2", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
	}))
	require.False(t, s.HasMixedSourceSegments(ctx, 100, "p0_100v0"))
	done, err := s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.True(t, done)
	require.Empty(t, queue.jobs)

	// Un-flushed (Growing / Flushing), flush-awaiting-sort (IsInvisible && !CreatedByCompaction),
	// or pre-Prepare importing segments keep mixed=true (done=false) with 0 eligible jobs;
	// unpublished clustering intermediates (IsInvisible && CreatedByCompaction) are excluded
	// from both mixed counting and selection so they never duplicate live parent rows.
	for name, protoSeg := range map[string]*datapb.SegmentInfo{
		"growing": {
			ID: 3, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Growing, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
		},
		"flushing": {
			ID: 3, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushing, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
		},
		"flush awaiting sort": {
			ID: 3, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true, CreatedByCompaction: false, NumOfRows: 10,
		},
		"in-flight import": {
			ID: 3, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsImporting: true, NumOfRows: 10,
		},
	} {
		t.Run(name, func(t *testing.T) {
			s.meta.Segments.SetSegment(3, meta.NewSegmentInfo(protoSeg))
			defer s.meta.Segments.DropSegment(3)
			require.EqualValues(t, 1, s.CountMixedSourceSegments(ctx, 100, "p0_100v0"))
			require.True(t, s.HasMixedSourceSegments(ctx, 100, "p0_100v0"))
			done, err := s.CompactMixedSourceSegments(ctx, 100, splitRouting)
			require.NoError(t, err)
			require.False(t, done)
			require.Empty(t, queue.jobs)
		})
	}

	// Unpublished clustering L2 intermediate alongside its compacting visible parent:
	// CountMixedSourceSegments == 1 (only the parent), 0 jobs enqueued (intermediate never split).
	seg4 := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 20,
	})
	seg4.IsCompacting = true
	s.meta.Segments.SetSegment(4, seg4)
	s.meta.Segments.SetSegment(5, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 5, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2,
		IsInvisible: true, CreatedByCompaction: true, CompactionFrom: []int64{4}, NumOfRows: 20,
	}))
	require.EqualValues(t, 1, s.CountMixedSourceSegments(ctx, 100, "p0_100v0"))
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Empty(t, queue.jobs)
	s.meta.Segments.DropSegment(4)
	// Even in isolation, an invisible compaction intermediate is never counted or split.
	require.Zero(t, s.CountMixedSourceSegments(ctx, 100, "p0_100v0"))
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.True(t, done)
	require.Empty(t, queue.jobs)
	s.meta.Segments.DropSegment(5)

	// Pending truncate/snapshot or snapshot collection block short-circuits BEFORE AllocN (no ID burn).
	s.meta.Segments.SetSegment(6, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 20,
	}))
	snapPatch := mockey.Mock(policy.HasPendingTruncateOrSnapshot).Return(true).Build()
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	snapPatch.UnPatch()
	require.NoError(t, err)
	require.False(t, done)
	require.Empty(t, queue.jobs)

	blockPatch := mockey.Mock((*meta.Meta).IsCollectionCompactionBlocked).Return(true).Build()
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	blockPatch.UnPatch()
	require.NoError(t, err)
	require.False(t, done)
	require.Empty(t, queue.jobs)
	s.meta.Segments.DropSegment(6)

	// Multi-segment 2x target-size batching + 16 in-flight cap.
	origUseMerge := Params.DataNodeCfg.UseMergeSort.SwapTempValue("true")
	defer Params.DataNodeCfg.UseMergeSort.SwapTempValue(origUseMerge)
	origMaxMerge := Params.DataNodeCfg.MaxSegmentMergeSort.SwapTempValue("8")
	defer Params.DataNodeCfg.MaxSegmentMergeSort.SwapTempValue(origMaxMerge)
	origExpansion := Params.DataCoordCfg.SegmentExpansionRate.SwapTempValue("1.25")
	defer Params.DataCoordCfg.SegmentExpansionRate.SwapTempValue(origExpansion)

	coll := s.meta.GetCollection(100)
	expected := policy.GetExpectedSegmentSize(s.indexMeta, coll.ID, coll.Schema)
	wantPlanMaxSize := int64(float64(expected) * 1.25)

	// Two sorted ~1.05*expected segments pair into one batch [101, 102] using expansion slack.
	slightlyOver := expected + expected/20
	for _, id := range []int64{102, 101} { // intentionally out-of-order insertion to test deterministic ID sort
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 100,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: slightlyOver}}}},
		}))
	}
	// Three small sorted tail segments [103, 104, 105].
	for _, id := range []int64{103, 104, 105} {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 10,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
		}))
	}
	// 29 unsorted segments (~expected each) -> 14 full pairs [200..227] + 1 tail [228]; capped at 16 jobs total.
	for id := int64(200); id < 229; id++ {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: false, NumOfRows: 1000,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: expected}}}},
		}))
	}

	var nextID int64 = 5000
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	})

	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, maxInFlightHashSplitCompactionsPerSplit)
	require.Equal(t, []int64{101, 102}, queue.jobs[0].GetInputSegments())
	require.Equal(t, wantPlanMaxSize, queue.jobs[0].GetMaxSize())
	require.Equal(t, datapb.CompactionType_HashSplitCompaction, queue.jobs[0].GetType())
	require.True(t, proto.Equal(splitRouting, queue.jobs[0].GetSplitRouting()))
	require.Equal(t, []int64{200, 201}, queue.jobs[1].GetInputSegments())
	require.Equal(t, []int64{103, 104, 105}, queue.jobs[15].GetInputSegments())

	// Persist those 16 jobs as active in CompactionTaskMeta -> InFlightHashSplitCompactions == 16 -> budget exhausted.
	for _, j := range queue.jobs {
		require.NoError(t, s.compactionTaskMeta.SaveCompactionTask(ctx, j))
	}
	// Terminal or unrelated tasks do not count toward in-flight budget.
	require.NoError(t, s.compactionTaskMeta.SaveCompactionTask(ctx, &datapb.CompactionTask{
		PlanID: 9991, CollectionID: 100, Channel: "p0_100v0",
		Type: datapb.CompactionType_HashSplitCompaction, State: datapb.CompactionTaskState_completed,
	}))
	require.NoError(t, s.compactionTaskMeta.SaveCompactionTask(ctx, &datapb.CompactionTask{
		PlanID: 9992, CollectionID: 100, Channel: "p1_100v1",
		Type: datapb.CompactionType_HashSplitCompaction, State: datapb.CompactionTaskState_executing,
	}))
	require.Equal(t, maxInFlightHashSplitCompactionsPerSplit, s.InFlightHashSplitCompactions(100, "p0_100v0"))
	queue.jobs = nil
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Empty(t, queue.jobs)

	// Row-cap, UseMergeSort=false fallback, plain CompactionInspector (without context interface), and error propagation.
	origMaxRows := Params.DataCoordCfg.SegmentMaxRows.SwapTempValue("100")
	defer Params.DataCoordCfg.SegmentMaxRows.SwapTempValue(origMaxRows)
	Params.DataNodeCfg.UseMergeSort.SwapTempValue("false")

	s2, splitRouting2, _ := newHashSplitServerFixture(t)
	plain := &plainHashSplitInspector{CompactionInspector: compaction.NewMockCompactionInspector(t)}
	s2.compactionInspector = plain
	s2.allocator.(*allocator.MockAllocator).EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	})
	for _, id := range []int64{301, 302} {
		s2.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 20,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
		}))
	}
	for _, tc := range []struct {
		id   int64
		rows int64
	}{{303, 120}, {304, 200}} {
		s2.meta.Segments.SetSegment(tc.id, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: tc.id, CollectionID: 100, PartitionID: 10, InsertChannel: "p0_100v0",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: false, NumOfRows: tc.rows,
			Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
		}))
	}
	done2, err := s2.CompactMixedSourceSegments(ctx, 100, splitRouting2)
	require.NoError(t, err)
	require.False(t, done2)
	require.Len(t, plain.jobs, 4)
	require.Equal(t, []int64{301}, plain.jobs[0].GetInputSegments())
	require.Equal(t, []int64{302}, plain.jobs[1].GetInputSegments())
	require.Equal(t, []int64{303}, plain.jobs[2].GetInputSegments())
	require.Equal(t, []int64{304}, plain.jobs[3].GetInputSegments())

	// Enqueue failure propagates.
	plain.err = errors.New("queue full")
	_, err = s2.CompactMixedSourceSegments(ctx, 100, splitRouting2)
	require.ErrorContains(t, err, "queue full")
}

func TestHashSplitCompactionMutationStagingSortAndCleanerLifecycle(t *testing.T) {
	s, splitRouting, queue := newHashSplitServerFixture(t)
	ctx := t.Context()

	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                          601,
		CollectionID:                100,
		PartitionID:                 10,
		InsertChannel:               "p0_100v0",
		State:                       commonpb.SegmentState_Flushed,
		Level:                       datapb.SegmentLevel_L1,
		IsSorted:                    false,
		NumOfRows:                   30,
		TransformStartAfterTimetick: 42,
		Binlogs:                     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 601, EntriesNum: 30, MemorySize: 2048}}}},
	})))

	var nextID int64 = 7000
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	})
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocTimestamp(mock.Anything).Return(uint64(9000), nil).Maybe()

	done, err := s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 1)
	job := queue.jobs[0]

	// Reject malformed CompleteCompactionMutation inputs/outputs for HashSplitCompaction.
	emptyInputJob := proto.CloneOf(job)
	emptyInputJob.InputSegments = nil
	_, err = s.meta.CompleteCompactionMutation(ctx, emptyInputJob, &datapb.CompactionPlanResult{PlanID: job.GetPlanID(), Type: job.GetType()})
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)

	for name, badSeg := range map[string]*datapb.CompactionSegment{
		"wrong channel": {SegmentID: 7001, NumOfRows: 10, Channel: "other", SplitTargetVchannel: "p2_100v2"},
		"empty target":  {SegmentID: 7001, NumOfRows: 10, Channel: "p0_100v0", SplitTargetVchannel: ""},
		"foreign target": {
			SegmentID: 7001, NumOfRows: 10, Channel: "p0_100v0", SplitTargetVchannel: "p1_100v1",
		},
		"zero rows":     {SegmentID: 7001, NumOfRows: 0, Channel: "p0_100v0", SplitTargetVchannel: "p2_100v2"},
		"negative rows": {SegmentID: 7001, NumOfRows: -1, Channel: "p0_100v0", SplitTargetVchannel: "p2_100v2"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := s.meta.CompleteCompactionMutation(ctx, job, &datapb.CompactionPlanResult{
				PlanID:   job.GetPlanID(),
				State:    datapb.CompactionTaskState_completed,
				Type:     datapb.CompactionType_HashSplitCompaction,
				Segments: []*datapb.CompactionSegment{badSeg},
			})
			require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
		})
	}

	// Valid unsorted HashSplitCompaction outputs stage into SegmentChangeSourceHashSplit.
	res := &datapb.CompactionPlanResult{
		PlanID: job.GetPlanID(),
		State:  datapb.CompactionTaskState_completed,
		Type:   datapb.CompactionType_HashSplitCompaction,
		Segments: []*datapb.CompactionSegment{
			{
				SegmentID:           7001,
				NumOfRows:           18,
				Channel:             "p0_100v0",
				SplitTargetVchannel: "p2_100v2",
				IsSorted:            false,
				InsertLogs:          []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9001, EntriesNum: 18, MemorySize: 1024}}}},
			},
			{
				SegmentID:           7002,
				NumOfRows:           12,
				Channel:             "p0_100v0",
				SplitTargetVchannel: "p3_100v3",
				IsSorted:            true,
				InsertLogs:          []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9002, EntriesNum: 12, MemorySize: 1024}}}},
			},
		},
	}
	outputs, err := s.meta.CompleteCompactionMutation(ctx, job, res)
	require.NoError(t, err)
	require.Len(t, outputs, 2)
	require.Equal(t, "p2_100v2", outputs[0].GetSplitTargetVchannel())
	require.Equal(t, "p3_100v3", outputs[1].GetSplitTargetVchannel())
	require.True(t, outputs[0].GetIsInvisible())

	// Idempotent replay returns the staged outputs.
	replayed, err := s.meta.CompleteCompactionMutation(ctx, job, res)
	require.NoError(t, err)
	require.Len(t, replayed, 2)

	grp, err := s.meta.GetCompactionChangeGroup(job)
	require.NoError(t, err)
	require.NotNil(t, grp)
	require.Equal(t, model.SegmentChangeSourceHashSplit, grp.Source)

	// While group is staged (superseded parent 601 still healthy & excluded), CompactMixedSourceSegments reports done=false with 0 new jobs.
	queue.jobs = nil
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Empty(t, queue.jobs)

	// Group SortCompaction on staged unsorted child 7001 preserves SplitTargetVchannel == "p2_100v2"!
	sortTask := &datapb.CompactionTask{
		PlanID:        7100,
		CollectionID:  100,
		PartitionID:   10,
		Channel:       "p0_100v0",
		Type:          datapb.CompactionType_SortCompaction,
		Schema:        s.meta.GetCollection(100).Schema,
		InputSegments: []int64{7001},
	}
	require.True(t, s.meta.ReserveGroupSort(sortTask))
	sortedOut, err := s.meta.CompleteCompactionMutation(ctx, sortTask, &datapb.CompactionPlanResult{
		PlanID: 7100,
		State:  datapb.CompactionTaskState_completed,
		Type:   datapb.CompactionType_SortCompaction,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:  7101,
			NumOfRows:  18,
			Channel:    "p0_100v0",
			IsSorted:   true,
			InsertLogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 9101, EntriesNum: 18, MemorySize: 1024}}}},
		}},
	})
	require.NoError(t, err)
	require.Len(t, sortedOut, 1)
	require.Equal(t, "p2_100v2", sortedOut[0].GetSplitTargetVchannel())

	// Transition group to READY, verify snapshot protection blocks PublishGroup, then publish!
	grp, err = s.meta.GetCompactionChangeGroup(job)
	require.NoError(t, err)
	readyGrp := grp.Clone()
	readyGrp.State = model.SegmentChangeStateReady
	require.NoError(t, s.meta.UpdateSegmentChangeGroup(ctx, readyGrp))

	blockPatch := mockey.Mock((*meta.Meta).IsCollectionCompactionBlocked).Return(true).Build()
	require.ErrorIs(t, s.meta.PublishGroup(ctx, readyGrp, s.allocator), merr.ErrServiceUnavailable)
	blockPatch.UnPatch()

	require.NoError(t, s.meta.PublishGroup(ctx, readyGrp, s.allocator))
	require.Equal(t, commonpb.SegmentState_Dropped, s.meta.Segments.GetSegment(601).GetState())
	require.True(t, s.meta.Segments.GetSegment(601).GetCompacted())
	require.False(t, s.meta.Segments.GetSegment(7101).GetIsInvisible())
	require.False(t, s.meta.Segments.GetSegment(7002).GetIsInvisible())

	// Now zero mixed segments remain on source -> CompactMixedSourceSegments returns done=true!
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.True(t, done)

	// Cleaner removes terminal SegmentChangeSourceHashSplit group only after producer task finishes.
	finishedJob := proto.CloneOf(job)
	finishedJob.State = datapb.CompactionTaskState_completed
	require.NoError(t, s.compactionTaskMeta.SaveCompactionTask(ctx, finishedJob))
	finishedSort := proto.CloneOf(sortTask)
	finishedSort.State = datapb.CompactionTaskState_completed
	require.NoError(t, s.compactionTaskMeta.SaveCompactionTask(ctx, finishedSort))

	cleaner := &segmentChangeCleaner{mt: s.meta, compactionMeta: s.compactionTaskMeta}
	committedGrp := s.meta.GetSegmentChangeGroup(ctx, 100, job.GetPlanID())
	require.NotNil(t, committedGrp)
	// Before compacted children/parents retire from meta, producerFinished is true.
	tasksByID := map[int64]*datapb.CompactionTask{
		finishedJob.GetPlanID():  finishedJob,
		finishedSort.GetPlanID(): finishedSort,
	}
	require.True(t, cleaner.producerFinished(ctx, committedGrp, tasksByID))

	// Also verify CompleteCompactionMutation rejects mixed SplitTargetVchannel inputs on ordinary MixCompaction.
	mixMismatch := &datapb.CompactionTask{
		PlanID:        7200,
		CollectionID:  100,
		PartitionID:   10,
		Channel:       "p0_100v0",
		Type:          datapb.CompactionType_MixCompaction,
		Schema:        s.meta.GetCollection(100).Schema,
		InputSegments: []int64{7101, 7002},
	}
	_, err = s.meta.CompleteCompactionMutation(ctx, mixMismatch, &datapb.CompactionPlanResult{PlanID: 7200, Type: datapb.CompactionType_MixCompaction})
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)

	// CompleteCompactionMutation also rejects invisible or un-flushed inputs on HashSplitCompaction.
	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                  7301,
		CollectionID:        100,
		PartitionID:         10,
		InsertChannel:       "p0_100v0",
		State:               commonpb.SegmentState_Flushed,
		Level:               datapb.SegmentLevel_L2,
		IsInvisible:         true,
		CreatedByCompaction: true,
		NumOfRows:           10,
	})))
	badInvisibleJob := proto.CloneOf(job)
	badInvisibleJob.PlanID = 7300
	badInvisibleJob.InputSegments = []int64{7301}
	_, err = s.meta.CompleteCompactionMutation(ctx, badInvisibleJob, &datapb.CompactionPlanResult{PlanID: 7300, Type: datapb.CompactionType_HashSplitCompaction})
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
}

func TestHashSplitZeroOutputGroupPublicationRetiresMixedParents(t *testing.T) {
	s, splitRouting, queue := newHashSplitServerFixture(t)
	ctx := t.Context()

	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            801,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "p0_100v0",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		NumOfRows:     15,
		Binlogs:       []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 801, EntriesNum: 15, MemorySize: 1024}}}},
	})))

	var nextID int64 = 8000
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	})
	s.allocator.(*allocator.MockAllocator).EXPECT().AllocTimestamp(mock.Anything).Return(uint64(9500), nil).Maybe()

	done, err := s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, queue.jobs, 1)
	job := queue.jobs[0]

	// All rows deleted/expired -> 0 output segments staged under SegmentChangeSourceHashSplit.
	outputs, err := s.meta.CompleteCompactionMutation(ctx, job, &datapb.CompactionPlanResult{
		PlanID:   job.GetPlanID(),
		State:    datapb.CompactionTaskState_completed,
		Type:     datapb.CompactionType_HashSplitCompaction,
		Segments: nil,
	})
	require.NoError(t, err)
	require.Empty(t, outputs)

	grp, err := s.meta.GetCompactionChangeGroup(job)
	require.NoError(t, err)
	require.NotNil(t, grp)
	require.Equal(t, model.SegmentChangeSourceHashSplit, grp.Source)
	require.Empty(t, grp.NewSegmentIDs)
	require.Equal(t, []int64{801}, grp.SupersededSegmentIDs)
	require.True(t, s.HasMixedSourceSegments(ctx, 100, "p0_100v0"))

	readyGrp := grp.Clone()
	readyGrp.State = model.SegmentChangeStateReady
	require.NoError(t, s.meta.UpdateSegmentChangeGroup(ctx, readyGrp))
	require.NoError(t, s.meta.PublishGroup(ctx, readyGrp, s.allocator))

	require.Equal(t, commonpb.SegmentState_Dropped, s.meta.Segments.GetSegment(801).GetState())
	require.True(t, s.meta.Segments.GetSegment(801).GetCompacted())
	require.False(t, s.HasMixedSourceSegments(ctx, 100, "p0_100v0"))
	done, err = s.CompactMixedSourceSegments(ctx, 100, splitRouting)
	require.NoError(t, err)
	require.True(t, done)
}

func TestHashSplitWaitsForDataViewAdmissionBeforeSupersedingAncestor(t *testing.T) {
	ctx := t.Context()
	m := compactionAdmissionMeta(t)
	require.False(t, meta.RequiresDataViewAdmission(nil))
	require.False(t, meta.RequiresDataViewAdmission(meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 999, IsFake: true})))
	uninitSet, managed, err := m.DataViewAdmittedSegments(ctx, 999)
	require.NoError(t, err)
	require.True(t, managed)
	require.Zero(t, uninitSet.Len())

	_, err = m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID:    1,
		VChannels:       []string{"v1", "v2", "v3"},
		TransformStarts: map[string]uint64{"v1": 50, "v2": 50, "v3": 50},
	})
	require.NoError(t, err)

	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
	mockAlloc := allocator.NewMockAllocator(t)
	var nextID int64 = 5000
	mockAlloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID
		nextID += n
		return begin, nextID, nil
	}).Maybe()
	mockAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(9900), nil).Maybe()

	inspector := compaction.NewCompactionInspector(m, taskMeta, m.IndexCatalog.(*index.IndexMeta), nil, nil, nil, nil, mockAlloc, nil, nil, nil, index.NewTestVersionManager())
	s := &Server{
		ctx:                 ctx,
		meta:                m,
		allocator:           mockAlloc,
		domainMetas:         domainMetas{indexMeta: m.IndexCatalog.(*index.IndexMeta), compactionTaskMeta: taskMeta},
		compactionInspector: inspector,
	}
	splitRouting := &datapb.HashSplitRouting{
		TaskId:          99,
		SourceVchannel:  "v1",
		NewShardModulus: 2,
		Targets: []*datapb.ShardResidues{
			{Vchannel: "v2", Residues: []uint32{0}},
			{Vchannel: "v3", Residues: []uint32{1}},
		},
	}

	// 1. Segment A (ID=1) is flushed and admitted into DataView.
	m.Segments.SetSegment(1, admissionSegment(1))
	admissionRecompute(t, m, 1)

	// 2. Ordinary compaction replaces A with B (ID=2, 1500 rows, sorted), while B's indexes
	// (10, 11, 12) are still building -> DataView continues serving A via ancestor fallback.
	segB := admissionSegment(2, 1)
	segB.NumOfRows = 1500
	m.Segments.SetSegment(2, segB)
	admissionRetire(m, 1)
	admissionRecompute(t, m, 1)

	// HashSplit must NOT select or admit B before B enters DataView (otherwise PublishChange
	// removing only B would leave A in DataView alongside B's split children).
	done, err := s.CompactMixedSourceSegments(ctx, 1, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Zero(t, s.InFlightHashSplitCompactions(1, "v1"))

	directSplitOfB := &datapb.CompactionTask{
		PlanID:                 4999,
		TriggerID:              99,
		CollectionID:           1,
		PartitionID:            1,
		Channel:                "v1",
		Type:                   datapb.CompactionType_HashSplitCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		Schema:                 m.GetCollection(1).Schema,
		InputSegments:          []int64{2},
		SplitRouting:           proto.CloneOf(splitRouting),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 5900, End: 5905},
	}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, directSplitOfB), merr.ErrCompactionPlanConflict)

	// Malformed plans and dropped inputs still classify as ErrIllegalCompactionPlan / ErrSegmentNotFound
	// even when DataViewManager is active (instead of being masked as ErrCompactionPlanConflict).
	malformedOnManaged := proto.CloneOf(directSplitOfB)
	malformedOnManaged.SplitRouting = nil
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, malformedOnManaged), merr.ErrIllegalCompactionPlan)

	droppedOnManaged := proto.CloneOf(directSplitOfB)
	droppedOnManaged.InputSegments = []int64{1} // retired/Dropped parent A
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, droppedOnManaged), merr.ErrSegmentNotFound)

	// 3. Finish B's indexes and recompute DataView -> A is evicted and B is admitted.
	admissionFinishIndexes(m, 2, 10, 11, 12)
	admissionRecompute(t, m, 2)

	// 4. Now HashSplit selects B; its two small sorted children (< minRowsToEnableIndex)
	// publish atomically, replacing B in DataView with zero ancestor duplication.
	done, err = s.CompactMixedSourceSegments(ctx, 1, splitRouting)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, 1, s.InFlightHashSplitCompactions(1, "v1"))

	var admittedJob *datapb.CompactionTask
	for _, jobs := range taskMeta.GetCompactionTasksByCollection(1) {
		for _, j := range jobs {
			if j.GetType() == datapb.CompactionType_HashSplitCompaction {
				admittedJob = j
			}
		}
	}
	require.NotNil(t, admittedJob)
	require.Equal(t, []int64{2}, admittedJob.GetInputSegments())

	outputs, err := m.CompleteCompactionMutation(ctx, admittedJob, &datapb.CompactionPlanResult{
		PlanID: admittedJob.GetPlanID(),
		State:  datapb.CompactionTaskState_completed,
		Type:   datapb.CompactionType_HashSplitCompaction,
		Segments: []*datapb.CompactionSegment{
			{
				SegmentID:           5801,
				NumOfRows:           750,
				Channel:             "v1",
				SplitTargetVchannel: "v2",
				IsSorted:            true,
				InsertLogs:          []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 5801, EntriesNum: 750, MemorySize: 1024}}}},
			},
			{
				SegmentID:           5802,
				NumOfRows:           750,
				Channel:             "v1",
				SplitTargetVchannel: "v3",
				IsSorted:            true,
				InsertLogs:          []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 5802, EntriesNum: 750, MemorySize: 1024}}}},
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, outputs, 2)

	grp, err := m.GetCompactionChangeGroup(admittedJob)
	require.NoError(t, err)
	readyGrp := grp.Clone()
	readyGrp.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(ctx, readyGrp))
	require.NoError(t, m.PublishGroup(ctx, readyGrp, mockAlloc))

	ids, _ := admissionView(t, m)
	require.ElementsMatch(t, []int64{5801, 5802}, ids)
	done, err = s.CompactMixedSourceSegments(ctx, 1, splitRouting)
	require.NoError(t, err)
	require.True(t, done)
}

func newHashSplitTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_hash_split_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
}
