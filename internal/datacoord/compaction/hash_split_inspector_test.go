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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/targets"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type stubTopologyQuerier struct{}

func (stubTopologyQuerier) GetCollectionTopology(_ context.Context, collectionID int64) (*view.CollectionTopology, error) {
	return &view.CollectionTopology{CollectionID: collectionID, NumReplicas: 1}, nil
}

func testHashSplitRouting() *datapb.HashSplitRouting {
	return &datapb.HashSplitRouting{
		TaskId:          77,
		SourceVchannel:  "p0_100v0",
		NewShardModulus: 2,
		Targets: []*datapb.ShardResidues{
			{Vchannel: "p1_100v1", Residues: []uint32{0}},
			{Vchannel: "p2_100v2", Residues: []uint32{1}},
		},
	}
}

func TestHashSplitQueuePrioritizers(t *testing.T) {
	hashTask := &ctask.MixCompactionTask{}
	hashTask.SetTask(&datapb.CompactionTask{PlanID: 10, Type: datapb.CompactionType_HashSplitCompaction})
	l0Task := &ctask.L0CompactionTask{}
	l0Task.SetTask(&datapb.CompactionTask{PlanID: 11, Type: datapb.CompactionType_Level0DeleteCompaction})
	clusterTask := &ctask.ClusteringCompactionTask{}
	clusterTask.SetTask(&datapb.CompactionTask{PlanID: 12, Type: datapb.CompactionType_ClusteringCompaction})

	require.Equal(t, 10, LevelPrioritizer(hashTask))
	require.Equal(t, 1, MixFirstPrioritizer(hashTask))

	cq := NewCompactionQueue(3, MixFirstPrioritizer)
	require.NoError(t, cq.Enqueue(clusterTask))
	require.NoError(t, cq.Enqueue(l0Task))
	require.NoError(t, cq.Enqueue(hashTask))
	first, err := cq.Dequeue()
	require.NoError(t, err)
	require.Equal(t, datapb.CompactionType_HashSplitCompaction, first.GetTaskProto().GetType())
}

func TestHashSplitInspectorAdmissionScheduleAndBuildRequest(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()

	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	schema := &schemapb.CollectionSchema{
		Name: "c_split",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		FileResourceIds: []int64{99},
	}
	mt.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            10,
		CollectionID:  100,
		PartitionID:   20,
		InsertChannel: "p0_100v0",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		NumOfRows:     100,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 4096}}}},
	}))
	mt.Segments.SetSegment(11, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                  11,
		CollectionID:        100,
		PartitionID:         20,
		InsertChannel:       "p0_100v0",
		SplitTargetVchannel: "p1_100v1",
		State:               commonpb.SegmentState_Flushed,
		Level:               datapb.SegmentLevel_L1,
		NumOfRows:           50,
	}))
	mt.Segments.SetSegment(12, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            12,
		CollectionID:  100,
		PartitionID:   20,
		InsertChannel: "p0_100v0",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L0,
	}))
	mt.Segments.SetSegment(13, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            13,
		CollectionID:  100,
		PartitionID:   20,
		InsertChannel: "p0_100v0",
		State:         commonpb.SegmentState_Flushing,
		Level:         datapb.SegmentLevel_L1,
		NumOfRows:     50,
	}))
	mt.Segments.SetSegment(14, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                  14,
		CollectionID:        100,
		PartitionID:         20,
		InsertChannel:       "p0_100v0",
		State:               commonpb.SegmentState_Flushed,
		Level:               datapb.SegmentLevel_L2,
		IsInvisible:         true,
		CreatedByCompaction: true,
		NumOfRows:           50,
	}))
	mt.Segments.SetSegment(15, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            15,
		CollectionID:  100,
		PartitionID:   20,
		InsertChannel: "p0_100v0",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsImporting:   true,
		NumOfRows:     50,
	}))

	mockCatalog := mocks.NewGenericCatalog(t)
	mockCatalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Maybe()
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	mockAlloc.EXPECT().AllocN(mock.Anything).Return(int64(5000), int64(5100), nil).Maybe()
	mockScheduler := task.NewMockGlobalScheduler(t)
	mockScheduler.EXPECT().Enqueue(mock.Anything).Return().Maybe()

	inspector := NewCompactionInspector(mt, taskMeta, nil, nil, nil, nil, nil, mockAlloc, nil, mockScheduler, nil, index.NewTestVersionManager())

	validTask := &datapb.CompactionTask{
		PlanID:                 200,
		TriggerID:              77,
		CollectionID:           100,
		PartitionID:            20,
		Channel:                "p0_100v0",
		Type:                   datapb.CompactionType_HashSplitCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		Schema:                 schema,
		InputSegments:          []int64{10},
		SplitRouting:           testHashSplitRouting(),
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 201, End: 205},
	}

	// Reject invalid HashSplitCompaction task shapes before claiming inputs.
	for name, mutate := range map[string]func(*datapb.CompactionTask){
		"missing split routing":      func(p *datapb.CompactionTask) { p.SplitRouting = nil },
		"zero task id":               func(p *datapb.CompactionTask) { p.SplitRouting.TaskId = 0 },
		"mismatched source channel":  func(p *datapb.CompactionTask) { p.Channel = "other" },
		"single target":              func(p *datapb.CompactionTask) { p.SplitRouting.Targets = p.SplitRouting.Targets[:1] },
		"duplicate target":           func(p *datapb.CompactionTask) { p.SplitRouting.Targets[1].Vchannel = "p1_100v1" },
		"target equals source":       func(p *datapb.CompactionTask) { p.SplitRouting.Targets[1].Vchannel = "p0_100v0" },
		"invalid residues":           func(p *datapb.CompactionTask) { p.SplitRouting.Targets[1].Residues = []uint32{0} },
		"empty input segments":       func(p *datapb.CompactionTask) { p.InputSegments = nil },
		"insufficient pre-alloc IDs": func(p *datapb.CompactionTask) { p.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 201, End: 202} },
		"already pure input":         func(p *datapb.CompactionTask) { p.InputSegments = []int64{11} },
		"l0 input":                   func(p *datapb.CompactionTask) { p.InputSegments = []int64{12} },
		"flushing input":             func(p *datapb.CompactionTask) { p.InputSegments = []int64{13} },
		"invisible clustering input": func(p *datapb.CompactionTask) { p.InputSegments = []int64{14} },
		"importing input":            func(p *datapb.CompactionTask) { p.InputSegments = []int64{15} },
		"wrong partition":            func(p *datapb.CompactionTask) { p.PartitionID = 999 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := proto.CloneOf(validTask)
			mutate(bad)
			err := inspector.EnqueueCompactionWithContext(ctx, bad)
			require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
			if name == "invalid residues" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity, "Unwrap chain must preserve underlying routing ErrDataIntegrity")
			}
			require.False(t, mt.Segments.GetSegment(10).IsCompacting)
		})
	}

	// Pending truncate/snapshot guard in EnqueueCompactionWithContext rejects HashSplitCompaction.
	snapPatch := mockey.Mock(policy.HasPendingTruncateOrSnapshot).Return(true).Build()
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, proto.CloneOf(validTask)), merr.ErrCompactionPlanConflict)
	require.False(t, mt.Segments.GetSegment(10).IsCompacting)
	snapPatch.UnPatch()

	// ClusteringCompaction admission is rejected on (partition, channel) that already holds split-target segments (seg 11).
	clusterOnSplit := &datapb.CompactionTask{
		PlanID:        205,
		TriggerID:     88,
		CollectionID:  100,
		PartitionID:   20,
		Channel:       "p0_100v0",
		Type:          datapb.CompactionType_ClusteringCompaction,
		State:         datapb.CompactionTaskState_pipelining,
		Schema:        schema,
		InputSegments: []int64{10},
	}
	require.ErrorIs(t, inspector.EnqueueCompactionWithContext(ctx, clusterOnSplit), merr.ErrCompactionPlanConflict)
	require.False(t, mt.Segments.GetSegment(10).IsCompacting)

	// Startup recovery (recoverCompactionTask -> claimCompactionInputs) validates HashSplitCompaction too.
	badPersisted := proto.CloneOf(validTask)
	badPersisted.PlanID = 206
	badPersisted.InputSegments = []int64{14} // invisible clustering intermediate
	_, err = inspector.recoverCompactionTask(badPersisted)
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)

	// Valid HashSplitCompaction task is admitted and scheduled mutually exclusively with L0.
	require.NoError(t, inspector.EnqueueCompactionWithContext(ctx, proto.CloneOf(validTask)))
	require.True(t, mt.Segments.GetSegment(10).IsCompacting)

	// Put an L0 task in executingTasks on the same channel -> schedule() holds back HashSplitCompaction.
	l0Running := ctask.NewL0CompactionTask(&datapb.CompactionTask{
		PlanID: 199, Channel: "p0_100v0", Type: datapb.CompactionType_Level0DeleteCompaction,
	}, mockAlloc, mt, taskMeta)
	inspector.executingTasks[199] = l0Running
	require.Empty(t, inspector.schedule())

	// Once L0 finishes, HashSplitCompaction schedules and blocks a newly queued L0 on the same channel.
	delete(inspector.executingTasks, 199)
	scheduled := inspector.schedule()
	require.Len(t, scheduled, 1)
	require.Equal(t, int64(200), scheduled[0].GetTaskProto().GetPlanID())

	queuedL0 := ctask.NewL0CompactionTask(&datapb.CompactionTask{
		PlanID: 210, CollectionID: 100, PartitionID: 20, Channel: "p0_100v0", Type: datapb.CompactionType_Level0DeleteCompaction,
	}, mockAlloc, mt, taskMeta)
	require.NoError(t, inspector.queueTasks.Enqueue(queuedL0))
	require.Empty(t, inspector.schedule())

	// BuildCompactionRequest attaches SplitRouting, SplitTargetVchannel, and ref-mode FileResources.
	origMode := paramtable.Get().CommonCfg.DNFileResourceMode.SwapTempValue("ref")
	defer paramtable.Get().CommonCfg.DNFileResourceMode.SwapTempValue(origMode)
	resPatch := mockey.Mock((*meta.Meta).GetFileResources).Return([]*internalpb.FileResourceInfo{{Id: 99, Name: "dict"}}, nil).Build()
	defer resPatch.UnPatch()

	mixTask := scheduled[0].(*ctask.MixCompactionTask)
	plan, err := mixTask.BuildCompactionRequest()
	require.NoError(t, err)
	require.True(t, proto.Equal(validTask.GetSplitRouting(), plan.GetSplitRouting()))
	require.Len(t, plan.GetFileResources(), 1)
	require.Len(t, plan.GetSegmentBinlogs(), 1)
	require.Equal(t, "", plan.GetSegmentBinlogs()[0].GetSplitTargetVchannel())
}

func TestTriggerAndTargetIsolateSplitTargetVchannels(t *testing.T) {
	paramtable.Init()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	makeSeg := func(id int64, target string) *meta.SegmentInfo {
		return meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:                  id,
			CollectionID:        100,
			PartitionID:         10,
			InsertChannel:       "p0_100v0",
			SplitTargetVchannel: target,
			State:               commonpb.SegmentState_Flushed,
			Level:               datapb.SegmentLevel_L1,
			IsSorted:            true,
			NumOfRows:           100,
			Deltalogs:           []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 50, LogSize: 1024}}}},
		})
	}
	segs := []*meta.SegmentInfo{
		makeSeg(1, ""),
		makeSeg(2, "p1_100v1"),
		makeSeg(3, "p2_100v2"),
		makeSeg(4, "p1_100v1"),
	}
	for _, seg := range segs {
		mt.Segments.SetSegment(seg.GetID(), seg)
	}

	tr := &compactionTrigger{meta: mt}
	groups, err := tr.getCandidates(&CompactionSignal{CollectionID: 100})
	require.NoError(t, err)
	require.Len(t, groups, 3)
	for _, g := range groups {
		firstTarget := g.Segments[0].GetSplitTargetVchannel()
		for _, seg := range g.Segments {
			require.Equal(t, firstTarget, seg.GetSplitTargetVchannel())
		}
	}

	// GetSegmentsChanPart partitions by (partition, channel, splitTarget).
	chanParts := meta.GetSegmentsChanPart(mt, 100)
	require.Len(t, chanParts, 3)

	// 1. ForceMergeCompactionPolicy groups by (collection, partition, channel, splitTarget).
	coll := &meta.CollectionInfo{
		ID:            100,
		VChannelNames: []string{"p0_100v0"},
		Schema: &schemapb.CollectionSchema{
			Name: "c_target",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, IsClusteringKey: true},
			},
		},
	}
	mt.AddCollection(coll)
	mockHandler := meta.NewMockHandlerWithMeta(mt)
	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(900), nil).Maybe()

	fmPolicy := policy.NewForceMergeCompactionPolicy(mt, nil, mockAlloc, mockHandler)
	fmPolicy.SetTopologyQuerier(stubTopologyQuerier{})
	fmViews, _, err := fmPolicy.TriggerOneCollection(t.Context(), 100, 2048)
	require.NoError(t, err)
	require.Len(t, fmViews, 3)

	// 2. ClusteringCompactionPolicy skips (partition, channel) holding split-target segments.
	require.False(t, policy.ChannelPartitionHasSplitTargetSegments(t.Context(), nil, 100, 10, "p0_100v0"))
	mockCatalog := mocks.NewGenericCatalog(t)
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
	clPolicy := policy.NewClusteringCompactionPolicy(mt, taskMeta, nil, mockAlloc, mockHandler)
	clViews, _, err := clPolicy.TriggerOneCollection(t.Context(), 100, true)
	require.NoError(t, err)
	require.Empty(t, clViews)

	// 3. CompactionTarget tail_limit=1 counts per (collection, partition, channel, splitTarget).
	origTargetEnable := paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.SwapTempValue("true")
	defer paramtable.Get().DataCoordCfg.EnableTargetBasedCompaction.SwapTempValue(origTargetEnable)
	for _, seg := range segs {
		seg.CreateTs = 10
		seg.DmlPosition = &msgpb.MsgPosition{Timestamp: 10}
	}
	// With 2 segments in "p1_100v1" (seg 2 and seg 4), tail_limit=1 is NOT yet satisfied.
	targetRecord := &datapb.CompactionTarget{
		TargetID:      501,
		CollectionID:  100,
		Intent:        datapb.TargetIntent_INTENT_REWRITE,
		ExpectedTS:    100,
		TailLimit:     1,
		State:         datapb.TargetState_TARGET_STATE_ACTIVE,
		ActivatedAtTS: 100,
	}
	targetMeta := targets.NewLoadedCompactionTargetMeta(t, t.Context(), targetRecord)
	reconciler := targets.NewCompactionTargetReconciler(mt, &index.IndexMeta{}, targetMeta, mockHandler)
	_, err = reconciler.Reconcile(t.Context())
	require.NoError(t, err)
	gotTarget, active := targetMeta.GetCompactionTargetStatus(501)
	require.True(t, active)
	require.Equal(t, datapb.TargetState_TARGET_STATE_ACTIVE, gotTarget.GetState())

	// Once seg 4 drops so each of "", "p1_100v1", and "p2_100v2" has 1 segment, tail_limit=1 IS satisfied.
	mt.Segments.DropSegment(4)
	events, err := reconciler.Reconcile(t.Context())
	require.NoError(t, err)
	require.Empty(t, events[policy.TriggerTypeSingle])
	gotTarget, _ = targetMeta.GetCompactionTargetStatus(501)
	require.Equal(t, datapb.TargetState_TARGET_STATE_INACTIVE, gotTarget.GetState())
}

func TestSingleSegmentSortedHashSplitInlineTextResourceFloor(t *testing.T) {
	paramtable.Init()
	origMerge := paramtable.Get().DataNodeCfg.UseMergeSort.SwapTempValue("false")
	defer paramtable.Get().DataNodeCfg.UseMergeSort.SwapTempValue(origMerge)

	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	textSchema := &schemapb.CollectionSchema{
		Name: "c_text",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "body",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "256"},
					{Key: common.EnableMatchKey, Value: "true"},
				},
			},
		},
	}
	mt.Segments.SetSegment(51, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            51,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "p0_100v0",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		NumOfRows:     10,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
	}))
	mt.Segments.SetSegment(52, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            52,
		CollectionID:  100,
		PartitionID:   10,
		InsertChannel: "p0_100v0",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      false,
		NumOfRows:     10,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 1024}}}},
	}))

	mockCatalog := mocks.NewGenericCatalog(t)
	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mockCatalog)
	mockAlloc := allocator.NewMockAllocator(t)

	sortedSplit := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:        601,
		CollectionID:  100,
		PartitionID:   10,
		Channel:       "p0_100v0",
		Type:          datapb.CompactionType_HashSplitCompaction,
		Schema:        textSchema,
		InputSegments: []int64{51},
		MaxSize:       64 << 20,
		SplitRouting:  testHashSplitRouting(),
	}, mockAlloc, mt, taskMeta, index.NewTestVersionManager())

	unsortedSplit := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:        602,
		CollectionID:  100,
		PartitionID:   10,
		Channel:       "p0_100v0",
		Type:          datapb.CompactionType_HashSplitCompaction,
		Schema:        textSchema,
		InputSegments: []int64{52},
		MaxSize:       64 << 20,
		SplitRouting:  testHashSplitRouting(),
	}, mockAlloc, mt, taskMeta, index.NewTestVersionManager())

	sortedRes := sortedSplit.GetTaskResource()
	unsortedRes := unsortedSplit.GetTaskResource()
	require.Greater(t, sortedRes.Memory, unsortedRes.Memory,
		"1-segment sorted HashSplitCompaction with UseMergeSort=false must include inline text-dictionary memory floor")
	require.GreaterOrEqual(t, sortedRes.Memory, int64(512<<20))
}
