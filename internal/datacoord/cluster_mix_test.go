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

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestClusterRoutineL2MixPlanStagingAndDeltaPublication(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "true")
	defer pt.Reset(pt.DataCoordCfg.SegmentChangeEnabled.Key)

	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv

	schema := &schemapb.CollectionSchema{
		Name: "l2_mix_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	// Two L2 segments belonging to cluster_group_id=301 with snapshot versions 2 and 3.
	for idx, ver := range []int64{2, 3} {
		segID := int64(2001 + idx)
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:                     segID,
			CollectionID:           10,
			PartitionID:            20,
			InsertChannel:          "ch-1",
			NumOfRows:              500,
			State:                  commonpb.SegmentState_Flushed,
			Level:                  datapb.SegmentLevel_L2,
			IsSorted:               true,
			ClusterGroupId:         301,
			ClusterSnapshotVersion: ver,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 10 + int64(idx), EntriesNum: 500, MemorySize: 4096, LogSize: 4096}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 20 + int64(idx), EntriesNum: 500, MemorySize: 4096, LogSize: 4096}}},
			},
		})))
	}
	_, err = dv.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v3 := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 3,
		Path:    "files/cluster_snapshot/10/20/ch-1/101/1/3-att3/snapshot",
	}
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, nil, v3))
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 3)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()

	ctm, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocN(mock.Anything).Return(int64(9000), int64(9100), nil)
	mockAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	vm := index.NewMockVersionManager(t)
	vm.On("ResolveScalarIndexVersion").Return(int32(3))

	mixTaskProto := &datapb.CompactionTask{
		PlanID:        801,
		TriggerID:     701,
		Type:          datapb.CompactionType_MixCompaction,
		State:         datapb.CompactionTaskState_pipelining,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "ch-1",
		InputSegments: []int64{2001, 2002},
		Schema:        schema,
		PreAllocatedSegmentIDs: &datapb.IDRange{
			Begin: 3001,
			End:   3005,
		},
	}
	mixTask := ctask.NewMixCompactionTask(mixTaskProto, mockAlloc, mt, ctm, vm)
	plan, err := mixTask.BuildCompactionRequest()
	require.NoError(t, err)
	require.Len(t, plan.GetSegmentBinlogs(), 2)
	require.EqualValues(t, 301, plan.GetSegmentBinlogs()[0].GetClusterGroupId())
	require.EqualValues(t, 2, plan.GetSegmentBinlogs()[0].GetClusterSnapshotVersion())
	require.EqualValues(t, 301, plan.GetSegmentBinlogs()[1].GetClusterGroupId())
	require.EqualValues(t, 3, plan.GetSegmentBinlogs()[1].GetClusterSnapshotVersion())
	require.EqualValues(t, 10, mt.PullClusterScopeInflight(scope, 10).MinInflightVersion)

	// Stage routine L2 MixCompaction output (with delete delta log ID=5555, changedRows=120).
	_, err = mt.CompleteCompactionMutation(ctx, mixTaskProto, &datapb.CompactionPlanResult{
		PlanID:            801,
		State:             datapb.CompactionTaskState_completed,
		Type:              datapb.CompactionType_MixCompaction,
		Channel:           "ch-1",
		ClusterDeltaLogId: 5555,
		ChangedRows:       120,
		GroupRowDeltas:    map[int64]int64{301: -120},
		Segments: []*datapb.CompactionSegment{
			{
				PlanID:                 801,
				SegmentID:              3001,
				NumOfRows:              880,
				Channel:                "ch-1",
				IsSorted:               true,
				ClusterGroupId:         301,
				ClusterSnapshotVersion: 2,
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 9001, EntriesNum: 880, MemorySize: 4096, LogSize: 4096}}},
					{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 9002, EntriesNum: 880, MemorySize: 4096, LogSize: 4096}}},
				},
			},
		},
	})
	require.NoError(t, err)

	stagedGroup := mt.GetSegmentChangeGroup(ctx, 10, 801)
	require.NotNil(t, stagedGroup)
	require.Equal(t, model.SegmentChangeStateStaged, stagedGroup.State)
	require.True(t, stagedGroup.HasClusterDelta())
	require.EqualValues(t, 5555, stagedGroup.Cluster.DeltaLogID)

	// Run segmentChangeInspector: STAGED -> READY -> COMMITTED atomically swaps DataView segments and appends open delta!
	sci := newSegmentChangeInspector(ctx, mt, mockAlloc)
	sci.evaluateStaged(ctx, stagedGroup)
	readyGroup := mt.GetSegmentChangeGroup(ctx, 10, 801)
	require.Equal(t, model.SegmentChangeStateReady, readyGroup.State)

	sci.tryPublish(ctx, readyGroup)
	committedGroup := mt.GetSegmentChangeGroup(ctx, 10, 801)
	require.Equal(t, model.SegmentChangeStateCommitted, committedGroup.State)

	openSnap := mt.DeltaLedger().PeekOpenBatch(scope, 3)
	require.Equal(t, 1, openSnap.OpenFileCount)
	require.EqualValues(t, 120, openSnap.OpenChangedRows)

	outSeg := mt.GetSegment(ctx, 3001)
	require.NotNil(t, outSeg)
	require.False(t, outSeg.GetIsInvisible())
	require.Equal(t, datapb.SegmentLevel_L2, outSeg.GetLevel())
	require.EqualValues(t, 301, outSeg.GetClusterGroupId())
}
