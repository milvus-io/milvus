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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type stubClusterMaintenance struct {
	abortedCollections []int64
	abortedPartitions  map[int64][]int64
}

func (m *stubClusterMaintenance) Start()                     {}
func (m *stubClusterMaintenance) Stop()                      {}
func (m *stubClusterMaintenance) SignalWakeAll()             {}
func (m *stubClusterMaintenance) NotifyCollection(int64)     {}
func (m *stubClusterMaintenance) ClearCollectionState(int64) {}
func (m *stubClusterMaintenance) ActiveRefreshSnapshots() ([]*clusteringpb.ClusterSnapshotRef, []*clusteringpb.ClusterSnapshotRef) {
	return nil, nil
}
func (m *stubClusterMaintenance) HasActiveRefreshTask(int64) bool { return false }

func (m *stubClusterMaintenance) AbortCollectionTasks(_ context.Context, collectionID int64) {
	m.abortedCollections = append(m.abortedCollections, collectionID)
}

func (m *stubClusterMaintenance) AbortPartitionTasks(_ context.Context, collectionID int64, partitionIDs ...int64) {
	if m.abortedPartitions == nil {
		m.abortedPartitions = make(map[int64][]int64)
	}
	m.abortedPartitions[collectionID] = append(m.abortedPartitions[collectionID], partitionIDs...)
}

func TestClusterShuffleZeroAbortConcurrentRefreshPublication(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "true")
	defer pt.Reset(pt.DataCoordCfg.SegmentChangeEnabled.Key)

	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	dv := dataview.NewManager(mt.Catalog, nil, dataview.WithClusterScopeValidator(mt.ClusterScopeLive))
	mt.DataViewManager = dv

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	schema := &schemapb.CollectionSchema{
		Name: "shuffle_pub_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			ckField,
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

	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            1001,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     1000,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 1000, MemorySize: 8192, LogSize: 8192}}},
			{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 1000, MemorySize: 8192, LogSize: 8192}}},
		},
	})))
	_, err = dv.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	v1 := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 1, "a1"),
	}
	v2 := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 2,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 2, "a2"),
	}
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		AnalyzeVersion: 1,
		Version:        1,
		DataType:       schemapb.DataType_Int64,
		Groups:         []*clusteringpb.GroupState{{GroupId: 401, GroupTotalRows: 1000, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 401}}},
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: []*clusteringpb.ScalarGroupRange{{GroupId: 401}}}},
	})
	require.NoError(t, err)
	snapBytes, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(ctx, v1.GetPath(), snapBytes))
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, nil, v1))
	initAct, applyInit, err := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()

	shuffleTask := &datapb.CompactionTask{
		PlanID:             901,
		TriggerID:          1,
		Type:               datapb.CompactionType_ClusterShuffleCompaction,
		State:              datapb.CompactionTaskState_executing,
		CollectionID:       10,
		PartitionID:        20,
		Channel:            "ch-1",
		InputSegments:      []int64{1001},
		Schema:             schema,
		ClusteringKeyField: ckField,
		RouteSnapshot:      v1,
	}
	stagedGroup, err := mt.StageClusterCompactionResult(ctx, shuffleTask, &datapb.CompactionPlanResult{
		PlanID:            901,
		State:             datapb.CompactionTaskState_completed,
		Type:              datapb.CompactionType_ClusterShuffleCompaction,
		Channel:           "ch-1",
		ClusterDeltaLogId: 7777,
		ChangedRows:       1000,
		GroupRowDeltas:    map[int64]int64{401: 1000},
		Segments: []*datapb.CompactionSegment{
			{
				PlanID:                 901,
				SegmentID:              4001,
				NumOfRows:              1000,
				Channel:                "ch-1",
				IsSorted:               true,
				ClusterGroupId:         401,
				ClusterSnapshotVersion: 1,
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 8001, EntriesNum: 1000, MemorySize: 8192, LogSize: 8192}}},
					{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 8002, EntriesNum: 1000, MemorySize: 8192, LogSize: 8192}}},
				},
			},
		},
	})
	require.NoError(t, err)
	require.Equal(t, model.SegmentChangeSourceClusterShuffle, stagedGroup.Source)

	// Concurrently advance DataView from V=1 to V=2 (simulating Refresh finishing while Shuffle is staged)!
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, v1, v2))

	// Zero-Abort: Shuffle built against V=1 still transitions STAGED -> READY -> COMMITTED cleanly!
	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	sci := newSegmentChangeInspector(ctx, mt, mockAlloc)
	sci.evaluateStaged(ctx, stagedGroup)
	ready := mt.GetSegmentChangeGroup(ctx, 10, 901)
	require.Equal(t, model.SegmentChangeStateReady, ready.State)

	sci.tryPublish(ctx, ready)
	committed := mt.GetSegmentChangeGroup(ctx, 10, 901)
	require.Equal(t, model.SegmentChangeStateCommitted, committed.State)

	openSnap := mt.DeltaLedger().PeekOpenBatch(scope, 2)
	require.Equal(t, 1, openSnap.OpenFileCount)
	require.EqualValues(t, 1000, openSnap.OpenChangedRows)

	// LoadInfo exposes ClusterGroupId on published L2 segment 4001.
	loadInfo, err := (&Server{meta: mt}).packQueryViewSegmentLoadInfo(mt.GetSegment(ctx, 4001).SegmentInfo, nil, nil, false)
	require.NoError(t, err)
	require.EqualValues(t, 401, loadInfo.GetClusterGroupId())
}

func TestClusterGetCompactionStateForInitAnalyzeTaskAndDropCleanup(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	defer pt.Reset(pt.DataCoordCfg.EnableCompaction.Key)

	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv

	schema := &schemapb.CollectionSchema{
		Name: "svc_cluster_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20, 21},
		VChannelNames: []string{"ch-1"},
	})
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	for idx, partID := range []int64{20, 21} {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            int64(1001 + idx),
			CollectionID:  10,
			PartitionID:   partID,
			InsertChannel: "ch-1",
			NumOfRows:     100,
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			IsSorted:      true,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: int64(10 + idx), EntriesNum: 100}}},
			},
		})))
	}
	_, err = dv.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope20 := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	scope21 := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 21, Channel: "ch-1", FieldId: 101}
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, nil, &clusteringpb.ClusterSnapshotRef{
		Scope:   scope20,
		Version: 1,
		Path:    "files/cluster_snapshot/10/20/ch-1/101/1/1-a1/snapshot",
	}))
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, nil, &clusteringpb.ClusterSnapshotRef{
		Scope:   scope21,
		Version: 1,
		Path:    "files/cluster_snapshot/10/21/ch-1/101/2/1-a2/snapshot",
	}))
	init20, applyInit20, err := mt.DeltaLedger().PrepareInitAction(scope20, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, init20))
	applyInit20()
	init21, applyInit21, err := mt.DeltaLedger().PrepareInitAction(scope21, 1)
	require.NoError(t, err)
	require.NoError(t, mt.Catalog.Update(ctx, init21))
	applyInit21()
	act20, ok20, apply20 := mt.DeltaLedger().PrepareCommit(scope20, 1, 201, &model.ClusterChangeState{
		ClusterScope:        scope20,
		BaseSnapshotVersion: 1,
		DeltaLogID:          6001,
		ChangedRows:         50,
	})
	require.True(t, ok20)
	require.NoError(t, mt.Catalog.Update(ctx, act20))
	apply20()
	act21, ok21, apply21 := mt.DeltaLedger().PrepareCommit(scope21, 1, 202, &model.ClusterChangeState{
		ClusterScope:        scope21,
		BaseSnapshotVersion: 1,
		DeltaLogID:          6002,
		ChangedRows:         50,
	})
	require.True(t, ok21)
	require.NoError(t, mt.Catalog.Update(ctx, act21))
	apply21()

	am, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	require.NoError(t, am.AddAnalyzeTask(&indexpb.AnalyzeTask{
		TaskID:       555,
		CollectionID: 10,
		PartitionID:  20,
		FieldID:      101,
		State:        indexpb.JobState_JobStateInProgress,
		Scope:        scope20,
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   scope20,
			Version: 1,
			Path:    "files/cluster_snapshot/10/20/ch-1/101/555/1-a555/snapshot",
		},
	}))

	mockInspector := compaction.NewMockCompactionInspector(t)
	mockInspector.EXPECT().GetCompactionInfo(mock.Anything, int64(555)).RunAndReturn(func(context.Context, int64) *policy.CompactionInfo {
		return &policy.CompactionInfo{
			State: commonpb.CompactionState_Completed,
		}
	})
	abortMaint := &stubClusterMaintenance{}

	svr := &Server{
		meta:                     mt,
		compactionInspector:      mockInspector,
		compactionTriggerManager: compaction.NewMockTriggerManager(t),
		clusterMaintenance:       abortMaint,
		stateCode:                atomic.Value{},
	}
	svr.analyzeMeta = am
	svr.stateCode.Store(commonpb.StateCode_Healthy)

	// 1. GetCompactionState delegates strictly to compactionInspector (retired manual MajorCompaction no longer maps AnalyzeTask IDs).
	stResp, err := svr.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: 555})
	require.NoError(t, err)
	require.Equal(t, commonpb.CompactionState_Completed, stResp.GetState())

	// 2. NotifyDropPartition drops partition 20's delta ledger & aborts partition tasks while keeping partition 21 intact.
	require.NoError(t, svr.NotifyDropPartition(ctx, "ch-1", 10, []int64{20}))
	require.Equal(t, []int64{20}, abortMaint.abortedPartitions[10])
	require.Zero(t, mt.DeltaLedger().PeekOpenBatch(scope20, 1).OpenFileCount)
	require.Equal(t, 1, mt.DeltaLedger().PeekOpenBatch(scope21, 1).OpenFileCount)

	// 3. DropSegmentsByTime (TruncateCollection) clears all collection cluster stats in DataView,
	// drops all collection delta ledgers, and aborts collection cluster tasks!
	require.NoError(t, svr.DropSegmentsByTime(ctx, 10, map[string]uint64{}))
	require.Equal(t, []int64{10}, abortMaint.abortedCollections)
	require.Zero(t, mt.DeltaLedger().PeekOpenBatch(scope21, 1).OpenFileCount)

	lease, err := dv.Latest(ctx, 10)
	require.NoError(t, err)
	defer lease.Deref()
	for _, shard := range lease.DataView().GetShards() {
		for _, p := range shard.GetPartitions() {
			require.Empty(t, p.GetClusterStats(), "DropSegmentsByTime must clear ClusterStats from every partition in DataView")
		}
	}
}
