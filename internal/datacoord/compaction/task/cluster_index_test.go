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

package task

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestClusterShufflePlanSetsUseTwoTierShuffleAndInflight(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))

	schema := &schemapb.CollectionSchema{
		Name: "shuffle_coll",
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
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            501,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     1000,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 1000, MemorySize: 8000}}},
		},
	})))

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	writeSnap := func(snapVer int64, groupCount int) *clusteringpb.ClusterSnapshotRef {
		groups := make([]*clusteringpb.GroupState, 0, groupCount)
		ranges := make([]*clusteringpb.ScalarGroupRange, 0, groupCount)
		for i := 0; i < groupCount; i++ {
			gid := int64(800 + i)
			rng := &clusteringpb.ScalarGroupRange{GroupId: gid}
			if i > 0 {
				rng.LowerBound = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64(i * 100)}}
				rng.IncludeLower = true
			}
			if i+1 < groupCount {
				rng.UpperBound = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64((i + 1) * 100)}}
			}
			groups = append(groups, &clusteringpb.GroupState{
				GroupId:      gid,
				ContainsNull: i == 0,
				ScalarRange:  rng,
			})
			ranges = append(ranges, rng)
		}
		path := metautil.BuildClusterStatsSnapshotAttemptPath(
			mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, snapVer, "att1",
		)
		snap, mErr := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
			FormatVersion:  clusterutil.SnapshotFormatVersion,
			Scope:          scope,
			Version:        snapVer,
			AnalyzeVersion: 1,
			DataType:       schemapb.DataType_Int64,
			Groups:         groups,
			Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
		})
		require.NoError(t, mErr)
		raw, mErr := snap.MarshalBinary()
		require.NoError(t, mErr)
		require.NoError(t, mt.ChunkManager.Write(ctx, path, raw))
		return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: snapVer, Path: path}
	}

	ctm, err := NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		return 10000, 10000 + n, nil
	})
	handler := meta.NewNMockHandler(t)
	vm := index.NewMockVersionManager(t)
	vm.On("ResolveScalarIndexVersion").Return(int32(3))

	// 16 writable groups => UseTwoTierShuffle == false.
	ref16 := writeSnap(2, 16)
	t16 := NewClusterShuffleTask(&datapb.CompactionTask{
		PlanID:                 91,
		TriggerID:              1,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		ClusteringKeyField:     schema.Fields[1],
		InputSegments:          []int64{501},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 1000, End: 1032},
		RouteSnapshot:          ref16,
	}, alloc, mt, ctm, handler, vm)
	plan16, err := t16.BuildCompactionRequest()
	require.NoError(t, err)
	require.False(t, plan16.GetUseTwoTierShuffle())
	require.EqualValues(t, 2, mt.DeltaLedger().MinInflightVersion(scope, 5))

	// 17 writable groups (> 16) => UseTwoTierShuffle == true.
	ref17 := writeSnap(3, 17)
	t17 := NewClusterShuffleTask(&datapb.CompactionTask{
		PlanID:                 92,
		TriggerID:              1,
		Type:                   datapb.CompactionType_ClusterShuffleCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		ClusteringKeyField:     schema.Fields[1],
		InputSegments:          []int64{501},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 2000, End: 2040},
		RouteSnapshot:          ref17,
	}, alloc, mt, ctm, handler, vm)
	plan17, err := t17.BuildCompactionRequest()
	require.NoError(t, err)
	require.True(t, plan17.GetUseTwoTierShuffle())

	require.True(t, t16.Clean())
	require.EqualValues(t, 3, mt.DeltaLedger().MinInflightVersion(scope, 5))
	require.True(t, t17.Clean())
	require.EqualValues(t, 5, mt.DeltaLedger().MinInflightVersion(scope, 5))
}

func TestPopulateL2ClusterPlanFieldsInvisiblePrivateSortAndSnapshotAuthoritativeMetric(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog.(dataview.Catalog), nil)

	schema := &schemapb.CollectionSchema{
		Name: "vec_l2_plan_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				Nullable:        true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     6101,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              250,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		IsSorted:               true,
		ClusterGroupId:         801,
		ClusterSnapshotVersion: 1,
		Binlogs:                []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 61010, EntriesNum: 250}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	// Index in IndexCatalog has metric L2 (simulating a dropped/recreated index), while published snapshot V=1 uses COSINE
	// and has SpecialClusterGroupId = 999!
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{
		CollectionID: 10,
		FieldID:      101,
		IndexID:      5001,
		IndexName:    "vec_idx_altered",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}))

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	attemptDir := metautil.BuildClusterStatsSnapshotAttemptDir(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, 1, "att1")
	snapPath := attemptDir + metautil.ClusterSnapshotFile
	centPath := attemptDir + metautil.ClusterCentroidsFile
	headPath := attemptDir + "head/index_0"
	require.NoError(t, mt.ChunkManager.Write(ctx, centPath, []byte("centroids")))
	require.NoError(t, mt.ChunkManager.Write(ctx, headPath, []byte("head")))

	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 801, TotalCentroids: 1, GroupTotalRows: 500},
			{GroupId: 999, IsSpecialGroup: true, ContainsNull: true, GroupTotalRows: 100, NullRows: 100},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				Dim:               4,
				MetricType:        "COSINE",
				NumCentroids:      1,
				CentroidsFile:     centPath,
				CentroidsFileSize: 9,
				HeadIndexFiles:    []string{headPath},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT", "metric_type": "COSINE"},
			},
		},
	})
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(ctx, snapPath, raw))
	v1Ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: snapPath}
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))

	// 1. Invisible staged L2 segment in required Private Sort MUST receive SpecialClusterGroupId=999 and MetricType="COSINE".
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     6001,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              100,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		IsSorted:               false,
		IsInvisible:            true,
		ClusterGroupId:         999,
		ClusterSnapshotVersion: 1,
		Binlogs:                []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 60010, EntriesNum: 100}}}},
	})))
	_, _, err = mt.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID:       9501,
		SourceJobID:   9501,
		Source:        model.SegmentChangeSourceClusterShuffle,
		CollectionID:  10,
		PartitionID:   20,
		VChannel:      "ch-1",
		NewSegmentIDs: []int64{6001},
		Cluster: &model.ClusterChangeState{
			Kind:                model.ClusterChangeKindShuffle,
			ExpectedSnapshot:    v1Ref,
			BaseSnapshotVersion: 1,
		},
	}, true)
	require.NoError(t, err)

	ctm, err := NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		return 20000, 20000 + n, nil
	})
	vm := index.NewMockVersionManager(t)
	vm.On("ResolveScalarIndexVersion").Return(int32(3))

	privSortTask := NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:                 9502,
		TriggerID:              1,
		Type:                   datapb.CompactionType_SortCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		InputSegments:          []int64{6001},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 6002, End: 6003},
	}, alloc, mt, ctm, vm)
	privPlan, err := privSortTask.BuildCompactionRequest()
	require.NoError(t, err)
	require.EqualValues(t, 101, privPlan.GetClusteringKeyField())
	require.EqualValues(t, 999, privPlan.GetSpecialClusterGroupId(), "invisible staged Private Sort must populate SpecialClusterGroupId")
	require.Equal(t, "COSINE", privPlan.GetVectorClusterMetricType(), "Private Sort must resolve metric from published snapshot")

	// 2. Visible routine L2 MixCompaction MUST ALSO resolve COSINE from published snapshot even though IndexCatalog has L2!
	routineMixTask := NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:                 9503,
		TriggerID:              2,
		Type:                   datapb.CompactionType_MixCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		InputSegments:          []int64{6101},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 6102, End: 6103},
	}, alloc, mt, ctm, vm)
	mixPlan, err := routineMixTask.BuildCompactionRequest()
	require.NoError(t, err)
	require.EqualValues(t, 101, mixPlan.GetClusteringKeyField())
	require.Equal(t, "COSINE", mixPlan.GetVectorClusterMetricType(), "routine L2 MixCompaction must prefer snapshot metric over current index metric")
	require.EqualValues(t, 999, mixPlan.GetSpecialClusterGroupId())
}

type failOnceChunkManager struct {
	storage.ChunkManager
	failReads atomic.Int32
}

func (f *failOnceChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	if f.failReads.Add(-1) >= 0 {
		return nil, errors.New("injected transient S3 Read failure")
	}
	return f.ChunkManager.Read(ctx, filePath)
}

func TestPopulateL2CompactionClusterPlanFieldsFailsAndRetriesOnUnreadableActiveVectorSnapshot(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	baseCM := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	wrappedCM := &failOnceChunkManager{ChunkManager: baseCM}
	mt.ChunkManager = wrappedCM
	mt.DataViewManager = dataview.NewManager(mt.Catalog.(dataview.Catalog), nil)

	schema := &schemapb.CollectionSchema{
		Name:    "f6_cosine_no_fallback_coll",
		Version: 2,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				Nullable:        true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch-1"}})
	// No index in dm.IndexMeta (simulating dropped vector index after DataCoord restart, with cold specialGroups cache!).
	_ = dm
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     7101,
		CollectionID:           10,
		PartitionID:            20,
		InsertChannel:          "ch-1",
		NumOfRows:              100,
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		IsSorted:               true,
		ClusterGroupId:         909,
		ClusterSnapshotVersion: 1,
		Binlogs:                []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 71010, EntriesNum: 100}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	attemptDir := metautil.BuildClusterStatsSnapshotAttemptDir(baseCM.RootPath(), 10, 20, "ch-1", 101, 1, 1, "attf6")
	v1Path := attemptDir + metautil.ClusterSnapshotFile
	centPath := attemptDir + metautil.ClusterCentroidsFile
	headPath := attemptDir + "head/index_0"
	require.NoError(t, baseCM.Write(ctx, centPath, []byte("centroids")))
	require.NoError(t, baseCM.Write(ctx, headPath, []byte("head")))
	snapObj, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		AnalyzeVersion: 1,
		Version:        1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 501, GroupTotalRows: 100, TotalCentroids: 1},
			{GroupId: 909, GroupTotalRows: 100, IsSpecialGroup: true, ContainsNull: true, NullRows: 100},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				Dim:               4,
				MetricType:        "COSINE",
				NumCentroids:      1,
				CentroidsFile:     centPath,
				CentroidsFileSize: 9,
				HeadIndexFiles:    []string{headPath},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT", "metric_type": "COSINE"},
			},
		},
	})
	require.NoError(t, err)
	rawSnap, err := snapObj.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, baseCM.Write(ctx, v1Path, rawSnap))
	v1Ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: v1Path}
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))

	ctm, err := NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		return 30000, 30000 + n, nil
	}).Maybe()
	vm := index.NewMockVersionManager(t)
	vm.On("ResolveScalarIndexVersion").Return(int32(3)).Maybe()

	mixProto := &datapb.CompactionTask{
		PlanID:                 9601,
		TriggerID:              1,
		Type:                   datapb.CompactionType_MixCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		InputSegments:          []int64{7101},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7102, End: 7103},
	}
	require.NoError(t, ctm.SaveCompactionTask(ctx, mixProto))
	mixTask := NewMixCompactionTask(mixProto, alloc, mt, ctm, vm)

	bumpTask := NewBumpSchemaVersionTask(&datapb.CompactionTask{
		PlanID:                 9602,
		TriggerID:              2,
		Type:                   datapb.CompactionType_BumpSchemaVersionCompaction,
		State:                  datapb.CompactionTaskState_pipelining,
		CollectionID:           10,
		PartitionID:            20,
		Channel:                "ch-1",
		Schema:                 schema,
		InputSegments:          []int64{7101},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7104, End: 7105},
	}, alloc, mt, ctm, vm)

	// 1. Transient S3 Read failures MUST fail BuildCompactionRequest (never silently returning "L2" / SpecialClusterGroupId=0)!
	wrappedCM.failReads.Store(2)
	_, err = mixTask.BuildCompactionRequest()
	require.Error(t, err)
	_, err = bumpTask.BuildCompactionRequest()
	require.Error(t, err)

	// 2. CreateTaskOnWorker keeps transient snapshot read error in pipelining with incremented RetryTimes (without dispatching corrupt L2 plan!).
	wrappedCM.failReads.Store(1)
	mockCluster := session.NewMockCluster(t)
	mixTask.CreateTaskOnWorker(5, mockCluster, taskresource.Default())
	require.Equal(t, datapb.CompactionTaskState_pipelining, mixTask.GetTaskProto().GetState())
	require.EqualValues(t, 1, mixTask.GetTaskProto().GetRetryTimes())

	// 3. Once readable, CreateTaskOnWorker dispatches exact COSINE metric and SpecialClusterGroupId=909!
	var dispatchedPlan *datapb.CompactionPlan
	mockCluster.EXPECT().CreateCompaction(int64(5), mock.Anything, int64(10), mock.Anything).RunAndReturn(
		func(_ int64, p *datapb.CompactionPlan, _ int64, _ taskcommon.Resource) error {
			dispatchedPlan = p
			return nil
		},
	).Once()
	mixTask.CreateTaskOnWorker(5, mockCluster, taskresource.Default())
	require.Equal(t, datapb.CompactionTaskState_executing, mixTask.GetTaskProto().GetState())
	require.NotNil(t, dispatchedPlan)
	require.Equal(t, "COSINE", dispatchedPlan.GetVectorClusterMetricType())
	require.EqualValues(t, 909, dispatchedPlan.GetSpecialClusterGroupId())
}
