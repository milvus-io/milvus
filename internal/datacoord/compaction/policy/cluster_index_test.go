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

package policy

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func genTestBinlogsWithID(baseLogID int64, count int, size int64) []*datapb.FieldBinlog {
	logs := make([]*datapb.Binlog, 0, count)
	for i := 0; i < count; i++ {
		logs = append(logs, &datapb.Binlog{
			LogID:      baseLogID + int64(i),
			LogSize:    size,
			MemorySize: size,
		})
	}
	return []*datapb.FieldBinlog{{FieldID: 100, Binlogs: logs}}
}

func newTestClusterIndexVectorSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "cluster_vec_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "4"},
				},
			},
		},
	}
}

func setupClusterIndexPolicyFixture(t *testing.T) (
	*meta.Meta,
	*index.IndexMeta,
	*ctask.CompactionTaskMeta,
	*allocator.MockAllocator,
	*meta.NMockHandler,
	*ClusterIndexPolicy,
) {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.ClusterIndexEnable.Key, "true")
	pt.Save(pt.DataCoordCfg.ClusterIndexAutoEnable.Key, "true")
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "true")
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.EnableCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexEnable.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexAutoEnable.Key)
		pt.Reset(pt.DataCoordCfg.SegmentChangeEnabled.Key)
	})

	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.ChunkManager = cm

	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv

	ctm, err := ctask.NewCompactionTaskMeta(context.Background(), mt.Catalog)
	require.NoError(t, err)
	mt.SetClusterShuffleTaskSource(func(collectionID int64, visit func(planID int64, scope *clusteringpb.ClusterScope, routeRef *clusteringpb.ClusterSnapshotRef, targetGroupIDs, inputSegIDs []int64)) {
		ctm.RLock()
		defer ctm.RUnlock()
		for _, tasks := range ctm.CompactionTasks {
			for _, tk := range tasks {
				if tk == nil || tk.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
					continue
				}
				if collectionID > 0 && tk.GetCollectionID() != collectionID {
					continue
				}
				switch tk.GetState() {
				case datapb.CompactionTaskState_completed,
					datapb.CompactionTaskState_failed,
					datapb.CompactionTaskState_timeout,
					datapb.CompactionTaskState_cleaned:
					continue
				}
				taskScope := tk.GetRouteSnapshot().GetScope()
				if taskScope == nil && tk.GetClusteringKeyField() != nil {
					taskScope = &clusteringpb.ClusterScope{
						CollectionId: tk.GetCollectionID(),
						PartitionId:  tk.GetPartitionID(),
						Channel:      tk.GetChannel(),
						FieldId:      tk.GetClusteringKeyField().GetFieldID(),
					}
				}
				visit(tk.GetPlanID(), taskScope, tk.GetRouteSnapshot(), tk.GetTargetClusterGroupIds(), tk.GetInputSegments())
			}
		}
	})

	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(9001), nil).Maybe()
	mockHandler := meta.NewNMockHandler(t)

	pol := NewClusterIndexPolicy(mt, dm.IndexMeta, mockAlloc, mockHandler)
	return mt, dm.IndexMeta, ctm, mockAlloc, mockHandler, pol
}

func writeTestScalarClusterSnapshot(
	t *testing.T,
	mt *meta.Meta,
	scope *clusteringpb.ClusterScope,
	analyzeVer, snapVer int64,
	analyzeTime uint64,
	groups []*clusteringpb.GroupState,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	path := metautil.BuildClusterStatsSnapshotAttemptPath(
		mt.ChunkManager.RootPath(),
		scope.GetCollectionId(),
		scope.GetPartitionId(),
		scope.GetChannel(),
		scope.GetFieldId(),
		analyzeVer,
		snapVer,
		"attempt0001",
	)
	ranges := make([]*clusteringpb.ScalarGroupRange, 0)
	var activeIdx int
	activeCount := 0
	for _, g := range groups {
		if !g.GetIsNullGroup() && g.GetDisableVersion() == 0 {
			activeCount++
		}
	}
	for _, g := range groups {
		if g.GetIsNullGroup() {
			g.ScalarRange = nil
			continue
		}
		rng := &clusteringpb.ScalarGroupRange{GroupId: g.GetGroupId()}
		if g.GetDisableVersion() == 0 {
			if activeIdx > 0 {
				rng.LowerBound = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64(activeIdx * 100)}}
				rng.IncludeLower = true
			}
			if activeIdx+1 < activeCount {
				rng.UpperBound = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64((activeIdx + 1) * 100)}}
			}
			ranges = append(ranges, rng)
			activeIdx++
		}
		g.ScalarRange = rng
	}
	md := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        snapVer,
		AnalyzeVersion: analyzeVer,
		AnalyzeTime:    analyzeTime,
		DataType:       schemapb.DataType_Int64,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: ranges,
			},
		},
	}
	snap, err := clusterutil.NewSnapshot(md)
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(context.Background(), path, raw))
	return &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: snapVer,
		Path:    path,
	}
}

func writeTestVectorClusterSnapshot(
	t *testing.T,
	mt *meta.Meta,
	scope *clusteringpb.ClusterScope,
	analyzeVer, snapVer int64,
	analyzeTime uint64,
	groups []*clusteringpb.GroupState,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	dir := metautil.BuildClusterStatsSnapshotAttemptDir(
		mt.ChunkManager.RootPath(),
		scope.GetCollectionId(),
		scope.GetPartitionId(),
		scope.GetChannel(),
		scope.GetFieldId(),
		analyzeVer,
		snapVer,
		"attempt0001",
	)
	path := dir + metautil.ClusterSnapshotFile
	var numCentroids int32
	for _, g := range groups {
		numCentroids += g.GetTotalCentroids()
	}
	md := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        snapVer,
		AnalyzeVersion: analyzeVer,
		AnalyzeTime:    analyzeTime,
		DataType:       schemapb.DataType_FloatVector,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				Dim:               4,
				MetricType:        "L2",
				NumCentroids:      numCentroids,
				CentroidsFile:     dir + metautil.ClusterCentroidsFile,
				CentroidsFileSize: 64,
				HeadIndexFiles:    []string{dir + "head/index"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW", "metric_type": "L2"},
			},
		},
	}
	snap, err := clusterutil.NewSnapshot(md)
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(context.Background(), path, raw))
	return &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: snapVer,
		Path:    path,
	}
}

func TestClusterIndexPolicyDualSwitchesAndLegacyExclusion(t *testing.T) {
	ctx := context.Background()
	mt, _, ctm, mockAlloc, mockHandler, pol := setupClusterIndexPolicyFixture(t)

	legacyPol := NewClusteringCompactionPolicy(mt, ctm, nil, mockAlloc, mockHandler)
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.ClusteringCompactionEnable.Key, "true")
	pt.Save(pt.DataCoordCfg.ClusteringCompactionAutoEnable.Key, "true")
	defer pt.Reset(pt.DataCoordCfg.ClusteringCompactionEnable.Key)
	defer pt.Reset(pt.DataCoordCfg.ClusteringCompactionAutoEnable.Key)
	// Legacy policy Enable() depends only on its own switches (TriggerManager gates ClusterIndexEnable).
	require.True(t, legacyPol.Enable())

	schema := &schemapb.CollectionSchema{
		Name: "bool_cluster_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Bool, IsClusteringKey: true},
		},
	}
	coll := &meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	}
	mt.AddCollection(coll)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(10)).Return(coll, nil).Maybe()

	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 10,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            1001,
		CollectionID:  10,
		PartitionID:   20,
		InsertChannel: "ch-1",
		NumOfRows:     5000,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		Binlogs:       genTestBinlogsWithID(100, 2, 16*meta.MB),
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	ref := writeTestScalarClusterSnapshot(t, mt, scope, 1, 1, 1, []*clusteringpb.GroupState{
		{GroupId: 500, IsNullGroup: true},
		{GroupId: 501},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, ref))

	// Legacy ClusteringCompactionPolicy skips ClusterIndex-only types (Bool and Vector).
	legacyViews, _, err := legacyPol.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Empty(t, legacyViews)

	// Disabling ClusterIndexAutoEnable pauses automatic TriggerOneCollection(..., false)
	// while still allowing manual TriggerOneCollection(..., true).
	pt.Save(pt.DataCoordCfg.ClusterIndexAutoEnable.Key, "false")
	require.False(t, pol.Enable())
	autoViews, _, err := pol.TriggerOneCollection(ctx, 10, false)
	require.NoError(t, err)
	require.Empty(t, autoViews)

	manualViews, trigID, err := pol.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.NotZero(t, trigID)
	require.Len(t, manualViews, 1)

	// CMEK-encrypted collections are skipped early in both automatic and manual ClusterIndexPolicy triggers.
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}}
	cmekViews, _, err := pol.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Empty(t, cmekViews)
	schema.Properties = nil

	// Disabling ClusterIndexEnable blocks manual triggers too.
	pt.Save(pt.DataCoordCfg.ClusterIndexEnable.Key, "false")
	manualViewsDisabled, _, err := pol.TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Empty(t, manualViewsDisabled)
}

func TestClusterIndexPolicyL1WaitFallbackAndL2ScoreOrdering(t *testing.T) {
	ctx := context.Background()
	mt, im, ctm, _, mockHandler, pol := setupClusterIndexPolicyFixture(t)

	schema := newTestClusterIndexVectorSchema()
	coll := &meta.CollectionInfo{
		ID:            11,
		Schema:        schema,
		Partitions:    []int64{21},
		VChannelNames: []string{"ch-1"},
	}
	mt.AddCollection(coll)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(11)).Return(coll, nil).Maybe()
	require.NoError(t, im.CreateIndex(ctx, &model.Index{
		CollectionID: 11,
		FieldID:      101,
		IndexID:      5001,
		IndexName:    "vec_idx",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}))

	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 11,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	baseNow := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	pol.nowFunc = func() time.Time { return baseNow }
	analyzeTS := tsoutil.ComposeTSByTime(baseNow.Add(-2 * time.Hour))
	postAnalyzeRecentTS := tsoutil.ComposeTSByTime(baseNow.Add(-1 * time.Hour))

	// Small L1 segment (100 rows vs 100,000 L2 rows => 0.1% < 10% ratio), created 1h ago (< 24h maxWait).
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            2001,
		CollectionID:  11,
		PartitionID:   21,
		InsertChannel: "ch-1",
		NumOfRows:     100,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		StartPosition: &msgpb.MsgPosition{Timestamp: postAnalyzeRecentTS},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: postAnalyzeRecentTS},
		Binlogs:       genTestBinlogsWithID(200, 1, 4*meta.MB),
	})))

	// Three L2 groups with version 2 < V_cur (3) to test Score ordering:
	// - Group 301: rows=20,000, crossGroup=0.10, crossCluster=0.20 => Score = 20000*(0.20+0.20) = 8,000
	// - Group 302 (disabled): rows=30,000, disable_version=3, (1.0, 1.0) => Score = 30000*3.0 = 90,000
	// - Group 303: rows=50,000, crossGroup=0.02 (<0.05), crossCluster=0.10 (<0.15) => below threshold (skipped)
	// - Group 304: rows=10,000, crossGroup=0.20, crossCluster=0.40 => Score = 10000*(0.40+0.40) = 8,000 (ties with 301, 301 wins by GroupId ASC!)
	for _, spec := range []struct {
		segID int64
		gid   int64
		rows  int64
		ver   int64
	}{
		{segID: 2101, gid: 301, rows: 20000, ver: 2},
		{segID: 2102, gid: 302, rows: 30000, ver: 2},
		{segID: 2103, gid: 303, rows: 50000, ver: 2},
		{segID: 2104, gid: 304, rows: 10000, ver: 2},
	} {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:                     spec.segID,
			CollectionID:           11,
			PartitionID:            21,
			InsertChannel:          "ch-1",
			NumOfRows:              spec.rows,
			State:                  commonpb.SegmentState_Flushed,
			Level:                  datapb.SegmentLevel_L2,
			IsSorted:               true,
			ClusterGroupId:         spec.gid,
			ClusterSnapshotVersion: spec.ver,
			Binlogs:                genTestBinlogsWithID(spec.segID, 1, 16*meta.MB),
		})))
	}
	_, err = mt.DataViewManager.RecomputeNow(ctx, 11, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 11, PartitionId: 21, Channel: "ch-1", FieldId: 101}
	ref := writeTestVectorClusterSnapshot(t, mt, scope, 1, 3, analyzeTS, []*clusteringpb.GroupState{
		{GroupId: 301, GroupTotalRows: 20000, TotalCentroids: 2, CrossGroupRatio: 0.10, CrossClusterRatio: 0.20},
		{GroupId: 302, GroupTotalRows: 30000, TotalCentroids: 2, DisabledCentroids: 2, DisableVersion: 3, CrossGroupRatio: 1.0, CrossClusterRatio: 1.0},
		{GroupId: 303, GroupTotalRows: 50000, TotalCentroids: 2, CrossGroupRatio: 0.02, CrossClusterRatio: 0.10},
		{GroupId: 304, GroupTotalRows: 10000, TotalCentroids: 2, CrossGroupRatio: 0.20, CrossClusterRatio: 0.40},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, ref))

	// Allow all 3 groups in one tick here to assert strict Score DESC, GroupID ASC ordering across 3 batches
	// (while keeping batchRatio=0.05 so each oversized group forms its own batch).
	pt := paramtable.Get()
	prevInflight := pt.DataCoordCfg.ClusterIndexShuffleL2MaxInflightRatio.SwapTempValue("1.0")
	t.Cleanup(func() {
		pt.DataCoordCfg.ClusterIndexShuffleL2MaxInflightRatio.SwapTempValue(prevInflight)
	})

	// At +0h: L1 ratio (100 / 116100 < 0.10) and wait age (1h < 24h) do NOT trigger L1 Shuffle;
	// L2 Shuffle emits [302 (90,000), 301 (8,000), 304 (8,000)] in strict Score DESC, GroupId ASC order.
	views, _, err := pol.TriggerOneCollection(ctx, 11, false)
	require.NoError(t, err)
	require.Len(t, views, 3)
	require.Equal(t, []int64{302}, views[0].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)
	require.Equal(t, []int64{301}, views[1].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)
	require.Equal(t, []int64{304}, views[2].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)

	// Mark group 302 in-flight in CompactionTaskMeta => stateless Pull skips 302 while other L2 groups still run.
	require.NoError(t, ctm.SaveCompactionTask(ctx, &datapb.CompactionTask{
		PlanID:                777,
		TriggerID:             1,
		Type:                  datapb.CompactionType_ClusterShuffleCompaction,
		State:                 datapb.CompactionTaskState_executing,
		CollectionID:          11,
		PartitionID:           21,
		Channel:               "ch-1",
		ClusteringKeyField:    schema.Fields[1],
		TargetClusterGroupIds: []int64{302},
		InputSegments:         []int64{2102},
		RouteSnapshot:         ref,
	}))
	pulled := mt.PullClusterScopeInflight(scope, 3)
	require.True(t, pulled.HasActiveL2Shuffle)
	require.Contains(t, pulled.ActiveL2InputSegments, int64(2102))

	// Advance clock by 24 hours so oldest L1 wait age (25h >= 24h) triggers L1 Shuffle fallback,
	// and verify L1 Shuffle is ordered BEFORE L2 Shuffle views.
	pol.nowFunc = func() time.Time { return baseNow.Add(24 * time.Hour) }
	viewsAfterWait, _, err := pol.TriggerOneCollection(ctx, 11, false)
	require.NoError(t, err)
	require.Len(t, viewsAfterWait, 3)
	require.Empty(t, viewsAfterWait[0].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs, "L1 Shuffle must be emitted before L2 Shuffle")
	require.Equal(t, []int64{301}, viewsAfterWait[1].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)
	require.Equal(t, []int64{304}, viewsAfterWait[2].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)
}

func TestClusterIndexPolicyVectorShuffleWorksWithSegmentChangeDisabledAndScopeFieldResolution(t *testing.T) {
	ctx := context.Background()
	mt, im, _, _, mockHandler, pol := setupClusterIndexPolicyFixture(t)

	// F9: Explicitly set SegmentChangeEnabled=false (the default) and verify Vector Shuffle still triggers!
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "false")

	// F10: Schema has BOTH a partition key (field 102) and a dense vector (field 101, not explicitly marked IsClusteringKey),
	// with implicit vector clustering disabled AFTER V=1 was already published on field 101!
	// TriggerOneCollection MUST resolve keyField from activeRef.GetScope().GetFieldId() (101).
	pt.Save(pt.CommonCfg.UseVectorAsClusteringKey.Key, "false")
	pt.Save(pt.CommonCfg.UsePartitionKeyAsClusteringKey.Key, "false")
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.UseVectorAsClusteringKey.Key)
		pt.Reset(pt.CommonCfg.UsePartitionKeyAsClusteringKey.Key)
	})

	schema := &schemapb.CollectionSchema{
		Name: "implicit_vec_existing_scope",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "4"},
				},
			},
			{FieldID: 102, Name: "tenant", DataType: schemapb.DataType_Int64, IsPartitionKey: true},
		},
	}
	coll := &meta.CollectionInfo{
		ID:            15,
		Schema:        schema,
		Partitions:    []int64{25},
		VChannelNames: []string{"ch-1"},
	}
	mt.AddCollection(coll)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(15)).Return(coll, nil).Maybe()
	require.NoError(t, im.CreateIndex(ctx, &model.Index{
		CollectionID: 15,
		FieldID:      101,
		IndexID:      5501,
		IndexName:    "vec_idx",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}))

	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 15,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	pol.nowFunc = func() time.Time { return now }
	ts := tsoutil.ComposeTSByTime(now.Add(-10 * time.Minute))

	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            2501,
		CollectionID:  15,
		PartitionID:   25,
		InsertChannel: "ch-1",
		NumOfRows:     5000,
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		IsSorted:      true,
		StartPosition: &msgpb.MsgPosition{Timestamp: ts},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: ts},
		Binlogs:       genTestBinlogsWithID(250, 1, 8*meta.MB),
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 15, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 15, PartitionId: 25, Channel: "ch-1", FieldId: 101}
	ref := writeTestVectorClusterSnapshot(t, mt, scope, 1, 1, ts, []*clusteringpb.GroupState{
		{GroupId: 401, GroupTotalRows: 10000, TotalCentroids: 2},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, ref))

	events, err := pol.Trigger(ctx)
	require.NoError(t, err)
	require.Len(t, events[TriggerTypeClusterShuffle], 1,
		"Vector ClusterShuffleCompaction must trigger when SegmentChangeEnabled=false and resolve scope field from published ref")

	// F20: Collection-level auto-compaction disabled must suppress automatic Trigger while allowing manual TriggerOneCollection.
	coll.Properties = []*commonpb.KeyValuePair{
		{Key: common.CollectionAutoCompactionKey, Value: "false"},
	}
	eventsDisabled, err := pol.Trigger(ctx)
	require.NoError(t, err)
	require.Empty(t, eventsDisabled[TriggerTypeClusterShuffle])

	manualViews, _, err := pol.TriggerOneCollection(ctx, 15, true)
	require.NoError(t, err)
	require.Len(t, manualViews, 1)
}

type readCountingChunkManager struct {
	storage.ChunkManager
	reads atomic.Int32
}

func (m *readCountingChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	m.reads.Add(1)
	return m.ChunkManager.Read(ctx, filePath)
}

func TestClusterIndexPolicyPublishedScopeAdmissionGatesAndSharedSnapshotCache(t *testing.T) {
	ctx := context.Background()
	mt, im, _, _, mockHandler, pol := setupClusterIndexPolicyFixture(t)
	countingCM := &readCountingChunkManager{ChunkManager: mt.ChunkManager}
	mt.ChunkManager = countingCM

	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	pol.nowFunc = func() time.Time { return now }
	ts := tsoutil.ComposeTSByTime(now.Add(-10 * time.Minute))

	// 1. Vector scope (F11 + F12): requires live supported vector index matching snapshot metric, and caches immutable snapshot!
	vecSchema := newTestClusterIndexVectorSchema()
	vecColl := &meta.CollectionInfo{ID: 31, Schema: vecSchema, Partitions: []int64{41}, VChannelNames: []string{"ch-1"}}
	mt.AddCollection(vecColl)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(31)).Return(vecColl, nil).Maybe()
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 31,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3101, CollectionID: 31, PartitionID: 41, InsertChannel: "ch-1",
		NumOfRows: 2000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true,
		StartPosition: &msgpb.MsgPosition{Timestamp: ts},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: ts},
		Binlogs:       genTestBinlogsWithID(310, 1, 8*meta.MB),
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 31, mt.LoadableProjection)
	require.NoError(t, err)

	vecScope := &clusteringpb.ClusterScope{CollectionId: 31, PartitionId: 41, Channel: "ch-1", FieldId: 101}
	vecRef := writeTestVectorClusterSnapshot(t, mt, vecScope, 1, 1, ts, []*clusteringpb.GroupState{
		{GroupId: 501, GroupTotalRows: 2000, TotalCentroids: 2},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, vecRef))

	// No vector index on field 101 => published vector scope MUST NOT admit new shuffles!
	viewsNoIdx, _, err := pol.TriggerOneCollection(ctx, 31, false)
	require.NoError(t, err)
	require.Empty(t, viewsNoIdx, "published vector scope without live vector index must not admit shuffles")

	// Create matching L2 HNSW index => shuffle admitted, and 4 repeated triggers do ONLY 1 ChunkManager.Read!
	require.NoError(t, im.CreateIndex(ctx, &model.Index{
		CollectionID: 31,
		FieldID:      101,
		IndexID:      7701,
		IndexName:    "vec_idx",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}))
	for i := 0; i < 4; i++ {
		viewsOK, _, err := pol.TriggerOneCollection(ctx, 31, false)
		require.NoError(t, err)
		require.Len(t, viewsOK, 1)
	}
	require.EqualValues(t, 1, countingCM.reads.Load(), "immutable snapshot path must be read from ChunkManager only once across ticks")

	// Drop the vector index => published vector scope immediately stops admitting new shuffles!
	require.NoError(t, im.MarkIndexAsDeleted(ctx, 31, []int64{7701}))
	viewsAfterDrop, _, err := pol.TriggerOneCollection(ctx, 31, false)
	require.NoError(t, err)
	require.Empty(t, viewsAfterDrop, "dropping vector index must stop admitting new vector shuffles")

	// 2. Scalar scope (F11): requires SegmentChangeEnabled == true even for an already-published scalar scope!
	scalarSchema := &schemapb.CollectionSchema{
		Name: "f11_scalar_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	scalarColl := &meta.CollectionInfo{ID: 32, Schema: scalarSchema, Partitions: []int64{42}, VChannelNames: []string{"ch-1"}}
	mt.AddCollection(scalarColl)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(32)).Return(scalarColl, nil).Maybe()
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 32,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3201, CollectionID: 32, PartitionID: 42, InsertChannel: "ch-1",
		NumOfRows: 2000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true,
		StartPosition: &msgpb.MsgPosition{Timestamp: ts},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: ts},
		Binlogs:       genTestBinlogsWithID(320, 1, 8*meta.MB),
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 32, mt.LoadableProjection)
	require.NoError(t, err)

	scalarScope := &clusteringpb.ClusterScope{CollectionId: 32, PartitionId: 42, Channel: "ch-1", FieldId: 101}
	scalarRef := writeTestScalarClusterSnapshot(t, mt, scalarScope, 1, 1, ts, []*clusteringpb.GroupState{
		{GroupId: 601, GroupTotalRows: 2000},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, scalarRef))

	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "false")
	viewsScalarDisabled, _, err := pol.TriggerOneCollection(ctx, 32, false)
	require.NoError(t, err)
	require.Empty(t, viewsScalarDisabled, "published scalar scope must not admit new shuffles when SegmentChangeEnabled=false")

	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "true")
	viewsScalarEnabled, _, err := pol.TriggerOneCollection(ctx, 32, false)
	require.NoError(t, err)
	require.Len(t, viewsScalarEnabled, 1)
}

func TestClusterIndexPolicyMultiGroupGreedyBatchingAnd10PercentHandoffCap(t *testing.T) {
	ctx := context.Background()
	mt, im, ctm, _, mockHandler, pol := setupClusterIndexPolicyFixture(t)
	schema := newTestClusterIndexVectorSchema()
	coll := &meta.CollectionInfo{ID: 61, Schema: schema, Partitions: []int64{71}, VChannelNames: []string{"ch-1"}}
	mt.AddCollection(coll)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(61)).Return(coll, nil).Maybe()
	require.NoError(t, im.CreateIndex(ctx, &model.Index{
		CollectionID: 61,
		FieldID:      101,
		IndexID:      561,
		IndexName:    "vec_idx",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}))

	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 61,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	// Total L2 rows = 100,000 => 5% batch slicing cap = 5,000 rows; 10% handoff inflight cap = 10,000 rows.
	// - Healthy baseline group 800: 85,000 rows (V=3)
	// - Case A: Initially only group 801 (1,000 rows = 1% < 5%) needs repair => MUST dispatch immediately (not an accumulation threshold)!
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6100, CollectionID: 61, PartitionID: 71, InsertChannel: "ch-1",
		NumOfRows: 85000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true,
		ClusterGroupId: 800, ClusterSnapshotVersion: 3, Binlogs: genTestBinlogsWithID(6100, 1, 16*meta.MB),
	})))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 6101, CollectionID: 61, PartitionID: 71, InsertChannel: "ch-1",
		NumOfRows: 1000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true,
		ClusterGroupId: 801, ClusterSnapshotVersion: 2, Binlogs: genTestBinlogsWithID(6101, 1, 1*meta.MB),
	})))
	// Add 7 more repair groups (802..808) of 2,000 rows each => total L2 = 85,000 + 1,000 + 14,000 = 100,000 rows;
	// 15,000 rows (15%) need repair once V=3 marks 801..808 degraded!
	for i := int64(0); i < 7; i++ {
		gid := 802 + i
		segID := 6102 + i
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: segID, CollectionID: 61, PartitionID: 71, InsertChannel: "ch-1",
			NumOfRows: 2000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true,
			ClusterGroupId: gid, ClusterSnapshotVersion: 3, // initially up-to-date V=3 for Case A!
			Binlogs: genTestBinlogsWithID(segID, 1, 2*meta.MB),
		})))
	}
	_, err = mt.DataViewManager.RecomputeNow(ctx, 61, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 61, PartitionId: 71, Channel: "ch-1", FieldId: 101}
	groupStates := []*clusteringpb.GroupState{
		{GroupId: 800, GroupTotalRows: 85000, TotalCentroids: 2, CrossGroupRatio: 0.01, CrossClusterRatio: 0.02},
		{GroupId: 801, GroupTotalRows: 1000, TotalCentroids: 2, CrossGroupRatio: 0.20, CrossClusterRatio: 0.20},
	}
	for i := int64(0); i < 7; i++ {
		gid := 802 + i
		// Decreasing CrossGroupRatio so Score strictly orders 802 > 803 > ... > 808 > 801
		ratio := 0.50 - float64(i)*0.05
		groupStates = append(groupStates, &clusteringpb.GroupState{
			GroupId: gid, GroupTotalRows: 2000, TotalCentroids: 2, CrossGroupRatio: ratio, CrossClusterRatio: ratio,
		})
	}
	ref := writeTestVectorClusterSnapshot(t, mt, scope, 1, 3, 1000, groupStates)
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, ref))

	// Case A: Only 1% (1,000 / 100,000 rows in group 801) is stale => dispatches immediately as 1 batch!
	views1Pct, _, err := pol.TriggerOneCollection(ctx, 61, false)
	require.NoError(t, err)
	require.Len(t, views1Pct, 1)
	require.Equal(t, []int64{801}, views1Pct[0].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)

	// Case B: Mark 802..808 stale (V=2 < 3) => 15,000 rows (15%) need repair!
	// Greedy 5% slicing (maxBatchRows = 5,000):
	//   - Batch 1 packs [802 (2k), 803 (2k)] = 4,000 rows (adding 804 (2k) would be 6,000 > 5,000)
	//   - Batch 2 packs [804 (2k), 805 (2k)] = 4,000 rows
	//   - Batch 3 packs [806 (2k), 807 (2k)] = 4,000 rows -> wait: 4,000 + 4,000 + 4,000 = 12,000 > 10,000 (10% handoff cap)!
	// So 10% handoff cap admits ONLY Batch 1 (4k) + Batch 2 (4k) = 8,000 <= 10,000 rows in this tick!
	for i := int64(0); i < 7; i++ {
		mt.Segments.GetSegment(6102 + i).ClusterSnapshotVersion = 2
	}
	views15Pct, _, err := pol.TriggerOneCollection(ctx, 61, false)
	require.NoError(t, err)
	require.Len(t, views15Pct, 2, "10% handoff cap (10k rows) must admit two 4k multi-group batches and defer remaining batches")
	require.Equal(t, []int64{802, 803}, views15Pct[0].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)
	require.Equal(t, []int64{804, 805}, views15Pct[1].(*ClusterShuffleSegmentsView).TargetClusterGroupIDs)

	// Record Batch 1 + Batch 2 (8,000 rows) as active in CompactionTaskMeta => remaining budget is 2,000 rows,
	// so Batch 3 ([806, 807] = 4,000 rows) waits while inflight (8k) + 4k > 10k!
	b1Task := &datapb.CompactionTask{
		PlanID: 9001, TriggerID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
		State: datapb.CompactionTaskState_executing, CollectionID: 61, PartitionID: 71, Channel: "ch-1",
		ClusteringKeyField: schema.Fields[1], RouteSnapshot: ref,
		InputSegments: []int64{6102, 6103}, TargetClusterGroupIds: []int64{802, 803},
	}
	b2Task := &datapb.CompactionTask{
		PlanID: 9002, TriggerID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
		State: datapb.CompactionTaskState_executing, CollectionID: 61, PartitionID: 71, Channel: "ch-1",
		ClusteringKeyField: schema.Fields[1], RouteSnapshot: ref,
		InputSegments: []int64{6104, 6105}, TargetClusterGroupIds: []int64{804, 805},
	}
	require.NoError(t, ctm.SaveCompactionTask(ctx, b1Task))
	require.NoError(t, ctm.SaveCompactionTask(ctx, b2Task))

	viewsWhile8kInflight, _, err := pol.TriggerOneCollection(ctx, 61, false)
	require.NoError(t, err)
	require.Empty(t, viewsWhile8kInflight, "with 8k/10k rows already in flight, next 4k batch must wait for handoff")
}

func TestClusterIndexPolicyDelayedWholeGroupL2RepairGates(t *testing.T) {
	ctx := context.Background()
	mt, im, ctm, _, mockHandler, pol := setupClusterIndexPolicyFixture(t)
	schema := newTestClusterIndexVectorSchema()
	coll := &meta.CollectionInfo{ID: 71, Schema: schema, Partitions: []int64{81}, VChannelNames: []string{"ch-1"}}
	mt.AddCollection(coll)
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(71)).Return(coll, nil).Maybe()
	require.NoError(t, im.CreateIndex(ctx, &model.Index{
		CollectionID: 71,
		FieldID:      101,
		IndexID:      571,
		IndexName:    "vec_idx",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "FLAT"},
			{Key: common.MetricTypeKey, Value: "L2"},
		},
	}))

	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 71,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	// Total L2 rows = 100,000 => 5% maxBatchRows = 5,000; 10% maxInflightRows = 10,000.
	// Unsplit group 901 (DisableVersion == 0) has TWO stale V=2 segments of 4,000 rows each = 8,000 rows (> 5,000 maxBatchRows!).
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 7100, CollectionID: 71, PartitionID: 81, InsertChannel: "ch-1",
		NumOfRows: 92000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true,
		ClusterGroupId: 900, ClusterSnapshotVersion: 3, Binlogs: genTestBinlogsWithID(7100, 1, 16*meta.MB),
	})))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 7101, CollectionID: 71, PartitionID: 81, InsertChannel: "ch-1",
		NumOfRows: 4000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true,
		ClusterGroupId: 901, ClusterSnapshotVersion: 2, Binlogs: genTestBinlogsWithID(7101, 1, 4*meta.MB),
	})))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 7102, CollectionID: 71, PartitionID: 81, InsertChannel: "ch-1",
		NumOfRows: 4000, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true,
		ClusterGroupId: 901, ClusterSnapshotVersion: 2, Binlogs: genTestBinlogsWithID(7102, 1, 4*meta.MB),
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 71, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 71, PartitionId: 81, Channel: "ch-1", FieldId: 101}
	v2Ref := writeTestVectorClusterSnapshot(t, mt, scope, 1, 2, 900, []*clusteringpb.GroupState{
		{GroupId: 900, GroupTotalRows: 92000, TotalCentroids: 2},
		{GroupId: 901, GroupTotalRows: 8000, TotalCentroids: 2},
	})
	v3Ref := writeTestVectorClusterSnapshot(t, mt, scope, 1, 3, 1000, []*clusteringpb.GroupState{
		{GroupId: 900, GroupTotalRows: 92000, TotalCentroids: 2, CrossGroupRatio: 0.01, CrossClusterRatio: 0.01},
		{GroupId: 901, GroupTotalRows: 8000, TotalCentroids: 2, CrossGroupRatio: 0.30, CrossClusterRatio: 0.30},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v3Ref))

	// Gate 1: In-flight L1->L2 shuffle at V=2 < V=3 (MinInflightVersion=2 < 3) defers L2 Repair!
	l1Task := &datapb.CompactionTask{
		PlanID: 9501, TriggerID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
		State: datapb.CompactionTaskState_executing, CollectionID: 71, PartitionID: 81, Channel: "ch-1",
		ClusteringKeyField: schema.Fields[1], RouteSnapshot: v2Ref, InputSegments: []int64{7099},
	}
	require.NoError(t, ctm.SaveCompactionTask(ctx, l1Task))
	viewsDuringOldL1, _, err := pol.TriggerOneCollection(ctx, 71, false)
	require.NoError(t, err)
	require.Empty(t, viewsDuringOldL1, "L2 Repair must wait for < V=3 in-flight L1->L2 shuffle to drain")

	// Complete the V=2 L1 shuffle.
	l1Done := &datapb.CompactionTask{
		PlanID: 9501, TriggerID: 1, Type: datapb.CompactionType_ClusterShuffleCompaction,
		State: datapb.CompactionTaskState_completed, CollectionID: 71, PartitionID: 81, Channel: "ch-1",
		ClusteringKeyField: schema.Fields[1], RouteSnapshot: v2Ref, InputSegments: []int64{7099},
	}
	require.NoError(t, ctm.SaveCompactionTask(ctx, l1Done))

	// Gate 2: While one stale segment (7101) of unsplit group 901 is busy in routine MixCompaction,
	// L2 Repair defers group 901 instead of partially repairing 7102!
	mt.SetSegmentsCompacting(ctx, []int64{7101}, true)
	viewsWhileSegBusy, _, err := pol.TriggerOneCollection(ctx, 71, false)
	require.NoError(t, err)
	require.Empty(t, viewsWhileSegBusy, "unsplit L2 group must wait until all < V segments are idle rather than partial repair")

	// Gate 3: Once 7101 becomes idle, the entire unsplit group [7101, 7102] (8,000 rows > 5% maxBatchRows=5,000)
	// is dispatched atomically as a single whole-group L2 Repair batch!
	mt.SetSegmentsCompacting(ctx, []int64{7101}, false)
	viewsWholeGroup, _, err := pol.TriggerOneCollection(ctx, 71, false)
	require.NoError(t, err)
	require.Len(t, viewsWholeGroup, 1)
	wholeBatch := viewsWholeGroup[0].(*ClusterShuffleSegmentsView)
	require.Equal(t, []int64{901}, wholeBatch.TargetClusterGroupIDs)
	require.Len(t, wholeBatch.GetSegmentsView(), 2, "unsplit group exceeding 5% batch cap must pack whole-group atomically")
}

func TestResolveScopeVectorIndexAllowsFlatAndRejectsEmptyOrInvalid(t *testing.T) {
	ctx := context.Background()
	_, im, _, _, _, _ := setupClusterIndexPolicyFixture(t)

	for i, idxType := range []string{"", "INVALID"} {
		collID := int64(200 + i)
		require.NoError(t, im.CreateIndex(ctx, &model.Index{
			CollectionID: collID,
			FieldID:      101,
			IndexID:      int64(9000 + i),
			IndexName:    "invalid_idx",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: idxType},
				{Key: common.MetricTypeKey, Value: "L2"},
			},
		}))
		_, hasIdx, supported, err := ResolveScopeVectorIndex(im, collID, 101)
		require.NoError(t, err)
		require.True(t, hasIdx)
		require.False(t, supported, "empty/invalid indexType=%q must not be supported", idxType)
	}

	for i, idxType := range []string{"FLAT", "flat", "BIN_FLAT", "AUTOINDEX", "HNSW", "IVF_FLAT", "DISKANN"} {
		collID := int64(300 + i)
		require.NoError(t, im.CreateIndex(ctx, &model.Index{
			CollectionID: collID,
			FieldID:      101,
			IndexID:      int64(9500 + i),
			IndexName:    "ann_idx",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: idxType},
				{Key: common.MetricTypeKey, Value: "COSINE"},
			},
		}))
		metric, hasIdx, supported, err := ResolveScopeVectorIndex(im, collID, 101)
		require.NoError(t, err)
		require.True(t, hasIdx)
		require.True(t, supported, "ANN indexType=%q must be supported", idxType)
		require.Equal(t, "COSINE", metric)
	}
}
