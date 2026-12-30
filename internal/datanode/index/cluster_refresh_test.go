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

package index

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestRefreshStep1FoldStep2ReclaimAndLineageImmunity(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch1", FieldId: 101}

	// Build delta file draining parent group 1001 and adding rows to child group 1002.
	acc, err := clusterutil.NewPlanDeltaAccumulator(schemapb.DataType_FloatVector, 2, "COSINE")
	require.NoError(t, err)
	vecBytes := make([]byte, 8)
	binary.LittleEndian.PutUint32(vecBytes[0:4], math.Float32bits(3))
	binary.LittleEndian.PutUint32(vecBytes[4:8], math.Float32bits(4))
	for range 50 {
		require.NoError(t, acc.AddRawVector(clusterutil.ClusterKey{GroupID: 1001, ClusterID: 1}, vecBytes, -1))
		require.NoError(t, acc.AddRawVector(clusterutil.ClusterKey{GroupID: 1002, ClusterID: 2}, vecBytes, +1))
	}
	deltaBytes, err := clusterparquet.MarshalDeltaParquet(acc.BuildRows(), "COSINE", 2)
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, metautil.BuildClusterDeltaPath(root, scope, 9001), deltaBytes))

	prevMeta := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        3,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 1000, IsNullGroup: true, GroupTotalRows: 10},
			{GroupId: 1001, DisableVersion: 2, GroupTotalRows: 50, TotalCentroids: 1, CrossGroupRatio: 1.0, CrossClusterRatio: 1.0},
			{GroupId: 1002, DisableVersion: 0, FromGroupIds: []int64{1001}, GroupTotalRows: 10, TotalCentroids: 2, DisabledCentroids: 1},
			{GroupId: 1003, DisableVersion: 0, GroupTotalRows: 5000, TotalCentroids: 1},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{MetricType: "COSINE", Dim: 2, NumCentroids: 4},
		},
	}
	prevCentroids := []clusterutil.CentroidRow{
		{GroupID: 1001, ClusterLocalID: 1, DisableVersion: 0, RowCount: 50, SumNorm: 50.0, Centroid: []float32{0.6, 0.8}},
		{GroupID: 1002, ClusterLocalID: 1, DisableVersion: 3, RowCount: 0, SumNorm: 0.0, Centroid: []float32{0.6, 0.8}},
		{GroupID: 1002, ClusterLocalID: 2, DisableVersion: 0, FromLocalID: 1, RowCount: 10, SumNorm: 10.0, Centroid: []float32{0.8, 0.6}},
		{GroupID: 1003, ClusterLocalID: 1, DisableVersion: 0, RowCount: 5000, SumNorm: 5000.0, Centroid: []float32{1.0, 0.0}},
	}

	req := &workerpb.ClusterRefreshRequest{
		ClusterID:          "c1",
		TaskId:             77,
		Version:            4,
		StorageConfig:      &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		MinInflightVersion: 3,
		SealedDeltaLogIds:  []int64{9001},
		SealedGroupDeltas:  map[int64]int64{1000: 5},
		MaxSegmentRows:     10000,
		MaxActiveGroups:    clusterutil.MaxActiveClusterGroups,
		SplitGroupIdBegin:  2000,
	}
	task := NewClusterRefreshTask(ctx, func() {}, req, cm, NewTaskManager(ctx), &ClusterRefreshTaskInfo{}, nil, taskcommon.Resource{})
	state, err := newRefreshMutableState(prevMeta, prevCentroids, 4, 2000, clusterutil.MaxActiveClusterGroups)
	require.NoError(t, err)

	require.NoError(t, task.runRefreshStep1Accumulate(ctx, state, root, scope, 10000))
	require.EqualValues(t, 15, state.findGroup(1000).GetGroupTotalRows())
	require.EqualValues(t, 0, state.findGroup(1001).GetGroupTotalRows())
	require.EqualValues(t, 60, state.findGroup(1002).GetGroupTotalRows())

	// Step 2 reclaims parent group 1001 (dis=2 <= min_inflight=3, rows=0) and parent centroid (1002, 1) (dis=3 <= 3, rows=0),
	// clearing from_group_ids on 1002 and from_local_id on (1002, 2) while marking both unlocked in this round.
	unlockedGIDs, unlockedCIDs := runRefreshStep2ReclaimPure(state, req.GetMinInflightVersion())
	require.Nil(t, state.findGroup(1001))
	require.Empty(t, state.findGroup(1002).GetFromGroupIds())
	require.True(t, unlockedGIDs[1002])
	require.True(t, unlockedCIDs[clusterutil.ClusterKey{GroupID: 1002, ClusterID: 2}])

	// Even though group 1002 has 60 < 0.10 * 10000 = 1000 rows, same-round unlock immunity prevents Step 3.2 disable!
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true, Nullable: true},
		},
	}
	require.NoError(t, task.runRefreshStep3Balance(ctx, state, schema, schema.Fields[1], nil, 10000, 10000, unlockedGIDs, unlockedCIDs))
	require.EqualValues(t, 0, state.findGroup(1002).GetDisableVersion())
}

func TestAdaptiveXMeansBalancedKMeansAndScalarRefreshEndToEnd(t *testing.T) {
	paramtable.Init()
	// 1. Adaptive x-means separates 3 clusters cleanly, and detects duplicate hotkey vectors.
	var samples [][]float32
	for i := range 60 {
		samples = append(samples, []float32{-10 + float32(i)*0.01, 0})
		samples = append(samples, []float32{0, 10 + float32(i)*0.01})
		samples = append(samples, []float32{10 + float32(i)*0.01, -10})
	}
	centers, counts, ok := adaptiveXMeansSplit(samples, 2, 3, "L2", 42)
	require.True(t, ok)
	require.Len(t, centers, 3)
	require.Equal(t, 180, counts[0]+counts[1]+counts[2])

	var dupSamples [][]float32
	for range 50 {
		dupSamples = append(dupSamples, []float32{1.5, -2.5})
	}
	_, _, dupOK := adaptiveXMeansSplit(dupSamples, 2, 4, "L2", 42)
	require.False(t, dupOK)

	// 2. Capacity-constrained Balanced K-Means partitions weighted items with 0 empty buckets.
	items := []weightedCentroidItem{
		{Centroid: []float32{-10, 0}, Weight: 400},
		{Centroid: []float32{-9, 0}, Weight: 400},
		{Centroid: []float32{9, 0}, Weight: 400},
		{Centroid: []float32{10, 0}, Weight: 400},
	}
	buckets, ok := balancedKMeansPartition(items, 2, 2, "L2")
	require.True(t, ok)
	require.Len(t, buckets, 2)
	require.Len(t, buckets[0], 2)
	require.Len(t, buckets[1], 2)

	// 3. firstUnmaskedSlot respects disableBitset for COSINE zero-norm fallback.
	bitset := []byte{0b00000011} // slots 0 and 1 masked
	require.Equal(t, 2, firstUnmaskedSlot(bitset, 3))

	// 4. Scalar ClusterStatsRefresh end-to-end: merges adjacent small unprotected groups into 1 group with dual lineage.
	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 11, PartitionId: 22, Channel: "ch_s", FieldId: 101}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true, Nullable: true},
		},
	}
	groups, ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Int64, []any{int64(10), int64(20), int64(30), int64(40), int64(50), int64(60)}, 3, 500, true,
	)
	require.NoError(t, err)
	// 500 is the dedicated pure-NULL is_null_group; 501..503 are the 3 normal Scalar range groups.
	require.Len(t, groups, 4)

	v1Path := metautil.BuildClusterStatsSnapshotAttemptPath(root, 11, 22, "ch_s", 101, 1, 1, "attv1")
	v1Snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups:         groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
	})
	require.NoError(t, err)
	v1Bytes, err := v1Snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, v1Path, v1Bytes))

	v2Path := metautil.BuildClusterStatsSnapshotAttemptPath(root, 11, 22, "ch_s", 101, 1, 2, "attv2")
	mgr := NewTaskManager(ctx)
	info := &ClusterRefreshTaskInfo{Version: 2, State: indexpb.JobState_JobStateInProgress}
	require.Nil(t, mgr.LoadOrStoreClusterRefreshTask("c1", 88, info))
	refreshReq := &workerpb.ClusterRefreshRequest{
		ClusterID:          "c1",
		TaskId:             88,
		Version:            2,
		StorageConfig:      &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		Schema:             schema,
		MinInflightVersion: 1,
		ExpectedSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: v1Path},
		CandidateSnapshot:  &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: v2Path},
		SealedGroupDeltas:  map[int64]int64{500: 5, 501: 20, 502: 30, 503: 5000},
		MaxSegmentRows:     1000,
		MaxActiveGroups:    clusterutil.MaxActiveClusterGroups,
		SplitGroupIdBegin:  600,
	}
	rTask := NewClusterRefreshTask(ctx, func() {}, refreshReq, cm, mgr, info, nil, taskcommon.Resource{})
	require.NoError(t, rTask.Execute(ctx))

	v2Raw, err := cm.Read(ctx, v2Path)
	require.NoError(t, err)
	v2Snap, err := clusterutil.UnmarshalSnapshot(v2Raw)
	require.NoError(t, err)
	v2Meta := v2Snap.Metadata()
	require.EqualValues(t, 2, v2Meta.GetVersion())
	require.EqualValues(t, 1, v2Meta.GetAnalyzeVersion())
	// Pure-NULL special group 500 stays isolated and active; 501 (20 rows) + 502 (30 rows) <= 0.80 * 1000 -> merged into 600!
	special500 := clusterutil.FindGroupState(v2Meta, 500)
	require.NotNil(t, special500)
	require.True(t, special500.GetIsNullGroup())
	require.EqualValues(t, 5, special500.GetGroupTotalRows())
	require.Zero(t, special500.GetDisableVersion())
	merged := clusterutil.FindGroupState(v2Meta, 600)
	require.NotNil(t, merged)
	require.Equal(t, []int64{501, 502}, merged.GetFromGroupIds())
	require.False(t, merged.GetIsNullGroup())
	d501 := clusterutil.FindGroupState(v2Meta, 501)
	d502 := clusterutil.FindGroupState(v2Meta, 502)
	require.EqualValues(t, 2, d501.GetDisableVersion())
	require.EqualValues(t, 2, d502.GetDisableVersion())
	require.Equal(t, 0.0, special500.GetCrossGroupRatio())
	require.Equal(t, 0.0, special500.GetCrossClusterRatio())
	require.Equal(t, 1.0, d501.GetCrossGroupRatio())
	require.Equal(t, 1.0, d501.GetCrossClusterRatio())
	require.Equal(t, 1.0, d502.GetCrossGroupRatio())
	require.Equal(t, 1.0, d502.GetCrossClusterRatio())
}

func TestClusterRefreshGen2Regressions(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}

	// 1. F1 & F14: CMEK fail-closed rejection on executeClusterRefresh + appendPluginContextOpt option wiring.
	plainTask := &clusterRefreshTask{req: &workerpb.ClusterRefreshRequest{StorageConfig: cfg}}
	require.Len(t, plainTask.appendPluginContextOpt(nil), 0, "nil pluginContext must not append WithPluginContext(nil)")
	cmekTask := &clusterRefreshTask{
		cm:            cm,
		req:           &workerpb.ClusterRefreshRequest{StorageConfig: cfg},
		pluginContext: &indexcgopb.StoragePluginContext{CollectionId: 10},
	}
	require.Len(t, cmekTask.appendPluginContextOpt(nil), 1, "non-nil pluginContext must append WithPluginContext")
	require.ErrorIs(t, cmekTask.executeClusterRefresh(ctx), merr.ErrParameterInvalid)
	cmekSchemaTask := &clusterRefreshTask{
		cm: cm,
		req: &workerpb.ClusterRefreshRequest{
			StorageConfig: cfg,
			Schema: &schemapb.CollectionSchema{
				Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}},
			},
		},
	}
	require.ErrorIs(t, cmekSchemaTask.executeClusterRefresh(ctx), merr.ErrParameterInvalid)

	// 2. F8 & F12: Scale-aware small-vector split ({0, 5e-7} vs {0, -5e-7}) and 1e-25 COSINE unit normalization.
	normedTiny, ok := normalizeUnitFP32([]float32{0, 1e-25})
	require.True(t, ok)
	require.InDelta(t, 0.0, float64(normedTiny[0]), 1e-6)
	require.InDelta(t, 1.0, float64(normedTiny[1]), 1e-6)

	var smallScaleSamples [][]float32
	for range 20 {
		smallScaleSamples = append(smallScaleSamples, []float32{0, 5e-7})
		smallScaleSamples = append(smallScaleSamples, []float32{0, -5e-7})
	}
	subCenters, subCounts, splitOK := adaptiveXMeansSplit(smallScaleSamples, 2, 2, "L2", 7)
	require.True(t, splitOK, "small-magnitude distinct vectors must split instead of becoming UnsplittableHotkey")
	require.Len(t, subCenters, 2)
	require.Equal(t, 40, subCounts[0]+subCounts[1])

	// 3. F15: filteredRow uses row_ts directly (row_ts=200 > deleteTS=150 > commitTS=100 stays LIVE!) and checks Arrow types.
	pkField := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	pkB := array.NewInt64Builder(memory.DefaultAllocator)
	pkB.AppendValues([]int64{42, 43}, nil)
	pkArr := pkB.NewArray()
	defer pkArr.Release()

	tsB := array.NewInt64Builder(memory.DefaultAllocator)
	tsB.AppendValues([]int64{200, 120}, nil)
	tsArr := tsB.NewArray()
	defer tsArr.Release()

	ef := compaction.NewEntityFilter(map[any]storage.Timestamp{int64(42): 150, int64(43): 150}, 0, time.Now(), 100)
	// Row 0: pk=42, row_ts=200 > deleteTS=150 > commitTS=100 -> MUST NOT be filtered!
	f0, fErr := filteredRow(pkField, pkArr, tsArr, nil, ef, 0)
	require.NoError(t, fErr)
	require.False(t, f0)
	// Row 1: pk=43, row_ts=120 < deleteTS=150 -> MUST be filtered!
	f1, fErr := filteredRow(pkField, pkArr, tsArr, nil, ef, 1)
	require.NoError(t, fErr)
	require.True(t, f1)

	// Type mismatch on pkCol or tsCol must return ErrDataIntegrity without panicking.
	strB := array.NewStringBuilder(memory.DefaultAllocator)
	strB.AppendValues([]string{"bad1", "bad2"}, nil)
	strArr := strB.NewArray()
	defer strArr.Release()
	_, badPKErr := filteredRow(pkField, strArr, tsArr, nil, ef, 0)
	require.ErrorIs(t, badPKErr, merr.ErrDataIntegrity)
	_, badTSErr := filteredRow(pkField, pkArr, strArr, nil, ef, 0)
	require.ErrorIs(t, badTSErr, merr.ErrDataIntegrity)

	// 4. F16 & F17: SplitGroupIdBegin validation/window enforcement, nextVer > MaxInt32 rejection,
	//    and maxTotalGroups = 400 when maxActiveGroups is lowered below existing group count.
	basePrev := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 500, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 500, UpperBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 10}}}},
			{GroupId: 501, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 501, LowerBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 10}}, IncludeLower: true, UpperBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 20}}}},
			{GroupId: 502, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 502, LowerBound: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 20}}, IncludeLower: true}},
		},
	}
	_, err := newRefreshMutableState(basePrev, nil, 2, 0, 64)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = newRefreshMutableState(basePrev, nil, 2, 502, 64)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = newRefreshMutableState(basePrev, nil, int64(math.MaxInt32)+1, 600, 64)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	stLowered, err := newRefreshMutableState(basePrev, nil, 2, 600, 1)
	require.NoError(t, err)
	require.Equal(t, clusterutil.MaxTotalClusterGroups, stLowered.maxTotalGroups)
	// Exhaust pre-allocated 401-ID window [600, 1001).
	for i := 0; i < clusterutil.MaxTotalClusterGroups+1; i++ {
		id, aErr := stLowered.allocNextGroupID()
		require.NoError(t, aErr)
		require.Equal(t, int64(600+i), id)
	}
	_, err = stLowered.allocNextGroupID()
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// 5. F5: Bool / skewed scalar tryPairAdjacentScalarMerge with unchanged split boundary (mid == loG.UpperBound)
	//    must return nil without disabling loG/hiG or consuming a group ID.
	boolSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Bool, IsClusteringKey: true},
		},
	}
	segFalse := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 701, boolSchema, 101, 10, 5, func(int) any { return false })
	segFalse.ClusterGroupId = 100
	segTrue := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 702, boolSchema, 101, 500, 2000, func(int) any { return true })
	segTrue.ClusterGroupId = 101

	trueVal := &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: true}}
	boolPrev := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Bool,
		Groups: []*clusteringpb.GroupState{
			{
				GroupId:        100,
				GroupTotalRows: 5,
				ScalarRange: &clusteringpb.ScalarGroupRange{
					GroupId: 100, UpperBound: trueVal, IncludeUpper: false,
				},
			},
			{
				GroupId:        101,
				GroupTotalRows: 2000,
				ScalarRange: &clusteringpb.ScalarGroupRange{
					GroupId: 101, LowerBound: trueVal, IncludeLower: true,
				},
			},
		},
	}
	boolState, err := newRefreshMutableState(boolPrev, nil, 2, 1000, 64)
	require.NoError(t, err)
	boolTask := &clusterRefreshTask{
		cm:  cm,
		req: &workerpb.ClusterRefreshRequest{StorageConfig: cfg},
	}
	mutated := make(map[int64]bool)
	require.NoError(t, boolTask.tryPairAdjacentScalarMerge(
		ctx, boolState, boolState.groups[0], 1000,
		map[int64][]*datapb.CompactionSegmentBinlogs{100: {segFalse}, 101: {segTrue}},
		boolSchema, boolSchema.Fields[2], boolSchema.Fields[3], nil, 0, time.Now(), mutated, nil,
	))
	require.EqualValues(t, 0, boolState.groups[0].GetDisableVersion(), "unchanged boundary must not disable loG")
	require.EqualValues(t, 0, boolState.groups[1].GetDisableVersion(), "unchanged boundary must not disable hiG")
	require.Len(t, boolState.groups, 2)
	require.EqualValues(t, 1000, boolState.nextSplitGID, "unchanged boundary must not consume split group IDs")

	// 6. F13: GroupSegments validation rejects mismatched ClusterGroupId, wrong scope, and duplicate SegmentID.
	v1BoolSnap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Bool,
		Groups:         boolPrev.Groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{
				Ranges: []*clusteringpb.ScalarGroupRange{
					boolPrev.Groups[0].ScalarRange,
					boolPrev.Groups[1].ScalarRange,
				},
			},
		},
	})
	require.NoError(t, err)
	v1BoolBytes, err := v1BoolSnap.MarshalBinary()
	require.NoError(t, err)
	v1BoolPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 1, "att_f13_1")
	v2BoolPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 2, "att_f13_2")
	require.NoError(t, cm.Write(ctx, v1BoolPath, v1BoolBytes))

	checkBadGroupSegs := func(groupSegs map[int64]*workerpb.GroupSegmentSampleRefs) {
		badReq := &workerpb.ClusterRefreshRequest{
			ClusterID:         "c_f13",
			TaskId:            913,
			Version:           2,
			StorageConfig:     cfg,
			Schema:            boolSchema,
			ExpectedSnapshot:  &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: v1BoolPath},
			CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: v2BoolPath},
			GroupSegments:     groupSegs,
			SplitGroupIdBegin: 1000,
			MaxSegmentRows:    1000,
		}
		badT := NewClusterRefreshTask(ctx, func() {}, badReq, cm, NewTaskManager(ctx), &ClusterRefreshTaskInfo{}, nil, taskcommon.Resource{})
		require.ErrorIs(t, badT.Execute(ctx), merr.ErrDataIntegrity)
	}
	// Segment from group 101 filed under group 100.
	checkBadGroupSegs(map[int64]*workerpb.GroupSegmentSampleRefs{
		100: {Segments: []*datapb.CompactionSegmentBinlogs{segTrue}},
	})
	// Duplicate SegmentID.
	checkBadGroupSegs(map[int64]*workerpb.GroupSegmentSampleRefs{
		100: {Segments: []*datapb.CompactionSegmentBinlogs{segFalse, segFalse}},
	})
	// Foreign CollectionID.
	foreignSeg := &datapb.CompactionSegmentBinlogs{
		CollectionID: 999, PartitionID: 20, SegmentID: 888, InsertChannel: "ch", ClusterGroupId: 100,
	}
	checkBadGroupSegs(map[int64]*workerpb.GroupSegmentSampleRefs{
		100: {Segments: []*datapb.CompactionSegmentBinlogs{foreignSeg}},
	})

	// 7. F6: Step 3.2 centroid shrink disables low-count centroids in O(K) while preserving >= 1 writable centroid per group.
	vecPrev := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 200, GroupTotalRows: 10000, TotalCentroids: 4},
			{GroupId: 201, GroupTotalRows: 10000, TotalCentroids: 1},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{MetricType: "L2", Dim: 2, NumCentroids: 5},
		},
	}
	vecCentroids := []clusterutil.CentroidRow{
		{GroupID: 200, ClusterLocalID: 1, RowCount: 0, Centroid: []float32{1, 0}},
		{GroupID: 200, ClusterLocalID: 2, RowCount: 0, Centroid: []float32{2, 0}},
		{GroupID: 200, ClusterLocalID: 3, RowCount: 0, Centroid: []float32{3, 0}},
		{GroupID: 200, ClusterLocalID: 4, RowCount: 0, Centroid: []float32{4, 0}},
		{GroupID: 201, ClusterLocalID: 1, RowCount: 20000, Centroid: []float32{5, 0}},
	}
	vecState, err := newRefreshMutableState(vecPrev, vecCentroids, 2, 1000, 64)
	require.NoError(t, err)
	vecSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true},
		},
	}
	require.NoError(t, boolTask.runRefreshStep3Balance(ctx, vecState, vecSchema, vecSchema.Fields[1], nil, 100, 100000, nil, nil))
	// Group 200 had 4 zero-row centroids: exactly 3 disabled, 1 kept writable!
	require.Equal(t, 1, vecState.writableCentroidCount(200))

	// 8. F19 (Refresh): readLiveScalarValues skips explicit NULL rows even when ckField has DefaultValue.
	defSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "ck",
				DataType:        schemapb.DataType_Int64,
				IsClusteringKey: true,
				Nullable:        true,
				DefaultValue:    &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 888888}},
			},
		},
	}
	segDefNull := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 703, defSchema, 101, 50, 20, func(r int) any {
		if r < 4 {
			return int64(r + 1)
		}
		return nil
	})
	liveVals, readAny, err := boolTask.readLiveScalarValues(ctx, []*datapb.CompactionSegmentBinlogs{segDefNull}, defSchema, defSchema.Fields[2], defSchema.Fields[3], nil, 0, time.Now())
	require.NoError(t, err)
	require.True(t, readAny)
	require.Equal(t, []any{int64(1), int64(2), int64(3), int64(4)}, liveVals)

	// 9. Bounded scalar split reservoir: 80,000 live scalar rows must be reservoir-sampled down to <= refreshScalarSplitMaxSamples.
	segLargeScalar := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 704, defSchema, 101, 50, 80000, func(r int) any {
		return int64(r + 1)
	})
	cappedVals, readAnyLarge, err := boolTask.readLiveScalarValues(ctx, []*datapb.CompactionSegmentBinlogs{segLargeScalar}, defSchema, defSchema.Fields[2], defSchema.Fields[3], nil, 0, time.Now())
	require.NoError(t, err)
	require.True(t, readAnyLarge)
	require.Equal(t, refreshScalarSplitMaxSamples, len(cappedVals))
}

func TestClusterRefreshBoundedVectorSplitAndV1V2SelectiveStridedSampling(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))

	schema := &schemapb.CollectionSchema{
		Name: "vec_sample_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
			},
		},
	}

	writeVecSeg := func(ver int64, segID int64, numRows int) *datapb.CompactionSegmentBinlogs {
		seg := writeTestScalarSegment(t, ctx, cm, cfg, ver, 10, 20, segID, schema, 101, 4096, numRows, func(r int) any {
			return []float32{float32(r), 1.0}
		})
		cids := make([]int32, numRows)
		for r := range cids {
			cids[r] = int32((r % 2) + 1)
		}
		mclvPath := metautil.BuildVectorClusterLogPath(root, 10, 20, segID, 101, segID*10000+999)
		mclvBlob, err := clusterparquet.MarshalMCLVParquet(50, cids)
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, mclvPath, mclvBlob))

		seg.ClusterGroupId = 50
		seg.CommitTimestamp = 1000
		seg.VectorClusterLogs = []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: segID*10000 + 999, LogPath: mclvPath, EntriesNum: int64(numRows)}},
		}}
		return seg
	}

	task := NewClusterRefreshTask(
		ctx, func() {},
		&workerpb.ClusterRefreshRequest{TaskId: 91, StorageConfig: cfg},
		cm, NewTaskManager(ctx), &ClusterRefreshTaskInfo{}, nil,
		taskcommon.Resource{Memory: minRefreshSplitSampleBudgetBytes},
	)

	// 1. Both StorageV1 and StorageV2 selective strided 16-row sampling (< 50% of 20,000 rows) return 16 aligned vectors & CIDs.
	for _, ver := range []int64{storage.StorageV1, storage.StorageV2} {
		seg := writeVecSeg(ver, 800+ver, 20000)
		var qb []byte
		var oldCIDs []int32
		got, err := task.sampleSingleGroupSegmentStrided(
			ctx, seg, 20000, 16, schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(), 8, &qb, &oldCIDs,
		)
		require.NoError(t, err)
		require.Equal(t, 16, got)
		require.Len(t, qb, 16*8)
		require.Len(t, oldCIDs, 16)
	}

	// 2. Vector split reservoir bounds 20,000 matching rows of cid=1 down to <= refreshSplitMaxRowsPerTarget (16,384).
	segHot := writeVecSeg(storage.StorageV2, 810, 40000) // 20,000 rows have cid=1
	resMap, readAny, err := task.readSplitTargetRowsViaMCLV(
		ctx, &refreshMutableState{metricType: "L2", nextVer: 2}, 50,
		[]clusterutil.CentroidRow{{GroupID: 50, ClusterLocalID: 1}},
		[]*datapb.CompactionSegmentBinlogs{segHot},
		schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(),
	)
	require.NoError(t, err)
	require.True(t, readAny)
	require.Equal(t, refreshSplitMaxRowsPerTarget, len(resMap[1]))

	t.Run("publish_scalar_sample", func(t *testing.T) {
		seg := writeVecSeg(storage.StorageV2, 818, 1024)
		scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}
		prev := &clusteringpb.ClusterStatsSnapshot{
			FormatVersion: clusterutil.SnapshotFormatVersion, Scope: scope, Version: 1, AnalyzeVersion: 1, DataType: schemapb.DataType_FloatVector,
			Groups: []*clusteringpb.GroupState{{GroupId: 50, GroupTotalRows: 1024, TotalCentroids: 2}},
			Spec: &clusteringpb.ClusterStatsSnapshot_Vector{Vector: &clusteringpb.VectorClusterSpec{
				MetricType: "L2", Dim: 2, NumCentroids: 2, CentroidsFile: "old/centroids.parquet", CentroidsFileSize: 1,
				HeadIndexFiles: []string{"old/head/index"}, HeadIndexVersion: 1, HeadIndexParams: map[string]string{"index_type": "FLAT"},
			}},
		}
		snap, err := clusterutil.NewSnapshot(prev)
		require.NoError(t, err)
		state := &refreshMutableState{
			isVector: true, dtype: prev.DataType, metricType: "L2", dim: 2, version: 1, nextVer: 2, nextVer32: 2, groups: snap.Metadata().Groups,
			centroids: []clusterutil.CentroidRow{
				{GroupID: 50, ClusterLocalID: 1, RowCount: 512, Centroid: []float32{256, 1}},
				{GroupID: 50, ClusterLocalID: 2, RowCount: 512, Centroid: []float32{768, 1}},
			},
		}
		// A split leaves its parent slots in the head until reclamation. One
		// is also individually disabled. Neither can receive new assignments.
		state.groups = append(state.groups, &clusteringpb.GroupState{GroupId: 51, DisableVersion: 2})
		state.centroids = append(state.centroids,
			clusterutil.CentroidRow{GroupID: 51, ClusterLocalID: 1, Centroid: []float32{128, 1}},
			clusterutil.CentroidRow{GroupID: 51, ClusterLocalID: 2, DisableVersion: 2, Centroid: []float32{640, 1}},
		)
		prefix := metautil.BuildClusterStatsSnapshotAttemptDir(root, 10, 20, "ch", 101, 1, 2, metautil.NewClusterSnapshotAttemptID())
		ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: prefix + metautil.ClusterSnapshotFile}
		next, err := task.runRefreshStep4FinalizeAndPublish(ctx, state, snap, prev, ref, prefix, root, schema, schema.Fields[3], map[int64][]*datapb.CompactionSegmentBinlogs{50: {seg}})
		require.NoError(t, err)
		require.EqualValues(t, 4, next.GetVector().GetNumCentroids())
		require.EqualValues(t, 1, next.GetGroups()[1].GetDisabledCentroids())
		require.Equal(t, 2, state.writableCentroids)
		require.NoError(t, clusterutil.ValidatePublicationArtifacts(next, prev, ref, root))
		raw, err := cm.Read(ctx, ref.Path)
		require.NoError(t, err)
		stored, err := clusterutil.UnmarshalSnapshot(raw)
		require.NoError(t, err)
		vec := stored.Metadata().GetVector()
		require.Equal(t, prefix+metautil.ClusterScalarSampleFile, vec.GetScalarSampleFile())
		sample := readScalarSample(t, cm, vec)
		require.EqualValues(t, 512, sample.NumRows)
		require.Len(t, sample.FieldsData, 1)
		require.EqualValues(t, 100, sample.FieldsData[0].FieldId)
		require.True(t, state.opSeen["score"])

		prefix = metautil.BuildClusterStatsSnapshotAttemptDir(root, 10, 20, "ch", 101, 1, 2, metautil.NewClusterSnapshotAttemptID())
		ref.Path = prefix + metautil.ClusterSnapshotFile
		task.cm = &scalarSampleStorageProbe{ChunkManager: cm, failWrite: true}
		_, err = task.runRefreshStep4FinalizeAndPublish(ctx, state, snap, prev, ref, prefix, root, schema, schema.Fields[3], map[int64][]*datapb.CompactionSegmentBinlogs{50: {seg}})
		require.ErrorIs(t, err, merr.ErrIoFailed)
		exists, err := cm.Exist(ctx, ref.Path)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("missing_mclv_in_step3_fails_closed", func(t *testing.T) {
		task.cm = cm
		segMissingMCLV := &datapb.CompactionSegmentBinlogs{
			SegmentID:      899,
			CollectionID:   10,
			PartitionID:    20,
			ClusterGroupId: 50,
		}
		_, _, err := task.readSplitTargetRowsViaMCLV(
			ctx, &refreshMutableState{metricType: "L2", nextVer: 2}, 50,
			[]clusterutil.CentroidRow{{GroupID: 50, ClusterLocalID: 1}},
			[]*datapb.CompactionSegmentBinlogs{segMissingMCLV},
			schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(),
		)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
}

func TestClusterRefresh_ScalarNullHeavyGroupSkipsSplitAndBisectChurn(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{RootPath: root, StorageType: "local"}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))

	scalarSchema := &schemapb.CollectionSchema{
		Name: "scalar_null_heavy_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true, Nullable: true},
		},
	}

	gSpecial := &clusteringpb.GroupState{
		GroupId:        9,
		GroupTotalRows: 1500, // Dedicated pure-NULL is_null_group (> rMaxGroup=1000) is immune to Step 3 split/shrink!
		IsNullGroup:    true,
	}
	g0 := &clusteringpb.GroupState{
		GroupId:            10,
		GroupTotalRows:     900, // <= rMaxGroup=1000 once NULLs are isolated in gSpecial
		UnsplittableHotkey: true,
		ScalarRange: &clusteringpb.ScalarGroupRange{
			GroupId:      10,
			UpperBound:   &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 1000}},
			IncludeUpper: false,
		},
	}
	g1 := &clusteringpb.GroupState{
		GroupId:        11,
		GroupTotalRows: 50, // < minGroupRows (0.10 * 1000 = 100); g0+g1 = 950 in (0.80, 1.00]*1000 guard band -> skips merge
		ScalarRange: &clusteringpb.ScalarGroupRange{
			GroupId:      11,
			LowerBound:   &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 1000}},
			IncludeLower: true,
		},
	}

	state := &refreshMutableState{
		isVector:        false,
		dtype:           schemapb.DataType_Int64,
		version:         1,
		nextVer:         2,
		nextVer32:       2,
		maxActiveGroups: 384,
		maxTotalGroups:  400,
		nextSplitGID:    20,
		groups:          []*clusteringpb.GroupState{gSpecial, g0, g1},
	}

	task := NewClusterRefreshTask(
		ctx, func() {},
		&workerpb.ClusterRefreshRequest{TaskId: 92, StorageConfig: cfg},
		cm, NewTaskManager(ctx), &ClusterRefreshTaskInfo{}, nil,
		taskcommon.Resource{Memory: minRefreshSplitSampleBudgetBytes},
	)

	// Step 1 clears UnsplittableHotkey on g0 because GroupTotalRows (900) <= rMaxGroup (1000).
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}
	require.NoError(t, task.runRefreshStep1Accumulate(ctx, state, root, scope, 1000))
	require.False(t, g0.GetUnsplittableHotkey())

	// Step 3 never touches gSpecial (1500 NULL rows), does not split g0 (900 <= 1000), and guard-bands g0+g1 (950 in (800, 1000]).
	require.NoError(t, task.runRefreshStep3Balance(
		ctx, state, scalarSchema, scalarSchema.Fields[3], nil, 1000, 1000, nil, nil,
	))
	require.Len(t, state.groups, 3)
	require.EqualValues(t, 0, gSpecial.GetDisableVersion())
	require.EqualValues(t, 0, g0.GetDisableVersion())
	require.EqualValues(t, 0, g1.GetDisableVersion())
}

type trackingRangeChunkManager struct {
	storage.ChunkManager
	mu         sync.Mutex
	fullReads  map[string]int
	rangeBytes map[string]int64
	sizeCalls  map[string]int
}

func newTrackingRangeChunkManager(inner storage.ChunkManager) *trackingRangeChunkManager {
	return &trackingRangeChunkManager{
		ChunkManager: inner,
		fullReads:    make(map[string]int),
		rangeBytes:   make(map[string]int64),
		sizeCalls:    make(map[string]int),
	}
}

func (m *trackingRangeChunkManager) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.fullReads)
	clear(m.rangeBytes)
	clear(m.sizeCalls)
}

func (m *trackingRangeChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	b, err := m.ChunkManager.Read(ctx, filePath)
	if err == nil {
		m.mu.Lock()
		m.fullReads[filePath]++
		m.mu.Unlock()
	}
	return b, err
}

func (m *trackingRangeChunkManager) MultiRead(ctx context.Context, filePaths []string) ([][]byte, error) {
	blobs, err := m.ChunkManager.MultiRead(ctx, filePaths)
	if err == nil {
		m.mu.Lock()
		for _, p := range filePaths {
			m.fullReads[p]++
		}
		m.mu.Unlock()
	}
	return blobs, err
}

func (m *trackingRangeChunkManager) ReadAt(ctx context.Context, filePath string, off int64, length int64) ([]byte, error) {
	b, err := m.ChunkManager.ReadAt(ctx, filePath, off, length)
	if len(b) > 0 {
		m.mu.Lock()
		m.rangeBytes[filePath] += int64(len(b))
		m.mu.Unlock()
	}
	return b, err
}

func (m *trackingRangeChunkManager) Size(ctx context.Context, filePath string) (int64, error) {
	sz, err := m.ChunkManager.Size(ctx, filePath)
	if err == nil {
		m.mu.Lock()
		m.sizeCalls[filePath]++
		m.mu.Unlock()
	}
	return sz, err
}

func TestSampleSingleGroupSegmentStridedSkipsUntargetedV1BinlogsAndV2RowGroups(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	baseCM := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	trackCM := newTrackingRangeChunkManager(baseCM)

	const dim = 128
	vecByteWidth := dim * 4
	schema := &schemapb.CollectionSchema{
		Name: "strided_skip_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: strconv.Itoa(dim)}},
			},
		},
	}

	makeVec := func(row int) []float32 {
		v := make([]float32, dim)
		v[0] = float32(row)
		v[1] = float32(row*3 + 7)
		v[dim-1] = -float32(row)
		return v
	}
	attachMCLV := func(seg *datapb.CompactionSegmentBinlogs, segID int64, totalRows int) {
		cids := make([]int32, totalRows)
		for r := range cids {
			cids[r] = int32((r % 7) + 1)
		}
		mclvPath := metautil.BuildVectorClusterLogPath(root, 10, 20, segID, 101, segID*10000+999)
		mclvBlob, err := clusterparquet.MarshalMCLVParquet(50, cids)
		require.NoError(t, err)
		require.NoError(t, baseCM.Write(ctx, mclvPath, mclvBlob))
		seg.ClusterGroupId = 50
		seg.CommitTimestamp = 1000
		seg.VectorClusterLogs = []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: segID*10000 + 999, LogPath: mclvPath, EntriesNum: int64(totalRows)}},
		}}
	}

	task := NewClusterRefreshTask(
		ctx, func() {},
		&workerpb.ClusterRefreshRequest{TaskId: 191, StorageConfig: cfg},
		trackCM, NewTaskManager(ctx), &ClusterRefreshTaskInfo{}, nil,
		taskcommon.Resource{Memory: minRefreshSplitSampleBudgetBytes},
	)

	// 1. StorageV1 multi-binlog segment: flush 10 distinct V1 chunks (400 rows each = 4,000 rows total)
	//    and sample want=3 rows (indices [0, 1333, 2666] -> hitting ONLY shards 0, 3, and 6 out of 10).
	t.Run("StorageV1_MultiBinlogSkipsUntargetedFilesAndMatchesSequential", func(t *testing.T) {
		const (
			segID     = int64(901)
			numChunks = 10
			rowsPer   = 400
			totalRows = numChunks * rowsPer
		)
		// Small chunkSize (64 KiB < 400 * 536 B ≈ 214 KiB) forces FlushChunk() after every 400-row batch.
		alloc := allocator.NewLocalAllocator(segID*10000+1, segID*10000+9999)
		w, err := storage.NewBinlogRecordWriter(
			ctx, 10, 20, segID, schema, alloc, 64*1024, int64(totalRows),
			storage.WithVersion(storage.StorageV1),
			storage.WithStorageConfig(cfg),
			storage.WithUploader(baseCM.MultiWrite),
		)
		require.NoError(t, err)
		for c := 0; c < numChunks; c++ {
			vals := make([]*storage.Value, 0, rowsPer)
			for i := 0; i < rowsPer; i++ {
				r := c*rowsPer + i
				pk := segID*1_000_000 + int64(r)
				vals = append(vals, &storage.Value{
					PK:        storage.NewInt64PrimaryKey(pk),
					Timestamp: int64(1000 + r),
					Value: map[int64]any{
						common.RowIDField:     pk,
						common.TimeStampField: int64(1000 + r),
						100:                   pk,
						101:                   makeVec(r),
					},
				})
			}
			rec, sErr := storage.ValueSerializer(vals, schema)
			require.NoError(t, sErr)
			require.NoError(t, w.Write(rec))
			rec.Release()
		}
		require.NoError(t, w.Close())
		fields, _, _, _, _ := w.GetLogs()
		segV1 := &datapb.CompactionSegmentBinlogs{
			CollectionID:   10,
			PartitionID:    20,
			SegmentID:      segID,
			InsertChannel:  "ch",
			StorageVersion: storage.StorageV1,
			FieldBinlogs:   storage.SortFieldBinlogs(fields),
			Level:          datapb.SegmentLevel_L2,
		}
		attachMCLV(segV1, segID, totalRows)

		var vecFB *datapb.FieldBinlog
		for _, fb := range segV1.GetFieldBinlogs() {
			if fb.GetFieldID() == 101 {
				vecFB = fb
				break
			}
		}
		require.NotNil(t, vecFB)
		require.Len(t, vecFB.GetBinlogs(), numChunks)

		trackCM.reset()
		var gotBytes []byte
		var gotCIDs []int32
		got, err := task.sampleSingleGroupSegmentStrided(
			ctx, segV1, totalRows, 3, schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(),
			vecByteWidth, &gotBytes, &gotCIDs,
		)
		require.NoError(t, err)
		require.Equal(t, 3, got)

		// Verify untargeted V1 vector binlog files (7 out of 10) received ZERO I/O!
		touchedVecFiles := 0
		for _, b := range vecFB.GetBinlogs() {
			lp := b.GetLogPath()
			if trackCM.fullReads[lp] > 0 || trackCM.rangeBytes[lp] > 0 || trackCM.sizeCalls[lp] > 0 {
				touchedVecFiles++
			}
		}
		require.Equal(t, 3, touchedVecFiles, "only the 3 targeted V1 vector binlog shards should be accessed")

		// Force sequential fallback by clearing EntriesNum on a cloned descriptor and verify identical vectors & CIDs.
		seqSeg := proto.Clone(segV1).(*datapb.CompactionSegmentBinlogs)
		for _, fb := range seqSeg.GetFieldBinlogs() {
			for _, b := range fb.GetBinlogs() {
				b.EntriesNum = 0
			}
		}
		var seqBytes []byte
		var seqCIDs []int32
		seqGot, err := task.sampleSingleGroupSegmentStrided(
			ctx, seqSeg, totalRows, 3, schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(),
			vecByteWidth, &seqBytes, &seqCIDs,
		)
		require.NoError(t, err)
		require.Equal(t, got, seqGot)
		require.Equal(t, seqCIDs, gotCIDs)
		require.Equal(t, seqBytes, gotBytes)
	})

	// 2. StorageV2 multi-RowGroup packed Parquet segment: write 16,000 rows * 512 B = 8 MiB via genuine
	//    StorageV2 packed writer (~8 RowGroups of 1 MiB) and sample want=2 rows ([0, 8000] -> 2 RowGroups only).
	t.Run("StorageV2_MultiRowGroupSkipsUntargetedRowGroupsAndMatchesSequential", func(t *testing.T) {
		const (
			segID     = int64(902)
			totalRows = 16000
			batchRows = 2000
		)
		segV2 := writeTestScalarSegment(t, ctx, baseCM, cfg, storage.StorageV2, 10, 20, segID, schema, 101, batchRows, totalRows, func(r int) any {
			return makeVec(r)
		})
		attachMCLV(segV2, segID, totalRows)

		var vecPath string
		for _, fb := range segV2.GetFieldBinlogs() {
			for _, cid := range fb.GetChildFields() {
				if cid == 101 && len(fb.GetBinlogs()) > 0 {
					vecPath = fb.GetBinlogs()[0].GetLogPath()
				}
			}
		}
		require.NotEmpty(t, vecPath)
		rawVecParquet, err := baseCM.Read(ctx, vecPath)
		require.NoError(t, err)
		pfCheck, err := file.NewParquetReader(bytes.NewReader(rawVecParquet))
		require.NoError(t, err)
		require.GreaterOrEqual(t, pfCheck.NumRowGroups(), 6, "expected multi-RowGroup StorageV2 vector Parquet file")
		require.NoError(t, pfCheck.Close())

		// Delete row 0 via Deltalogs so phase-1 refill (row 8000 + row 1) exercises PK/TS filtering too!
		delBlob, err := storage.NewDeleteCodec().Serialize(
			10, 20, segID,
			storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(segID * 1_000_000)}, []uint64{5000}),
		)
		require.NoError(t, err)
		delPath := metautil.BuildDeltaLogPath(root, 10, 20, segID, segID*10000+888)
		require.NoError(t, baseCM.Write(ctx, delPath, delBlob.Value))
		segV2.Deltalogs = []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogID: segID*10000 + 888, LogPath: delPath, EntriesNum: 1}},
		}}

		trackCM.reset()
		var gotBytes []byte
		var gotCIDs []int32
		got, err := task.sampleSingleGroupSegmentStrided(
			ctx, segV2, totalRows, 2, schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(),
			vecByteWidth, &gotBytes, &gotCIDs,
		)
		require.NoError(t, err)
		require.Equal(t, 2, got)

		// Zero full-file Read calls on the V2 vector Parquet file, and range bytes strictly < 45% of file size
		// (only 2 out of >=6 RowGroups + tiny Parquet footer were read).
		require.Zero(t, trackCM.fullReads[vecPath], "StorageV2 vector Parquet file must not be read in full")
		vecFileSize := int64(len(rawVecParquet))
		require.Greater(t, trackCM.rangeBytes[vecPath], int64(0))
		require.Less(t, trackCM.rangeBytes[vecPath], vecFileSize*45/100,
			"expected selective RowGroup reads (<45%% of %d bytes), got %d bytes", vecFileSize, trackCM.rangeBytes[vecPath])

		// Verify sampled vectors match row 8000 (phase 0 survivor) and row 1 (phase 1 refill for deleted row 0).
		expectedRows := []int{8000, 1}
		for i, expRow := range expectedRows {
			expVec := makeVec(expRow)
			for d := 0; d < dim; d++ {
				bits := binary.LittleEndian.Uint32(gotBytes[(i*dim+d)*4 : (i*dim+d+1)*4])
				require.Equal(t, expVec[d], math.Float32frombits(bits))
			}
			require.Equal(t, int32((expRow%7)+1), gotCIDs[i])
		}

		// Without deletes, selective V2 RowGroup sampling produces identical bytes & CIDs to sequential reader.
		segV2NoDel := proto.Clone(segV2).(*datapb.CompactionSegmentBinlogs)
		segV2NoDel.Deltalogs = nil
		var cleanGotBytes, cleanSeqBytes []byte
		var cleanGotCIDs, cleanSeqCIDs []int32
		gotClean, err := task.sampleSingleGroupSegmentStrided(
			ctx, segV2NoDel, totalRows, 2, schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(),
			vecByteWidth, &cleanGotBytes, &cleanGotCIDs,
		)
		require.NoError(t, err)
		// Force sequential fallback via mismatched EntriesNum sum on a cloned descriptor.
		seqV2 := proto.Clone(segV2NoDel).(*datapb.CompactionSegmentBinlogs)
		for _, fb := range seqV2.GetFieldBinlogs() {
			if len(fb.GetBinlogs()) > 0 {
				fb.Binlogs[0].EntriesNum = totalRows + 1
			}
		}
		gotSeq, err := task.sampleSingleGroupSegmentStrided(
			ctx, seqV2, totalRows, 2, schema, schema.Fields[2], schema.Fields[3], nil, 0, time.Now(),
			vecByteWidth, &cleanSeqBytes, &cleanSeqCIDs,
		)
		require.NoError(t, err)
		require.Equal(t, gotClean, gotSeq)
		require.Equal(t, cleanSeqCIDs, cleanGotCIDs)
		require.Equal(t, cleanSeqBytes, cleanGotBytes)
	})
}
