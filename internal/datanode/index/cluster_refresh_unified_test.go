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
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestApplyExactDisabledCentroidRatioAndSampleCharge(t *testing.T) {
	state := &refreshMutableState{
		groups: []*clusteringpb.GroupState{
			{GroupId: 1, GroupTotalRows: 1000, CrossGroupRatio: 0.01, CrossClusterRatio: 0.02},
			{GroupId: 2, GroupTotalRows: 1000, CrossGroupRatio: 0.03, CrossClusterRatio: 0.40},
			{GroupId: 3, GroupTotalRows: 0, DisableVersion: 7, CrossGroupRatio: 0.0, CrossClusterRatio: 0.0},
			{GroupId: 4, IsSpecialGroup: true, GroupTotalRows: 100, NullRows: 100},
		},
		centroids: []clusterutil.CentroidRow{
			{GroupID: 1, ClusterLocalID: 1, RowCount: 850},
			{GroupID: 1, ClusterLocalID: 2, RowCount: 150, DisableVersion: 6}, // exact 15% disabled rows
			{GroupID: 2, ClusterLocalID: 1, RowCount: 990},
			{GroupID: 2, ClusterLocalID: 2, RowCount: 10, DisableVersion: 6}, // exact 1% < sampled 40%
			{GroupID: 3, ClusterLocalID: 1, RowCount: 0, DisableVersion: 7},
		},
	}
	applyExactDisabledCentroidRatio(state)
	require.InDelta(t, 0.15, state.groups[0].GetCrossClusterRatio(), 1e-9)
	require.InDelta(t, 0.40, state.groups[1].GetCrossClusterRatio(), 1e-9)
	// Even with GroupTotalRows == 0, any disable_version > 0 group unconditionally receives (1.0, 1.0).
	require.InDelta(t, 1.0, state.groups[2].GetCrossGroupRatio(), 1e-9)
	require.InDelta(t, 1.0, state.groups[2].GetCrossClusterRatio(), 1e-9)
	require.Zero(t, state.groups[3].GetCrossClusterRatio())

	state.chargeSamples(map[int32][][]float32{1: {make([]float32, 4), make([]float32, 4)}, 2: {make([]float32, 4)}})
	require.EqualValues(t, 3*4*4, state.sampledBytes)
}

func TestNegativeResidualFailsClosedWithErrDataIntegrity(t *testing.T) {
	ctx := context.Background()
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch1", FieldId: 101}
	state := &refreshMutableState{
		isVector: false,
		dtype:    schemapb.DataType_Int64,
		version:  2,
		nextVer:  3,
		groups: []*clusteringpb.GroupState{
			{GroupId: 500, GroupTotalRows: 10, NullRows: 0},
		},
	}
	task := &clusterRefreshTask{
		req: &workerpb.ClusterRefreshRequest{
			SealedGroupDeltas: map[int64]int64{500: -11},
		},
	}
	err := task.runRefreshStep1Accumulate(ctx, state, t.TempDir(), scope, 1000)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestUnfitnessDisableAndCentroidLineageShrinkProtection(t *testing.T) {
	paramtable.Init()
	centroids := make([]clusterutil.CentroidRow, 0, 20)
	centroids = append(centroids,
		clusterutil.CentroidRow{GroupID: 1, ClusterLocalID: 1, RowCount: 0, Centroid: []float32{1, 0}},
		clusterutil.CentroidRow{GroupID: 1, ClusterLocalID: 2, RowCount: 2, Centroid: []float32{0, 1}},
		clusterutil.CentroidRow{GroupID: 1, ClusterLocalID: 3, RowCount: 1, FromLocalID: 99, Centroid: []float32{1, 1}},
	)
	for cid := int32(4); cid <= 20; cid++ {
		centroids = append(centroids, clusterutil.CentroidRow{
			GroupID: 1, ClusterLocalID: cid, RowCount: 200000, Centroid: []float32{float32(cid), 0},
		})
	}
	// Group 2 has low rows (50 < 0.10 * 10_000_000) AND empty FromGroupIds, BUT has a centroid with FromLocalID > 0!
	centroids = append(centroids,
		clusterutil.CentroidRow{GroupID: 2, ClusterLocalID: 1, RowCount: 50, FromLocalID: 7, Centroid: []float32{100, 100}},
	)
	state := &refreshMutableState{
		isVector:        true,
		dtype:           schemapb.DataType_FloatVector,
		metricType:      "L2",
		dim:             2,
		version:         2,
		nextVer:         3,
		nextVer32:       3,
		maxActiveGroups: clusterutil.MaxActiveClusterGroups,
		maxTotalGroups:  clusterutil.MaxTotalClusterGroups,
		groups: []*clusteringpb.GroupState{
			{GroupId: 1, GroupTotalRows: 3400003},
			{GroupId: 2, GroupTotalRows: 50},
		},
		centroids: centroids,
	}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	task := &clusterRefreshTask{req: &workerpb.ClusterRefreshRequest{}}
	err := task.runRefreshStep3Balance(
		context.Background(), state, schema, schema.Fields[1], nil,
		10000000, 10000000, map[int64]bool{}, map[clusterutil.ClusterKey]bool{},
	)
	require.NoError(t, err)
	require.EqualValues(t, 3, state.centroids[0].DisableVersion)
	require.EqualValues(t, 3, state.centroids[1].DisableVersion)
	// Lineage-protected cid=3 stays writable.
	require.EqualValues(t, 0, state.centroids[2].DisableVersion)
	// Healthy cid=4 stays writable.
	require.EqualValues(t, 0, state.centroids[3].DisableVersion)
	// Group 2 is protected from Step 3.2 shrink because centroid (2, 1) still carries FromLocalID=7!
	require.EqualValues(t, 0, state.findGroup(2).GetDisableVersion())
}

func TestAdaptiveXMeansEightWayClampAndFiveXSplitDefault(t *testing.T) {
	paramtable.Init()
	require.InDelta(t, 5.0, paramtable.Get().DataCoordCfg.ClusterIndexVectorCentroidSplitRatio.GetAsFloat(), 1e-9)

	// adaptiveXMeansSplit clamps xWay into [2, 8] per Doc-03 §3 Step 3.1b.
	samples := make([][]float32, 0, 12*8)
	for c := 0; c < 12; c++ {
		for j := 0; j < 8; j++ {
			samples = append(samples, []float32{float32(c*100) + float32(j)*0.01, float32(c%3) * 50})
		}
	}
	centers, counts, ok := adaptiveXMeansSplit(samples, 2, 12, "L2", 77)
	require.True(t, ok)
	require.Len(t, centers, 8)
	require.Len(t, counts, 8)
	for _, cnt := range counts {
		require.Greater(t, cnt, 0)
	}

	// Requesting xWay=8 on only 6 distinct clusters steps down cleanly and succeeds with <= 6 centers.
	sixClusters := make([][]float32, 0, 6*10)
	for c := 0; c < 6; c++ {
		for j := 0; j < 10; j++ {
			sixClusters = append(sixClusters, []float32{float32(c * 100), float32(c * 25)})
		}
	}
	centers6, _, ok := adaptiveXMeansSplit(sixClusters, 2, 8, "L2", 99)
	require.True(t, ok)
	require.GreaterOrEqual(t, len(centers6), 2)
	require.LessOrEqual(t, len(centers6), 6)

	// Verify 5.0x split threshold in Step 3.1b: a centroid at 3.5x L_target must NOT split.
	centroids := make([]clusterutil.CentroidRow, 0, 100)
	for cid := int32(1); cid <= 100; cid++ {
		centroids = append(centroids, clusterutil.CentroidRow{
			GroupID: 1, ClusterLocalID: cid, RowCount: 10000, Centroid: []float32{float32(cid), 0},
		})
	}
	state := &refreshMutableState{
		isVector:        true,
		dtype:           schemapb.DataType_FloatVector,
		metricType:      "L2",
		dim:             2,
		version:         2,
		nextVer:         3,
		nextVer32:       3,
		maxActiveGroups: clusterutil.MaxActiveClusterGroups,
		maxTotalGroups:  clusterutil.MaxTotalClusterGroups,
		groups: []*clusteringpb.GroupState{
			{GroupId: 1, GroupTotalRows: 1000000},
		},
		centroids: centroids,
	}
	_, lTarget := state.targetCentroidMetrics()
	for i := 0; i < 99; i++ {
		state.centroids[i].RowCount = int64(lTarget)
	}
	state.centroids[99].RowCount = int64(3.5 * lTarget)
	var sumRows int64
	for _, c := range state.centroids {
		sumRows += c.RowCount
	}
	state.groups[0].GroupTotalRows = sumRows
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	task := &clusterRefreshTask{req: &workerpb.ClusterRefreshRequest{}}
	err := task.runRefreshStep3Balance(
		context.Background(), state, schema, schema.Fields[1], nil,
		100_000_000, 100_000_000, map[int64]bool{}, map[clusterutil.ClusterKey]bool{},
	)
	require.NoError(t, err)
	require.Len(t, state.centroids, 100, "3.5x L_target must not split under 5.0x default centroidSplitRatio")
}

func TestStep1RejectsUnknownGroupsAndNormalVectorGroupDeltas(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch1", FieldId: 101}

	newVecState := func() *refreshMutableState {
		return &refreshMutableState{
			isVector:   true,
			dtype:      schemapb.DataType_FloatVector,
			metricType: "L2",
			dim:        2,
			version:    2,
			nextVer:    3,
			groups: []*clusteringpb.GroupState{
				{GroupId: 100, IsSpecialGroup: true, ContainsNull: true, GroupTotalRows: 5, NullRows: 5},
				{GroupId: 101, GroupTotalRows: 10},
			},
			centroids: []clusterutil.CentroidRow{
				{GroupID: 101, ClusterLocalID: 1, RowCount: 10, Centroid: []float32{1, 0}},
			},
		}
	}

	// 1. Unknown group in SealedGroupDeltas must fail with ErrDataIntegrity.
	taskUnknownGroup := &clusterRefreshTask{
		req: &workerpb.ClusterRefreshRequest{
			SealedGroupDeltas: map[int64]int64{999: 3},
		},
	}
	require.ErrorIs(t, taskUnknownGroup.runRefreshStep1Accumulate(ctx, newVecState(), t.TempDir(), scope, 1000), merr.ErrDataIntegrity)

	// 2. Unknown group in SealedNullDeltas must fail with ErrDataIntegrity.
	taskUnknownNull := &clusterRefreshTask{
		req: &workerpb.ClusterRefreshRequest{
			SealedNullDeltas: map[int64]int64{999: 1},
		},
	}
	require.ErrorIs(t, taskUnknownNull.runRefreshStep1Accumulate(ctx, newVecState(), t.TempDir(), scope, 1000), merr.ErrDataIntegrity)

	// 3. Non-zero SealedGroupDeltas on a normal Vector group (!IsSpecialGroup) must fail with ErrDataIntegrity.
	taskNormalVecGroupDelta := &clusterRefreshTask{
		req: &workerpb.ClusterRefreshRequest{
			SealedGroupDeltas: map[int64]int64{101: 4},
		},
	}
	require.ErrorIs(t, taskNormalVecGroupDelta.runRefreshStep1Accumulate(ctx, newVecState(), t.TempDir(), scope, 1000), merr.ErrDataIntegrity)
}

func TestOpenSegmentWithMCLVValidationErrorDoesNotPanicAndRefreshReadErrorsDoNotMarkHotkey(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))

	// 1. F4: openSegmentWithMCLV with invalid MCLV metadata (nonpositive EntriesNum=0) must return an error without nil-interface panic.
	vecSchema := &schemapb.CollectionSchema{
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
	alloc := allocator.NewLocalAllocator(1000, 2000)
	w, err := storage.NewBinlogRecordWriter(
		ctx, 1, 2, 701, vecSchema, alloc, 1<<20, 10,
		storage.WithVersion(storage.StorageV2),
		storage.WithStorageConfig(cfg),
		storage.WithUploader(cm.MultiWrite),
	)
	require.NoError(t, err)
	vals := []*storage.Value{
		{
			PK:        storage.NewInt64PrimaryKey(1),
			Timestamp: 1000,
			Value: map[int64]any{
				common.RowIDField:     int64(1),
				common.TimeStampField: int64(1000),
				100:                   int64(1),
				101:                   []float32{1.0, 2.0},
			},
		},
	}
	rec, err := storage.ValueSerializer(vals, vecSchema)
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	rec.Release()
	require.NoError(t, w.Close())
	fields, _, _, manifest, _ := w.GetLogs()

	badMCLVSeg := &datapb.CompactionSegmentBinlogs{
		CollectionID:   1,
		PartitionID:    2,
		SegmentID:      701,
		StorageVersion: storage.StorageV2,
		FieldBinlogs:   storage.SortFieldBinlogs(fields),
		Manifest:       manifest,
		Level:          datapb.SegmentLevel_L2,
		ClusterGroupId: 50,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 99, LogPath: root + "/cluster_stats/1/2/701/101/99.parquet", EntriesNum: 0}},
		}},
	}
	task := &clusterRefreshTask{
		cm:  cm,
		req: &workerpb.ClusterRefreshRequest{StorageConfig: cfg},
	}
	require.NotPanics(t, func() {
		r, _, openErr := task.openSegmentWithMCLV(ctx, badMCLVSeg, vecSchema, vecSchema.Fields[2], vecSchema.Fields[3], nil, 0, time.Now())
		require.Error(t, openErr)
		require.Nil(t, r)
	})

	// 2. F5 (Vector): Missing MCLV / 404 read error in Step 3 must propagate fail-closed and MUST NOT stamp UnsplittableHotkey = true!
	missingMCLVSeg := &datapb.CompactionSegmentBinlogs{
		CollectionID:   1,
		PartitionID:    2,
		SegmentID:      701,
		StorageVersion: storage.StorageV2,
		FieldBinlogs:   storage.SortFieldBinlogs(fields),
		Manifest:       manifest,
		Level:          datapb.SegmentLevel_L2,
		ClusterGroupId: 50,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 99, LogPath: root + "/cluster_stats/1/2/701/101/nonexistent_404.parquet", EntriesNum: 1}},
		}},
	}
	vecState := &refreshMutableState{
		isVector:        true,
		dtype:           schemapb.DataType_FloatVector,
		metricType:      "L2",
		dim:             2,
		version:         2,
		nextVer:         3,
		nextVer32:       3,
		nextSplitGID:    200,
		maxActiveGroups: clusterutil.MaxActiveClusterGroups,
		maxTotalGroups:  clusterutil.MaxTotalClusterGroups,
		groups: []*clusteringpb.GroupState{
			{GroupId: 50, GroupTotalRows: 100000, TotalCentroids: 1},
		},
		centroids: []clusterutil.CentroidRow{
			{GroupID: 50, ClusterLocalID: 1, RowCount: 100000, Centroid: []float32{1, 0}},
		},
	}
	err = task.runRefreshStep3Balance(
		ctx, vecState, vecSchema, vecSchema.Fields[3],
		map[int64][]*datapb.CompactionSegmentBinlogs{50: {missingMCLVSeg}},
		1000, 1000, map[int64]bool{}, map[clusterutil.ClusterKey]bool{},
	)
	require.Error(t, err)
	require.False(t, vecState.groups[0].GetUnsplittableHotkey())
	require.False(t, vecState.centroids[0].UnsplittableHotkey)

	// 3. F5 (Scalar) + F3 (Scalar Refresh multi-batch VarChar):
	// First verify missing file (404) on Scalar split propagates error and does NOT mark UnsplittableHotkey.
	varcharSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         101,
				Name:            "ck",
				DataType:        schemapb.DataType_VarChar,
				IsClusteringKey: true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "128"}},
			},
		},
	}
	missingScalarSeg := &datapb.CompactionSegmentBinlogs{
		CollectionID:   1,
		PartitionID:    2,
		SegmentID:      702,
		StorageVersion: storage.StorageV2,
		FieldBinlogs: []*datapb.FieldBinlog{{
			FieldID: 0,
			Binlogs: []*datapb.Binlog{{LogID: 1, LogPath: root + "/insert_log/1/2/702/0/missing_404"}},
		}},
		Level:          datapb.SegmentLevel_L2,
		ClusterGroupId: 60,
	}
	scalarState := &refreshMutableState{
		isVector:        false,
		dtype:           schemapb.DataType_VarChar,
		version:         2,
		nextVer:         3,
		nextVer32:       3,
		nextSplitGID:    300,
		maxActiveGroups: clusterutil.MaxActiveClusterGroups,
		maxTotalGroups:  clusterutil.MaxTotalClusterGroups,
		groups: []*clusteringpb.GroupState{
			{GroupId: 60, GroupTotalRows: 5000, ContainsNull: true, ScalarRange: &clusteringpb.ScalarGroupRange{GroupId: 60}},
		},
	}
	err = task.runRefreshStep3Balance(
		ctx, scalarState, varcharSchema, varcharSchema.Fields[3],
		map[int64][]*datapb.CompactionSegmentBinlogs{60: {missingScalarSeg}},
		1000, 1000, map[int64]bool{}, map[clusterutil.ClusterKey]bool{},
	)
	require.Error(t, err)
	require.False(t, scalarState.groups[0].GetUnsplittableHotkey())

	// Next verify multi-batch V2 VarChar segment splits cleanly without UAF and preserves valid string pivots!
	validVarcharSeg := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 1, 2, 703, varcharSchema, 101, 512, 4096, func(r int) any {
		return fmt.Sprintf("refresh_key_%06d_tail", r)
	})
	validVarcharSeg.Level = datapb.SegmentLevel_L2
	validVarcharSeg.ClusterGroupId = 60
	err = task.runRefreshStep3Balance(
		ctx, scalarState, varcharSchema, varcharSchema.Fields[3],
		map[int64][]*datapb.CompactionSegmentBinlogs{60: {validVarcharSeg}},
		1000, 1000, map[int64]bool{}, map[clusterutil.ClusterKey]bool{},
	)
	require.NoError(t, err)
	require.Greater(t, len(scalarState.groups), 2)
	for _, g := range scalarState.groups {
		if lb := g.GetScalarRange().GetLowerBound(); lb != nil {
			require.True(t, strings.HasPrefix(lb.GetStringData(), "refresh_key_") && strings.HasSuffix(lb.GetStringData(), "_tail"))
		}
	}
}

func TestAllocateLargestRemainderQuotasAndProportionalStridedSampling(t *testing.T) {
	paramtable.Init()
	// 1. Verify largest-remainder quota conservation and zero-quota micro-fragment suppression.
	weights := []int64{100000, 10, 10, 10, 10, 10}
	quotas := allocateLargestRemainderQuotas(weights, 1024)
	require.Equal(t, []int{1024, 0, 0, 0, 0, 0}, quotas)

	tieQuotas := allocateLargestRemainderQuotas([]int64{100, 100, 100}, 5)
	require.Equal(t, []int{2, 2, 1}, tieQuotas)

	// 2. Build a real group with:
	// - Seg 10 (older ID, large 4000-row main segment): first 1000 rows drift to group 20, remaining 3000 rows stay in group 10 (~25% drift across full segment; prefix-only sampling would falsely read 100% drift!).
	// - Seg 999 (newest ID, tiny 2-row micro-fragment with deliberately corrupt/missing MCLV path): quota == 0 -> must NOT even be opened when Seg 10 satisfies the 1024-row quota!
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	vecSchema := &schemapb.CollectionSchema{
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

	alloc := allocator.NewLocalAllocator(5000, 9000)
	w, err := storage.NewBinlogRecordWriter(
		ctx, 1, 2, 10, vecSchema, alloc, 1<<20, 4096,
		storage.WithVersion(storage.StorageV2),
		storage.WithStorageConfig(cfg),
		storage.WithUploader(cm.MultiWrite),
	)
	require.NoError(t, err)
	const mainRows = 4096
	vals := make([]*storage.Value, 0, mainRows)
	cids := make([]int32, mainRows)
	for i := 0; i < mainRows; i++ {
		vec := []float32{0.0, 0.0} // stays near Group 10 centroid (0, 0)
		if i < 1024 {
			vec = []float32{10.0, 0.0} // first quarter drifts to Group 20 centroid (10, 0)
		}
		cids[i] = 1
		vals = append(vals, &storage.Value{
			PK:        storage.NewInt64PrimaryKey(int64(i + 1)),
			Timestamp: 1000,
			Value: map[int64]any{
				common.RowIDField:     int64(i + 1),
				common.TimeStampField: int64(1000),
				100:                   int64(i + 1),
				101:                   vec,
			},
		})
	}
	rec, err := storage.ValueSerializer(vals, vecSchema)
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	rec.Release()
	require.NoError(t, w.Close())
	fields, _, _, manifest, _ := w.GetLogs()

	mclvBytes, err := clusterparquet.MarshalMCLVParquet(10, cids)
	require.NoError(t, err)
	mclvPath := root + "/vector_cluster_log/1/2/10/101/8888.parquet"
	require.NoError(t, cm.Write(ctx, mclvPath, mclvBytes))

	mainSeg := &datapb.CompactionSegmentBinlogs{
		CollectionID:   1,
		PartitionID:    2,
		SegmentID:      10,
		StorageVersion: storage.StorageV2,
		FieldBinlogs:   storage.SortFieldBinlogs(fields),
		Manifest:       manifest,
		Level:          datapb.SegmentLevel_L2,
		ClusterGroupId: 10,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 8888, LogPath: mclvPath, EntriesNum: mainRows, LogSize: int64(len(mclvBytes))}},
		}},
	}
	zeroQuotaNewestFragment := &datapb.CompactionSegmentBinlogs{
		CollectionID:   1,
		PartitionID:    2,
		SegmentID:      999,
		StorageVersion: storage.StorageV2,
		Level:          datapb.SegmentLevel_L2,
		ClusterGroupId: 10,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 9999, LogPath: root + "/vector_cluster_log/1/2/999/101/never_opened_404.parquet", EntriesNum: 1}},
		}},
	}

	centroids := []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, RowCount: 3072, Centroid: []float32{0.0, 0.0}},
		{GroupID: 20, ClusterLocalID: 1, RowCount: 1024, Centroid: []float32{10.0, 0.0}},
	}
	flat := []float32{0.0, 0.0, 10.0, 0.0}
	headSnap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101},
		Version:        2,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups: []*clusteringpb.GroupState{
			{GroupId: 10, TotalCentroids: 1},
			{GroupId: 20, TotalCentroids: 1},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               2,
				NumCentroids:      2,
				CentroidsFile:     root + "/centroids.parquet",
				CentroidsFileSize: 128,
				HeadIndexVersion:  clusteringindex.DefaultHeadVersion(),
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
			},
		},
	}
	headFiles, err := clusteringindex.Build(ctx, chunkManagerBlobWriter{cm: cm}, headSnap, flat, root+"/head_test")
	require.NoError(t, err)
	headSnap.GetVector().HeadIndexFiles = headFiles
	headIdx, err := clusteringindex.Load(ctx, cm, headSnap)
	require.NoError(t, err)
	defer headIdx.Close()

	task := &clusterRefreshTask{
		cm:  cm,
		req: &workerpb.ClusterRefreshRequest{StorageConfig: cfg},
	}
	outG, outC, sampled, err := task.sampleSingleGroupOutboundRatios(
		ctx, 10, []*datapb.CompactionSegmentBinlogs{zeroQuotaNewestFragment, mainSeg},
		vecSchema, vecSchema.Fields[2], vecSchema.Fields[3], nil, 0, time.Now(),
		headIdx, centroids, flat, "L2", make([]byte, 1), 2, 2, 8,
	)
	require.NoError(t, err)
	require.Equal(t, 1024, sampled)
	// Stride = 4096 / 1024 = 4 across full segment -> exactly 256 of 1024 samples come from [0..1023] (25% drift, NOT 100%!).
	require.InDelta(t, 0.25, outG, 1e-6)
	require.InDelta(t, 0.25, outC, 1e-6)
}
