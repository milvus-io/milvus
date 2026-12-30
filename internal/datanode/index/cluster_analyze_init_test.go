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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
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

func TestScalarClusterInitEmptyLiveReturnsNilAndRejectsNonAttemptPath(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}

	// Non-attempt candidate path (or missing <analyze_version> segment) must be rejected fail-closed.
	badReq := &workerpb.AnalyzeRequest{
		CollectionID:  10,
		PartitionID:   20,
		FieldID:       101,
		FieldType:     schemapb.DataType_Int64,
		Version:       1,
		StorageConfig: &indexpb.StorageConfig{RootPath: root},
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   scope,
			Version: 5,
			Path:    root + "/cluster_snapshot/10/20/ch/101/1/5/snapshot",
		},
		ClusterGroupIdBegin: 1000,
		MaxActiveGroups:     64,
		Schema:              schema,
	}
	_, err := executeScalarClusterInit(ctx, cm, badReq)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// Valid 7-level attempt path with zero rows returns (nil, nil) instead of locking a permanent single bucket.
	emptyReq := &workerpb.AnalyzeRequest{
		CollectionID:  10,
		PartitionID:   20,
		FieldID:       101,
		FieldType:     schemapb.DataType_Int64,
		Version:       1,
		StorageConfig: &indexpb.StorageConfig{RootPath: root},
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   scope,
			Version: 1,
			Path:    metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 1, "att1"),
		},
		ClusterGroupIdBegin: 1000,
		MaxActiveGroups:     64,
		Schema:              schema,
		Segments:            nil,
	}
	pub, err := executeScalarClusterInit(ctx, cm, emptyReq)
	require.NoError(t, err)
	require.Nil(t, pub)

	// Max active group cap defaults and clamps at 384 (preserving +16 turnover slots up to 400).
	require.Equal(t, clusterutil.MaxActiveClusterGroups, resolveMaxActiveGroupCap(0))
	require.Equal(t, clusterutil.MaxActiveClusterGroups, resolveMaxActiveGroupCap(500))
	require.Equal(t, 64, resolveMaxActiveGroupCap(64))
}

func writeTestScalarSegment(
	t *testing.T,
	ctx context.Context,
	cm storage.ChunkManager,
	cfg *indexpb.StorageConfig,
	storageVersion int64,
	collID, partID, segID int64,
	schema *schemapb.CollectionSchema,
	ckFieldID int64,
	batchSize int,
	totalRows int,
	genCK func(row int) any,
) *datapb.CompactionSegmentBinlogs {
	t.Helper()
	alloc := allocator.NewLocalAllocator(segID*10000+1, segID*10000+9999)
	w, err := storage.NewBinlogRecordWriter(
		ctx, collID, partID, segID, schema, alloc, 1<<20, int64(totalRows),
		storage.WithVersion(storageVersion),
		storage.WithStorageConfig(cfg),
		storage.WithUploader(cm.MultiWrite),
	)
	require.NoError(t, err)

	for start := 0; start < totalRows; start += batchSize {
		end := min(totalRows, start+batchSize)
		vals := make([]*storage.Value, 0, end-start)
		for r := start; r < end; r++ {
			pk := segID*1_000_000 + int64(r)
			vals = append(vals, &storage.Value{
				PK:        storage.NewInt64PrimaryKey(pk),
				Timestamp: int64(1000 + r),
				Value: map[int64]any{
					common.RowIDField:     pk,
					common.TimeStampField: int64(1000 + r),
					100:                   pk,
					ckFieldID:             genCK(r),
				},
			})
		}
		rec, err := storage.ValueSerializer(vals, schema)
		require.NoError(t, err)
		require.NoError(t, w.Write(rec))
		rec.Release()
	}
	require.NoError(t, w.Close())
	fields, _, _, manifest, _ := w.GetLogs()
	return &datapb.CompactionSegmentBinlogs{
		CollectionID:   collID,
		PartitionID:    partID,
		SegmentID:      segID,
		InsertChannel:  "ch",
		StorageVersion: storageVersion,
		FieldBinlogs:   storage.SortFieldBinlogs(fields),
		Manifest:       manifest,
		Level:          datapb.SegmentLevel_L1,
	}
}

func TestScalarClusterInitMultiBatchVarCharCloneAndGlobalReservoir(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}

	// 1. Multi-batch StorageV2 & StorageV3 VarChar init: verifies strings.Clone avoids Arrow C buffer UAF across batches.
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
	for _, ver := range []int64{storage.StorageV2, storage.StorageV3} {
		t.Run(fmt.Sprintf("VarChar_V%d", ver), func(t *testing.T) {
			seg1 := writeTestScalarSegment(t, ctx, cm, cfg, ver, 10, 20, 30+ver, varcharSchema, 101, 512, 5000, func(r int) any {
				return fmt.Sprintf("tenant_%06d_payload", r)
			})
			seg2 := writeTestScalarSegment(t, ctx, cm, cfg, ver, 10, 20, 40+ver, varcharSchema, 101, 512, 5000, func(r int) any {
				return fmt.Sprintf("tenant_%06d_payload", 5000+r)
			})
			candPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 1, fmt.Sprintf("att_vc_%d", ver))
			req := &workerpb.AnalyzeRequest{
				TaskID:        101 + ver,
				CollectionID:  10,
				PartitionID:   20,
				FieldID:       101,
				FieldType:     schemapb.DataType_VarChar,
				Version:       1,
				StorageConfig: cfg,
				CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
					Scope:   scope,
					Version: 1,
					Path:    candPath,
				},
				ClusterGroupIdBegin: 1000,
				PreferSegmentRows:   2500,
				MaxActiveGroups:     64,
				Schema:              varcharSchema,
				Segments:            []*datapb.CompactionSegmentBinlogs{seg1, seg2},
			}
			pub, err := executeScalarClusterInit(ctx, cm, req)
			require.NoError(t, err)
			require.NotNil(t, pub)

			raw, err := cm.Read(ctx, pub.GetPath())
			require.NoError(t, err)
			snap, err := clusterutil.UnmarshalSnapshot(raw)
			require.NoError(t, err)
			ranges := snap.Metadata().GetScalar().GetRanges()
			require.Len(t, ranges, 4)
			for i := 1; i < len(ranges); i++ {
				low := ranges[i].GetLowerBound().GetStringData()
				require.True(t, strings.HasPrefix(low, "tenant_") && strings.HasSuffix(low, "_payload"), "corrupted range boundary %q", low)
				if i > 1 {
					require.Greater(t, low, ranges[i-1].GetLowerBound().GetStringData())
				}
			}
		})
	}

	// 2. Scope-wide single 65,536 reservoir across unequal disjoint segments:
	// Small segment: 30,000 rows in [0, 30,000); Large segment: 150,000 rows in [1,000,000, 1,150,000).
	// Total = 180,000 rows -> 2 groups (50th percentile = 90,000th row = ~1,060,000, NOT ~1,003,000 from equal per-segment caps!).
	intSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	smallSeg := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 51, intSchema, 101, 10000, 30000, func(r int) any {
		return int64(r)
	})
	largeSeg := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 52, intSchema, 101, 10000, 150000, func(r int) any {
		return int64(1_000_000 + r)
	})
	candPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 1, "att_unequal")
	unequalReq := &workerpb.AnalyzeRequest{
		TaskID:        202,
		CollectionID:  10,
		PartitionID:   20,
		FieldID:       101,
		FieldType:     schemapb.DataType_Int64,
		Version:       1,
		StorageConfig: cfg,
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope:   scope,
			Version: 1,
			Path:    candPath,
		},
		ClusterGroupIdBegin: 2000,
		PreferSegmentRows:   90000,
		MaxActiveGroups:     64,
		Schema:              intSchema,
		Segments:            []*datapb.CompactionSegmentBinlogs{smallSeg, largeSeg},
	}
	pub, err := executeScalarClusterInit(ctx, cm, unequalReq)
	require.NoError(t, err)
	require.NotNil(t, pub)
	raw, err := cm.Read(ctx, pub.GetPath())
	require.NoError(t, err)
	snap, err := clusterutil.UnmarshalSnapshot(raw)
	require.NoError(t, err)
	ranges := snap.Metadata().GetScalar().GetRanges()
	require.Len(t, ranges, 2)
	pivot := ranges[1].GetLowerBound().GetLongData()
	require.Greater(t, pivot, int64(1_045_000))
	require.Less(t, pivot, int64(1_075_000))
}

func TestClusterInitCMEKRejectionExplicitNullWithDefaultAndZeroCosineCentroid(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}

	schema := &schemapb.CollectionSchema{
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
				DefaultValue:    &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 999999}},
			},
		},
	}

	// 1. F1: CMEK-enabled ClusterStatsInit must fail closed on both vector and scalar paths.
	candVecPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 1, "att_cmek_v")
	vecReq := &workerpb.AnalyzeRequest{
		TaskID:        301,
		CollectionID:  10,
		PartitionID:   20,
		FieldID:       101,
		FieldType:     schemapb.DataType_FloatVector,
		Dim:           2,
		MetricType:    "COSINE",
		StorageConfig: cfg,
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{
			Scope: scope, Version: 1, Path: candVecPath,
		},
		ClusterGroupIdBegin: 1000,
	}
	at := NewAnalyzeTask(ctx, func() {}, vecReq, cm, NewTaskManager(ctx), &AnalyzeTaskInfo{}, &indexcgopb.StoragePluginContext{CollectionId: 10}, taskcommon.Resource{})
	require.ErrorIs(t, at.Execute(ctx), merr.ErrServiceUnimplemented)

	vecReqWithKV := &workerpb.AnalyzeRequest{
		TaskID:              302,
		Dim:                 2,
		MetricType:          "COSINE",
		FieldType:           schemapb.DataType_FloatVector,
		StorageConfig:       cfg,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candVecPath},
		ClusterGroupIdBegin: 1000,
		PluginContext:       []*commonpb.KeyValuePair{{Key: "ez_id", Value: "1"}},
	}
	_, _, err := buildInitialVectorClusterSnapshot(ctx, cm, vecReqWithKV, []float32{1, 0}, []int32{0}, 2)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	scalarReqWithKV := &workerpb.AnalyzeRequest{
		TaskID:              303,
		FieldType:           schemapb.DataType_Int64,
		StorageConfig:       cfg,
		Schema:              schema,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candVecPath},
		ClusterGroupIdBegin: 1000,
		PluginContext:       []*commonpb.KeyValuePair{{Key: "ez_id", Value: "1"}},
	}
	_, err = executeScalarClusterInit(ctx, cm, scalarReqWithKV)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	// 2. F19: Explicit NULL rows on a nullable column with DefaultValue=999999 must be skipped, NOT replaced by 999999.
	// Write 90% explicit NULLs and 10% values in [10, 20]. If NULLs were replaced by 999999, quantile split would be ~999999.
	segNulls := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 61, schema, 101, 200, 1000, func(r int) any {
		if r%10 == 0 {
			return int64(10 + (r/10)%10)
		}
		return nil
	})
	candNullPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 1, "att_null_def")
	nullDefReq := &workerpb.AnalyzeRequest{
		TaskID:              304,
		CollectionID:        10,
		PartitionID:         20,
		FieldID:             101,
		FieldType:           schemapb.DataType_Int64,
		Version:             1,
		StorageConfig:       cfg,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candNullPath},
		ClusterGroupIdBegin: 3000,
		PreferSegmentRows:   500,
		MaxActiveGroups:     64,
		Schema:              schema,
		Segments:            []*datapb.CompactionSegmentBinlogs{segNulls},
	}
	pub, err := executeScalarClusterInit(ctx, cm, nullDefReq)
	require.NoError(t, err)
	require.NotNil(t, pub)
	raw, err := cm.Read(ctx, pub.GetPath())
	require.NoError(t, err)
	snap, err := clusterutil.UnmarshalSnapshot(raw)
	require.NoError(t, err)
	ranges := snap.Metadata().GetScalar().GetRanges()
	require.Len(t, ranges, 2)
	pivot := ranges[1].GetLowerBound().GetLongData()
	require.GreaterOrEqual(t, pivot, int64(10))
	require.LessOrEqual(t, pivot, int64(20), "explicit NULL rows must not inject DefaultValue=999999 into quantile samples")

	// 3. F20: Zero-norm COSINE centroid is deterministically substituted with a canonical unit vector (||c||_2 == 1.0).
	candZeroCosPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 1, 1, "att_zero_cos")
	zeroCosReq := &workerpb.AnalyzeRequest{
		TaskID:              305,
		CollectionID:        10,
		PartitionID:         20,
		FieldID:             101,
		FieldType:           schemapb.DataType_FloatVector,
		Dim:                 2,
		MetricType:          "COSINE",
		StorageConfig:       cfg,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candZeroCosPath},
		ClusterGroupIdBegin: 4000,
		MaxActiveGroups:     64,
	}
	pubCos, centroidsFile, err := buildInitialVectorClusterSnapshot(
		ctx, cm, zeroCosReq, []float32{0, 0, 0, 0}, []int32{0, 1}, 2,
	)
	require.NoError(t, err)
	require.NotNil(t, pubCos)
	cBlob, err := cm.Read(ctx, centroidsFile)
	require.NoError(t, err)
	_, cRows, err := clusterparquet.ReadCentroidsAll(ctx, clusterparquet.NewBytesReaderAtSeeker(cBlob))
	require.NoError(t, err)
	require.Len(t, cRows, 2)
	for _, r := range cRows {
		normSq := float64(r.Centroid[0])*float64(r.Centroid[0]) + float64(r.Centroid[1])*float64(r.Centroid[1])
		require.InDelta(t, 1.0, normSq, 1e-6)
	}
}

func TestScalarClusterInitFiltersDeltalogsAndCollectionTTL(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	root := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101}

	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}

	// Segment 71: 1,000 rows with high CK values [1_000_000, 1_001_000) — ALL 1,000 rows deleted via Deltalogs!
	// Segment 72: 400 rows with low CK values [0, 400) — all live!
	// If deleted rows were included, totalRows would be 1,400 -> ceil(1400/200) = 7 groups and boundaries in [1_000_000, ...).
	// With Deltalogs filtered, live totalRows == 400 -> ceil(400/200) = 2 groups with pivot strictly inside [150, 250].
	segDeleted := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 71, schema, 101, 256, 1000, func(r int) any {
		return int64(1_000_000 + r)
	})
	delPKs := make([]storage.PrimaryKey, 1000)
	delTSs := make([]uint64, 1000)
	for r := 0; r < 1000; r++ {
		delPKs[r] = storage.NewInt64PrimaryKey(71*1_000_000 + int64(r))
		delTSs[r] = uint64(5000 + r)
	}
	deltaBlob, err := storage.NewDeleteCodec().Serialize(10, 20, 71, storage.NewDeleteData(delPKs, delTSs))
	require.NoError(t, err)
	deltaPath := metautil.BuildDeltaLogPath(root, 10, 20, 71, 710999)
	require.NoError(t, cm.Write(ctx, deltaPath, deltaBlob.Value))
	segDeleted.Deltalogs = []*datapb.FieldBinlog{{
		FieldID: 100,
		Binlogs: []*datapb.Binlog{{LogID: 710999, LogPath: deltaPath, EntriesNum: 1000}},
	}}

	segLive := writeTestScalarSegment(t, ctx, cm, cfg, storage.StorageV2, 10, 20, 72, schema, 101, 200, 400, func(r int) any {
		return int64(r)
	})

	candPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 401, 1, "att_del_partial")
	req := &workerpb.AnalyzeRequest{
		TaskID:              401,
		CollectionID:        10,
		PartitionID:         20,
		FieldID:             101,
		FieldType:           schemapb.DataType_Int64,
		Version:             1,
		StorageConfig:       cfg,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candPath},
		ClusterGroupIdBegin: 5000,
		PreferSegmentRows:   200,
		MaxActiveGroups:     64,
		Schema:              schema,
		Segments:            []*datapb.CompactionSegmentBinlogs{segDeleted, segLive},
	}
	pub, err := executeScalarClusterInit(ctx, cm, req)
	require.NoError(t, err)
	require.NotNil(t, pub)

	raw, err := cm.Read(ctx, pub.GetPath())
	require.NoError(t, err)
	snap, err := clusterutil.UnmarshalSnapshot(raw)
	require.NoError(t, err)
	ranges := snap.Metadata().GetScalar().GetRanges()
	require.Len(t, ranges, 2, "deleted segment rows must not inflate totalRows / targetGroups")
	pivot := ranges[1].GetLowerBound().GetLongData()
	require.GreaterOrEqual(t, pivot, int64(150))
	require.LessOrEqual(t, pivot, int64(250), "deleted rows must not skew quantile boundaries")

	// 2. 100% deleted input defers V=1 snapshot publication (returns nil, nil and writes no snapshot object).
	candAllDelPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 402, 1, "att_del_all")
	allDelReq := &workerpb.AnalyzeRequest{
		TaskID:              402,
		CollectionID:        10,
		PartitionID:         20,
		FieldID:             101,
		FieldType:           schemapb.DataType_Int64,
		Version:             1,
		StorageConfig:       cfg,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candAllDelPath},
		ClusterGroupIdBegin: 6000,
		PreferSegmentRows:   200,
		MaxActiveGroups:     64,
		Schema:              schema,
		Segments:            []*datapb.CompactionSegmentBinlogs{segDeleted},
	}
	pubAllDel, err := executeScalarClusterInit(ctx, cm, allDelReq)
	require.NoError(t, err)
	require.Nil(t, pubAllDel)
	exists, err := cm.Exist(ctx, candAllDelPath)
	require.NoError(t, err)
	require.False(t, exists)

	// 3. Collection TTL expiration of all rows also defers V=1 snapshot publication.
	candTTLPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 10, 20, "ch", 101, 403, 1, "att_ttl_all")
	ttlExpiredReq := &workerpb.AnalyzeRequest{
		TaskID:               403,
		CollectionID:         10,
		PartitionID:          20,
		FieldID:              101,
		FieldType:            schemapb.DataType_Int64,
		Version:              1,
		StorageConfig:        cfg,
		CandidateSnapshot:    &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candTTLPath},
		ClusterGroupIdBegin:  7000,
		PreferSegmentRows:    200,
		MaxActiveGroups:      64,
		CollectionTtlSeconds: 60,
		Schema:               schema,
		Segments:             []*datapb.CompactionSegmentBinlogs{segLive},
	}
	pubTTL, err := executeScalarClusterInit(ctx, cm, ttlExpiredReq)
	require.NoError(t, err)
	require.Nil(t, pubTTL)
}
