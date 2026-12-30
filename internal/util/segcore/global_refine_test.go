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

package segcore_test

import (
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	refinePKField     = 100
	refineVectorField = 101
	refineDim         = 64
)

type refineHit struct {
	id    int64
	score float32
}

// AsyncSearch normalizes distances before the metric-agnostic global merge
// (#53418). With one candidate per segment, only that merge can drop a hit.
func TestGlobalRefineScoreOrdering(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	root := t.TempDir()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(root)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	oldMmap := params.QueryNodeCfg.MmapDirPath.SwapTempValue(root)
	defer params.QueryNodeCfg.MmapDirPath.SwapTempValue(oldMmap)

	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(root))
	require.NoError(t, initcore.InitRemoteChunkManager(params))
	require.NoError(t, initcore.InitLocalArrowFileSystem(root))
	require.NoError(t, initcore.InitMmapManager(params, 1))
	require.NoError(t, initcore.InitTieredStorage(params))
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))

	// Query [1, 0, ...] against [1, 1, ...] and [2, 1, ...]. Squared L2
	// distances and inner products are both 1 and 2, with opposite winners.
	for i, tc := range []struct {
		metric string
		both   []refineHit
		winner refineHit
	}{
		{metric.L2, []refineHit{{10, -1}, {20, -2}}, refineHit{10, -1}},
		{metric.IP, []refineHit{{10, 1}, {20, 2}}, refineHit{20, 2}},
	} {
		t.Run(tc.metric, func(t *testing.T) {
			vec := &schemapb.FieldSchema{
				FieldID: refineVectorField, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: strconv.Itoa(refineDim)}},
			}
			schema := &schemapb.CollectionSchema{Name: "global_refine", Fields: []*schemapb.FieldSchema{
				{FieldID: common.RowIDField, Name: "RowID", DataType: schemapb.DataType_Int64},
				{FieldID: common.TimeStampField, Name: "Timestamp", DataType: schemapb.DataType_Int64},
				{FieldID: refinePKField, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				vec,
			}}
			// A refine-capable index is required for SelectRefineCandidates to truncate.
			indexInfo := &indexpb.IndexInfo{
				CollectionID: int64(i + 1), FieldID: refineVectorField,
				IndexID: 1, IndexName: "vec_idx", TypeParams: vec.GetTypeParams(),
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "HNSW_RABITQ"},
					{Key: common.MetricTypeKey, Value: tc.metric},
					{Key: common.LoadPriorityKey, Value: "HIGH"},
					{Key: common.MmapEnabledKey, Value: "false"},
					{Key: "refine", Value: "true"},
					{Key: "refine_type", Value: "fp32"},
				},
			}
			collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
				CollectionID: indexInfo.GetCollectionID(), Schema: schema,
				IndexMeta: segcore.ComposeCollectionIndexMeta(t.Context(), []*indexpb.IndexInfo{indexInfo}, schema),
			})
			require.NoError(t, err)
			t.Cleanup(collection.Release)

			a := newRefineSegment(t, cm, collection, indexInfo, 10, 1)
			b := newRefineSegment(t, cm, collection, indexInfo, 20, 2)

			// The refine budget is ceil(refine_topk_ratio * max(topk, ef)).
			info := &planpb.QueryInfo{Topk: 1, MetricType: tc.metric, SearchParams: `{"ef":1}`, RoundDecimal: -1}
			// Without global refinement, export both normalized scores unchanged.
			require.Equal(t, tc.both, searchRefineHits(t, collection, info, segcore.PrepareAll, a, b))

			info.SearchTopkRatio, info.RefineTopkRatio = 1, 1
			for _, mode := range []struct {
				name  string
				phase segcore.SearchPreparePhase
			}{
				{"combined", segcore.PrepareAll},
				{"split", segcore.SelectRefineCandidates},
			} {
				t.Run(mode.name, func(t *testing.T) {
					want := []refineHit{tc.winner}
					require.Equal(t, want, searchRefineHits(t, collection, info, mode.phase, a, b))
					require.Equal(t, want, searchRefineHits(t, collection, info, mode.phase, b, a))
				})
			}
		})
	}
}

func newRefineSegment(
	t *testing.T, cm storage.ChunkManager, collection *segcore.CCollection,
	indexInfo *indexpb.IndexInfo, pk int64, x float32,
) segcore.CSegment {
	t.Helper()
	const partitionID = 1
	segmentID := collection.ID()*100 + pk
	vector := make([]float32, refineDim)
	vector[0], vector[1] = x, 1
	data := &storage.InsertData{Data: map[int64]storage.FieldData{
		common.RowIDField:     &storage.Int64FieldData{Data: []int64{pk}},
		common.TimeStampField: &storage.Int64FieldData{Data: []int64{1}},
		refinePKField:         &storage.Int64FieldData{Data: []int64{pk}},
		refineVectorField:     &storage.FloatVectorFieldData{Data: vector, Dim: refineDim},
	}}
	binlogs, _, err := mock_segcore.SaveBinLogWithData(
		t.Context(), collection.ID(), partitionID, segmentID, data, collection.Schema(), cm)
	require.NoError(t, err)

	vec := typeutil.GetFieldByID(collection.Schema(), refineVectorField)
	index, err := mock_segcore.GenAndSaveIndexV2(
		collection.ID(), partitionID, segmentID, segmentID, vec, indexInfo, cm, 1)
	require.NoError(t, err)
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection: collection, SegmentID: segmentID, SegmentType: segcore.SegmentTypeSealed,
		LoadInfo: &querypb.SegmentLoadInfo{
			CollectionID: collection.ID(), PartitionID: partitionID, SegmentID: segmentID, NumOfRows: 1,
			BinlogPaths: binlogs, IndexInfos: []*querypb.FieldIndexInfo{index},
		},
	})
	require.NoError(t, err)
	t.Cleanup(segment.Release)
	require.NoError(t, segment.Load(t.Context()))
	return segment
}

func searchRefineHits(
	t *testing.T, collection *segcore.CCollection, info *planpb.QueryInfo,
	phase segcore.SearchPreparePhase, segments ...segcore.CSegment,
) []refineHit {
	t.Helper()
	plan, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{
		VectorAnns: &planpb.VectorANNS{
			VectorType: planpb.VectorType_FloatVector, FieldId: refineVectorField, PlaceholderTag: "$0", QueryInfo: info,
		},
	}})
	require.NoError(t, err)
	query := make([]float32, refineDim)
	query[0] = 1
	group, err := proto.Marshal(funcutil.Float32VectorsToPlaceholderGroup([][]float32{query}))
	require.NoError(t, err)
	req, err := segcore.NewSearchRequest(collection, &querypb.SearchRequest{Req: &internalpb.SearchRequest{
		SerializedExprPlan: plan, MetricType: info.GetMetricType(), MvccTimestamp: typeutil.MaxTimestamp,
	}}, group)
	require.NoError(t, err)
	defer req.Delete()

	results := make([]*segcore.SearchResult, 0, len(segments))
	for _, segment := range segments {
		result, err := segment.Search(t.Context(), req)
		require.NoError(t, err)
		defer result.Release()
		results = append(results, result)
	}
	prepare := func(batch []*segcore.SearchResult, stage segcore.SearchPreparePhase) {
		t.Helper()
		_, err := segcore.PrepareSearchResultsPhase(t.Context(), req.Plan(), req.PlaceholderGroup(),
			batch, []int64{1}, []int64{info.GetTopk()}, stage)
		require.NoError(t, err)
	}
	prepare(results, phase)
	var hits []refineHit
	for _, result := range results {
		if phase == segcore.SelectRefineCandidates {
			prepare([]*segcore.SearchResult{result}, segcore.FinishRefineSegment)
		}
		record, _, err := segcore.ExportSearchResultAsArrowRecordBatchWithInputPlan(t.Context(), result, req.Plan(), nil)
		require.NoError(t, err)
		defer record.Release()
		ids := record.Column(0).(*array.Int64)
		scores := record.Column(1).(*array.Float32)
		for i := 0; i < ids.Len(); i++ {
			hits = append(hits, refineHit{ids.Value(i), scores.Value(i)})
		}
	}
	return hits
}
