// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dql

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/search_agg"
	"github.com/milvus-io/milvus/internal/types"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type searchTaskReduceStream struct {
	chunks []*internalpb.SearchResults
}

func (s *searchTaskReduceStream) Recv() (*internalpb.SearchResults, error) {
	if len(s.chunks) == 0 {
		return nil, io.EOF
	}
	chunk := s.chunks[0]
	s.chunks = s.chunks[1:]
	return chunk, nil
}

func (*searchTaskReduceStream) Close() error {
	return nil
}

func (*searchTaskReduceStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, errors.New("not implemented")
}

func TestAppendFinalSearchChunkPreservesOrderAndAppliesOffset(t *testing.T) {
	output := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       2,
		Ids:        &schemapb.IDs{},
		Topks:      make([]int64, 2),
	}
	seenPerQuery := make([]int64, 2)
	chunks := []*schemapb.SearchResultData{
		{
			NumQueries: 2,
			TopK:       3,
			Topks:      []int64{3, 1},
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{10, 11, 12, 20}},
			}},
			Scores: []float32{-0.1, -0.2, -0.3, -1.0},
		},
		{
			NumQueries: 2,
			TopK:       3,
			Topks:      []int64{0, 2},
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{21, 22}},
			}},
			Scores: []float32{-1.1, -1.2},
		},
	}

	for _, chunk := range chunks {
		_, err := appendFinalSearchChunk(output, chunk, seenPerQuery, 1, 2, 2, newSearchScoreInfo(metric.L2, false), false, 0, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64())
		require.NoError(t, err)
	}

	require.Equal(t, []int64{11, 12, 21, 22}, output.GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.2, 0.3, 1.1, 1.2}, output.GetScores())
	require.Equal(t, []int64{2, 2}, output.GetTopks())
}

func TestAppendFinalSearchChunkRejectsMalformedShape(t *testing.T) {
	for _, invalid := range []string{"nq", "counts", "output_counts", "counters", "scores", "elements", "negative_count", "hit_count"} {
		t.Run(invalid, func(t *testing.T) {
			chunk := newFinalSearchChunk([]int64{10}, []float32{1}, "v1").ResultData
			output := &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{0}, Ids: &schemapb.IDs{}}
			seen := []int64{0}
			switch invalid {
			case "nq":
				chunk.NumQueries = 2
			case "counts":
				chunk.Topks = nil
			case "output_counts":
				output.Topks = nil
			case "counters":
				seen = nil
			case "scores":
				chunk.Scores = nil
			case "elements":
				chunk.ElementIndices = &schemapb.LongArray{}
			case "negative_count":
				chunk.Topks[0] = -1
			case "hit_count":
				chunk.Topks[0] = 2
			}
			_, err := appendFinalSearchChunk(output, chunk, seen, 0, 1, 1, newSearchScoreInfo(metric.IP, false), false, 0, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64())
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Empty(t, output.GetScores())
		})
	}
}

func TestSearchHitSingleInputValidatesAfterDecode(t *testing.T) {
	for _, encoded := range []bool{false, true} {
		t.Run(map[bool]string{false: "decoded", true: "encoded"}[encoded], func(t *testing.T) {
			input := newFinalSearchChunk([]int64{10}, []float32{9}, "v1")
			input.HitLocations = &internalpb.SearchHitLocations{SegmentIds: []int64{1}, SegmentOffsets: []int64{-1}}
			if encoded {
				blob, err := proto.Marshal(input.ResultData)
				require.NoError(t, err)
				input.SlicedBlob, input.ResultData = blob, nil
			}
			hits := queryclient.NewSearchHitMaterialization(&offsetTestReader{})
			_, err := reduceResults(t.Context(), []*internalpb.SearchResults{input}, 1, 1, 0, metric.IP,
				schemapb.DataType_Int64, &planpb.QueryInfo{}, false, false, 1, nil, false, hits)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.ErrorContains(t, err, "negative Search hit offset")
		})
	}
}

func TestSearchHitStreamChecksLaterChunks(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		t.Run(map[bool]string{false: "missing", true: "malformed"}[malformed], func(t *testing.T) {
			task := &SearchTask{physicalHits: queryclient.NewSearchHitMaterialization(&offsetTestReader{})}
			first := newFinalSearchChunk([]int64{10}, []float32{9}, "v1")
			first.HitLocations = &internalpb.SearchHitLocations{SegmentIds: []int64{1}, SegmentOffsets: []int64{3}, SourceIndices: []uint32{0}}
			last := newFinalSearchChunk([]int64{11}, []float32{8}, "v1")
			if malformed {
				last.HitLocations = &internalpb.SearchHitLocations{SegmentIds: []int64{2}}
			}
			stream := &searchTaskReduceStream{chunks: []*internalpb.SearchResults{first, last}}
			req := &internalpb.SearchRequest{Nq: 1, Topk: 2}
			result, _, err := task.consumeSearchResultStream(stream, req, newSearchScoreInfo(metric.IP, false), func(*internalpb.SearchResults) {})
			if malformed {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.ErrorContains(t, err, "Search hit location count")
				return
			}
			require.NoError(t, err)
			require.True(t, task.physicalHits.HasMissingLocations())
			_, err = task.physicalHits.Locations(result.Results)
			require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		})
	}
}

func TestSearchStreamInitialCapacityAcrossNQ(t *testing.T) {
	request := &internalpb.SearchRequest{Nq: 2, Topk: 4000}
	chunk := newFinalSearchChunk([]int64{7}, []float32{1}, "v1")
	chunk.ResultData.NumQueries, chunk.ResultData.Topks = 2, []int64{0, 1}
	chunk.ResultData.FieldsData = newFinalQueryChunk([]int64{7}, 1).FieldsData
	chunk.ResultData.GroupByFieldValues = newFinalQueryChunk([]int64{3}, 1).FieldsData
	chunk.ResultData.ElementIndices = &schemapb.LongArray{Data: []int64{9}}
	for _, tc := range []struct {
		factor float64
		want   int
	}{{1, 8000}, {0.5, 4000}, {0.1, 800}} {
		stream := &searchTaskReduceStream{chunks: []*internalpb.SearchResults{chunk}}
		result, _, err := (&SearchTask{preAllocFactor: tc.factor}).consumeSearchResultStream(stream, request, newSearchScoreInfo(metric.IP, false), func(*internalpb.SearchResults) {})
		require.NoError(t, err)
		data := result.Results
		require.Equal(t, []int64{7}, data.GetIds().GetIntId().GetData())
		require.Equal(t, tc.want, cap(data.Scores))
		require.Equal(t, tc.want, cap(data.FieldsData[0].GetScalars().GetLongData().Data))
		require.Equal(t, tc.want, cap(data.GroupByFieldValues[0].GetScalars().GetLongData().Data))
		require.Equal(t, tc.want, cap(data.GetElementIndices().Data))
	}
}

func TestConsumeResultStreamStopsAtLastVectorWindow(t *testing.T) {
	request := &internalpb.SearchRequest{Nq: 2, Topk: 3, Offset: 1}
	first := newFinalSearchChunk([]int64{10, 11, 20}, []float32{9, 8, 7}, "v1")
	first.ResultData.NumQueries, first.ResultData.Topks = 2, []int64{2, 1}
	last := newFinalSearchChunk([]int64{21, 22}, []float32{6, 5}, "v1")
	last.ResultData.NumQueries, last.ResultData.Topks = 2, []int64{0, 2}
	stream := &searchTaskReduceStream{chunks: []*internalpb.SearchResults{first, last, nil}}

	result, _, err := (&SearchTask{}).consumeSearchResultStream(stream, request, newSearchScoreInfo(metric.IP, false), func(*internalpb.SearchResults) {})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.Results.Topks)
	require.Equal(t, []int64{11, 21, 22}, result.Results.Ids.GetIntId().GetData())
	require.Len(t, stream.chunks, 1, "Proxy must not pull again to fill the exhausted first vector")
}

func TestSearchStreamGrowsForAcceptedHits(t *testing.T) {
	makeChunk := func(ids []int64, topks []int64) *internalpb.SearchResults {
		vectors := make([]float32, 0, 2*len(ids))
		for _, id := range ids {
			vectors = append(vectors, float32(id), -float32(id))
		}
		chunk := newFinalSearchChunk(ids, make([]float32, len(ids)), "v1")
		chunk.ResultData.NumQueries, chunk.ResultData.Topks = 2, topks
		chunk.ResultData.FieldsData = []*schemapb.FieldData{testFloatVectorFieldData("v", vectors, 2)}
		return chunk
	}
	first := makeChunk([]int64{1, 2, 3, 4, 5, 6, 7}, []int64{5, 2})
	last := makeChunk([]int64{8}, []int64{0, 1})
	for _, hybrid := range []bool{false, true} {
		t.Run(fmt.Sprintf("groupedHybrid=%t", hybrid), func(t *testing.T) {
			req := &internalpb.SearchRequest{Nq: 2, Topk: 3, Offset: 1}
			task := &SearchTask{SearchRequest: &internalpb.SearchRequest{IsAdvanced: hybrid}}
			stream := &searchTaskReduceStream{chunks: []*internalpb.SearchResults{first}}
			wantIDs, wantTopks, wantCap := []int64{2, 3, 7}, []int64{2, 1}, 3
			if hybrid {
				req.GroupByFieldId = 101
				stream.chunks = append(stream.chunks, last)
				wantIDs, wantTopks, wantCap = []int64{1, 2, 3, 4, 5, 6, 7, 8}, []int64{5, 3}, 14
			}
			result, _, err := task.consumeSearchResultStream(stream, req, newSearchScoreInfo(metric.IP, false), func(*internalpb.SearchResults) {})
			require.NoError(t, err)
			require.Equal(t, wantIDs, result.Results.Ids.GetIntId().Data)
			require.Equal(t, wantTopks, result.Results.Topks)
			var want []float32
			for _, id := range wantIDs {
				want = append(want, float32(id), -float32(id))
			}
			got := result.Results.FieldsData[0].GetVectors().GetFloatVector().Data
			require.Equal(t, want, got)
			require.Equal(t, wantCap*2, cap(got))
		})
	}
}

func BenchmarkConsumeSearchResultStreamFloatVector(b *testing.B) {
	const nq, topK, dim, chunkRows = 8, 2048, 1536, 42
	req := &internalpb.SearchRequest{Nq: nq, Topk: topK}
	for _, hits := range []int{1, topK} {
		ids := make([]int64, nq*hits)
		vectors := make([]float32, len(ids)*dim)
		for i := range ids {
			ids[i] = int64(i)
		}
		for i := range vectors {
			vectors[i] = float32(i % 8191)
		}
		var chunks []*internalpb.SearchResults
		for start := 0; start < len(ids); start += chunkRows {
			end := min(start+chunkRows, len(ids))
			chunk := newFinalSearchChunk(ids[start:end], make([]float32, end-start), "v1")
			chunk.ResultData.NumQueries, chunk.ResultData.Topks = nq, make([]int64, nq)
			for row := start; row < end; row++ {
				chunk.ResultData.Topks[row/hits]++
			}
			chunk.ResultData.FieldsData = []*schemapb.FieldData{testFloatVectorFieldData("v", vectors[start*dim:end*dim], dim)}
			chunks = append(chunks, chunk)
		}
		for _, factor := range []float64{0, 0.0625, 0.1, 0.5, 1} {
			b.Run(fmt.Sprintf("hitsPerQuery=%d/factor=%g", hits, factor), func(b *testing.B) {
				task := &SearchTask{SearchRequest: req, preAllocFactor: factor}
				var result *milvuspb.SearchResults
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var err error
					result, _, err = task.consumeSearchResultStream(&searchTaskReduceStream{chunks: chunks}, req, newSearchScoreInfo(metric.IP, false), func(*internalpb.SearchResults) {})
					if err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				require.True(b, slices.Equal(ids, result.Results.Ids.GetIntId().Data))
				require.True(b, slices.Equal(vectors, result.Results.FieldsData[0].GetVectors().GetFloatVector().Data))
				for _, count := range result.Results.Topks {
					require.EqualValues(b, hits, count)
				}
			})
		}
	}
}

func TestConsumeResultStreamPreservesOrderByCandidateWindow(t *testing.T) {
	task := &SearchTask{
		SearchRequest: &internalpb.SearchRequest{Nq: 1, Topk: 3, Offset: 1},
		orderByFields: []OrderByField{{FieldName: "price"}},
	}
	stream := &searchTaskReduceStream{chunks: []*internalpb.SearchResults{
		{
			Status:     merr.Success(),
			MetricType: metric.L2,
			ResultData: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       2,
				Topks:      []int64{2},
				Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 11}},
				}},
				Scores: []float32{-0.1, -0.2},
			},
		},
		{
			Status:     merr.Success(),
			MetricType: metric.L2,
			ResultData: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				Topks:      []int64{1},
				Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{12}},
				}},
				Scores: []float32{-0.3},
			},
		},
	}}

	result, scoreInfo, err := task.consumeSearchResultStream(stream, task.SearchRequest, newSearchScoreInfo(metric.L2, false), func(*internalpb.SearchResults) {})
	require.NoError(t, err)
	require.Equal(t, newSearchScoreInfo(metric.L2, false), scoreInfo)
	require.Equal(t, []int64{10, 11, 12}, result.GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.1, 0.2, 0.3}, result.GetResults().GetScores())
	require.Equal(t, []int64{3}, result.GetResults().GetTopks())
}

func TestConsumeSearchResultStreamScoreInfo(t *testing.T) {
	for _, rewritten := range []bool{false, true} {
		t.Run(fmt.Sprintf("rewritten=%t", rewritten), func(t *testing.T) {
			chunk := newFinalSearchChunk([]int64{10, 11}, []float32{-0.1, -0.2}, "v1")
			chunk.MetricType = metric.L2
			stream := &searchTaskReduceStream{chunks: []*internalpb.SearchResults{chunk}}
			request := &internalpb.SearchRequest{Nq: 1, Topk: 2}
			result, info, err := (&SearchTask{}).consumeSearchResultStream(stream, request,
				newSearchScoreInfo("", rewritten), func(*internalpb.SearchResults) {})
			require.NoError(t, err)
			require.Equal(t, searchScoreInfo{MetricType: metric.L2, Rewritten: rewritten, LargerIsBetter: rewritten}, info)
			expected := []float32{0.1, 0.2}
			if rewritten {
				expected = []float32{-0.1, -0.2}
			}
			require.Equal(t, expected, result.GetResults().GetScores())
			require.Equal(t, []int64{10, 11}, result.GetResults().GetIds().GetIntId().GetData())
		})
	}
}

func TestSearchTaskFillResultSkipsTopksInsufficientForSearchAggregation(t *testing.T) {
	aggCtx, err := search_agg.NewContext(1, []search_agg.LevelContext{{OwnFieldIDs: []int64{101}, Size: 1}}, nil, nil)
	require.NoError(t, err)
	task := &SearchTask{
		SearchRequest: &internalpb.SearchRequest{Topk: 10},
		result: &milvuspb.SearchResults{
			Results: &schemapb.SearchResultData{
				Topks:    []int64{0},
				AggTopks: []int64{1},
			},
		},
		aggCtx: aggCtx,
	}

	task.fillResult()

	require.False(t, task.resultSizeInsufficient)
}

func TestSearchTaskPreExecuteTextRequiresStorageV3(t *testing.T) {
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "false")
	t.Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
	})

	const (
		dbName         = "db"
		collectionName = "text_collection"
		collectionID   = int64(100)
	)
	schema := mustNewSchemaInfo(newTextSchemaForStorageV3Test(collectionName))
	cache := newTestCache()
	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)

	task := &SearchTask{
		baseTask:      baseTask{MetaCache: cache},
		ctx:           context.Background(),
		SearchRequest: &internalpb.SearchRequest{},
		request: &milvuspb.SearchRequest{
			DbName:         dbName,
			CollectionName: collectionName,
		},
	}
	require.NoError(t, task.OnEnqueue())

	err := task.PreExecute(context.Background())
	assert.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "TEXT field requires StorageV3")
}

func TestSearchTaskPreExecuteUsesTimezoneForTimestamptzFilter(t *testing.T) {
	for _, tc := range []struct{ name, requestTZ, collectionTZ, want string }{
		{"request_overrides_collection", "Asia/Shanghai", "America/New_York", "Asia/Shanghai"},
		{"collection_default", "", "America/New_York", "America/New_York"},
		{"utc_default", "", "", "UTC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey(tc.name, t, func() {
				const (
					dbName         = "db"
					collectionName = "timestamptz_collection"
					collectionID   = int64(100)
				)
				schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
					Name: collectionName,
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: testInt64Field, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{
							FieldID:  101,
							Name:     testFloatVecField,
							DataType: schemapb.DataType_FloatVector,
							TypeParams: []*commonpb.KeyValuePair{
								{Key: common.DimKey, Value: strconv.Itoa(testVecDim)},
							},
						},
						{FieldID: 102, Name: "ts", DataType: schemapb.DataType_Timestamptz},
					},
				})

				mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
				mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{
					Schema:           schema,
					UpdateTimestamp:  100,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Properties:       []*commonpb.KeyValuePair{{Key: common.TimezoneKey, Value: tc.collectionTZ}},
				}, nil)
				mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
				mockTest(t, isIgnoreGrowing, false, nil)
				mockTest(t, (*SearchTask).checkNq, int64(1), nil)

				searchParams := append([]*commonpb.KeyValuePair{}, getValidSearchParams()...)
				searchParams = append(searchParams, &commonpb.KeyValuePair{
					Key:   common.TimezoneKey,
					Value: tc.requestTZ,
				})
				task := &SearchTask{
					baseTask:      baseTask{MetaCache: newTestCache()},
					Condition:     NewTaskCondition(context.Background()),
					SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Search}},
					ctx:           context.Background(),
					request: &milvuspb.SearchRequest{
						DbName:         dbName,
						CollectionName: collectionName,
						Nq:             1,
						Dsl:            "ts > ISO '2025-01-01T00:00:00'",
						SearchParams:   searchParams,
					},
					result: &milvuspb.SearchResults{Status: merr.Success()},
				}

				err := task.PreExecute(context.Background())
				assert.NoError(t, err)
				assert.Equal(t, tc.want, task.resolvedTimezoneStr)
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
				require.Empty(t, plan.GetPlanOptions().GetResolvedTimezone())
				rangeExpr := plan.GetVectorAnns().GetPredicates().GetUnaryRangeExpr()
				require.NotNil(t, rangeExpr)
				shanghai, err := time.LoadLocation(tc.want)
				require.NoError(t, err)
				assert.Equal(t, time.Date(2025, 1, 1, 0, 0, 0, 0, shanghai).UnixMicro(), rangeExpr.GetValue().GetInt64Val())
			})
		})
	}
}

func TestSearchTask_PostExecute(t *testing.T) {
	var err error
	ctx := context.TODO()

	cache := newTestCache()
	schemaByColl := make(map[string]*schemaInfo)
	mockTestTo(t, (*metacache.MetaCache).GetCollectionID, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (int64, error) {
		if _, ok := schemaByColl[collName]; !ok {
			return 0, errors.New("collection not found")
		}
		return UniqueID(1000), nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionSchema, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (*schemaInfo, error) {
		si, ok := schemaByColl[collName]
		if !ok {
			return nil, errors.New("collection not found")
		}
		return si, nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionInfo, func(_ *metacache.MetaCache, _ context.Context, _, collName string, _ int64) (*collectionInfo, error) {
		return &collectionInfo{CollID: 1000, Schema: schemaByColl[collName]}, nil
	})
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": 1}, nil)

	registerColl := func(collName string, schema *schemapb.CollectionSchema) {
		schemaByColl[collName] = mustNewSchemaInfo(schema)
	}

	getSearchTask := func(t *testing.T, collName string) *SearchTask {
		task := &SearchTask{
			baseTask:       baseTask{MetaCache: cache},
			ctx:            ctx,
			collectionName: collName,
			SearchRequest: &internalpb.SearchRequest{
				IsTopkReduce: true,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
				SearchParams:   getBaseSearchParams(),
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}
	t.Run("Test empty result", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))
		qt := getSearchTask(t, collName)
		err = qt.PreExecute(ctx)
		assert.NoError(t, err)

		assert.NotNil(t, qt.resultBuf)
		qt.resultBuf.Insert(&internalpb.SearchResults{})
		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, qt.result.GetStatus().GetErrorCode(), commonpb.ErrorCode_Success)
		assert.Equal(t, qt.resultSizeInsufficient, true)
		assert.Equal(t, qt.isTopkReduce, false)
	})

	t.Run("canceled before reduce", func(t *testing.T) {
		task := getSearchTask(t, "collection")
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		task.ctx = canceledCtx
		require.ErrorIs(t, task.PostExecute(ctx), context.Canceled)
	})

	t.Run("result metadata and timestamp formatting", func(t *testing.T) {
		const name = "test_result_metadata"
		registerColl(name, createColl(t, name, nil))
		task := getSearchTask(t, name)
		task.request.UseDefaultConsistency = true
		require.NoError(t, task.PreExecute(ctx))
		task.resultBuf.Insert(&internalpb.SearchResults{IsTopkReduce: true, IsRecallEvaluation: true})
		task.request.SearchParams = append(task.request.SearchParams, &commonpb.KeyValuePair{Key: TimefieldsKey, Value: "year"})
		require.NoError(t, task.PostExecute(ctx))
		require.True(t, task.isTopkReduce)
		require.True(t, task.isRecallEvaluation)
	})

	t.Run("test search iterator v2", func(t *testing.T) {
		const (
			kRows  = 10
			kToken = "test-token"
		)

		collName := "test_collection_search_iterator_v2" + funcutil.GenRandomStr()
		collSchema := createColl(t, collName, nil)
		registerColl(collName, collSchema)

		createIteratorSearchTask := func(t *testing.T, metricType string, rows int) *SearchTask {
			ids := make([]int64, rows)
			for i := range ids {
				ids[i] = int64(i)
			}
			resultIDs := &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{
						Data: ids,
					},
				},
			}
			scores := make([]float32, rows)
			// proxy needs to reverse the score for negatively related metrics
			for i := range scores {
				if metric.PositivelyRelated(metricType) {
					scores[i] = float32(len(scores) - i)
				} else {
					scores[i] = -float32(i + 1)
				}
			}
			resultData := &schemapb.SearchResultData{
				Ids:        resultIDs,
				Scores:     scores,
				NumQueries: 1,
				Topks:      []int64{int64(rows)},
			}

			qt := &SearchTask{
				baseTask: baseTask{MetaCache: cache},
				ctx:      ctx,
				SearchRequest: &internalpb.SearchRequest{
					Base: &commonpb.MsgBase{
						MsgType:  commonpb.MsgType_Search,
						SourceID: paramtable.GetNodeID(),
					},
					Nq: 1,
				},
				schema: mustNewSchemaInfo(collSchema),
				request: &milvuspb.SearchRequest{
					CollectionName: collName,
				},
				queryInfos: []*planpb.QueryInfo{{
					SearchIteratorV2Info: &planpb.SearchIteratorV2Info{
						Token:     kToken,
						BatchSize: 1,
					},
				}},
				result: &milvuspb.SearchResults{
					Results: resultData,
				},
				resultBuf:  typeutil.NewConcurrentSet[*internalpb.SearchResults](),
				tr:         timerecord.NewTimeRecorder("search"),
				isIterator: true,
			}
			bytes, err := proto.Marshal(resultData)
			assert.NoError(t, err)
			qt.resultBuf.Insert(&internalpb.SearchResults{
				MetricType: metricType,
				SlicedBlob: bytes,
			})
			return qt
		}

		t.Run("test search iterator v2", func(t *testing.T) {
			metrics := []string{metric.L2, metric.IP, metric.COSINE, metric.BM25}
			for _, metricType := range metrics {
				qt := createIteratorSearchTask(t, metricType, kRows)
				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, kToken, qt.result.Results.SearchIteratorV2Results.Token)
				bound, pkType, hasPK, pkBytes, elemIdx, ok := decodeSearchIterCursor(qt.result.Results.SearchIteratorV2Results.Cursor)
				assert.True(t, ok)
				assert.True(t, hasPK)
				assert.Equal(t, schemapb.DataType_Int64, pkType)
				assert.Equal(t, int64ToBigEndianBytes(int64(kRows-1)), pkBytes)
				assert.Nil(t, elemIdx)
				if metric.PositivelyRelated(metricType) {
					assert.Equal(t, float32(1), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(1), bound)
				} else {
					assert.Equal(t, float32(kRows), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(kRows), bound)
				}
			}
		})

		t.Run("test search iterator v2 with empty result", func(t *testing.T) {
			metrics := []string{metric.L2, metric.IP, metric.COSINE, metric.BM25}
			for _, metricType := range metrics {
				qt := createIteratorSearchTask(t, metricType, 0)
				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, kToken, qt.result.Results.SearchIteratorV2Results.Token)
				bound, _, hasPK, pkBytes, elemIdx, ok := decodeSearchIterCursor(qt.result.Results.SearchIteratorV2Results.Cursor)
				assert.True(t, ok)
				assert.False(t, hasPK)
				assert.Nil(t, pkBytes)
				assert.Nil(t, elemIdx)
				if metric.PositivelyRelated(metricType) {
					assert.Equal(t, float32(math.MaxFloat32), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(math.MaxFloat32), bound)
				} else {
					assert.Equal(t, float32(-math.MaxFloat32), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(-math.MaxFloat32), bound)
				}
			}
		})

		t.Run("test search iterator v2 with empty result and incoming last bound", func(t *testing.T) {
			metrics := []string{metric.L2, metric.IP, metric.COSINE, metric.BM25}
			kLastBound := float32(10)
			for _, metricType := range metrics {
				qt := createIteratorSearchTask(t, metricType, 0)
				qt.queryInfos[0].SearchIteratorV2Info.LastBound = &kLastBound
				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, kToken, qt.result.Results.SearchIteratorV2Results.Token)
				bound, _, hasPK, pkBytes, elemIdx, ok := decodeSearchIterCursor(qt.result.Results.SearchIteratorV2Results.Cursor)
				assert.True(t, ok)
				assert.False(t, hasPK)
				assert.Nil(t, pkBytes)
				assert.Nil(t, elemIdx)
				assert.Equal(t, kLastBound, qt.result.Results.SearchIteratorV2Results.LastBound)
				assert.Equal(t, kLastBound, bound)
			}
		})

		t.Run("test search iterator v2 preserves unrounded boundary score with round_decimal", func(t *testing.T) {
			for _, metricType := range []string{metric.L2, metric.COSINE} {
				qt := createIteratorSearchTask(t, metricType, 2)
				qt.queryInfos[0].RoundDecimal = 0
				rawScores := []float32{-1.15, -1.25}
				expectedRounded := []float32{1, 1}
				if metric.PositivelyRelated(metricType) {
					rawScores = []float32{2.35, 1.25}
					expectedRounded = []float32{2, 1}
				}
				resultData := &schemapb.SearchResultData{
					Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 20}}}},
					Scores:     rawScores,
					NumQueries: 1,
					Topks:      []int64{2},
				}
				blob, err := proto.Marshal(resultData)
				assert.NoError(t, err)
				qt.resultBuf = typeutil.NewConcurrentSet[*internalpb.SearchResults]()
				qt.resultBuf.Insert(&internalpb.SearchResults{MetricType: metricType, SlicedBlob: blob})

				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, expectedRounded, qt.result.GetResults().GetScores())
				iterRes := qt.result.GetResults().GetSearchIteratorV2Results()
				assert.Equal(t, float32(1.25), iterRes.GetLastBound())
				bound, _, hasPK, pkBytes, _, ok := decodeSearchIterCursor(iterRes.GetCursor())
				assert.True(t, ok)
				assert.True(t, hasPK)
				assert.Equal(t, float32(1.25), bound)
				assert.Equal(t, int64ToBigEndianBytes(20), pkBytes)
			}
		})
	})

	getSearchTaskWithRerank := func(t *testing.T, collName string, funcInput string) *SearchTask {
		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{funcInput},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}
		task := &SearchTask{
			baseTask:       baseTask{MetaCache: cache},
			ctx:            ctx,
			collectionName: collName,
			SearchRequest: &internalpb.SearchRequest{
				IsTopkReduce: true,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
				SearchParams:   getBaseSearchParams(),
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{functionSchema},
				},
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	t.Run("Test empty result with rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getSearchTaskWithRerank(t, collName, testFloatField)
		err = qt.PreExecute(ctx)
		assert.NoError(t, err)

		assert.NotNil(t, qt.resultBuf)
		qt.resultBuf.Insert(&internalpb.SearchResults{})
		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, qt.resultSizeInsufficient, true)
		assert.Equal(t, qt.isTopkReduce, false)
	})

	t.Run("Test search rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result_with_rerank" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getSearchTaskWithRerank(t, collName, testFloatField)
		err = qt.PreExecute(ctx)
		assert.NoError(t, err)

		assert.NotNil(t, qt.resultBuf)
		qt.resultBuf.Insert(genTestSearchResultData(1, 10, schemapb.DataType_Float, testFloatField, fieldNameId[testFloatField], false))
		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, []int64{10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, []int64{9, 8, 7, 6, 5, 4, 3, 2, 1, 0}, qt.result.Results.Ids.GetIntId().Data)
	})

	t.Run("Test search function chain limit rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_function_chain_rerank" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getSearchTask(t, collName)
		qt.request.FunctionChains = []*schemapb.FunctionChain{l2LimitFunctionChain(3)}
		err = qt.PreExecute(ctx)
		assert.NoError(t, err)

		assert.NotNil(t, qt.resultBuf)
		qt.resultBuf.Insert(genTestSearchResultData(1, 10, schemapb.DataType_Float, testFloatField, fieldNameId[testFloatField], false))
		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, []int64{3}, qt.result.Results.Topks)
		assert.Equal(t, int64(3), qt.result.Results.TopK)
		assert.Len(t, qt.result.Results.Scores, 3)
		assert.Len(t, qt.result.Results.Ids.GetIntId().Data, 3)
	})

	getHybridSearchTaskWithRerank := func(t *testing.T, collName string, funcInput string, data [][]string) *SearchTask {
		subReqs := []*milvuspb.SubSearchRequest{}
		for _, item := range data {
			placeholderValue := &commonpb.PlaceholderValue{
				Tag:    "$0",
				Type:   commonpb.PlaceholderType_VarChar,
				Values: lo.Map(item, func(str string, _ int) []byte { return []byte(str) }),
			}
			holder := &commonpb.PlaceholderGroup{
				Placeholders: []*commonpb.PlaceholderValue{placeholderValue},
			}
			holderByte, _ := proto.Marshal(holder)
			subReq := &milvuspb.SubSearchRequest{
				PlaceholderGroup: holderByte,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: testFloatVecField},
					{Key: TopKKey, Value: "10"},
				},
				Nq: int64(len(item)),
			}
			subReqs = append(subReqs, subReq)
		}
		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{funcInput},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}
		task := &SearchTask{
			baseTask:       baseTask{MetaCache: cache},
			ctx:            ctx,
			collectionName: collName,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				SubReqs:        subReqs,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{functionSchema},
				},
				OutputFields: []string{testInt32Field},
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	t.Run("Test hybridsearch all empty result with rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence"}, {"sentence"}})
		err = qt.PreExecute(ctx)
		assert.NoError(t, err)
		assert.NotNil(t, qt.resultBuf)
		qt.resultBuf.Insert(&internalpb.SearchResults{})
		qt.resultBuf.Insert(&internalpb.SearchResults{})
		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("Test hybridsearch search rerank with empty", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_hybridsearch_rerank_with_empty" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence", "sentence"}, {"sentence", "sentence"}})
		err = qt.PreExecute(ctx)
		assert.Equal(t, qt.Nq, int64(2))
		assert.NoError(t, err)
		assert.NotNil(t, qt.resultBuf)
		// All data are from the same subsearch
		qt.resultBuf.Insert(genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true))
		qt.resultBuf.Insert(genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true))
		// rerank inputs
		f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Float, testFloatField, 20)
		f1.FieldId = fieldNameId[testFloatField]
		// search output field
		f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int32, testInt32Field, 20)
		f2.FieldId = fieldNameId[testInt32Field]
		// pk
		f3 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, 20)
		f3.FieldId = fieldNameId[testInt64Field]

		mocker := mockTest(t, (*requeryOperator).requery, &milvuspb.QueryResults{
			FieldsData: []*schemapb.FieldData{f1, f2, f3},
		}, segcore.StorageCost{}, nil)
		defer mocker.UnPatch()

		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, []int64{10, 10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, int64(2), qt.result.Results.NumQueries)
		assert.Equal(t, []int64{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, qt.result.Results.Ids.GetIntId().Data)
		assert.Equal(t, testInt32Field, qt.result.Results.FieldsData[0].FieldName)
	})

	t.Run("Test hybridsearch search rerank ", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_hybridsearch_result_with_rerank" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence", "sentence"}, {"sentence", "sentence"}})
		err = qt.PreExecute(ctx)
		assert.Equal(t, qt.Nq, int64(2))
		assert.NoError(t, err)
		assert.NotNil(t, qt.resultBuf)
		data1 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true)
		data1.SubResults[0].ReqIndex = 0
		data2 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true)
		data1.SubResults[0].ReqIndex = 2
		qt.resultBuf.Insert(data2)

		// rerank inputs
		f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Float, testFloatField, 20)
		f1.FieldId = fieldNameId[testFloatField]
		// search output field
		f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int32, testInt32Field, 20)
		f2.FieldId = fieldNameId[testInt32Field]
		// pk
		f3 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, 20)
		f3.FieldId = fieldNameId[testInt64Field]

		mocker := mockTest(t, (*requeryOperator).requery, &milvuspb.QueryResults{
			FieldsData: []*schemapb.FieldData{f1, f2, f3},
		}, segcore.StorageCost{}, nil)
		defer mocker.UnPatch()

		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, []int64{10, 10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, int64(2), qt.result.Results.NumQueries)
		assert.Equal(t, []int64{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, qt.result.Results.Ids.GetIntId().Data)
		assert.Equal(t, testInt32Field, qt.result.Results.FieldsData[0].FieldName)
	})

	// rrf/weigted rank
	t.Run("Test rank function", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_rank_function" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence", "sentence"}, {"sentence", "sentence"}})
		qt.request.FunctionScore = nil
		qt.request.SearchParams = []*commonpb.KeyValuePair{{Key: "limit", Value: "10"}}
		qt.request.OutputFields = []string{"*"}
		err = qt.PreExecute(ctx)
		assert.NoError(t, err)
		data1 := genTestSearchResultData(2, 10, schemapb.DataType_Int32, testInt32Field, fieldNameId[testInt32Field], true)
		data1.SubResults[0].ReqIndex = 0
		data2 := genTestSearchResultData(2, 10, schemapb.DataType_Int32, testInt32Field, fieldNameId[testInt32Field], true)
		data1.SubResults[0].ReqIndex = 2
		qt.resultBuf.Insert(data2)

		f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int32, testInt32Field, 20)
		f1.FieldId = fieldNameId[testInt32Field]
		f2 := testutils.GenerateVectorFieldData(schemapb.DataType_FloatVector, testFloatVecField, 20, testVecDim)
		f2.FieldId = fieldNameId[testFloatVecField]
		f3 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, 20)
		f3.FieldId = fieldNameId[testInt64Field]
		f4 := testutils.GenerateScalarFieldData(schemapb.DataType_Float, testFloatField, 20)
		f4.FieldId = fieldNameId[testFloatField]
		mocker := mockTest(t, (*requeryOperator).requery, &milvuspb.QueryResults{
			FieldsData: []*schemapb.FieldData{f1, f2, f3, f4},
		}, segcore.StorageCost{}, nil)
		defer mocker.UnPatch()

		err := qt.PostExecute(context.TODO())
		assert.NoError(t, err)
		assert.Equal(t, []int64{10, 10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, int64(2), qt.result.Results.NumQueries)
		assert.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, qt.result.Results.Ids.GetIntId().Data)
		for _, field := range qt.result.Results.FieldsData {
			switch field.FieldName {
			case testInt32Field:
				assert.True(t, len(field.GetScalars().GetIntData().Data) != 0)
			case testBoolField:
				assert.True(t, len(field.GetScalars().GetBoolData().Data) != 0)
			case testFloatField:
				assert.True(t, len(field.GetScalars().GetFloatData().Data) != 0)
			case testFloatVecField:
				assert.True(t, len(field.GetVectors().GetFloatVector().Data) != 0)
			case testInt64Field:
				assert.True(t, len(field.GetScalars().GetLongData().Data) != 0)
			}
		}
	})
}

func createCollWithFields(t *testing.T, collName string, rc types.MixCoordClient) (*schemapb.CollectionSchema, map[string]int64) {
	fieldName2Types := map[string]schemapb.DataType{
		testInt64Field:    schemapb.DataType_Int64,
		testFloatField:    schemapb.DataType_Float,
		testFloatVecField: schemapb.DataType_FloatVector,
		testInt32Field:    schemapb.DataType_Int32,
		testBoolField:     schemapb.DataType_Bool,
	}
	schema := constructCollectionSchemaByDataType(collName, fieldName2Types, testInt64Field, true)
	return schema, fieldNameIDMap(schema)
}

func createColl(t *testing.T, name string, rc types.MixCoordClient) *schemapb.CollectionSchema {
	return constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, name)
}

func fieldNameIDMap(schema *schemapb.CollectionSchema) map[string]int64 {
	fieldNameId := make(map[string]int64)
	for _, field := range schema.Fields {
		fieldNameId[field.Name] = field.FieldID
	}
	return fieldNameId
}

func getBaseSearchParams() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{
			Key:   AnnsFieldKey,
			Value: testFloatVecField,
		},
		{
			Key:   TopKKey,
			Value: "10",
		},
		{
			Key:   "analyzer_name",
			Value: "test_analyzer",
		}, // invalid analyzer
	}
}

func getValidSearchParams() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{
			Key:   AnnsFieldKey,
			Value: testFloatVecField,
		},
		{
			Key:   TopKKey,
			Value: "10",
		},
		{
			Key:   common.MetricTypeKey,
			Value: metric.L2,
		},
		{
			Key:   ParamsKey,
			Value: `{"nprobe": 10}`,
		},
		{
			Key:   RoundDecimalKey,
			Value: "-1",
		},
		{
			Key:   IgnoreGrowingKey,
			Value: "false",
		},
	}
}

func resetSearchParamsValue(kvs []*commonpb.KeyValuePair, keyName string, newVal string) {
	for _, kv := range kvs {
		if kv.GetKey() == keyName {
			kv.Value = newVal
		}
	}
}

func getInvalidSearchParams(invalidName string) []*commonpb.KeyValuePair {
	kvs := getValidSearchParams()
	for _, kv := range kvs {
		if kv.GetKey() == invalidName {
			kv.Value = "invalid"
		}
	}
	return kvs
}

func TestSearchTask_PreExecute(t *testing.T) {
	var err error
	ctx := context.TODO()
	cache := newTestCache()
	schemaByColl := make(map[string]*schemaInfo)
	mockTestTo(t, (*metacache.MetaCache).GetCollectionID, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (int64, error) {
		if _, ok := schemaByColl[collName]; !ok {
			return 0, errors.New("collection not found")
		}
		return UniqueID(1000), nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionSchema, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (*schemaInfo, error) {
		si, ok := schemaByColl[collName]
		if !ok {
			return nil, errors.New("collection not found")
		}
		return si, nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionInfo, func(_ *metacache.MetaCache, _ context.Context, _, collName string, _ int64) (*collectionInfo, error) {
		return &collectionInfo{CollID: 1000, Schema: schemaByColl[collName], UpdateTimestamp: 999}, nil
	})
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": 1}, nil)

	registerColl := func(collName string, schema *schemapb.CollectionSchema) {
		schemaByColl[collName] = mustNewSchemaInfo(schema)
	}

	getSearchTask := func(t *testing.T, collName string) *SearchTask {
		task := &SearchTask{
			baseTask:       baseTask{MetaCache: cache},
			ctx:            ctx,
			collectionName: collName,
			SearchRequest:  &internalpb.SearchRequest{},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}

	getSearchTaskWithNq := func(t *testing.T, collName string, nq int64) *SearchTask {
		task := &SearchTask{
			baseTask:       baseTask{MetaCache: cache},
			ctx:            ctx,
			collectionName: collName,
			SearchRequest:  &internalpb.SearchRequest{},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             nq,
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}

	getSearchTaskWithRerank := func(t *testing.T, collName string, funcInput string) *SearchTask {
		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{funcInput},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}
		task := &SearchTask{
			baseTask:       baseTask{MetaCache: cache},
			ctx:            ctx,
			collectionName: collName,
			SearchRequest:  &internalpb.SearchRequest{},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
				SubReqs:        []*milvuspb.SubSearchRequest{},
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{functionSchema},
				},
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}

	t.Run("reject aggregate projection", func(t *testing.T) {
		const name = "test_aggregate_projection"
		registerColl(name, createColl(t, name, nil))
		task := getSearchTask(t, name)
		task.request.OutputFields = []string{"count(*)"}
		require.ErrorContains(t, task.PreExecute(ctx), "aggregates are not supported")
	})

	t.Run("reject excess subrequests", func(t *testing.T) {
		const name = "test_subrequest_limit"
		registerColl(name, createColl(t, name, nil))
		task := getSearchTask(t, name)
		task.request.SubReqs = make([]*milvuspb.SubSearchRequest, defaultMaxSearchRequest+1)
		require.ErrorContains(t, task.PreExecute(ctx), "maximum of ann search requests")
	})

	t.Run("collection without vector field", func(t *testing.T) {
		collName := "test_no_vector_field" + funcutil.GenRandomStr()
		registerColl(collName, constructCollectionSchemaByDataType(collName, map[string]schemapb.DataType{
			testInt64Field: schemapb.DataType_Int64,
			testFloatField: schemapb.DataType_Float,
		}, testInt64Field, true))
		task := getSearchTask(t, collName)
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "has no vector field, search is not supported")
	})

	t.Run("bad nq 0", func(t *testing.T) {
		collName := "test_bad_nq0_error" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))
		// Nq must be in range [1, 16384].
		task := getSearchTaskWithNq(t, collName, 0)
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("bad nq 16385", func(t *testing.T) {
		collName := "test_bad_nq16385_error" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		// Nq must be in range [1, 16384].
		task := getSearchTaskWithNq(t, collName, 16384+1)
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("reject large num of result entries", func(t *testing.T) {
		collName := "test_large_num_of_result_entries" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		task := getSearchTask(t, collName)
		task.Nq = 1000
		task.Topk = 1001
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		task.Nq = 100
		task.Topk = 100
		task.GroupSize = 200
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		task.IsAdvanced = true
		task.SubReqs = []*internalpb.SubSearchRequest{
			{
				Topk:      100,
				Nq:        100,
				GroupSize: 200,
			},
		}
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("collection not exist", func(t *testing.T) {
		collName := "test_collection_not_exist" + funcutil.GenRandomStr()
		task := getSearchTask(t, collName)
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("invalid IgnoreGrowing param", func(t *testing.T) {
		collName := "test_invalid_param" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		task := getSearchTask(t, collName)
		task.request.SearchParams = getInvalidSearchParams(IgnoreGrowingKey)
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("group by field IDs", func(t *testing.T) {
		collName := "search_group_by_metadata" + funcutil.GenRandomStr()
		schema, fieldIDs := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		for _, tc := range []struct {
			name, key, value string
			want             []int64
		}{
			{"none", "", "", nil},
			{"legacy", GroupByFieldKey, testInt32Field, []int64{fieldIDs[testInt32Field]}},
			{"composite", GroupByFieldsKey, testInt32Field + "," + testBoolField, []int64{fieldIDs[testInt32Field], fieldIDs[testBoolField]}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				task := getSearchTask(t, collName)
				task.request.SearchParams = getValidSearchParams()
				task.request.DslType = commonpb.DslType_BoolExprV1
				if tc.key != "" {
					task.request.SearchParams = append(task.request.SearchParams, &commonpb.KeyValuePair{Key: tc.key, Value: tc.value})
				}
				require.NoError(t, task.PreExecute(ctx))
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(task.GetSerializedExprPlan(), plan))
				assert.Equal(t, tc.want, plan.GetVectorAnns().GetQueryInfo().GetGroupByFieldIds())
				assert.Equal(t, tc.want, task.GetGroupByFieldIds())
				assert.Equal(t, plan.GetVectorAnns().GetQueryInfo().GetGroupByFieldId(), task.GetGroupByFieldId())

				t.Run("hybrid", func(t *testing.T) {
					hybrid := getSearchTask(t, collName)
					hybrid.request.SearchParams = []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}}
					if tc.key != "" {
						hybrid.request.SearchParams = append(hybrid.request.SearchParams, &commonpb.KeyValuePair{Key: tc.key, Value: tc.value})
					}
					for range 2 {
						hybrid.request.SubReqs = append(hybrid.request.SubReqs, &milvuspb.SubSearchRequest{
							DslType:      commonpb.DslType_BoolExprV1,
							Nq:           1,
							SearchParams: getValidSearchParams(),
						})
					}
					require.NoError(t, hybrid.PreExecute(ctx))
					require.Len(t, hybrid.GetSubReqs(), 2)
					assert.Equal(t, tc.want, hybrid.GetGroupByFieldIds())
					assert.Equal(t, task.GetGroupByFieldId(), hybrid.GetGroupByFieldId())
					for _, sub := range hybrid.GetSubReqs() {
						require.NoError(t, proto.Unmarshal(sub.GetSerializedExprPlan(), plan))
						assert.Equal(t, tc.want, plan.GetVectorAnns().GetQueryInfo().GetGroupByFieldIds())
						assert.Equal(t, hybrid.GetGroupByFieldId(), sub.GetGroupByFieldId())
					}
				})
			})
		}
	})

	t.Run("search with timeout", func(t *testing.T) {
		collName := "search_with_timeout" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		task := getSearchTask(t, collName)
		task.request.SearchParams = getValidSearchParams()
		task.request.DslType = commonpb.DslType_BoolExprV1

		ctxTimeout, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, task.TimeoutTimestamp)

		task.ctx = ctxTimeout
		assert.NoError(t, task.PreExecute(ctx))
		assert.Greater(t, task.TimeoutTimestamp, typeutil.ZeroTimestamp)

		{
			task.mustUsePartitionKey = true
			err = task.PreExecute(ctx)
			assert.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			task.mustUsePartitionKey = false
		}

		// field not exist
		task.ctx = context.TODO()
		task.request.OutputFields = []string{testInt64Field + funcutil.GenRandomStr()}
		assert.Error(t, task.PreExecute(ctx))

		// contain vector field
		task.request.OutputFields = []string{testFloatVecField}
		assert.NoError(t, task.PreExecute(ctx))
	})

	t.Run("search consistent iterator pre_ts", func(t *testing.T) {
		collName := "search_with_timeout" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		st.request.GuaranteeTimestamp = 1000
		st.request.DslType = commonpb.DslType_BoolExprV1

		ctxTimeout, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)

		st.ctx = ctxTimeout
		assert.NoError(t, st.PreExecute(ctx))
		assert.True(t, st.isIterator)
		assert.Equal(t, uint64(1000), st.GetMvccTimestamp())
		assert.Equal(t, uint64(1000), st.GetGuaranteeTimestamp())
	})

	t.Run("search consistent iterator post_ts", func(t *testing.T) {
		collName := "search_with_timeout" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		st.request.DslType = commonpb.DslType_BoolExprV1

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, st.PreExecute(ctx))
		assert.True(t, st.isIterator)
		assert.Equal(t, enqueueTs, st.GetMvccTimestamp())
		st.resultBuf.Insert(&internalpb.SearchResults{})
		require.NoError(t, st.PostExecute(context.TODO()))
		assert.Equal(t, enqueueTs, st.result.GetSessionTs())
	})

	t.Run("search inconsistent collection_id", func(t *testing.T) {
		collName := "search_inconsistent_collection" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   CollectionID,
			Value: "8080",
		})
		st.request.DslType = commonpb.DslType_BoolExprV1

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.Error(t, st.PreExecute(ctx))
	})

	t.Run("search_with_schema_updated", func(t *testing.T) {
		collName := "collection_updated" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.DslType = commonpb.DslType_BoolExprV1
		st.request.UseDefaultConsistency = false
		st.request.ConsistencyLevel = commonpb.ConsistencyLevel_Eventually

		collInfo, err := cache.GetCollectionInfo(ctx, "", collName, 0)
		assert.NoError(t, err)

		assert.NoError(t, st.PreExecute(ctx))
		assert.Equal(t, collInfo.UpdateTimestamp, st.GuaranteeTimestamp)
	})
	t.Run("search with rerank", func(t *testing.T) {
		collName := "search_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		st := getSearchTaskWithRerank(t, collName, testFloatField)
		st.request.SearchParams = getValidSearchParams()
		st.request.DslType = commonpb.DslType_BoolExprV1

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, st.PreExecute(ctx))
		assert.NotNil(t, st.rerankMeta)
		assert.Equal(t, false, st.GetIsAdvanced())

		// Verify EntityTtlPhysicalTime is set from BeginTs (issue #47413)
		assert.NotZero(t, st.GetEntityTtlPhysicalTime(),
			"EntityTtlPhysicalTime should be set from BeginTs")
		expectedPhysicalMs, _ := tsoutil.ParseHybridTs(st.BeginTs())
		assert.Equal(t, uint64(expectedPhysicalMs*1000), st.GetEntityTtlPhysicalTime(),
			"EntityTtlPhysicalTime should equal physical time in microseconds")
	})

	t.Run("advance search with rerank", func(t *testing.T) {
		collName := "search_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		st := getSearchTaskWithRerank(t, collName, testFloatField)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   LimitKey,
			Value: "10",
		})
		st.request.DslType = commonpb.DslType_BoolExprV1
		st.request.SubReqs = append(st.request.SubReqs, &milvuspb.SubSearchRequest{Nq: 1})
		st.request.SubReqs = append(st.request.SubReqs, &milvuspb.SubSearchRequest{Nq: 1})
		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, st.PreExecute(ctx))
		assert.NotNil(t, st.rerankMeta)
		assert.Equal(t, true, st.GetIsAdvanced())
	})

	t.Run("search with rerank grouping", func(t *testing.T) {
		collName := "search_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		st := getSearchTaskWithRerank(t, collName, testFloatField)
		st.request.SearchParams = getValidSearchParams()
		st.request.DslType = commonpb.DslType_BoolExprV1

		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: testInt64Field,
		})

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, st.PreExecute(ctx))
	})
}

func TestSearchTask_initSearchAggregation(t *testing.T) {
	t.Run("nil spec clears aggregation state", func(t *testing.T) {
		aggCtx, err := search_agg.NewContext(1, []search_agg.LevelContext{{OwnFieldIDs: []int64{101}, Size: 1}}, nil, nil)
		require.NoError(t, err)
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{Nq: 1, GroupByFieldIds: []int64{101}},
			request:       &milvuspb.SearchRequest{},
			aggCtx:        aggCtx,
		}

		err = task.initSearchAggregation()
		require.NoError(t, err)
		require.Nil(t, task.aggCtx)
		require.Nil(t, task.GetGroupByFieldIds())
	})

	t.Run("hybrid search conflict", func(t *testing.T) {
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{Nq: 1, IsAdvanced: true},
			request: &milvuspb.SearchRequest{
				SearchAggregation: &commonpb.SearchAggregationSpec{Fields: []string{"brand"}},
			},
			schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "brand", DataType: schemapb.DataType_VarChar},
			}}},
		}

		err := task.initSearchAggregation()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not supported for hybrid search")
	})

	t.Run("group_by_fields conflict", func(t *testing.T) {
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{Nq: 1},
			request: &milvuspb.SearchRequest{
				SearchParams:      []*commonpb.KeyValuePair{{Key: GroupByFieldsKey, Value: "brand,category"}},
				SearchAggregation: &commonpb.SearchAggregationSpec{Fields: []string{"brand"}},
			},
			schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "brand", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "category", DataType: schemapb.DataType_VarChar},
			}}},
		}

		err := task.initSearchAggregation()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "group_by_fields and search_aggregation cannot be used simultaneously")
	})

	t.Run("group_by_field conflict", func(t *testing.T) {
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{Nq: 1},
			request: &milvuspb.SearchRequest{
				SearchParams:      []*commonpb.KeyValuePair{{Key: GroupByFieldKey, Value: "brand"}},
				SearchAggregation: &commonpb.SearchAggregationSpec{Fields: []string{"brand"}},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "brand", DataType: schemapb.DataType_VarChar}},
				},
			},
		}

		err := task.initSearchAggregation()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "group_by_field and search_aggregation cannot be used simultaneously")
	})

	t.Run("highlighter conflict", func(t *testing.T) {
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{Nq: 1},
			request: &milvuspb.SearchRequest{
				SearchAggregation: &commonpb.SearchAggregationSpec{Fields: []string{"brand"}},
				Highlighter:       &commonpb.Highlighter{Type: commonpb.HighlightType_Lexical},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "brand", DataType: schemapb.DataType_VarChar}},
				},
			},
		}

		err := task.initSearchAggregation()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "highlighter and search_aggregation cannot be used simultaneously")
	})

	t.Run("build agg context and agg info", func(t *testing.T) {
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{Nq: 1, OutputFieldsId: []int64{102}},
			request: &milvuspb.SearchRequest{
				SearchAggregation: &commonpb.SearchAggregationSpec{
					Fields: []string{"brand"},
					Metrics: map[string]*commonpb.MetricAggSpec{
						"sum_price": {Op: "sum", FieldName: "price"},
					},
					Order: []*commonpb.OrderSpec{{Key: "_key", Direction: "asc"}},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 101, Name: "brand", DataType: schemapb.DataType_VarChar},
						{FieldID: 102, Name: "price", DataType: schemapb.DataType_Int64},
					},
				},
			},
		}

		err := task.initSearchAggregation()
		require.NoError(t, err)
		require.NotNil(t, task.aggCtx)
		require.NotEmpty(t, task.GetGroupByFieldIds())
		// Downstream only learns group-by fields; metric sources flow through
		// OutputFieldsId → fields_data instead.
		assert.Equal(t, []int64{101}, task.GetGroupByFieldIds())
		assert.Contains(t, task.GetOutputFieldsId(), int64(102))
		_, ok := task.aggCtx.UserOutputFieldIDs[102]
		assert.True(t, ok)
	})

	t.Run("metric and top_hits sort fields appended to OutputFieldsId", func(t *testing.T) {
		// User asks for brand grouping + sum(price) metric + top_hits sorted by stock.
		// User's output_fields contains only "title" (field 105). Neither price (103)
		// nor stock (104) is in the user's output_fields, but both must be appended
		// so segcore writes them into fields_data.
		task := &SearchTask{
			SearchRequest: &internalpb.SearchRequest{Nq: 1, OutputFieldsId: []int64{105}},
			request: &milvuspb.SearchRequest{
				SearchAggregation: &commonpb.SearchAggregationSpec{
					Fields: []string{"brand"},
					Metrics: map[string]*commonpb.MetricAggSpec{
						"sum_price": {Op: "sum", FieldName: "price"},
					},
					TopHits: &commonpb.TopHitsSpec{
						Size: 1,
						Sort: []*commonpb.SortSpec{{FieldName: "stock", Direction: "desc"}},
					},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 101, Name: "brand", DataType: schemapb.DataType_VarChar},
						{FieldID: 103, Name: "price", DataType: schemapb.DataType_Int64},
						{FieldID: 104, Name: "stock", DataType: schemapb.DataType_Int64},
						{FieldID: 105, Name: "title", DataType: schemapb.DataType_VarChar},
					},
				},
			},
		}

		err := task.initSearchAggregation()
		require.NoError(t, err)

		output := task.GetOutputFieldsId()
		assert.Contains(t, output, int64(103), "metric source field must be appended")
		assert.Contains(t, output, int64(104), "top_hits sort field must be appended")
		assert.Contains(t, output, int64(105), "user output field must be preserved")
		// Group-by field (101) travels via SearchResultData.group_by_field_values,
		// so it must NOT be appended to OutputFieldsId.
		assert.NotContains(t, output, int64(101), "group-by field must not leak into OutputFieldsId")

		// UserOutputFieldIDs captures only the user's explicit request.
		_, hasTitle := task.aggCtx.UserOutputFieldIDs[105]
		assert.True(t, hasTitle)
		_, hasPrice := task.aggCtx.UserOutputFieldIDs[103]
		assert.False(t, hasPrice, "metric source must not appear as a user output field")
	})
}

func TestSearchTask_WithFunctions(t *testing.T) {
	paramtable.Init()
	paramtable.Get().CredentialCfg.Credential.GetFunc = func() map[string]string {
		return map[string]string{
			"mock.apikey": "mock",
		}
	}
	ts := embedding.CreateOpenAIEmbeddingServer()
	defer ts.Close()
	paramtable.Get().FunctionCfg.TextEmbeddingProviders.GetFunc = func() map[string]string {
		return map[string]string{
			"openai.url": ts.URL,
		}
	}
	collectionName := "TestSearchTask_function"
	schema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "TestSearchTask_function",
		AutoID:      true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			{
				FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "max_length", Value: "200"},
				},
			},
			{
				FieldID: 102, Name: "vector1", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
			},
			{
				FieldID: 103, Name: "vector2", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
			},
			{
				FieldID: 104, Name: "ts", DataType: schemapb.DataType_Int64,
			},
			{
				FieldID: 105, Name: "vector3", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "func1",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldIds:    []int64{101},
				InputFieldNames:  []string{"text"},
				OutputFieldIds:   []int64{102},
				OutputFieldNames: []string{"vector1"},
				Params: []*commonpb.KeyValuePair{
					{Key: "provider", Value: "openai"},
					{Key: "model_name", Value: "text-embedding-ada-002"},
					{Key: "credential", Value: "mock"},
					{Key: "dim", Value: "4"},
				},
			},
			{
				Name:             "func2",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldIds:    []int64{101},
				InputFieldNames:  []string{"text"},
				OutputFieldIds:   []int64{103},
				OutputFieldNames: []string{"vector2"},
				Params: []*commonpb.KeyValuePair{
					{Key: "provider", Value: "openai"},
					{Key: "model_name", Value: "text-embedding-ada-002"},
					{Key: "credential", Value: "mock"},
					{Key: "dim", Value: "4"},
				},
			},
		},
	}

	var err error
	ctx := context.TODO()

	collectionID := UniqueID(1000)
	mockCache := newTestCache()
	info := mustNewSchemaInfo(schema)
	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, info, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": UniqueID(1)}, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: info}, nil)

	getSearchTask := func(t *testing.T, collName string, data []string, withRerank bool) *SearchTask {
		placeholderValue := &commonpb.PlaceholderValue{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_VarChar,
			Values: lo.Map(data, func(str string, _ int) []byte { return []byte(str) }),
		}
		holder := &commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{placeholderValue},
		}
		holderByte, _ := proto.Marshal(holder)

		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{"ts"},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}

		task := &SearchTask{
			baseTask:       baseTask{MetaCache: mockCache},
			ctx:            ctx,
			collectionName: collectionName,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collectionName,
				Nq:             int64(len(data)),
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "vector1"},
					{Key: TopKKey, Value: "10"},
				},
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: holderByte,
				},
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		if withRerank {
			task.request.FunctionScore = &schemapb.FunctionScore{
				Functions: []*schemapb.FunctionSchema{functionSchema},
			}
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	{
		task := getSearchTask(t, collectionName, []string{"sentence"}, false)
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
		pb := &commonpb.PlaceholderGroup{}
		proto.Unmarshal(task.PlaceholderGroup, pb)
		assert.Equal(t, len(pb.Placeholders), 1)
		assert.Equal(t, len(pb.Placeholders[0].Values), 1)
		assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
	}

	{
		task := getSearchTask(t, collectionName, []string{"sentence 1", "sentence 2"}, false)
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
		pb := &commonpb.PlaceholderGroup{}
		proto.Unmarshal(task.PlaceholderGroup, pb)
		assert.Equal(t, len(pb.Placeholders), 1)
		assert.Equal(t, len(pb.Placeholders[0].Values), 2)
		assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
	}

	// process failed
	{
		task := getSearchTask(t, collectionName, []string{"sentence"}, false)
		task.request.Nq = 10000
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	}

	getHybridSearchTask := func(t *testing.T, collName string, data [][]string) *SearchTask {
		subReqs := []*milvuspb.SubSearchRequest{}
		for _, item := range data {
			placeholderValue := &commonpb.PlaceholderValue{
				Tag:    "$0",
				Type:   commonpb.PlaceholderType_VarChar,
				Values: lo.Map(item, func(str string, _ int) []byte { return []byte(str) }),
			}
			holder := &commonpb.PlaceholderGroup{
				Placeholders: []*commonpb.PlaceholderValue{placeholderValue},
			}
			holderByte, _ := proto.Marshal(holder)
			subReq := &milvuspb.SubSearchRequest{
				PlaceholderGroup: holderByte,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "vector1"},
					{Key: TopKKey, Value: "10"},
				},
				Nq: int64(len(item)),
			}
			subReqs = append(subReqs, subReq)
		}
		task := &SearchTask{
			baseTask:       baseTask{MetaCache: mockCache},
			ctx:            ctx,
			collectionName: collectionName,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collectionName,
				SubReqs:        subReqs,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
			},

			tr: timerecord.NewTimeRecorder("test-search"),
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	{
		task := getHybridSearchTask(t, collectionName, [][]string{
			{"sentence1"},
			{"sentence2"},
		})
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, len(task.SubReqs), 2)
		for _, sub := range task.SubReqs {
			pb := &commonpb.PlaceholderGroup{}
			proto.Unmarshal(sub.PlaceholderGroup, pb)
			assert.Equal(t, len(pb.Placeholders), 1)
			assert.Equal(t, len(pb.Placeholders[0].Values), 1)
			assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
		}
	}

	{
		task := getHybridSearchTask(t, collectionName, [][]string{
			{"sentence1", "sentence1"},
			{"sentence2", "sentence2"},
			{"sentence3", "sentence3"},
		})
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, len(task.SubReqs), 3)
		for _, sub := range task.SubReqs {
			pb := &commonpb.PlaceholderGroup{}
			proto.Unmarshal(sub.PlaceholderGroup, pb)
			assert.Equal(t, len(pb.Placeholders), 1)
			assert.Equal(t, len(pb.Placeholders[0].Values), 2)
			assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
		}
	}
	// process failed
	{
		task := getHybridSearchTask(t, collectionName, [][]string{
			{"sentence1", "sentence1"},
			{"sentence2", "sentence2"},
			{"sentence3", "sentence3"},
		})
		task.request.SubReqs[0].Nq = 10000
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	}

	t.Run("hybrid revalidates only function outputs", func(t *testing.T) {
		task := getHybridSearchTask(t, collectionName, [][]string{{"sentence1"}})
		task.request.SubReqs = append(task.request.SubReqs, &milvuspb.SubSearchRequest{
			PlaceholderGroup: mustMarshalPlaceholderGroup(t, commonpb.PlaceholderType_FloatVector, [][]byte{make([]byte, 4*4)}),
			SearchParams: []*commonpb.KeyValuePair{
				{Key: AnnsFieldKey, Value: "vector3"},
				{Key: TopKKey, Value: "10"},
			},
			Nq: 1,
		})
		var validated []int64
		mockValidate := mockey.Mock((*SearchTask).validateFunctionOutputDimensions).
			To(func(_ *SearchTask, _ []byte, fieldID int64) error {
				validated = append(validated, fieldID)
				return nil
			}).
			Build()
		defer mockValidate.UnPatch()

		require.NoError(t, task.PreExecute(ctx))
		assert.Equal(t, []int64{102}, validated)
	})

	invalidFunctionOutput := mustMarshalPlaceholderGroup(
		t,
		commonpb.PlaceholderType_FloatVector,
		[][]byte{make([]byte, 3*4)},
	)
	mockProcessSearch := mockey.Mock((*embedding.FunctionExecutor).ProcessSearch).
		To(func(_ *embedding.FunctionExecutor, _ context.Context, req *internalpb.SearchRequest) error {
			if req.GetIsAdvanced() {
				req.SubReqs[0].PlaceholderGroup = invalidFunctionOutput
			} else {
				req.PlaceholderGroup = invalidFunctionOutput
			}
			return nil
		}).
		Build()
	defer mockProcessSearch.UnPatch()

	t.Run("invalid function output dimension", func(t *testing.T) {
		task := getSearchTask(t, collectionName, []string{"sentence"}, false)

		err := task.PreExecute(ctx)

		assert.ErrorIs(t, err, merr.ErrFunctionFailed)
		assert.False(t, merr.IsRetryableErr(err))
		assert.Contains(t, err.Error(), "vector dimension mismatch")
	})

	t.Run("invalid hybrid function output dimension", func(t *testing.T) {
		task := getHybridSearchTask(t, collectionName, [][]string{{"sentence1"}, {"sentence2"}})

		err := task.PreExecute(ctx)

		assert.ErrorIs(t, err, merr.ErrFunctionFailed)
		assert.False(t, merr.IsRetryableErr(err))
		assert.Contains(t, err.Error(), "vector dimension mismatch")
	})
}

func getMixCoord() *mocks.MixCoord {
	mixc := &mocks.MixCoord{}
	mixc.EXPECT().Start().Return(nil)
	mixc.EXPECT().Stop().Return(nil)
	return mixc
}

func getQueryNode() *mocks.MockQueryNode {
	qn := &mocks.MockQueryNode{}

	return qn
}

func TestSearchTaskV2_Execute(t *testing.T) {
	ctx := context.TODO()
	collectionName := t.Name() + funcutil.GenRandomStr()

	cache := newTestCache()
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, collectionName))
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionID, UniqueID(1000), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{CollID: 1000, Schema: schema}, nil)

	task := &SearchTask{
		baseTask: baseTask{MetaCache: cache},
		ctx:      ctx,
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: collectionName,
		},
		result: &milvuspb.SearchResults{
			Status: &commonpb.Status{},
		},

		tr: timerecord.NewTimeRecorder("search"),
	}
	require.NoError(t, task.OnEnqueue())
}

func genSearchResultData(nq int64, topk int64, ids []int64, scores []float32) *schemapb.SearchResultData {
	return &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topk,
		FieldsData: nil,
		Scores:     scores,
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: ids,
				},
			},
		},
		Topks: make([]int64, nq),
	}
}

func TestSearchTask_Ts(t *testing.T) {
	task := &SearchTask{
		SearchRequest: &internalpb.SearchRequest{},

		tr: timerecord.NewTimeRecorder("test-search"),
	}
	require.NoError(t, task.OnEnqueue())

	ts := Timestamp(time.Now().Nanosecond())
	task.SetTs(ts)
	assert.Equal(t, ts, task.BeginTs())
	assert.Equal(t, ts, task.EndTs())
}

func TestSearchTaskWithInvalidRoundDecimal(t *testing.T) {
	// var err error
	//
	// paramtable.Get().ProxyCfg.SearchResultChannelNames = []string{funcutil.GenRandomStr()}
	//
	// rc := NewRootCoordMock()
	// rc.Start()
	// defer rc.Stop()
	//
	// ctx := context.Background()
	//
	// err = initMetaCache(ctx, rc)
	// assert.NoError(t, err)
	//
	// shardsNum := int32(2)
	// prefix := "TestSearchTaskV2_all"
	// collectionName := prefix + funcutil.GenRandomStr()
	//
	// dim := 128
	// expr := fmt.Sprintf("%s > 0", testInt64Field)
	// nq := 10
	// topk := 10
	// roundDecimal := 7
	// nprobe := 10
	//
	// fieldName2Types := map[string]schemapb.DataType{
	//     testBoolField:     schemapb.DataType_Bool,
	//     testInt32Field:    schemapb.DataType_Int32,
	//     testInt64Field:    schemapb.DataType_Int64,
	//     testFloatField:    schemapb.DataType_Float,
	//     testDoubleField:   schemapb.DataType_Double,
	//     testFloatVecField: schemapb.DataType_FloatVector,
	// }
	// if enableMultipleVectorFields {
	//     fieldName2Types[testBinaryVecField] = schemapb.DataType_BinaryVector
	// }
	// schema := constructCollectionSchemaByDataType(collectionName, fieldName2Types, testInt64Field, false)
	// marshaledSchema, err := proto.Marshal(schema)
	// assert.NoError(t, err)
	//
	// createColT := &createCollectionTask{
	//     Condition: NewTaskCondition(ctx),
	//     CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
	//         Base:           nil,
	//         CollectionName: collectionName,
	//         Schema:         marshaledSchema,
	//         ShardsNum:      shardsNum,
	//     },
	//     ctx:       ctx,
	//     rootCoord: rc,
	//     result:    nil,
	//     schema:    nil,
	// }
	//
	// assert.NoError(t, createColT.OnEnqueue())
	// assert.NoError(t, createColT.PreExecute(ctx))
	// assert.NoError(t, createColT.Execute(ctx))
	// assert.NoError(t, createColT.PostExecute(ctx))
	//
	// dmlChannelsFunc := getDmlChannelsFunc(ctx, rc)
	// query := newMockGetChannelsService()
	// factory := newSimpleMockMsgStreamFactory()
	//
	// collectionID, err := globalMetaCache.GetCollectionID(ctx, collectionName)
	// assert.NoError(t, err)
	//
	// qc := NewQueryCoordMock()
	// qc.Start()
	// defer qc.Stop()
	// status, err := qc.LoadCollection(ctx, &querypb.LoadCollectionRequest{
	//     Base: &commonpb.MsgBase{
	//         MsgType:   commonpb.MsgType_LoadCollection,
	//         MsgID:     0,
	//         Timestamp: 0,
	//         SourceID:  paramtable.GetNodeID(),
	//     },
	//     DbID:         0,
	//     CollectionID: collectionID,
	//     Schema:       nil,
	// })
	// assert.NoError(t, err)
	// assert.Equal(t, commonpb.ErrorCode_Success, status.ErrorCode)
	//
	// req := constructSearchRequest("", collectionName,
	//     expr,
	//     testFloatVecField,
	//     nq, dim, nprobe, topk, roundDecimal)
	//
	// task := &searchTaskV2{
	//     Condition: NewTaskCondition(ctx),
	//     SearchRequest: &internalpb.SearchRequest{
	//         Base: &commonpb.MsgBase{
	//             MsgType:   commonpb.MsgType_Search,
	//             MsgID:     0,
	//             Timestamp: 0,
	//             SourceID:  paramtable.GetNodeID(),
	//         },
	//         ResultChannelID:    strconv.FormatInt(paramtable.GetNodeID(), 10),
	//         DbID:               0,
	//         CollectionID:       0,
	//         PartitionIDs:       nil,
	//         Dsl:                "",
	//         PlaceholderGroup:   nil,
	//         DslType:            0,
	//         SerializedExprPlan: nil,
	//         OutputFieldsId:     nil,
	//         TravelTimestamp:    0,
	//         GuaranteeTimestamp: 0,
	//     },
	//     ctx:       ctx,
	//     resultBuf: make(chan *internalpb.SearchResults, 10),
	//     result:    nil,
	//     request:   req,
	//     qc:        qc,
	//     tr:        timerecord.NewTimeRecorder("search"),
	// }
	//
	// // simple mock for query node
	// // TODO(dragondriver): should we replace this mock using RocksMq or MemMsgStream?
	//
	//
	// var wg sync.WaitGroup
	// wg.Add(1)
	// consumeCtx, cancel := context.WithCancel(ctx)
	// go func() {
	//     defer wg.Done()
	//     for {
	//         select {
	//         case <-consumeCtx.Done():
	//             return
	//         case pack, ok := <-stream.Chan():
	//             assert.True(t, ok)
	//             if pack == nil {
	//                 continue
	//             }
	//
	//             for _, msg := range pack.Msgs {
	//                 _, ok := msg.(*msgstream.SearchMsg)
	//                 assert.True(t, ok)
	//                 // TODO(dragondriver): construct result according to the request
	//
	//                 constructSearchResulstData := func() *schemapb.SearchResultData {
	//                     resultData := &schemapb.SearchResultData{
	//                         NumQueries: int64(nq),
	//                         TopK:       int64(topk),
	//                         Scores:     make([]float32, nq*topk),
	//                         Ids: &schemapb.IDs{
	//                             IdField: &schemapb.IDs_IntId{
	//                                 IntId: &schemapb.LongArray{
	//                                     Data: make([]int64, nq*topk),
	//                                 },
	//                             },
	//                         },
	//                         Topks: make([]int64, nq),
	//                     }
	//
	//                     fieldID := common.StartOfUserFieldID
	//                     for fieldName, dataType := range fieldName2Types {
	//                         resultData.FieldsData = append(resultData.FieldsData, generateFieldData(dataType, fieldName, int64(fieldID), nq*topk))
	//                         fieldID++
	//                     }
	//
	//                     for i := 0; i < nq; i++ {
	//                         for j := 0; j < topk; j++ {
	//                             offset := i*topk + j
	//                             score := float32(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()) // increasingly
	//                             id := int64(uniquegenerator.GetUniqueIntGeneratorIns().GetInt())
	//                             resultData.Scores[offset] = score
	//                             resultData.Ids.IdField.(*schemapb.IDs_IntId).IntId.Data[offset] = id
	//                         }
	//                         resultData.Topks[i] = int64(topk)
	//                     }
	//
	//                     return resultData
	//                 }
	//
	//                 result1 := &internalpb.SearchResults{
	//                     Base: &commonpb.MsgBase{
	//                         MsgType:   commonpb.MsgType_SearchResult,
	//                         MsgID:     0,
	//                         Timestamp: 0,
	//                         SourceID:  0,
	//                     },
	//                     Status: &commonpb.Status{
	//                         ErrorCode: commonpb.ErrorCode_Success,
	//                         Reason:    "",
	//                     },
	//                     ResultChannelID:          "",
	//                     MetricType:               distance.L2,
	//                     NumQueries:               int64(nq),
	//                     TopK:                     int64(topk),
	//                     SealedSegmentIDsSearched: nil,
	//                     ChannelIDsSearched:       nil,
	//                     GlobalSealedSegmentIDs:   nil,
	//                     SlicedBlob:               nil,
	//                     SlicedNumCount:           1,
	//                     SlicedOffset:             0,
	//                 }
	//                 resultData := constructSearchResulstData()
	//                 sliceBlob, err := proto.Marshal(resultData)
	//                 assert.NoError(t, err)
	//                 result1.SlicedBlob = sliceBlob
	//
	//                 // result2.SliceBlob = nil, will be skipped in decode stage
	//                 result2 := &internalpb.SearchResults{
	//                     Base: &commonpb.MsgBase{
	//                         MsgType:   commonpb.MsgType_SearchResult,
	//                         MsgID:     0,
	//                         Timestamp: 0,
	//                         SourceID:  0,
	//                     },
	//                     Status: &commonpb.Status{
	//                         ErrorCode: commonpb.ErrorCode_Success,
	//                         Reason:    "",
	//                     },
	//                     ResultChannelID:          "",
	//                     MetricType:               distance.L2,
	//                     NumQueries:               int64(nq),
	//                     TopK:                     int64(topk),
	//                     SealedSegmentIDsSearched: nil,
	//                     ChannelIDsSearched:       nil,
	//                     GlobalSealedSegmentIDs:   nil,
	//                     SlicedBlob:               nil,
	//                     SlicedNumCount:           1,
	//                     SlicedOffset:             0,
	//                 }
	//
	//                 // send search result
	//                 task.resultBuf <- result1
	//                 task.resultBuf <- result2
	//             }
	//         }
	//     }
	// }()
	//
	// assert.NoError(t, task.OnEnqueue())
	// assert.Error(t, task.PreExecute(ctx))
	//
	// cancel()
	// wg.Wait()
}

func TestSearchTaskV2_all(t *testing.T) {
	// var err error
	//
	// paramtable.Get().ProxyCfg.SearchResultChannelNames = []string{funcutil.GenRandomStr()}
	//
	// rc := NewRootCoordMock()
	// rc.Start()
	// defer rc.Stop()
	//
	// ctx := context.Background()
	//
	// err = initMetaCache(ctx, rc)
	// assert.NoError(t, err)
	//
	// shardsNum := int32(2)
	// prefix := "TestSearchTaskV2_all"
	// collectionName := prefix + funcutil.GenRandomStr()
	//
	// dim := 128
	// expr := fmt.Sprintf("%s > 0", testInt64Field)
	// nq := 10
	// topk := 10
	// roundDecimal := 3
	// nprobe := 10
	//
	// fieldName2Types := map[string]schemapb.DataType{
	//     testBoolField:     schemapb.DataType_Bool,
	//     testInt32Field:    schemapb.DataType_Int32,
	//     testInt64Field:    schemapb.DataType_Int64,
	//     testFloatField:    schemapb.DataType_Float,
	//     testDoubleField:   schemapb.DataType_Double,
	//     testFloatVecField: schemapb.DataType_FloatVector,
	// }
	// if enableMultipleVectorFields {
	//     fieldName2Types[testBinaryVecField] = schemapb.DataType_BinaryVector
	// }
	//
	// schema := constructCollectionSchemaByDataType(collectionName, fieldName2Types, testInt64Field, false)
	// marshaledSchema, err := proto.Marshal(schema)
	// assert.NoError(t, err)
	//
	// createColT := &createCollectionTask{
	//     Condition: NewTaskCondition(ctx),
	//     CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
	//         Base:           nil,
	//         CollectionName: collectionName,
	//         Schema:         marshaledSchema,
	//         ShardsNum:      shardsNum,
	//     },
	//     ctx:       ctx,
	//     rootCoord: rc,
	//     result:    nil,
	//     schema:    nil,
	// }
	//
	// assert.NoError(t, createColT.OnEnqueue())
	// assert.NoError(t, createColT.PreExecute(ctx))
	// assert.NoError(t, createColT.Execute(ctx))
	// assert.NoError(t, createColT.PostExecute(ctx))
	//
	// dmlChannelsFunc := getDmlChannelsFunc(ctx, rc)
	// query := newMockGetChannelsService()
	// factory := newSimpleMockMsgStreamFactory()
	//
	// collectionID, err := globalMetaCache.GetCollectionID(ctx, collectionName)
	// assert.NoError(t, err)
	//
	// qc := NewQueryCoordMock()
	// qc.Start()
	// defer qc.Stop()
	// status, err := qc.LoadCollection(ctx, &querypb.LoadCollectionRequest{
	//     Base: &commonpb.MsgBase{
	//         MsgType:   commonpb.MsgType_LoadCollection,
	//         MsgID:     0,
	//         Timestamp: 0,
	//         SourceID:  paramtable.GetNodeID(),
	//     },
	//     DbID:         0,
	//     CollectionID: collectionID,
	//     Schema:       nil,
	// })
	// assert.NoError(t, err)
	// assert.Equal(t, commonpb.ErrorCode_Success, status.ErrorCode)
	//
	// req := constructSearchRequest("", collectionName,
	//     expr,
	//     testFloatVecField,
	//     nq, dim, nprobe, topk, roundDecimal)
	//
	// task := &searchTaskV2{
	//     Condition: NewTaskCondition(ctx),
	//     SearchRequest: &internalpb.SearchRequest{
	//         Base: &commonpb.MsgBase{
	//             MsgType:   commonpb.MsgType_Search,
	//             MsgID:     0,
	//             Timestamp: 0,
	//             SourceID:  paramtable.GetNodeID(),
	//         },
	//         ResultChannelID:    strconv.FormatInt(paramtable.GetNodeID(), 10),
	//         DbID:               0,
	//         CollectionID:       0,
	//         PartitionIDs:       nil,
	//         Dsl:                "",
	//         PlaceholderGroup:   nil,
	//         DslType:            0,
	//         SerializedExprPlan: nil,
	//         OutputFieldsId:     nil,
	//         TravelTimestamp:    0,
	//         GuaranteeTimestamp: 0,
	//     },
	//     ctx:       ctx,
	//     resultBuf: make(chan *internalpb.SearchResults, 10),
	//     result:    nil,
	//     request:   req,
	//     qc:        qc,
	//     tr:        timerecord.NewTimeRecorder("search"),
	// }
	//
	// // simple mock for query node
	// // TODO(dragondriver): should we replace this mock using RocksMq or MemMsgStream?
	//
	// var wg sync.WaitGroup
	// wg.Add(1)
	// consumeCtx, cancel := context.WithCancel(ctx)
	// go func() {
	//     defer wg.Done()
	//     for {
	//         select {
	//         case <-consumeCtx.Done():
	//             return
	//         case pack, ok := <-stream.Chan():
	//             assert.True(t, ok)
	//             if pack == nil {
	//                 continue
	//             }
	//
	//             for _, msg := range pack.Msgs {
	//                 _, ok := msg.(*msgstream.SearchMsg)
	//                 assert.True(t, ok)
	//                 // TODO(dragondriver): construct result according to the request
	//
	//                 constructSearchResulstData := func() *schemapb.SearchResultData {
	//                     resultData := &schemapb.SearchResultData{
	//                         NumQueries: int64(nq),
	//                         TopK:       int64(topk),
	//                         Scores:     make([]float32, nq*topk),
	//                         Ids: &schemapb.IDs{
	//                             IdField: &schemapb.IDs_IntId{
	//                                 IntId: &schemapb.LongArray{
	//                                     Data: make([]int64, nq*topk),
	//                                 },
	//                             },
	//                         },
	//                         Topks: make([]int64, nq),
	//                     }
	//
	//                     fieldID := common.StartOfUserFieldID
	//                     for fieldName, dataType := range fieldName2Types {
	//                         resultData.FieldsData = append(resultData.FieldsData, generateFieldData(dataType, fieldName, int64(fieldID), nq*topk))
	//                         fieldID++
	//                     }
	//
	//                     for i := 0; i < nq; i++ {
	//                         for j := 0; j < topk; j++ {
	//                             offset := i*topk + j
	//                             score := float32(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()) // increasingly
	//                             id := int64(uniquegenerator.GetUniqueIntGeneratorIns().GetInt())
	//                             resultData.Scores[offset] = score
	//                             resultData.Ids.IdField.(*schemapb.IDs_IntId).IntId.Data[offset] = id
	//                         }
	//                         resultData.Topks[i] = int64(topk)
	//                     }
	//
	//                     return resultData
	//                 }
	//
	//                 result1 := &internalpb.SearchResults{
	//                     Base: &commonpb.MsgBase{
	//                         MsgType:   commonpb.MsgType_SearchResult,
	//                         MsgID:     0,
	//                         Timestamp: 0,
	//                         SourceID:  0,
	//                     },
	//                     Status: &commonpb.Status{
	//                         ErrorCode: commonpb.ErrorCode_Success,
	//                         Reason:    "",
	//                     },
	//                     ResultChannelID:          "",
	//                     MetricType:               distance.L2,
	//                     NumQueries:               int64(nq),
	//                     TopK:                     int64(topk),
	//                     SealedSegmentIDsSearched: nil,
	//                     ChannelIDsSearched:       nil,
	//                     GlobalSealedSegmentIDs:   nil,
	//                     SlicedBlob:               nil,
	//                     SlicedNumCount:           1,
	//                     SlicedOffset:             0,
	//                 }
	//                 resultData := constructSearchResulstData()
	//                 sliceBlob, err := proto.Marshal(resultData)
	//                 assert.NoError(t, err)
	//                 result1.SlicedBlob = sliceBlob
	//
	//                 // result2.SliceBlob = nil, will be skipped in decode stage
	//                 result2 := &internalpb.SearchResults{
	//                     Base: &commonpb.MsgBase{
	//                         MsgType:   commonpb.MsgType_SearchResult,
	//                         MsgID:     0,
	//                         Timestamp: 0,
	//                         SourceID:  0,
	//                     },
	//                     Status: &commonpb.Status{
	//                         ErrorCode: commonpb.ErrorCode_Success,
	//                         Reason:    "",
	//                     },
	//                     ResultChannelID:          "",
	//                     MetricType:               distance.L2,
	//                     NumQueries:               int64(nq),
	//                     TopK:                     int64(topk),
	//                     SealedSegmentIDsSearched: nil,
	//                     ChannelIDsSearched:       nil,
	//                     GlobalSealedSegmentIDs:   nil,
	//                     SlicedBlob:               nil,
	//                     SlicedNumCount:           1,
	//                     SlicedOffset:             0,
	//                 }
	//
	//                 // send search result
	//                 task.resultBuf <- result1
	//                 task.resultBuf <- result2
	//             }
	//         }
	//     }
	// }()
	//
	// assert.NoError(t, task.OnEnqueue())
	// assert.NoError(t, task.PreExecute(ctx))
	// assert.NoError(t, task.Execute(ctx))
	// assert.NoError(t, task.PostExecute(ctx))
	//
	// cancel()
	// wg.Wait()
}

func TestSearchTaskV2_7803_reduce(t *testing.T) {
	// var err error
	//
	// paramtable.Get().ProxyCfg.SearchResultChannelNames = []string{funcutil.GenRandomStr()}
	//
	// rc := NewRootCoordMock()
	// rc.Start()
	// defer rc.Stop()
	//
	// ctx := context.Background()
	//
	// err = initMetaCache(ctx, rc)
	// assert.NoError(t, err)
	//
	// shardsNum := int32(2)
	// prefix := "TestSearchTaskV2_7803_reduce"
	// collectionName := prefix + funcutil.GenRandomStr()
	// int64Field := "int64"
	// floatVecField := "fvec"
	// dim := 128
	// expr := fmt.Sprintf("%s > 0", int64Field)
	// nq := 10
	// topk := 10
	// roundDecimal := 3
	// nprobe := 10
	//
	// schema := constructCollectionSchema(
	//     int64Field,
	//     floatVecField,
	//     dim,
	//     collectionName)
	// marshaledSchema, err := proto.Marshal(schema)
	// assert.NoError(t, err)
	//
	// createColT := &createCollectionTask{
	//     Condition: NewTaskCondition(ctx),
	//     CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
	//         Base:           nil,
	//         CollectionName: collectionName,
	//         Schema:         marshaledSchema,
	//         ShardsNum:      shardsNum,
	//     },
	//     ctx:       ctx,
	//     rootCoord: rc,
	//     result:    nil,
	//     schema:    nil,
	// }
	//
	// assert.NoError(t, createColT.OnEnqueue())
	// assert.NoError(t, createColT.PreExecute(ctx))
	// assert.NoError(t, createColT.Execute(ctx))
	// assert.NoError(t, createColT.PostExecute(ctx))
	//
	// dmlChannelsFunc := getDmlChannelsFunc(ctx, rc)
	// query := newMockGetChannelsService()
	// factory := newSimpleMockMsgStreamFactory()
	//
	// collectionID, err := globalMetaCache.GetCollectionID(ctx, collectionName)
	// assert.NoError(t, err)
	//
	// qc := NewQueryCoordMock()
	// qc.Start()
	// defer qc.Stop()
	// status, err := qc.LoadCollection(ctx, &querypb.LoadCollectionRequest{
	//     Base: &commonpb.MsgBase{
	//         MsgType:   commonpb.MsgType_LoadCollection,
	//         MsgID:     0,
	//         Timestamp: 0,
	//         SourceID:  paramtable.GetNodeID(),
	//     },
	//     DbID:         0,
	//     CollectionID: collectionID,
	//     Schema:       nil,
	// })
	// assert.NoError(t, err)
	// assert.Equal(t, commonpb.ErrorCode_Success, status.ErrorCode)
	//
	// req := constructSearchRequest("", collectionName,
	//     expr,
	//     floatVecField,
	//     nq, dim, nprobe, topk, roundDecimal)
	//
	// task := &searchTaskV2{
	//     Condition: NewTaskCondition(ctx),
	//     SearchRequest: &internalpb.SearchRequest{
	//         Base: &commonpb.MsgBase{
	//             MsgType:   commonpb.MsgType_Search,
	//             MsgID:     0,
	//             Timestamp: 0,
	//             SourceID:  paramtable.GetNodeID(),
	//         },
	//         ResultChannelID:    strconv.FormatInt(paramtable.GetNodeID(), 10),
	//         DbID:               0,
	//         CollectionID:       0,
	//         PartitionIDs:       nil,
	//         Dsl:                "",
	//         PlaceholderGroup:   nil,
	//         DslType:            0,
	//         SerializedExprPlan: nil,
	//         OutputFieldsId:     nil,
	//         TravelTimestamp:    0,
	//         GuaranteeTimestamp: 0,
	//     },
	//     ctx:       ctx,
	//     resultBuf: make(chan *internalpb.SearchResults, 10),
	//     result:    nil,
	//     request:   req,
	//     qc:        qc,
	//     tr:        timerecord.NewTimeRecorder("search"),
	// }
	//
	// // simple mock for query node
	// // TODO(dragondriver): should we replace this mock using RocksMq or MemMsgStream?
	//
	// var wg sync.WaitGroup
	// wg.Add(1)
	// consumeCtx, cancel := context.WithCancel(ctx)
	// go func() {
	//     defer wg.Done()
	//     for {
	//         select {
	//         case <-consumeCtx.Done():
	//             return
	//         case pack, ok := <-stream.Chan():
	//             assert.True(t, ok)
	//             if pack == nil {
	//                 continue
	//             }
	//
	//             for _, msg := range pack.Msgs {
	//                 _, ok := msg.(*msgstream.SearchMsg)
	//                 assert.True(t, ok)
	//                 // TODO(dragondriver): construct result according to the request
	//
	//                 constructSearchResulstData := func(invalidNum int) *schemapb.SearchResultData {
	//                     resultData := &schemapb.SearchResultData{
	//                         NumQueries: int64(nq),
	//                         TopK:       int64(topk),
	//                         FieldsData: nil,
	//                         Scores:     make([]float32, nq*topk),
	//                         Ids: &schemapb.IDs{
	//                             IdField: &schemapb.IDs_IntId{
	//                                 IntId: &schemapb.LongArray{
	//                                     Data: make([]int64, nq*topk),
	//                                 },
	//                             },
	//                         },
	//                         Topks: make([]int64, nq),
	//                     }
	//
	//                     for i := 0; i < nq; i++ {
	//                         for j := 0; j < topk; j++ {
	//                             offset := i*topk + j
	//                             if j >= invalidNum {
	//                                 resultData.Scores[offset] = minFloat32
	//                                 resultData.Ids.IdField.(*schemapb.IDs_IntId).IntId.Data[offset] = -1
	//                             } else {
	//                                 score := float32(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()) // increasingly
	//                                 id := int64(uniquegenerator.GetUniqueIntGeneratorIns().GetInt())
	//                                 resultData.Scores[offset] = score
	//                                 resultData.Ids.IdField.(*schemapb.IDs_IntId).IntId.Data[offset] = id
	//                             }
	//                         }
	//                         resultData.Topks[i] = int64(topk)
	//                     }
	//
	//                     return resultData
	//                 }
	//
	//                 result1 := &internalpb.SearchResults{
	//                     Base: &commonpb.MsgBase{
	//                         MsgType:   commonpb.MsgType_SearchResult,
	//                         MsgID:     0,
	//                         Timestamp: 0,
	//                         SourceID:  0,
	//                     },
	//                     Status: &commonpb.Status{
	//                         ErrorCode: commonpb.ErrorCode_Success,
	//                         Reason:    "",
	//                     },
	//                     ResultChannelID:          "",
	//                     MetricType:               distance.L2,
	//                     NumQueries:               int64(nq),
	//                     TopK:                     int64(topk),
	//                     SealedSegmentIDsSearched: nil,
	//                     ChannelIDsSearched:       nil,
	//                     GlobalSealedSegmentIDs:   nil,
	//                     SlicedBlob:               nil,
	//                     SlicedNumCount:           1,
	//                     SlicedOffset:             0,
	//                 }
	//                 resultData := constructSearchResulstData(topk / 2)
	//                 sliceBlob, err := proto.Marshal(resultData)
	//                 assert.NoError(t, err)
	//                 result1.SlicedBlob = sliceBlob
	//
	//                 result2 := &internalpb.SearchResults{
	//                     Base: &commonpb.MsgBase{
	//                         MsgType:   commonpb.MsgType_SearchResult,
	//                         MsgID:     0,
	//                         Timestamp: 0,
	//                         SourceID:  0,
	//                     },
	//                     Status: &commonpb.Status{
	//                         ErrorCode: commonpb.ErrorCode_Success,
	//                         Reason:    "",
	//                     },
	//                     ResultChannelID:          "",
	//                     MetricType:               distance.L2,
	//                     NumQueries:               int64(nq),
	//                     TopK:                     int64(topk),
	//                     SealedSegmentIDsSearched: nil,
	//                     ChannelIDsSearched:       nil,
	//                     GlobalSealedSegmentIDs:   nil,
	//                     SlicedBlob:               nil,
	//                     SlicedNumCount:           1,
	//                     SlicedOffset:             0,
	//                 }
	//                 resultData2 := constructSearchResulstData(topk - topk/2)
	//                 sliceBlob2, err := proto.Marshal(resultData2)
	//                 assert.NoError(t, err)
	//                 result2.SlicedBlob = sliceBlob2
	//
	//                 // send search result
	//                 task.resultBuf <- result1
	//                 task.resultBuf <- result2
	//             }
	//         }
	//     }
	// }()
	//
	// assert.NoError(t, task.OnEnqueue())
	// assert.NoError(t, task.PreExecute(ctx))
	// assert.NoError(t, task.Execute(ctx))
	// assert.NoError(t, task.PostExecute(ctx))
	//
	// cancel()
	// wg.Wait()
}

func Test_checkSearchResultData(t *testing.T) {
	type args struct {
		data *schemapb.SearchResultData
		nq   int64
		topk int64
	}
	tests := []struct {
		description string
		wantErr     bool

		args args
	}{
		{
			"data.NumQueries != nq", true,
			args{
				data: &schemapb.SearchResultData{NumQueries: 100},
				nq:   10,
			},
		},
		{
			"data.TopK != topk", true,
			args{
				data: &schemapb.SearchResultData{NumQueries: 1, TopK: 1},
				nq:   1,
				topk: 10,
			},
		},
		{
			"size of IntId != NumQueries * TopK", true,
			args{
				data: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}},
					},
				},
				nq:   1,
				topk: 1,
			},
		},
		{
			"size of StrID != NumQueries * TopK", true,
			args{
				data: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"1", "2"}}},
					},
				},
				nq:   1,
				topk: 1,
			},
		},
		{
			"size of score != nq * topK", true,
			args{
				data: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}},
					},
					Scores: []float32{0.99, 0.98},
				},
				nq:   1,
				topk: 1,
			},
		},
		{
			"correct params", false,
			args{
				data: &schemapb.SearchResultData{
					NumQueries: 1,
					TopK:       1,
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}},
					},
					Scores: []float32{0.99},
				},
				nq:   1,
				topk: 1,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			pkLength := typeutil.GetSizeOfIDs(test.args.data.GetIds())
			err := checkSearchResultData(test.args.data, test.args.nq, test.args.topk, pkLength)

			if test.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestTaskSearch_selectHighestScoreIndex(t *testing.T) {
	t.Run("Integer ID", func(t *testing.T) {
		type args struct {
			subSearchResultData []*schemapb.SearchResultData
			subSearchNqOffset   [][]int64
			cursors             []int64
			topk                int64
			nq                  int64
		}
		tests := []struct {
			description string
			args        args

			expectedIdx     []int
			expectedDataIdx []int
		}{
			{
				description: "reduce 2 subSearchResultData",
				args: args{
					subSearchResultData: []*schemapb.SearchResultData{
						{
							Ids: &schemapb.IDs{
								IdField: &schemapb.IDs_IntId{
									IntId: &schemapb.LongArray{
										Data: []int64{11, 9, 8, 5, 3, 1},
									},
								},
							},
							Scores: []float32{1.1, 0.9, 0.8, 0.5, 0.3, 0.1},
							Topks:  []int64{2, 2, 2},
						},
						{
							Ids: &schemapb.IDs{
								IdField: &schemapb.IDs_IntId{
									IntId: &schemapb.LongArray{
										Data: []int64{12, 10, 7, 6, 4, 2},
									},
								},
							},
							Scores: []float32{1.2, 1.0, 0.7, 0.5, 0.4, 0.2},
							Topks:  []int64{2, 2, 2},
						},
					},
					subSearchNqOffset: [][]int64{{0, 2, 4}, {0, 2, 4}},
					cursors:           []int64{0, 0},
					topk:              2,
					nq:                3,
				},
				expectedIdx:     []int{1, 0, 1},
				expectedDataIdx: []int{0, 2, 4},
			},
		}
		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				for nqNum := int64(0); nqNum < test.args.nq; nqNum++ {
					idx, dataIdx := selectHighestScoreIndex(context.TODO(), test.args.subSearchResultData, test.args.subSearchNqOffset, test.args.cursors, nqNum)
					assert.Equal(t, test.expectedIdx[nqNum], idx)
					assert.Equal(t, test.expectedDataIdx[nqNum], int(dataIdx))
				}
			})
		}
	})

	t.Run("String ID", func(t *testing.T) {
		type args struct {
			subSearchResultData []*schemapb.SearchResultData
			subSearchNqOffset   [][]int64
			cursors             []int64
			topk                int64
			nq                  int64
		}
		tests := []struct {
			description string
			args        args

			expectedIdx     []int
			expectedDataIdx []int
		}{
			{
				description: "reduce 2 subSearchResultData",
				args: args{
					subSearchResultData: []*schemapb.SearchResultData{
						{
							Ids: &schemapb.IDs{
								IdField: &schemapb.IDs_StrId{
									StrId: &schemapb.StringArray{
										Data: []string{"11", "9", "8", "5", "3", "1"},
									},
								},
							},
							Scores: []float32{1.1, 0.9, 0.8, 0.5, 0.3, 0.1},
							Topks:  []int64{2, 2, 2},
						},
						{
							Ids: &schemapb.IDs{
								IdField: &schemapb.IDs_StrId{
									StrId: &schemapb.StringArray{
										Data: []string{"12", "10", "7", "6", "4", "2"},
									},
								},
							},
							Scores: []float32{1.2, 1.0, 0.7, 0.5, 0.4, 0.2},
							Topks:  []int64{2, 2, 2},
						},
					},
					subSearchNqOffset: [][]int64{{0, 2, 4}, {0, 2, 4}},
					cursors:           []int64{0, 0},
					topk:              2,
					nq:                3,
				},
				expectedIdx:     []int{1, 0, 1},
				expectedDataIdx: []int{0, 2, 4},
			},
		}
		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				for nqNum := int64(0); nqNum < test.args.nq; nqNum++ {
					idx, dataIdx := selectHighestScoreIndex(context.TODO(), test.args.subSearchResultData, test.args.subSearchNqOffset, test.args.cursors, nqNum)
					assert.Equal(t, test.expectedIdx[nqNum], idx)
					assert.Equal(t, test.expectedDataIdx[nqNum], int(dataIdx))
				}
			})
		}
	})
}

func TestTaskSearch_reduceSearchResultData(t *testing.T) {
	var (
		topk int64 = 5
		nq   int64 = 2
	)

	data := [][]int64{
		{10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
		{20, 19, 18, 17, 16, 15, 14, 13, 12, 11},
		{30, 29, 28, 27, 26, 25, 24, 23, 22, 21},
		{40, 39, 38, 37, 36, 35, 34, 33, 32, 31},
		{50, 49, 48, 47, 46, 45, 44, 43, 42, 41},
	}

	score := [][]float32{
		{10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
		{20, 19, 18, 17, 16, 15, 14, 13, 12, 11},
		{30, 29, 28, 27, 26, 25, 24, 23, 22, 21},
		{40, 39, 38, 37, 36, 35, 34, 33, 32, 31},
		{50, 49, 48, 47, 46, 45, 44, 43, 42, 41},
	}

	resultScore := []float32{-50, -49, -48, -47, -46, -45, -44, -43, -42, -41}

	t.Run("Offset limit", func(t *testing.T) {
		tests := []struct {
			description string
			offset      int64
			limit       int64

			outScore []float32
			outData  []int64
		}{
			{
				"offset 0, limit 5", 0, 5,
				[]float32{-50, -49, -48, -47, -46, -45, -44, -43, -42, -41},
				[]int64{50, 49, 48, 47, 46, 45, 44, 43, 42, 41},
			},
			{
				"offset 1, limit 4", 1, 4,
				[]float32{-49, -48, -47, -46, -44, -43, -42, -41},
				[]int64{49, 48, 47, 46, 44, 43, 42, 41},
			},
			{
				"offset 2, limit 3", 2, 3,
				[]float32{-48, -47, -46, -43, -42, -41},
				[]int64{48, 47, 46, 43, 42, 41},
			},
			{
				"offset 3, limit 2", 3, 2,
				[]float32{-47, -46, -42, -41},
				[]int64{47, 46, 42, 41},
			},
			{
				"offset 4, limit 1", 4, 1,
				[]float32{-46, -41},
				[]int64{46, 41},
			},
		}

		var results []*schemapb.SearchResultData
		for i := range data {
			r := getSearchResultData(nq, topk)

			r.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: data[i]}}
			r.Scores = score[i]
			r.Topks = []int64{5, 5}

			results = append(results, r)
		}

		queryInfo := &planpb.QueryInfo{
			GroupByFieldId: -1,
		}
		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				reduced, err := reduceSearchResult(context.TODO(), results,
					reduce.NewReduceSearchResultInfo(nq, topk).WithMetricType(metric.L2).WithPkType(schemapb.DataType_Int64).
						WithOffset(test.offset).WithGroupByFieldIdsFromProto(queryInfo.GetGroupByFieldId(), nil).WithGroupSize(queryInfo.GetGroupSize()), false)
				assert.NoError(t, err)
				assert.Equal(t, test.outData, reduced.GetResults().GetIds().GetIntId().GetData())
				assert.Equal(t, []int64{test.limit, test.limit}, reduced.GetResults().GetTopks())
				assert.Equal(t, test.limit, reduced.GetResults().GetTopK())
				assert.InDeltaSlice(t, test.outScore, reduced.GetResults().GetScores(), 10e-8)
			})
		}

		lessThanLimitTests := []struct {
			description string
			offset      int64
			limit       int64

			outLimit int64
			outScore []float32
			outData  []int64
		}{
			{
				"offset 0, limit 6", 0, 6, 5,
				[]float32{-50, -49, -48, -47, -46, -45, -44, -43, -42, -41},
				[]int64{50, 49, 48, 47, 46, 45, 44, 43, 42, 41},
			},
			{
				"offset 1, limit 5", 1, 5, 4,
				[]float32{-49, -48, -47, -46, -44, -43, -42, -41},
				[]int64{49, 48, 47, 46, 44, 43, 42, 41},
			},
			{
				"offset 2, limit 4", 2, 4, 3,
				[]float32{-48, -47, -46, -43, -42, -41},
				[]int64{48, 47, 46, 43, 42, 41},
			},
			{
				"offset 3, limit 3", 3, 3, 2,
				[]float32{-47, -46, -42, -41},
				[]int64{47, 46, 42, 41},
			},
			{
				"offset 4, limit 2", 4, 2, 1,
				[]float32{-46, -41},
				[]int64{46, 41},
			},
			{
				"offset 5, limit 1", 5, 1, 0,
				[]float32{},
				[]int64{},
			},
		}
		for _, test := range lessThanLimitTests {
			t.Run(test.description, func(t *testing.T) {
				reduced, err := reduceSearchResult(context.TODO(), results,
					reduce.NewReduceSearchResultInfo(nq, topk).WithMetricType(metric.L2).WithPkType(schemapb.DataType_Int64).WithOffset(test.offset).
						WithGroupByFieldIdsFromProto(queryInfo.GetGroupByFieldId(), nil).WithGroupSize(queryInfo.GetGroupSize()), false)
				assert.NoError(t, err)
				assert.Equal(t, test.outData, reduced.GetResults().GetIds().GetIntId().GetData())
				assert.Equal(t, []int64{test.outLimit, test.outLimit}, reduced.GetResults().GetTopks())
				assert.Equal(t, test.outLimit, reduced.GetResults().GetTopK())
				assert.InDeltaSlice(t, test.outScore, reduced.GetResults().GetScores(), 10e-8)
			})
		}
	})

	t.Run("Int64 ID", func(t *testing.T) {
		resultData := []int64{50, 49, 48, 47, 46, 45, 44, 43, 42, 41}

		var results []*schemapb.SearchResultData
		for i := range data {
			r := getSearchResultData(nq, topk)

			r.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: data[i]}}
			r.Scores = score[i]
			r.Topks = []int64{5, 5}

			results = append(results, r)
		}

		queryInfo := &planpb.QueryInfo{
			GroupByFieldId: -1,
		}

		reduced, err := reduceSearchResult(context.TODO(), results,
			reduce.NewReduceSearchResultInfo(nq, topk).WithMetricType(metric.L2).WithPkType(schemapb.DataType_Int64).WithGroupByFieldIdsFromProto(queryInfo.GetGroupByFieldId(), nil).WithGroupSize(queryInfo.GetGroupSize()), false)
		assert.NoError(t, err)
		assert.Equal(t, resultData, reduced.GetResults().GetIds().GetIntId().GetData())
		assert.Equal(t, []int64{5, 5}, reduced.GetResults().GetTopks())
		assert.Equal(t, int64(5), reduced.GetResults().GetTopK())
		assert.InDeltaSlice(t, resultScore, reduced.GetResults().GetScores(), 10e-8)
	})

	t.Run("String ID", func(t *testing.T) {
		resultData := []string{"50", "49", "48", "47", "46", "45", "44", "43", "42", "41"}

		var results []*schemapb.SearchResultData
		for i := range data {
			r := getSearchResultData(nq, topk)

			var strData []string
			for _, d := range data[i] {
				strData = append(strData, strconv.FormatInt(d, 10))
			}
			r.Ids.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: strData}}
			r.Scores = score[i]
			r.Topks = []int64{5, 5}

			results = append(results, r)
		}
		queryInfo := &planpb.QueryInfo{
			GroupByFieldId: -1,
		}
		reduced, err := reduceSearchResult(context.TODO(), results,
			reduce.NewReduceSearchResultInfo(nq, topk).WithMetricType(metric.L2).WithPkType(schemapb.DataType_VarChar).WithGroupByFieldIdsFromProto(queryInfo.GetGroupByFieldId(), nil).WithGroupSize(queryInfo.GetGroupSize()), false)

		assert.NoError(t, err)
		assert.Equal(t, resultData, reduced.GetResults().GetIds().GetStrId().GetData())
		assert.Equal(t, []int64{5, 5}, reduced.GetResults().GetTopks())
		assert.Equal(t, int64(5), reduced.GetResults().GetTopK())
		assert.InDeltaSlice(t, resultScore, reduced.GetResults().GetScores(), 10e-8)
	})
}

func TestTaskSearch_reduceGroupBySearchResultData(t *testing.T) {
	var (
		nq   int64 = 2
		topK int64 = 5
	)
	ids := [][]int64{
		{1, 3, 5, 7, 9, 1, 3, 5, 7, 9},
		{2, 4, 6, 8, 10, 2, 4, 6, 8, 10},
	}
	scores := [][]float32{
		{10, 8, 6, 4, 2, 10, 8, 6, 4, 2},
		{9, 7, 5, 3, 1, 9, 7, 5, 3, 1},
	}

	makePartialResult := func(ids []int64, scores []float32, groupByValues []int64, valids []bool) *schemapb.SearchResultData {
		result := getSearchResultData(nq, topK)
		result.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}
		result.Scores = scores
		result.Topks = []int64{topK, topK}
		result.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					ValidData: valids,
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: groupByValues,
						},
					},
				},
			},
		}
		return result
	}

	tests := []struct {
		name                  string
		inputs                []*schemapb.SearchResultData
		expectedIDs           []int64
		expectedScores        []float32
		expectedGroupByValues *schemapb.FieldData
	}{
		{
			name: "same group_by values",
			inputs: []*schemapb.SearchResultData{
				makePartialResult(ids[0], scores[0], []int64{1, 2, 3, 4, 5, 1, 2, 3, 4, 5}, nil),
				makePartialResult(ids[1], scores[1], []int64{1, 2, 3, 4, 5, 1, 2, 3, 4, 5}, nil),
			},
			expectedIDs:    []int64{1, 3, 5, 7, 9, 1, 3, 5, 7, 9},
			expectedScores: []float32{-10, -8, -6, -4, -2, -10, -8, -6, -4, -2},
			expectedGroupByValues: &schemapb.FieldData{
				Type:    schemapb.DataType_Int64,
				FieldId: 1,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5, 1, 2, 3, 4, 5}}},
					},
				},
			},
		},
		{
			name: "different group_by values",
			inputs: []*schemapb.SearchResultData{
				makePartialResult(ids[0], scores[0], []int64{1, 2, 3, 4, 5, 1, 2, 3, 4, 5}, nil),
				makePartialResult(ids[1], scores[1], []int64{6, 8, 3, 4, 5, 6, 8, 3, 4, 5}, nil),
			},
			expectedIDs:    []int64{1, 2, 3, 4, 5, 1, 2, 3, 4, 5},
			expectedScores: []float32{-10, -9, -8, -7, -6, -10, -9, -8, -7, -6},
			expectedGroupByValues: &schemapb.FieldData{
				Type:    schemapb.DataType_Int64,
				FieldId: 1,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 6, 2, 8, 3, 1, 6, 2, 8, 3}}},
					},
				},
			},
		},
		{
			name: "nullable group_by values",
			inputs: []*schemapb.SearchResultData{
				makePartialResult(ids[0], scores[0], []int64{1, 2, 3, 4, 0, 1, 2, 3, 4, 0}, []bool{true, true, true, true, false, true, true, true, true, false}),
				makePartialResult(ids[1], scores[1], []int64{1, 2, 3, 4, 0, 1, 2, 3, 4, 0}, []bool{true, true, true, true, false, true, true, true, true, false}),
			},
			expectedIDs:    []int64{1, 3, 5, 7, 9, 1, 3, 5, 7, 9},
			expectedScores: []float32{-10, -8, -6, -4, -2, -10, -8, -6, -4, -2},
			expectedGroupByValues: &schemapb.FieldData{
				Type:      schemapb.DataType_Int64,
				FieldId:   1,
				ValidData: []bool{true, true, true, true, false, true, true, true, true, false},
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, true, true, true, false, true, true, true, true, false},
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 0, 1, 2, 3, 4, 0}},
						},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			queryInfo := &planpb.QueryInfo{
				GroupByFieldId: 1,
				GroupSize:      1,
			}
			reduced, err := reduceSearchResult(context.TODO(), tt.inputs,
				reduce.NewReduceSearchResultInfo(nq, topK).
					WithMetricType(metric.L2).
					WithPkType(schemapb.DataType_Int64).
					WithGroupByFieldIdsFromProto(queryInfo.GetGroupByFieldId(), nil).
					WithGroupSize(queryInfo.GetGroupSize()), false)
			resultIDs := reduced.GetResults().GetIds().GetIntId().Data
			resultScores := reduced.GetResults().GetScores()
			// Unified reducer emits plural channel; single-field is slot 0.
			gbvs := reduced.GetResults().GetGroupByFieldValues()
			require.Len(t, gbvs, 1, "single-field group-by must emit one plural column")
			resultGroupByValues := gbvs[0]
			assert.EqualValues(t, tt.expectedIDs, resultIDs)
			assert.EqualValues(t, tt.expectedScores, resultScores)
			assert.EqualValues(t, tt.expectedGroupByValues, resultGroupByValues)
			assert.NoError(t, err)
		})
	}
}

func TestTaskSearch_reduceGroupBySearchResultDataWithOffset(t *testing.T) {
	var (
		nq     int64 = 1
		limit  int64 = 5
		offset int64 = 5
	)
	ids := [][]int64{
		{1, 3, 5, 7, 9},
		{2, 4, 6, 8, 10},
	}
	scores := [][]float32{
		{10, 8, 6, 4, 2},
		{9, 7, 5, 3, 1},
	}
	groupByValuesArr := [][]int64{
		{1, 3, 5, 7, 9},
		{2, 4, 6, 8, 10},
	}
	expectedIDs := []int64{6, 7, 8, 9, 10}
	expectedScores := []float32{-5, -4, -3, -2, -1}
	expectedGroupByValues := []int64{6, 7, 8, 9, 10}

	var results []*schemapb.SearchResultData
	for j := range ids {
		result := getSearchResultData(nq, limit+offset)
		result.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids[j]}}
		result.Scores = scores[j]
		result.Topks = []int64{limit}
		result.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: groupByValuesArr[j],
						},
					},
				},
			},
		}
		results = append(results, result)
	}

	queryInfo := &planpb.QueryInfo{
		GroupByFieldId: 1,
		GroupSize:      1,
	}
	reduced, err := reduceSearchResult(context.TODO(), results,
		reduce.NewReduceSearchResultInfo(nq, limit+offset).WithMetricType(metric.L2).WithPkType(schemapb.DataType_Int64).WithOffset(offset).WithGroupByFieldIdsFromProto(queryInfo.GetGroupByFieldId(), nil).WithGroupSize(queryInfo.GetGroupSize()), false)
	resultIDs := reduced.GetResults().GetIds().GetIntId().Data
	resultScores := reduced.GetResults().GetScores()
	gbvs := reduced.GetResults().GetGroupByFieldValues()
	require.Len(t, gbvs, 1, "single-field group-by must emit one plural column")
	resultGroupByValues := gbvs[0].GetScalars().GetLongData().GetData()
	assert.EqualValues(t, expectedIDs, resultIDs)
	assert.EqualValues(t, expectedScores, resultScores)
	assert.EqualValues(t, expectedGroupByValues, resultGroupByValues)
	assert.NoError(t, err)
}

func TestTaskSearch_reduceGroupBySearchWithGroupSizeMoreThanOne(t *testing.T) {
	var (
		nq   int64 = 2
		topK int64 = 5
	)
	ids := [][]int64{
		{1, 3, 5, 7, 9, 1, 3, 5, 7, 9},
		{2, 4, 6, 8, 10, 2, 4, 6, 8, 10},
	}
	scores := [][]float32{
		{10, 8, 6, 4, 2, 10, 8, 6, 4, 2},
		{9, 7, 5, 3, 1, 9, 7, 5, 3, 1},
	}

	groupByValuesArr := [][][]int64{
		{
			{1, 2, 3, 4, 5, 1, 2, 3, 4, 5},
			{1, 2, 3, 4, 5, 1, 2, 3, 4, 5},
		},
		{
			{1, 2, 3, 4, 5, 1, 2, 3, 4, 5},
			{6, 8, 3, 4, 5, 6, 8, 3, 4, 5},
		},
	}
	expectedIDs := [][]int64{
		{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
		{1, 2, 3, 4, 5, 6, 1, 2, 3, 4, 5, 6},
	}
	expectedScores := [][]float32{
		{-10, -9, -8, -7, -6, -5, -4, -3, -2, -1, -10, -9, -8, -7, -6, -5, -4, -3, -2, -1},
		{-10, -9, -8, -7, -6, -5, -10, -9, -8, -7, -6, -5},
	}
	expectedGroupByValues := [][]int64{
		{1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5},
		{1, 6, 2, 8, 3, 3, 1, 6, 2, 8, 3, 3},
	}

	for i, groupByValues := range groupByValuesArr {
		t.Run("Group By correctness", func(t *testing.T) {
			var results []*schemapb.SearchResultData
			for j := range ids {
				result := getSearchResultData(nq, topK)
				result.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids[j]}}
				result.Scores = scores[j]
				result.Topks = []int64{topK, topK}
				result.GroupByFieldValue = &schemapb.FieldData{
					Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{
									Data: groupByValues[j],
								},
							},
						},
					},
				}
				results = append(results, result)
			}
			queryInfo := &planpb.QueryInfo{
				GroupByFieldId: 1,
				GroupSize:      2,
			}
			reduced, err := reduceSearchResult(context.TODO(), results,
				reduce.NewReduceSearchResultInfo(nq, topK).WithMetricType(metric.L2).WithPkType(schemapb.DataType_Int64).WithGroupByFieldIdsFromProto(queryInfo.GetGroupByFieldId(), nil).WithGroupSize(queryInfo.GetGroupSize()), false)

			resultIDs := reduced.GetResults().GetIds().GetIntId().Data
			resultScores := reduced.GetResults().GetScores()
			gbvs := reduced.GetResults().GetGroupByFieldValues()
			require.Len(t, gbvs, 1, "single-field group-by must emit one plural column")
			resultGroupByValues := gbvs[0].GetScalars().GetLongData().GetData()
			assert.EqualValues(t, expectedIDs[i], resultIDs)
			assert.EqualValues(t, expectedScores[i], resultScores)
			assert.EqualValues(t, expectedGroupByValues[i], resultGroupByValues)
			assert.NoError(t, err)
		})
	}
}

func TestTaskSearch_reduceAdvanceSearchGroupBy(t *testing.T) {
	groupByField := int64(101)
	nq := int64(1)
	subSearchResultData := make([]*schemapb.SearchResultData, 0)
	topK := int64(3)
	{
		scores := []float32{0.9, 0.7, 0.65, 0.55, 0.52, 0.51, 0.5, 0.45, 0.43}
		ids := []int64{7, 5, 6, 11, 22, 14, 31, 23, 37}
		tops := []int64{9}
		groupFieldValue := []string{"aaa", "bbb", "ccc", "bbb", "bbb", "ccc", "aaa", "ccc", "aaa"}
		groupByVals := getFieldData("string", groupByField, schemapb.DataType_VarChar, groupFieldValue, 1)
		result1 := &schemapb.SearchResultData{
			Scores: scores,
			TopK:   topK,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{
						Data: ids,
					},
				},
			},
			NumQueries:        nq,
			Topks:             tops,
			GroupByFieldValue: groupByVals,
		}
		subSearchResultData = append(subSearchResultData, result1)
	}
	{
		scores := []float32{0.83, 0.72, 0.72, 0.65, 0.63, 0.55, 0.52, 0.51, 0.48}
		ids := []int64{17, 15, 16, 21, 32, 24, 41, 33, 27}
		tops := []int64{9}
		groupFieldValue := []string{"xxx", "bbb", "ddd", "bbb", "bbb", "ddd", "xxx", "ddd", "xxx"}
		groupByVals := getFieldData("string", groupByField, schemapb.DataType_VarChar, groupFieldValue, 1)
		result2 := &schemapb.SearchResultData{
			TopK:   topK,
			Scores: scores,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{
						Data: ids,
					},
				},
			},
			Topks:             tops,
			NumQueries:        nq,
			GroupByFieldValue: groupByVals,
		}
		subSearchResultData = append(subSearchResultData, result2)
	}
	groupSize := int64(3)

	reducedRes, err := reduceSearchResult(context.Background(), subSearchResultData,
		reduce.NewReduceSearchResultInfo(nq, topK).WithMetricType(metric.IP).WithPkType(schemapb.DataType_Int64).WithGroupByFieldIdsFromProto(groupByField, nil).WithGroupSize(groupSize).WithAdvance(true), false)
	assert.NoError(t, err)
	// reduce_advance_groupby will only merge results from different delegator without reducing any result
	assert.Equal(t, 18, len(reducedRes.GetResults().Ids.GetIntId().Data))
	assert.Equal(t, 18, len(reducedRes.GetResults().GetScores()))
	assert.Equal(t, 18, len(reducedRes.GetResults().GetGroupByFieldValues()[0].GetScalars().GetStringData().Data))
	assert.Equal(t, topK, reducedRes.GetResults().GetTopK())
	assert.Equal(t, []int64{18}, reducedRes.GetResults().GetTopks())

	assert.Equal(t, []int64{7, 5, 6, 11, 22, 14, 31, 23, 37, 17, 15, 16, 21, 32, 24, 41, 33, 27}, reducedRes.GetResults().Ids.GetIntId().Data)
	assert.Equal(t, []float32{0.9, 0.7, 0.65, 0.55, 0.52, 0.51, 0.5, 0.45, 0.43, 0.83, 0.72, 0.72, 0.65, 0.63, 0.55, 0.52, 0.51, 0.48}, reducedRes.GetResults().GetScores())
	assert.Equal(t, []string{"aaa", "bbb", "ccc", "bbb", "bbb", "ccc", "aaa", "ccc", "aaa", "xxx", "bbb", "ddd", "bbb", "bbb", "ddd", "xxx", "ddd", "xxx"}, reducedRes.GetResults().GetGroupByFieldValues()[0].GetScalars().GetStringData().Data)
}

func TestTaskSearch_reduceAdvanceSearchGroupByShortCut(t *testing.T) {
	groupByField := int64(101)
	nq := int64(1)
	subSearchResultData := make([]*schemapb.SearchResultData, 0)
	topK := int64(3)
	{
		scores := []float32{0.9, 0.7, 0.65, 0.55, 0.52, 0.51, 0.5, 0.45, 0.43}
		ids := []int64{7, 5, 6, 11, 22, 14, 31, 23, 37}
		tops := []int64{9}
		groupFieldValue := []string{"aaa", "bbb", "ccc", "bbb", "bbb", "ccc", "aaa", "ccc", "aaa"}
		groupByVals := getFieldData("string", groupByField, schemapb.DataType_VarChar, groupFieldValue, 1)
		result1 := &schemapb.SearchResultData{
			Scores: scores,
			TopK:   topK,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{
						Data: ids,
					},
				},
			},
			NumQueries:        nq,
			Topks:             tops,
			GroupByFieldValue: groupByVals,
		}
		subSearchResultData = append(subSearchResultData, result1)
	}
	groupSize := int64(3)

	reducedRes, err := reduceSearchResult(context.Background(), subSearchResultData,
		reduce.NewReduceSearchResultInfo(nq, topK).WithMetricType(metric.IP).WithPkType(schemapb.DataType_Int64).WithGroupByFieldIdsFromProto(groupByField, nil).WithGroupSize(groupSize).WithAdvance(true), false)

	assert.NoError(t, err)
	// reduce_advance_groupby will only merge results from different delegator without reducing any result
	assert.Equal(t, 9, len(reducedRes.GetResults().Ids.GetIntId().Data))
	assert.Equal(t, 9, len(reducedRes.GetResults().GetScores()))
	assert.Equal(t, 9, len(reducedRes.GetResults().GetGroupByFieldValues()[0].GetScalars().GetStringData().Data))
	assert.Equal(t, topK, reducedRes.GetResults().GetTopK())
	assert.Equal(t, []int64{9}, reducedRes.GetResults().GetTopks())

	assert.Equal(t, []int64{7, 5, 6, 11, 22, 14, 31, 23, 37}, reducedRes.GetResults().Ids.GetIntId().Data)
	assert.Equal(t, []float32{0.9, 0.7, 0.65, 0.55, 0.52, 0.51, 0.5, 0.45, 0.43}, reducedRes.GetResults().GetScores())
	assert.Equal(t, []string{"aaa", "bbb", "ccc", "bbb", "bbb", "ccc", "aaa", "ccc", "aaa"}, reducedRes.GetResults().GetGroupByFieldValues()[0].GetScalars().GetStringData().Data)
}

func TestTaskSearch_reduceAdvanceSearchGroupByMultipleNq(t *testing.T) {
	groupByField := int64(101)
	nq := int64(2)
	subSearchResultData := make([]*schemapb.SearchResultData, 0)
	topK := int64(2)
	groupSize := int64(2)
	{
		scores := []float32{0.9, 0.7, 0.65, 0.55, 0.51, 0.5, 0.45, 0.43}
		ids := []int64{7, 5, 6, 11, 14, 31, 23, 37}
		tops := []int64{4, 4}
		groupFieldValue := []string{"ccc", "bbb", "ccc", "bbb", "aaa", "xxx", "xxx", "aaa"}
		groupByVals := getFieldData("string", groupByField, schemapb.DataType_VarChar, groupFieldValue, 1)
		result1 := &schemapb.SearchResultData{
			Scores: scores,
			TopK:   topK,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{
						Data: ids,
					},
				},
			},
			NumQueries:        nq,
			Topks:             tops,
			GroupByFieldValue: groupByVals,
		}
		subSearchResultData = append(subSearchResultData, result1)
	}
	{
		scores := []float32{0.83, 0.72, 0.72, 0.65, 0.63, 0.55, 0.52, 0.51}
		ids := []int64{17, 15, 16, 21, 32, 24, 41, 33}
		tops := []int64{4, 4}
		groupFieldValue := []string{"ddd", "bbb", "ddd", "bbb", "rrr", "sss", "rrr", "sss"}
		groupByVals := getFieldData("string", groupByField, schemapb.DataType_VarChar, groupFieldValue, 1)
		result2 := &schemapb.SearchResultData{
			TopK:   topK,
			Scores: scores,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{
						Data: ids,
					},
				},
			},
			Topks:             tops,
			NumQueries:        nq,
			GroupByFieldValue: groupByVals,
		}
		subSearchResultData = append(subSearchResultData, result2)
	}

	reducedRes, err := reduceSearchResult(context.Background(), subSearchResultData,
		reduce.NewReduceSearchResultInfo(nq, topK).WithMetricType(metric.IP).WithPkType(schemapb.DataType_Int64).WithGroupByFieldIdsFromProto(groupByField, nil).WithGroupSize(groupSize).WithAdvance(true), false)
	assert.NoError(t, err)
	// reduce_advance_groupby will only merge results from different delegator without reducing any result
	assert.Equal(t, 16, len(reducedRes.GetResults().Ids.GetIntId().Data))
	assert.Equal(t, 16, len(reducedRes.GetResults().GetScores()))
	assert.Equal(t, 16, len(reducedRes.GetResults().GetGroupByFieldValues()[0].GetScalars().GetStringData().Data))

	assert.Equal(t, topK, reducedRes.GetResults().GetTopK())
	assert.Equal(t, []int64{8, 8}, reducedRes.GetResults().GetTopks())

	assert.Equal(t, []int64{7, 5, 6, 11, 17, 15, 16, 21, 14, 31, 23, 37, 32, 24, 41, 33}, reducedRes.GetResults().Ids.GetIntId().Data)
	assert.Equal(t, []float32{0.9, 0.7, 0.65, 0.55, 0.83, 0.72, 0.72, 0.65, 0.51, 0.5, 0.45, 0.43, 0.63, 0.55, 0.52, 0.51}, reducedRes.GetResults().GetScores())
	assert.Equal(t, []string{"ccc", "bbb", "ccc", "bbb", "ddd", "bbb", "ddd", "bbb", "aaa", "xxx", "xxx", "aaa", "rrr", "sss", "rrr", "sss"}, reducedRes.GetResults().GetGroupByFieldValues()[0].GetScalars().GetStringData().Data)

	fmt.Println(reducedRes.GetResults().Ids.GetIntId().Data)
	fmt.Println(reducedRes.GetResults().GetScores())
	fmt.Println(reducedRes.GetResults().GetGroupByFieldValues()[0].GetScalars().GetStringData().Data)
}

func TestSearchTask_parseSearchInfo(t *testing.T) {
	t.Run("parseSearchInfo no error", func(t *testing.T) {
		var targetOffset int64 = 200

		normalParam := getValidSearchParams()

		noMetricTypeParams := getBaseSearchParams()
		noMetricTypeParams = append(noMetricTypeParams, &commonpb.KeyValuePair{
			Key:   ParamsKey,
			Value: `{"nprobe": 10}`,
		})

		noSearchParams := getBaseSearchParams()
		noSearchParams = append(noSearchParams, &commonpb.KeyValuePair{
			Key:   common.MetricTypeKey,
			Value: metric.L2,
		})

		offsetParam := getValidSearchParams()
		offsetParam = append(offsetParam, &commonpb.KeyValuePair{
			Key:   OffsetKey,
			Value: strconv.FormatInt(targetOffset, 10),
		})

		tests := []struct {
			description string
			validParams []*commonpb.KeyValuePair
		}{
			{"noMetricType", noMetricTypeParams},
			{"noSearchParams", noSearchParams},
			{"normal", normalParam},
			{"offsetParam", offsetParam},
		}

		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				searchInfo, err := parseSearchInfo(test.validParams, nil, nil, false)
				assert.NoError(t, err)
				assert.NotNil(t, searchInfo.planInfo)
				if test.description == "offsetParam" {
					assert.Equal(t, targetOffset, searchInfo.offset)
				}
			})
		}
	})

	t.Run("parseSearchInfo externalLimit", func(t *testing.T) {
		var externalLimit int64 = 200
		offsetParam := getValidSearchParams()
		offsetParam = append(offsetParam, &commonpb.KeyValuePair{
			Key:   OffsetKey,
			Value: strconv.FormatInt(10, 10),
		})
		rank := &rankParams{
			limit: externalLimit,
		}

		searchInfo, err := parseSearchInfo(offsetParam, nil, rank, false)
		assert.NoError(t, err)
		assert.NotNil(t, searchInfo.planInfo)
		assert.Equal(t, int64(10), searchInfo.planInfo.GetTopk())
		assert.Equal(t, int64(0), searchInfo.offset)
	})

	t.Run("parseSearchInfo groupBy info for hybrid search", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				// group-by now checks the field type, so the fixtures carry one
				{FieldID: 101, Name: "c1", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "c2", DataType: schemapb.DataType_Int64},
				{FieldID: 103, Name: "c3", DataType: schemapb.DataType_VarChar},
			},
		}
		// 1. first parse rank params
		// outer params require to group by field 101 and groupSize=3 and strictGroupSize=false
		testRankParamsPairs := getValidSearchParams()
		testRankParamsPairs = append(testRankParamsPairs, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "c1",
		})
		testRankParamsPairs = append(testRankParamsPairs, &commonpb.KeyValuePair{
			Key:   GroupSizeKey,
			Value: strconv.FormatInt(3, 10),
		})
		testRankParamsPairs = append(testRankParamsPairs, &commonpb.KeyValuePair{
			Key:   StrictGroupSize,
			Value: "false",
		})
		testRankParamsPairs = append(testRankParamsPairs, &commonpb.KeyValuePair{
			Key:   LimitKey,
			Value: "100",
		})
		testRankParams, err := parseRankParams(testRankParamsPairs, schema, false)
		assert.NoError(t, err)

		// 2. parse search params for sub request in hybridsearch
		params := getValidSearchParams()
		// inner params require to group by field 103 and groupSize=10 and strictGroupSize=true
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "c3",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupSizeKey,
			Value: strconv.FormatInt(10, 10),
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   StrictGroupSize,
			Value: "true",
		})

		searchInfo, err := parseSearchInfo(params, schema, testRankParams, false)
		assert.NoError(t, err)
		assert.NotNil(t, searchInfo.planInfo)

		// all group_by related parameters should be aligned to parameters
		// set by main request rather than inner sub request. The sub-search
		// keeps group_size * proxy.hybridSearchGroupSizeFactor per group.
		assert.Equal(t, int64(101), searchInfo.planInfo.GetGroupByFieldId())
		assert.Equal(t, int64(3), searchInfo.planInfo.GetGroupSize())
		assert.Equal(t, int64(9), searchInfo.planInfo.GetMaxGroupSize())
		assert.False(t, searchInfo.planInfo.GetStrictGroupSize())
	})

	t.Run("parseSearchInfo error", func(t *testing.T) {
		spNoTopk := []*commonpb.KeyValuePair{{
			Key:   AnnsFieldKey,
			Value: testFloatVecField,
		}}

		spInvalidTopk := append(spNoTopk, &commonpb.KeyValuePair{
			Key:   TopKKey,
			Value: "invalid",
		})

		spInvalidTopk65536 := append(spNoTopk, &commonpb.KeyValuePair{
			Key:   TopKKey,
			Value: "65536",
		})

		spNoMetricType := append(spNoTopk, &commonpb.KeyValuePair{
			Key:   TopKKey,
			Value: "10",
		})

		spInvalidTopkPlusOffset := append(spNoTopk, &commonpb.KeyValuePair{
			Key:   OffsetKey,
			Value: "65535",
		})

		spNoSearchParams := append(spNoMetricType, &commonpb.KeyValuePair{
			Key:   common.MetricTypeKey,
			Value: metric.L2,
		})

		// no roundDecimal is valid
		noRoundDecimal := append(spNoSearchParams, &commonpb.KeyValuePair{
			Key:   ParamsKey,
			Value: `{"nprobe": 10}`,
		})

		spInvalidRoundDecimal2 := append(noRoundDecimal, &commonpb.KeyValuePair{
			Key:   RoundDecimalKey,
			Value: "1000",
		})

		spInvalidRoundDecimal := append(noRoundDecimal, &commonpb.KeyValuePair{
			Key:   RoundDecimalKey,
			Value: "invalid",
		})

		spInvalidOffsetNoInt := append(noRoundDecimal, &commonpb.KeyValuePair{
			Key:   OffsetKey,
			Value: "invalid",
		})

		spInvalidOffsetNegative := append(noRoundDecimal, &commonpb.KeyValuePair{
			Key:   OffsetKey,
			Value: "-1",
		})

		spInvalidOffsetTooLarge := append(noRoundDecimal, &commonpb.KeyValuePair{
			Key:   OffsetKey,
			Value: "16386",
		})

		tests := []struct {
			description   string
			invalidParams []*commonpb.KeyValuePair
		}{
			{"No_topk", spNoTopk},
			{"Invalid_topk", spInvalidTopk},
			{"Invalid_topk_65536", spInvalidTopk65536},
			{"Invalid_topk_plus_offset", spInvalidTopkPlusOffset},
			{"Invalid_round_decimal", spInvalidRoundDecimal},
			{"Invalid_round_decimal_1000", spInvalidRoundDecimal2},
			{"Invalid_offset_not_int", spInvalidOffsetNoInt},
			{"Invalid_offset_negative", spInvalidOffsetNegative},
			{"Invalid_offset_too_large", spInvalidOffsetTooLarge},
		}

		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				searchInfo, err := parseSearchInfo(test.invalidParams, nil, nil, false)
				assert.Error(t, err)
				assert.Nil(t, searchInfo)

				t.Logf("err=%s", err)
			})
		}

		t.Run("range_filter_without_radius", func(t *testing.T) {
			// range_filter without radius should be rejected: range_filter is a secondary
			// bound that only makes sense when a primary radius boundary is also set.
			// Without radius, the engine silently ignores range_filter and falls back to
			// regular top-K search (issue #48915).
			spRangeFilterOnly := make([]*commonpb.KeyValuePair, len(noRoundDecimal))
			copy(spRangeFilterOnly, noRoundDecimal)
			resetSearchParamsValue(spRangeFilterOnly, ParamsKey, `{"nprobe": 10, "range_filter": 0.5}`)
			searchInfo, err := parseSearchInfo(spRangeFilterOnly, nil, nil, false)
			assert.Error(t, err)
			assert.Nil(t, searchInfo)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.Contains(t, err.Error(), "range_filter")
			assert.Contains(t, err.Error(), "radius")
		})

		t.Run("range_filter_with_not_radius_key", func(t *testing.T) {
			// "not_radius" contains "radius" as a substring; a naive strings.Contains
			// check would falsely treat this as a range search and skip the validation.
			// gjson.Get does an exact JSON key lookup so this must still be rejected.
			spBadKey := make([]*commonpb.KeyValuePair, len(noRoundDecimal))
			copy(spBadKey, noRoundDecimal)
			resetSearchParamsValue(spBadKey, ParamsKey, `{"nprobe": 10, "not_radius": 1, "range_filter": 0.5}`)
			searchInfo, err := parseSearchInfo(spBadKey, nil, nil, false)
			assert.Error(t, err)
			assert.Nil(t, searchInfo)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.Contains(t, err.Error(), "range_filter")
			assert.Contains(t, err.Error(), "radius")
		})
	})
	t.Run("check iterator and groupBy", func(t *testing.T) {
		normalParam := getValidSearchParams()
		normalParam = append(normalParam, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		normalParam = append(normalParam, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "string_field",
		})
		fields := make([]*schemapb.FieldSchema, 0)
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  int64(101),
			Name:     "string_field",
			DataType: schemapb.DataType_VarChar,
		})
		schema := &schemapb.CollectionSchema{
			Fields: fields,
		}
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, false)
		assert.Nil(t, searchInfo)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})
	t.Run("check range-search and groupBy", func(t *testing.T) {
		normalParam := getValidSearchParams()
		resetSearchParamsValue(normalParam, ParamsKey, `{"nprobe": 10, "radius":0.2}`)
		normalParam = append(normalParam, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "string_field",
		})
		fields := make([]*schemapb.FieldSchema, 0)
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  int64(101),
			Name:     "string_field",
			DataType: schemapb.DataType_VarChar,
		})
		schema := &schemapb.CollectionSchema{
			Fields: fields,
		}
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, false)
		assert.Nil(t, searchInfo)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})
	t.Run("check nullable and groupBy", func(t *testing.T) {
		normalParam := getValidSearchParams()
		normalParam = append(normalParam, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "string_field",
		})
		fields := make([]*schemapb.FieldSchema, 0)
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  int64(101),
			Name:     "string_field",
			DataType: schemapb.DataType_VarChar,
			Nullable: true,
		})
		schema := &schemapb.CollectionSchema{
			Fields: fields,
		}
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, false)
		assert.NotNil(t, searchInfo)
		assert.NoError(t, err)
	})
	t.Run("check iterator and topK", func(t *testing.T) {
		normalParam := getValidSearchParams()
		normalParam = append(normalParam, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		resetSearchParamsValue(normalParam, TopKKey, `1024000`)
		fields := make([]*schemapb.FieldSchema, 0)
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  int64(101),
			Name:     "string_field",
			DataType: schemapb.DataType_VarChar,
		})
		schema := &schemapb.CollectionSchema{
			Fields: fields,
		}
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, false)
		assert.NotNil(t, searchInfo)
		assert.NoError(t, err)
		assert.Equal(t, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64(), searchInfo.planInfo.GetTopk())
	})

	t.Run("check largeTopK uses dedicated topK limit", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QuotaConfig.TopKLimit.Key, "100")
		paramtable.Get().Save(paramtable.Get().QuotaConfig.LargeTopKLimit.Key, "200")
		defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.TopKLimit.Key)
		defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.LargeTopKLimit.Key)

		param := getValidSearchParams()
		resetSearchParamsValue(param, TopKKey, `150`)

		_, err := parseSearchInfo(param, nil, nil, false)
		assert.Error(t, err)

		searchInfo, err := parseSearchInfo(param, nil, nil, true)
		assert.NoError(t, err)
		assert.Equal(t, int64(150), searchInfo.planInfo.GetTopk())
	})

	t.Run("check iterator uses largeTopK limit fallback", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().QuotaConfig.TopKLimit.Key, "100")
		paramtable.Get().Save(paramtable.Get().QuotaConfig.LargeTopKLimit.Key, "200")
		defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.TopKLimit.Key)
		defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.LargeTopKLimit.Key)

		param := getValidSearchParams()
		param = append(param, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		resetSearchParamsValue(param, TopKKey, `250`)

		searchInfo, err := parseSearchInfo(param, nil, nil, false)
		assert.NoError(t, err)
		assert.Equal(t, int64(100), searchInfo.planInfo.GetTopk())

		searchInfo, err = parseSearchInfo(param, nil, nil, true)
		assert.NoError(t, err)
		assert.Equal(t, int64(200), searchInfo.planInfo.GetTopk())
	})

	t.Run("check correctness of group size", func(t *testing.T) {
		normalParam := getValidSearchParams()
		normalParam = append(normalParam, &commonpb.KeyValuePair{
			Key:   GroupSizeKey,
			Value: "128",
		})
		fields := make([]*schemapb.FieldSchema, 0)
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  int64(101),
			Name:     "string_field",
			DataType: schemapb.DataType_VarChar,
		})
		schema := &schemapb.CollectionSchema{
			Fields: fields,
		}
		_, err := parseSearchInfo(normalParam, schema, nil, false)
		assert.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), "exceeds configured max group size"))
		{
			resetSearchParamsValue(normalParam, GroupSizeKey, `10`)
			searchInfo, err := parseSearchInfo(normalParam, schema, nil, false)
			assert.NoError(t, err)
			assert.Equal(t, int64(10), searchInfo.planInfo.GroupSize)
		}
		{
			resetSearchParamsValue(normalParam, GroupSizeKey, `-1`)
			_, err := parseSearchInfo(normalParam, schema, nil, false)
			assert.Error(t, err)
			assert.True(t, strings.Contains(err.Error(), "is negative"))
		}
		{
			resetSearchParamsValue(normalParam, GroupSizeKey, `xxx`)
			_, err := parseSearchInfo(normalParam, schema, nil, false)
			assert.Error(t, err)
			assert.True(t, strings.Contains(err.Error(), "failed to parse input group size"))
		}
	})

	t.Run("check search iterator v2", func(t *testing.T) {
		kBatchSize := uint32(10)
		generateValidParamsForSearchIteratorV2 := func() []*commonpb.KeyValuePair {
			param := getValidSearchParams()
			return append(param,
				&commonpb.KeyValuePair{
					Key:   SearchIterV2Key,
					Value: "True",
				},
				&commonpb.KeyValuePair{
					Key:   IteratorField,
					Value: "True",
				},
				&commonpb.KeyValuePair{
					Key:   SearchIterBatchSizeKey,
					Value: fmt.Sprintf("%d", kBatchSize),
				},
			)
		}

		t.Run("iteratorV2 normal", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			searchInfo, err := parseSearchInfo(param, nil, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo.planInfo)
			assert.NotEmpty(t, searchInfo.planInfo.SearchIteratorV2Info.Token)
			assert.Equal(t, kBatchSize, searchInfo.planInfo.SearchIteratorV2Info.BatchSize)
			assert.Len(t, searchInfo.planInfo.SearchIteratorV2Info.Token, 36)
			assert.Equal(t, int64(kBatchSize), searchInfo.planInfo.GetTopk()) // compatibility
		})

		t.Run("iteratorV2 without isIterator", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, IteratorField, "False")
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "both")
		})

		t.Run("iteratorV2 with groupBy", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   GroupByFieldKey,
				Value: "string_field",
			})
			fields := make([]*schemapb.FieldSchema, 0)
			fields = append(fields, &schemapb.FieldSchema{
				FieldID:  int64(101),
				Name:     "string_field",
				DataType: schemapb.DataType_VarChar,
			})
			schema := &schemapb.CollectionSchema{
				Fields: fields,
			}
			_, err := parseSearchInfo(param, schema, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "roupBy")
		})

		t.Run("iteratorV2 with offset", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   OffsetKey,
				Value: "10",
			})
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "offset")
		})

		t.Run("iteratorV2 invalid token", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   SearchIterIdKey,
				Value: "invalid_token",
			})
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "invalid token format")
		})

		t.Run("iteratorV2 passed token must be same", func(t *testing.T) {
			token, err := uuid.NewRandom()
			assert.NoError(t, err)
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   SearchIterIdKey,
				Value: token.String(),
			})
			searchInfo, err := parseSearchInfo(param, nil, nil, false)
			assert.NoError(t, err)
			assert.NotEmpty(t, searchInfo.planInfo.SearchIteratorV2Info.Token)
			assert.Equal(t, token.String(), searchInfo.planInfo.SearchIteratorV2Info.Token)
		})

		t.Run("iteratorV2 batch size", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, "1.123")
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is invalid")
		})

		t.Run("iteratorV2 batch size", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, "")
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is required")
		})

		t.Run("iteratorV2 batch size negative", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, "-1")
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is invalid")
		})

		t.Run("iteratorV2 batch size too large", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, fmt.Sprintf("%d", paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64()+1))
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is invalid")
		})

		t.Run("iteratorV2 batch size uses largeTopK limit", func(t *testing.T) {
			paramtable.Get().Save(paramtable.Get().QuotaConfig.TopKLimit.Key, "100")
			paramtable.Get().Save(paramtable.Get().QuotaConfig.LargeTopKLimit.Key, "200")
			defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.TopKLimit.Key)
			defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.LargeTopKLimit.Key)

			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, "150")

			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is invalid")

			searchInfo, err := parseSearchInfo(param, nil, nil, true)
			assert.NoError(t, err)
			assert.Equal(t, uint32(150), searchInfo.planInfo.SearchIteratorV2Info.BatchSize)
			assert.Equal(t, int64(150), searchInfo.planInfo.GetTopk())
		})

		t.Run("iteratorV2 last bound", func(t *testing.T) {
			kLastBound := float32(1.123)
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   SearchIterLastBoundKey,
				Value: fmt.Sprintf("%f", kLastBound),
			})
			searchInfo, err := parseSearchInfo(param, nil, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo.planInfo)
			assert.Equal(t, kLastBound, *searchInfo.planInfo.SearchIteratorV2Info.LastBound)
		})

		t.Run("iteratorV2 invalid last bound", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   SearchIterLastBoundKey,
				Value: "xxx",
			})
			_, err := parseSearchInfo(param, nil, nil, false)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "failed to parse input last bound")
		})
	})

	t.Run("check vector array unsupported features", func(t *testing.T) {
		// Helper function to create a schema with vector array field
		createSchemaWithVectorArray := func(annsFieldName string) *schemapb.CollectionSchema {
			return &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:      100,
						Name:         "id",
						DataType:     schemapb.DataType_Int64,
						IsPrimaryKey: true,
					},
					{
						FieldID:  101,
						Name:     "normal_vector",
						DataType: schemapb.DataType_FloatVector,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.DimKey, Value: "128"},
						},
					},
					{
						FieldID:  102,
						Name:     "group_field",
						DataType: schemapb.DataType_VarChar,
					},
				},
				StructArrayFields: []*schemapb.StructArrayFieldSchema{
					{
						FieldID: 103,
						Name:    "struct_array_field",
						Fields: []*schemapb.FieldSchema{
							{
								FieldID:     104,
								Name:        annsFieldName,
								DataType:    schemapb.DataType_ArrayOfVector,
								ElementType: schemapb.DataType_FloatVector,
								TypeParams: []*commonpb.KeyValuePair{
									{Key: common.DimKey, Value: "128"},
								},
							},
						},
					},
				},
			}
		}

		// Helper function to create search params with anns field
		createSearchParams := func(annsFieldName string) []*commonpb.KeyValuePair {
			return []*commonpb.KeyValuePair{
				{
					Key:   AnnsFieldKey,
					Value: annsFieldName,
				},
				{
					Key:   TopKKey,
					Value: "10",
				},
				{
					Key:   common.MetricTypeKey,
					Value: metric.MaxSim,
				},
				{
					Key:   ParamsKey,
					Value: `{"nprobe": 10}`,
				},
				{
					Key:   RoundDecimalKey,
					Value: "-1",
				},
				{
					Key:   IgnoreGrowingKey,
					Value: "false",
				},
			}
		}

		// ArrayOfVector-specific validation (range / iterator / group-by) has been
		// moved out of parseSearchInfo. The checks below verify that parseSearchInfo
		// now passes regardless of those features; the real rejections are asserted
		// in TestSearchTask_ArrayOfVectorSimpleSearch and
		// TestSearchTask_ArrayOfVectorHybridSearch.
		t.Run("vector array with range search passes parseSearchInfo", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("embeddings_list")

			// Add radius parameter for range search
			resetSearchParamsValue(params, ParamsKey, `{"nprobe": 10, "radius": 0.2}`)

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
		})

		t.Run("vector array with group by passes parseSearchInfo", func(t *testing.T) {
			// Group by validation for ArrayOfVector is now handled in initSearchRequest(),
			// so parseSearchInfo should pass regardless of group by field.
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("embeddings_list")

			// Add group by parameter (non-PK field)
			params = append(params, &commonpb.KeyValuePair{
				Key:   GroupByFieldKey,
				Value: "group_field",
			})

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
		})

		t.Run("vector array with iterator passes parseSearchInfo", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("embeddings_list")

			// Add iterator parameter
			params = append(params, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
		})

		t.Run("vector array with iterator v2 passes parseSearchInfo", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("embeddings_list")

			// Add iterator v2 parameters
			params = append(params,
				&commonpb.KeyValuePair{
					Key:   SearchIterV2Key,
					Value: "True",
				},
				&commonpb.KeyValuePair{
					Key:   IteratorField,
					Value: "True",
				},
				&commonpb.KeyValuePair{
					Key:   SearchIterBatchSizeKey,
					Value: "10",
				},
			)

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
		})

		t.Run("normal search on vector array should succeed", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("embeddings_list")

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			assert.NotNil(t, searchInfo.planInfo)
		})

		t.Run("normal vector field with range search should succeed", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("normal_vector")

			// Add radius parameter for range search
			resetSearchParamsValue(params, ParamsKey, `{"nprobe": 10, "radius": 0.2}`)

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			assert.NotNil(t, searchInfo.planInfo)
		})

		t.Run("normal vector field with group by should succeed", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("normal_vector")

			// Add group by parameter
			params = append(params, &commonpb.KeyValuePair{
				Key:   GroupByFieldKey,
				Value: "group_field",
			})

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			assert.NotNil(t, searchInfo.planInfo)
			assert.Equal(t, int64(102), searchInfo.planInfo.GroupByFieldId)
		})

		t.Run("normal vector field with iterator should succeed", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("normal_vector")

			// Add iterator parameter
			params = append(params, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			assert.NotNil(t, searchInfo.planInfo)
		})

		t.Run("no anns field specified", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := getValidSearchParams()
			// Don't specify anns field

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			// Should not trigger vector array validation without anns field
		})

		t.Run("non-existent anns field", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("non_existent_field")

			searchInfo, err := parseSearchInfo(params, schema, nil, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			// Should not trigger vector array validation for non-existent field
		})

		t.Run("hybrid search with outer group by on vector array passes parseSearchInfo", func(t *testing.T) {
			// Hybrid + ArrayOfVector + group-by is rejected in initAdvancedSearchRequest,
			// not in parseSearchInfo. This subtest verifies the parse step no longer fails.
			schema := createSchemaWithVectorArray("embeddings_list")

			// Create rank params with group by
			rankParams := getValidSearchParams()
			rankParams = append(rankParams,
				&commonpb.KeyValuePair{
					Key:   GroupByFieldKey,
					Value: "group_field",
				},
				&commonpb.KeyValuePair{
					Key:   LimitKey,
					Value: "100",
				},
			)

			parsedRankParams, err := parseRankParams(rankParams, schema, false)
			assert.NoError(t, err)

			searchParams := createSearchParams("embeddings_list")
			searchInfo, err := parseSearchInfo(searchParams, schema, parsedRankParams, false)
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
		})
	})

	t.Run("parseSearchInfo groupBy info with JSON path parameters", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "c1"},
				{FieldID: 102, Name: "c2"},
				{FieldID: 103, Name: "c3", DataType: schemapb.DataType_JSON},
			},
		}

		// Test JSON path parameters
		params := getValidSearchParams()
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "c3",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupSizeKey,
			Value: "5",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   StrictGroupSize,
			Value: "true",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   JSONPath,
			Value: "c3[\"product_info\"][\"brand\"]",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   JSONType,
			Value: "VarChar",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   StrictCastKey,
			Value: "true",
		})

		searchInfo, err := parseSearchInfo(params, schema, nil, false)
		assert.NoError(t, err)
		assert.NotNil(t, searchInfo.planInfo)

		// Verify JSON-related parameters are correctly parsed
		assert.Equal(t, "/product_info/brand", searchInfo.planInfo.GetJsonPath())
		assert.Equal(t, schemapb.DataType_VarChar, searchInfo.planInfo.GetJsonType())
		assert.True(t, searchInfo.planInfo.GetStrictCast())

		// Verify other groupBy parameters
		assert.Equal(t, int64(103), searchInfo.planInfo.GetGroupByFieldId())
		assert.Equal(t, int64(5), searchInfo.planInfo.GetGroupSize())
		assert.True(t, searchInfo.planInfo.GetStrictGroupSize())
	})

	t.Run("parseSearchInfo groupBy info with JSON path parameters - default values", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "c1"},
				{FieldID: 102, Name: "c2"},
				{FieldID: 103, Name: "c3", DataType: schemapb.DataType_JSON},
			},
		}

		// Test with only groupBy field, other JSON parameters should have default values
		params := getValidSearchParams()
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "c3",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupSizeKey,
			Value: "3",
		})

		searchInfo, err := parseSearchInfo(params, schema, nil, false)
		assert.NoError(t, err)
		assert.NotNil(t, searchInfo.planInfo)

		// Verify default values for JSON parameters
		assert.Equal(t, "", searchInfo.planInfo.GetJsonPath())
		assert.Equal(t, schemapb.DataType_None, searchInfo.planInfo.GetJsonType())
		assert.False(t, searchInfo.planInfo.GetStrictCast())

		// Verify other groupBy parameters
		assert.Equal(t, int64(103), searchInfo.planInfo.GetGroupByFieldId())
		assert.Equal(t, int64(3), searchInfo.planInfo.GetGroupSize())
		assert.False(t, searchInfo.planInfo.GetStrictGroupSize()) // default value
	})

	t.Run("parseSearchInfo groupBy info with invalid JSON type", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "c1"},
				{FieldID: 102, Name: "c2"},
				{FieldID: 103, Name: "c3", DataType: schemapb.DataType_JSON},
			},
		}

		// Test with invalid JSON type
		params := getValidSearchParams()
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "c3",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   JSONType,
			Value: "invalid_type",
		})

		searchInfo, err := parseSearchInfo(params, schema, nil, false)
		assert.NoError(t, err) // Should not error, just use default value
		assert.NotNil(t, searchInfo.planInfo)

		// Verify invalid JSON type results in default value
		assert.Equal(t, schemapb.DataType_None, searchInfo.planInfo.GetJsonType())
	})

	t.Run("parseSearchInfo groupBy info with invalid strict cast", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "c1"},
				{FieldID: 102, Name: "c2"},
				{FieldID: 103, Name: "c3", DataType: schemapb.DataType_JSON},
			},
		}

		// Test with invalid strict cast value
		params := getValidSearchParams()
		params = append(params, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: "c3",
		})
		params = append(params, &commonpb.KeyValuePair{
			Key:   StrictCastKey,
			Value: "invalid_bool",
		})

		searchInfo, err := parseSearchInfo(params, schema, nil, false)
		assert.NoError(t, err) // Should not error, just use default value
		assert.NotNil(t, searchInfo.planInfo)

		// Verify invalid strict cast results in default value
		assert.False(t, searchInfo.planInfo.GetStrictCast())
	})

	t.Run("parseSearchInfo groupBy info with JSON path and different data types", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "c1"},
				{FieldID: 102, Name: "c2"},
				{FieldID: 103, Name: "c3", DataType: schemapb.DataType_JSON},
			},
		}

		// Test different JSON data types
		testCases := []struct {
			jsonTypeStr  string
			expectedType schemapb.DataType
		}{
			{"VarChar", schemapb.DataType_VarChar},
			{"Int64", schemapb.DataType_Int64},
			{"Double", schemapb.DataType_Double},
			{"Bool", schemapb.DataType_Bool},
			{"Float", schemapb.DataType_Float},
		}

		for _, tc := range testCases {
			t.Run(fmt.Sprintf("JSON type %s", tc.jsonTypeStr), func(t *testing.T) {
				params := getValidSearchParams()
				params = append(params, &commonpb.KeyValuePair{
					Key:   GroupByFieldKey,
					Value: "c3",
				})
				params = append(params, &commonpb.KeyValuePair{
					Key:   JSONPath,
					Value: "c3[\"product_info\"][\"brand\"]",
				})
				params = append(params, &commonpb.KeyValuePair{
					Key:   JSONType,
					Value: tc.jsonTypeStr,
				})

				searchInfo, err := parseSearchInfo(params, schema, nil, false)
				assert.NoError(t, err)
				assert.NotNil(t, searchInfo.planInfo)

				assert.Equal(t, "/product_info/brand", searchInfo.planInfo.GetJsonPath())
				assert.Equal(t, tc.expectedType, searchInfo.planInfo.GetJsonType())
			})
		}
	})
}

func getSearchResultData(nq, topk int64) *schemapb.SearchResultData {
	result := schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topk,
		Ids:        &schemapb.IDs{},
		Scores:     []float32{},
		Topks:      []int64{},
	}
	return &result
}

type GetPartitionIDsSuite struct {
	suite.Suite

	mockMetaCache *metacache.MetaCache
	patches       []*mockey.Mocker
}

func (s *GetPartitionIDsSuite) SetupTest() {
	s.mockMetaCache = newTestCache()
	s.patches = nil
}

func (s *GetPartitionIDsSuite) TearDownTest() {
	paramtable.Get().Reset(paramtable.Get().ProxyCfg.PartitionNameRegexp.Key)
	for _, p := range s.patches {
		p.UnPatch()
	}
}

// mockGetPartitions registers a GetPartitions patch for this suite test. Each
// call replaces the previous GetPartitions patch, so sequential calls with
// different returns do not trip mockey's re-mock guard.
func (s *GetPartitionIDsSuite) mockGetPartitions(partitions map[string]int64, err error) {
	for _, p := range s.patches {
		p.UnPatch()
	}
	s.patches = nil
	s.patches = append(s.patches, mockTest(s.T(), (*metacache.MetaCache).GetPartitions, partitions, err))
}

func (s *GetPartitionIDsSuite) TestPlainPartitionNames() {
	paramtable.Get().Save(paramtable.Get().ProxyCfg.PartitionNameRegexp.Key, "false")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.mockGetPartitions(map[string]int64{"partition_1": 100, "partition_2": 200}, nil)

	result, err := GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})

	s.NoError(err)
	s.ElementsMatch([]int64{100, 200}, result)

	s.mockGetPartitions(map[string]int64{"partition_1": 100}, nil)

	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)

	s.mockGetPartitions(nil, errors.New("mocked"))
	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)
}

func (s *GetPartitionIDsSuite) TestRegexpPartitionNames() {
	paramtable.Get().Save(paramtable.Get().ProxyCfg.PartitionNameRegexp.Key, "true")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.mockGetPartitions(map[string]int64{"partition_1": 100, "partition_2": 200}, nil)

	result, err := GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})

	s.NoError(err)
	s.ElementsMatch([]int64{100, 200}, result)

	s.mockGetPartitions(map[string]int64{"partition_1": 100, "partition_2": 200}, nil)

	result, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_.*"})

	s.NoError(err)
	s.ElementsMatch([]int64{100, 200}, result)

	s.mockGetPartitions(map[string]int64{"partition_1": 100}, nil)

	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)

	s.mockGetPartitions(nil, errors.New("mocked"))
	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)
}

func TestGetPartitionIDs(t *testing.T) {
	suite.Run(t, new(GetPartitionIDsSuite))
}

func TestSearchTask_CanSkipAllocTimestamp(t *testing.T) {
	testDQLTimestampWithTTL(t, func(cache Cache, level commonpb.ConsistencyLevel, useDefault bool, guarantee uint64) bool {
		task := &SearchTask{
			baseTask: baseTask{MetaCache: cache},
			request: &milvuspb.SearchRequest{
				DbName:                "db",
				CollectionName:        "collection",
				ConsistencyLevel:      level,
				UseDefaultConsistency: useDefault,
				GuaranteeTimestamp:    guarantee,
			},
		}
		return task.CanSkipAllocTimestamp()
	})

	task := &SearchTask{}
	require.True(t, task.CanSkipAllocTimestamp(), "nil request")

	for _, level := range []commonpb.ConsistencyLevel{
		commonpb.ConsistencyLevel_Strong,
		commonpb.ConsistencyLevel_Bounded,
		commonpb.ConsistencyLevel_Session,
		commonpb.ConsistencyLevel_Eventually,
		commonpb.ConsistencyLevel_Customized,
	} {
		t.Run(level.String(), func(t *testing.T) {
			req := &milvuspb.SearchRequest{ConsistencyLevel: level}
			task := &SearchTask{request: req}
			require.True(t, task.CanSkipAllocTimestamp())

			req.GuaranteeTimestamp = 123
			require.True(t, task.CanSkipAllocTimestamp())

			req.SearchParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
			require.True(t, task.CanSkipAllocTimestamp(), "iterator continuation")
			req.GuaranteeTimestamp = 0
			require.False(t, task.CanSkipAllocTimestamp(), "first iterator page")
		})
	}

	// A missing cache cannot establish that the collection needs a TTL cutoff.
	req := &milvuspb.SearchRequest{UseDefaultConsistency: true}
	task.request = req
	require.True(t, task.CanSkipAllocTimestamp())
	for _, value := range []string{"false", "invalid", "1", "TRUE"} {
		req.SearchParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: value}}
		require.True(t, task.CanSkipAllocTimestamp(), value)
	}
	req.SearchParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "True"}}
	require.False(t, task.CanSkipAllocTimestamp())
	req.SubReqs = []*milvuspb.SubSearchRequest{{}}
	require.True(t, task.CanSkipAllocTimestamp(), "hybrid search")
}

type MaterializedViewTestSuite struct {
	suite.Suite
	mockMetaCache *metacache.MetaCache
	patches       []*mockey.Mocker

	ctx             context.Context
	cancelFunc      context.CancelFunc
	dbName          string
	colName         string
	colID           UniqueID
	collectionInfo  *collectionInfo
	fieldName2Types map[string]schemapb.DataType
}

func (s *MaterializedViewTestSuite) SetupSuite() {
	s.ctx, s.cancelFunc = context.WithCancel(context.Background())
	s.dbName = "TestMvDbName"
	s.colName = "TestMvColName"
	s.colID = UniqueID(123)
	s.fieldName2Types = map[string]schemapb.DataType{
		testInt64Field:    schemapb.DataType_Int64,
		testVarCharField:  schemapb.DataType_VarChar,
		testFloatVecField: schemapb.DataType_FloatVector,
	}
}

func (s *MaterializedViewTestSuite) TearDownSuite() {
	s.cancelFunc()
}

func (s *MaterializedViewTestSuite) SetupTest() {
	s.mockMetaCache = newTestCache()
	s.patches = nil
	s.collectionInfo = &collectionInfo{
		CollID:                s.colID,
		PartitionKeyIsolation: true,
	}
	s.patches = append(s.patches,
		mockTest(s.T(), (*metacache.MetaCache).GetCollectionID, s.colID, nil),
		mockTest(s.T(), (*metacache.MetaCache).GetCollectionInfo, s.collectionInfo, nil),
	)
}

func (s *MaterializedViewTestSuite) TearDownTest() {
	for _, p := range s.patches {
		p.UnPatch()
	}
}

// mockCache registers a cache-method patch for this suite test.
func (s *MaterializedViewTestSuite) mockCache(m *mockey.Mocker) {
	s.patches = append(s.patches, m)
}

func (s *MaterializedViewTestSuite) getSearchTask() *SearchTask {
	task := &SearchTask{
		baseTask:       baseTask{MetaCache: s.mockMetaCache},
		ctx:            s.ctx,
		collectionName: s.colName,
		SearchRequest:  &internalpb.SearchRequest{},
		request: &milvuspb.SearchRequest{
			DbName:         s.dbName,
			CollectionName: s.colName,
			Nq:             1,
			SearchParams:   getBaseSearchParams(),
		},
	}
	s.NoError(task.OnEnqueue())
	return task
}

func (s *MaterializedViewTestSuite) getHybridSearchTask(dsl string) *SearchTask {
	placeholderGroup, err := proto.Marshal(constructPlaceholderGroup(1, testVecDim))
	s.NoError(err)

	subReqs := make([]*milvuspb.SubSearchRequest, 0, 2)
	for i := 0; i < 2; i++ {
		subReqs = append(subReqs, &milvuspb.SubSearchRequest{
			Dsl:              dsl,
			DslType:          commonpb.DslType_BoolExprV1,
			PlaceholderGroup: placeholderGroup,
			Nq:               1,
			SearchParams:     getValidSearchParams(),
		})
	}

	task := &SearchTask{
		baseTask:       baseTask{MetaCache: s.mockMetaCache},
		ctx:            s.ctx,
		collectionName: s.colName,
		SearchRequest:  &internalpb.SearchRequest{},
		request: &milvuspb.SearchRequest{
			DbName:         s.dbName,
			CollectionName: s.colName,
			Nq:             1,
			SearchParams: []*commonpb.KeyValuePair{
				{Key: LimitKey, Value: "5"},
			},
			SubReqs: subReqs,
		},
	}
	s.NoError(task.OnEnqueue())
	return task
}

func (s *MaterializedViewTestSuite) TestMvNotEnabledWithNoPartitionKey() {
	task := s.getSearchTask()
	task.enableMaterializedView = false

	schema := constructCollectionSchemaByDataType(s.colName, s.fieldName2Types, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	err := task.PreExecute(s.ctx)
	s.NoError(err)
	s.NotZero(len(task.queryInfos))
	s.Equal(false, task.queryInfos[0].MaterializedViewInvolved)
	s.Equal("", task.queryInfos[0].Hints)
}

func (s *MaterializedViewTestSuite) TestMvNotEnabledWithPartitionKey() {
	task := s.getSearchTask()
	task.enableMaterializedView = false
	task.request.Dsl = testInt64Field + " == 1"
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	err := task.PreExecute(s.ctx)
	s.NoError(err)
	s.NotZero(len(task.queryInfos))
	s.Equal(false, task.queryInfos[0].MaterializedViewInvolved)
	s.Equal("", task.queryInfos[0].Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledNoPartitionKey() {
	task := s.getSearchTask()
	task.enableMaterializedView = true
	schema := constructCollectionSchemaByDataType(s.colName, s.fieldName2Types, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	err := task.PreExecute(s.ctx)
	s.NoError(err)
	s.NotZero(len(task.queryInfos))
	s.Equal(false, task.queryInfos[0].MaterializedViewInvolved)
	s.Equal("", task.queryInfos[0].Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnInt64() {
	task := s.getSearchTask()
	task.enableMaterializedView = true
	task.request.Dsl = testInt64Field + " == 1"
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	err := task.PreExecute(s.ctx)
	s.NoError(err)
	s.NotZero(len(task.queryInfos))
	s.Equal(true, task.queryInfos[0].MaterializedViewInvolved)
	s.Equal("disable", task.queryInfos[0].Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarChar() {
	task := s.getSearchTask()
	task.enableMaterializedView = true
	task.request.Dsl = testVarCharField + " == \"a\""
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	err := task.PreExecute(s.ctx)
	s.NoError(err)
	s.NotZero(len(task.queryInfos))
	s.Equal(true, task.queryInfos[0].MaterializedViewInvolved)
	s.Equal("disable", task.queryInfos[0].Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarCharWithIsolation() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	isAdanceds := []bool{true, false}
	for _, isAdvanced := range isAdanceds {
		task := s.getSearchTask()
		task.enableMaterializedView = true
		task.request.Dsl = testVarCharField + " == \"a\""
		task.IsAdvanced = isAdvanced
		err := task.PreExecute(s.ctx)
		s.NoError(err)
		s.NotZero(len(task.queryInfos))
		s.Equal(true, task.queryInfos[0].MaterializedViewInvolved)
		s.Equal("disable", task.queryInfos[0].Hints)
	}
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarCharWithIsolationInvalid() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	isAdanceds := []bool{true, false}
	for _, isAdvanced := range isAdanceds {
		task := s.getSearchTask()
		task.enableMaterializedView = true
		task.IsAdvanced = isAdvanced
		task.request.Dsl = testVarCharField + " in [\"a\", \"b\", \"c\"]"
		s.ErrorContains(task.PreExecute(s.ctx), "partition key isolation does not support IN")
	}
}

func (s *MaterializedViewTestSuite) TestHybridSearchPartitionKeyIsolationWithoutMaterializedView() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	testCases := []struct {
		name     string
		dsl      string
		errorMsg string
	}{
		{
			name:     "missing partition key filter",
			dsl:      "",
			errorMsg: "partition key not found in expr or the expr is invalid when validating partition key isolation",
		},
		{
			name:     "multiple partition key values",
			dsl:      testVarCharField + " in [\"a\", \"b\"]",
			errorMsg: "partition key isolation does not support IN",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			task := s.getHybridSearchTask(tc.dsl)
			task.enableMaterializedView = false

			s.ErrorContains(task.PreExecute(s.ctx), tc.errorMsg)
		})
	}
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarCharWithIsolationInvalidOr() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	isAdanceds := []bool{true, false}
	for _, isAdvanced := range isAdanceds {
		task := s.getSearchTask()
		task.enableMaterializedView = true
		task.IsAdvanced = isAdvanced
		task.request.Dsl = testVarCharField + " == \"a\" || " + testVarCharField + "  == \"b\" || " + testVarCharField + " == \"c\""
		s.ErrorContains(task.PreExecute(s.ctx), "partition key isolation does not support IN")
	}
}

func (s *MaterializedViewTestSuite) TestMvEnabledWithIsolationRejectsIterativeFilterHint() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.collectionInfo.PartitionKeyIsolation = true
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	wasEnabled := featureusage.Enabled()
	s.T().Cleanup(func() { featureusage.SetEnabled(wasEnabled) })
	featureusage.SetEnabled(true)

	setParam := func(params []*commonpb.KeyValuePair, key, val string) []*commonpb.KeyValuePair {
		for _, kv := range params {
			if kv.GetKey() == key {
				kv.Value = val
				return params
			}
		}
		return append(params, &commonpb.KeyValuePair{Key: key, Value: val})
	}

	dsl := testVarCharField + " == \"a\""
	for _, topLevel := range []bool{true, false} {
		// Plain search on isolated MV collection
		plainTask := s.getSearchTask()
		plainTask.enableMaterializedView = true
		plainTask.SetCountFeatures(true)
		plainTask.request.Dsl = dsl
		if topLevel {
			plainTask.request.SearchParams = setParam(plainTask.request.SearchParams, common.HintsKey, "iterative_filter")
		} else {
			plainTask.request.SearchParams = setParam(plainTask.request.SearchParams, ParamsKey, `{"nprobe": 10, "hints": "iterative_filter"}`)
		}
		before := counterSnapshot()
		err := plainTask.PreExecute(s.ctx)
		s.ErrorContains(err, "hints: iterative_filter not supported")
		s.Equal(int64(1), counterSnapshot()["hints=_other"]-before["hints=_other"])

		// Hybrid search sub-request on isolated MV collection
		hybridTask := s.getHybridSearchTask(dsl)
		hybridTask.enableMaterializedView = true
		hybridTask.SetCountFeatures(true)
		if topLevel {
			hybridTask.request.SubReqs[0].SearchParams = setParam(hybridTask.request.SubReqs[0].SearchParams, common.HintsKey, "iterative_filter")
		} else {
			hybridTask.request.SubReqs[0].SearchParams = setParam(hybridTask.request.SubReqs[0].SearchParams, ParamsKey, `{"nprobe": 10, "hints": "iterative_filter"}`)
		}
		before = counterSnapshot()
		err = hybridTask.PreExecute(s.ctx)
		s.ErrorContains(err, "hints: iterative_filter not supported")
		s.Equal(int64(1), counterSnapshot()["hints=_other"]-before["hints=_other"])

		// Supported in_filter hint (top-level and JSON-nested) increments hints=in_filter
		plainInFilter := s.getSearchTask()
		plainInFilter.enableMaterializedView = true
		plainInFilter.SetCountFeatures(true)
		plainInFilter.request.Dsl = dsl
		if topLevel {
			plainInFilter.request.SearchParams = setParam(plainInFilter.request.SearchParams, common.HintsKey, "in_filter")
		} else {
			plainInFilter.request.SearchParams = setParam(plainInFilter.request.SearchParams, ParamsKey, `{"nprobe": 10, "hints": "in_filter"}`)
		}
		before = counterSnapshot()
		s.NoError(plainInFilter.PreExecute(s.ctx))
		s.Equal(int64(1), counterSnapshot()["hints=in_filter"]-before["hints=in_filter"])
		s.Equal(int64(0), counterSnapshot()["hints=_other"]-before["hints=_other"])
	}
}

func TestMaterializedView(t *testing.T) {
	suite.Run(t, new(MaterializedViewTestSuite))
}

func genTestSearchResultData(nq int64, topk int64, dType schemapb.DataType, fieldName string, fieldId int64, IsAdvanced bool) *internalpb.SearchResults {
	result := &internalpb.SearchResults{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_SearchResult,
			MsgID:     0,
			Timestamp: 0,
			SourceID:  0,
		},
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			Reason:    "",
		},
		MetricType:               "COSINE",
		NumQueries:               nq,
		TopK:                     topk,
		SealedSegmentIDsSearched: nil,
		ChannelIDsSearched:       nil,
		GlobalSealedSegmentIDs:   nil,
		SlicedBlob:               nil,
		SlicedNumCount:           1,
		SlicedOffset:             0,
		IsAdvanced:               IsAdvanced,
	}

	tops := make([]int64, nq)
	for i := 0; i < int(nq); i++ {
		tops[i] = topk
	}

	resultData := &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topk,
		Scores:     testutils.GenerateFloat32Array(int(nq * topk)),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: testutils.GenerateInt64Array(int(nq * topk)),
				},
			},
		},
		Topks: tops,
		FieldsData: []*schemapb.FieldData{
			testutils.GenerateScalarFieldData(dType, fieldName, int(nq*topk)),
			testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, int(nq*topk)),
		},
		AllSearchCount: nq * topk,
	}
	resultData.FieldsData[0].FieldId = fieldId
	sliceBlob, _ := proto.Marshal(resultData)
	if !IsAdvanced {
		result.SlicedBlob = sliceBlob
	} else {
		result.SubResults = []*internalpb.SubSearchResults{
			{
				SlicedBlob:     sliceBlob,
				SlicedNumCount: 1,
				SlicedOffset:   0,
				MetricType:     "COSINE",
			},
		}
	}
	return result
}

func TestSearchTask_InitSearchRequestWithStructArrayFields(t *testing.T) {
	ctx := context.Background()

	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "regular_vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
			{FieldID: 102, Name: "regular_scalar", DataType: schemapb.DataType_Int32},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				Name: "structArray",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 104, Name: "struct_vec_array", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "64"}}},
					{FieldID: 105, Name: "struct_scalar_array", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32},
				},
			},
		},
	}

	schemaInfo := mustNewSchemaInfo(schema)

	tests := []struct {
		name            string
		outputFields    []string
		expectedRequery bool
		description     string
	}{
		{
			name:            "regular_vector_field",
			outputFields:    []string{"pk", "regular_vec"},
			expectedRequery: true,
			description:     "Should require requery when regular vector field in output",
		},
		{
			name:            "struct_array_vector_field",
			outputFields:    []string{"pk", "struct_vec_array"},
			expectedRequery: true,
			description:     "Should require requery when struct array vector field in output (tests GetAllFieldSchemas)",
		},
		{
			name:            "both_vector_fields",
			outputFields:    []string{"pk", "regular_vec", "struct_vec_array"},
			expectedRequery: true,
			description:     "Should require requery when both regular and struct array vector fields in output",
		},
		{
			name:            "struct_scalar_array_only",
			outputFields:    []string{"pk", "struct_scalar_array"},
			expectedRequery: false,
			description:     "Should not require requery when only struct scalar array field in output",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := &SearchTask{
				ctx:            ctx,
				collectionName: "test_collection",
				SearchRequest: &internalpb.SearchRequest{
					CollectionID:     1,
					PartitionIDs:     []int64{1},
					Dsl:              "",
					PlaceholderGroup: nil,
					DslType:          commonpb.DslType_BoolExprV1,
					OutputFieldsId:   []int64{},
				},
				request: &milvuspb.SearchRequest{
					CollectionName: "test_collection",
					OutputFields:   tt.outputFields,
					Dsl:            "",
					SearchParams: []*commonpb.KeyValuePair{
						{Key: AnnsFieldKey, Value: "regular_vec"},
						{Key: TopKKey, Value: "10"},
						{Key: common.MetricTypeKey, Value: metric.L2},
						{Key: ParamsKey, Value: `{"nprobe": 10}`},
					},
					SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
						PlaceholderGroup: nil,
					},
					ConsistencyLevel: commonpb.ConsistencyLevel_Session,
				},
				schema:                 schemaInfo,
				translatedOutputFields: tt.outputFields,
				tr:                     timerecord.NewTimeRecorder("test"),
				queryInfos:             []*planpb.QueryInfo{{}},
			}

			// Set translated output field IDs based on the schema
			outputFieldIDs := []int64{}
			allFields := typeutil.GetAllFieldSchemas(schema)
			for _, fieldName := range tt.outputFields {
				for _, field := range allFields {
					if field.Name == fieldName {
						outputFieldIDs = append(outputFieldIDs, field.FieldID)
						break
					}
				}
			}
			task.OutputFieldsId = outputFieldIDs

			err := task.initSearchRequest(ctx)
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedRequery, task.needRequery, tt.description)
		})
	}
}

func TestSearchTask_L2DynamicInputProjection(t *testing.T) {
	paramtable.Init()
	policy := &paramtable.Get().CommonCfg.SearchRequeryPolicy
	originalPolicy := policy.GetValue()
	require.NoError(t, paramtable.Get().Save(policy.Key, "outputvector"))
	t.Cleanup(func() { paramtable.Get().Save(policy.Key, originalPolicy) })

	schema := proto.Clone(newFunctionChainJSONTestSchema().CollectionSchema).(*schemapb.CollectionSchema)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID: 104, Name: "vec", DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
	})
	schemaInfo := mustNewSchemaInfo(schema)

	for _, tc := range []struct {
		name            string
		outputs         []string
		paths           []string
		highlight       []string
		expected        []string
		expectedRequery bool
	}{
		{name: "hidden top-level input", outputs: []string{"title"}, paths: []string{`$meta["rank"]`}, expected: []string{"title", "rank"}},
		{name: "hidden nested input", outputs: []string{"title"}, paths: []string{`$meta["profile"]["rank"]`}, expected: []string{"title", "profile"}},
		{name: "shared root and ordinary JSON", outputs: []string{"title"}, paths: []string{`$meta["profile"]["rank"]`, `$meta["profile"]["bonus"]`, `metadata["value"]`}, expected: []string{"title", "profile"}},
		{name: "input already requested", outputs: []string{"rank"}, paths: []string{`$meta["rank"]`}, expected: []string{"rank"}},
		{name: "no dynamic output", outputs: []string{"pk"}, paths: []string{`$meta["rank"]`}},
		{name: "complete dynamic root", outputs: []string{common.MetaFieldName}, paths: []string{`$meta["rank"]`}},
		{name: "ordinary JSON input", outputs: []string{"title"}, paths: []string{`metadata["rank"]`}, expected: []string{"title"}},
		{name: "highlight and rerank inputs", outputs: []string{"title"}, paths: []string{`$meta["rank"]`}, highlight: []string{"content"}, expected: []string{"title", "content", "rank"}},
		{name: "highlight without dynamic output", outputs: []string{"pk"}, paths: []string{`$meta["rank"]`}, highlight: []string{"content"}, expected: []string{"content", "rank"}},
		{name: "requery fetches complete root", outputs: []string{"title", "vec"}, paths: []string{`$meta["rank"]`}, expectedRequery: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ops []*schemapb.FunctionChainOp
			for _, path := range tc.paths {
				op := mapOp("$score", "expr", columnArg(path))
				op.Params = map[string]*schemapb.FunctionParamValue{
					"$input_data_types": chainDataTypesParam(schemapb.DataType_Int64),
				}
				ops = append(ops, op)
			}
			translated, userOutputs, dynamicFields, _, _, err := translateOutputFields(tc.outputs, schemaInfo, true)
			require.NoError(t, err)
			outputIDs, err := getOutputFieldIDs(schemaInfo, translated)
			require.NoError(t, err)
			task := &SearchTask{
				ctx:           context.Background(),
				SearchRequest: &internalpb.SearchRequest{OutputFieldsId: outputIDs},
				request: &milvuspb.SearchRequest{
					OutputFields:   tc.outputs,
					FunctionChains: []*schemapb.FunctionChain{l2FunctionChain(ops...)},
					SearchParams: []*commonpb.KeyValuePair{
						{Key: AnnsFieldKey, Value: "vec"},
						{Key: TopKKey, Value: "3"},
						{Key: common.MetricTypeKey, Value: metric.L2},
					},
				},
				schema:                 schemaInfo,
				translatedOutputFields: translated,
				userOutputFields:       userOutputs,
				userDynamicFields:      dynamicFields,
				tr:                     timerecord.NewTimeRecorder("test"),
				queryInfos:             []*planpb.QueryInfo{{}},
			}
			if len(tc.highlight) > 0 {
				task.highlighter = &mockHighlighter{requiredFieldIDs: []int64{103}, dynamicFieldNames: tc.highlight}
			}
			originalDynamicFields := append([]string(nil), dynamicFields...)
			originalUserOutputs := append([]string(nil), userOutputs...)
			require.NoError(t, task.initSearchRequest(task.ctx))
			assert.Equal(t, tc.expectedRequery, task.needRequery)
			plan := &planpb.PlanNode{}
			require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
			assert.ElementsMatch(t, tc.expected, plan.GetDynamicFields())
			assert.Contains(t, plan.GetOutputFieldIds(), int64(103))
			assert.ElementsMatch(t, originalDynamicFields, task.userDynamicFields)
			assert.ElementsMatch(t, originalUserOutputs, task.userOutputFields)
		})
	}
}

func TestSearchTask_FunctionChainRerankMeta(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Name: "test_function_chain_rerank_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ts", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	newRequest := func() *milvuspb.SearchRequest {
		return &milvuspb.SearchRequest{
			CollectionName: "test_function_chain_rerank_collection",
			SearchParams: []*commonpb.KeyValuePair{
				{Key: AnnsFieldKey, Value: "vec"},
				{Key: TopKKey, Value: "10"},
				{Key: common.MetricTypeKey, Value: metric.L2},
				{Key: ParamsKey, Value: `{"nprobe": 10}`},
			},
			SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: nil},
		}
	}
	newFunctionChainRequest := func() *milvuspb.SearchRequest {
		request := newRequest()
		request.FunctionChains = []*schemapb.FunctionChain{
			l2FunctionChain(mapOp("score1", "expr", columnArg("ts")), mapOp("$score", "expr", columnArg("score1"), columnArg("$score"))),
		}
		return request
	}
	newL0FunctionChainRequest := func() (*milvuspb.SearchRequest, *schemapb.FunctionChain) {
		request := newRequest()
		chainPB := l0FunctionChain(mapOp(chaintypes.ScoreFieldName, "xgboost", columnArg("pk")))
		request.FunctionChains = []*schemapb.FunctionChain{chainPB}
		return request, chainPB
	}
	newL1FunctionChainRequest := func(ops ...*schemapb.FunctionChainOp) (*milvuspb.SearchRequest, *schemapb.FunctionChain) {
		request := newRequest()
		chainPB := l1FunctionChain(ops...)
		request.FunctionChains = []*schemapb.FunctionChain{chainPB}
		return request, chainPB
	}
	newMixedFunctionChainRequest := func() (*milvuspb.SearchRequest, *schemapb.FunctionChain, *schemapb.FunctionChain, *schemapb.FunctionChain) {
		request := newRequest()
		l0Chain := l0FunctionChain(mapOp(chaintypes.ScoreFieldName, "xgboost", columnArg("pk")))
		l1Chain := l1FunctionChain(mapOp("$score", "expr", columnArg("$score")))
		l2Chain := l2FunctionChain(mapOp("score1", "expr", columnArg("ts")), mapOp("$score", "expr", columnArg("score1"), columnArg("$score")))
		request.FunctionChains = []*schemapb.FunctionChain{l0Chain, l1Chain, l2Chain}
		return request, l0Chain, l1Chain, l2Chain
	}
	newFunctionScoreRequest := func() *milvuspb.SearchRequest {
		request := newRequest()
		request.FunctionScore = &schemapb.FunctionScore{
			Functions: []*schemapb.FunctionSchema{
				{
					Name:             "decay",
					Type:             schemapb.FunctionType_Rerank,
					InputFieldNames:  []string{"ts"},
					OutputFieldNames: []string{},
					Params: []*commonpb.KeyValuePair{
						{Key: "reranker", Value: "decay"},
						{Key: "origin", Value: "100"},
						{Key: "scale", Value: "10"},
					},
				},
			},
		}
		return request
	}
	withSearchIteratorV1 := func(request *milvuspb.SearchRequest) *milvuspb.SearchRequest {
		request.SearchParams = append(request.SearchParams,
			&commonpb.KeyValuePair{Key: IteratorField, Value: "true"},
		)
		return request
	}
	withSearchIteratorV2 := func(request *milvuspb.SearchRequest) *milvuspb.SearchRequest {
		request = withSearchIteratorV1(request)
		request.SearchParams = append(request.SearchParams,
			&commonpb.KeyValuePair{Key: SearchIterV2Key, Value: "true"},
			&commonpb.KeyValuePair{Key: SearchIterBatchSizeKey, Value: "10"},
		)
		return request
	}
	newTask := func(request *milvuspb.SearchRequest) *SearchTask {
		translatedOutputFields, _, _, _, _, err := translateOutputFields(request.GetOutputFields(), schemaInfo, true)
		require.NoError(t, err)
		outputFieldIDs, err := getOutputFieldIDs(schemaInfo, translatedOutputFields)
		require.NoError(t, err)

		return &SearchTask{
			ctx:            ctx,
			collectionName: request.GetCollectionName(),
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:     1,
				PartitionIDs:     []int64{1},
				Dsl:              "",
				PlaceholderGroup: nil,
				DslType:          commonpb.DslType_BoolExprV1,
				OutputFieldsId:   outputFieldIDs,
			},
			request:                request,
			schema:                 schemaInfo,
			translatedOutputFields: translatedOutputFields,
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
		}
	}

	for _, grouped := range []bool{false, true} {
		for _, ordered := range []bool{false, true} {
			t.Run(fmt.Sprintf("empty_function_score/grouped=%t/ordered=%t", grouped, ordered), func(t *testing.T) {
				request := newRequest()
				request.FunctionScore = &schemapb.FunctionScore{}
				if grouped {
					request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: "ts"})
				}
				if ordered {
					request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: "ts:asc"})
				}
				task := newTask(request)
				require.NoError(t, task.initSearchRequest(ctx))
				require.Nil(t, task.rerankMeta)
			})
		}
	}

	for _, tc := range []struct {
		name                  string
		boost, order, iterate bool
	}{
		{name: "empty_function_score"},
		{name: "empty_function_score_order_by", order: true},
		{name: "empty_function_score_iterator_v1", iterate: true},
		{name: "boost_order_by", boost: true, order: true},
		{name: "boost_iterator_v1", boost: true, iterate: true},
	} {
		t.Run(tc.name+"_batch_stream_parity", func(t *testing.T) {
			request := newRequest()
			request.Nq = 1
			request.FunctionScore = &schemapb.FunctionScore{}
			if tc.boost {
				request.FunctionScore.Functions = []*schemapb.FunctionSchema{{
					Type: schemapb.FunctionType_Rerank,
					Params: []*commonpb.KeyValuePair{
						{Key: "reranker", Value: "boost"}, {Key: "filter", Value: "ts > 15"}, {Key: "weight", Value: "2"},
					},
				}}
			}
			if tc.iterate {
				request = withSearchIteratorV1(request)
			}
			if tc.order {
				request.SearchParams = append(request.SearchParams,
					&commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: "ts:asc"},
					&commonpb.KeyValuePair{Key: OffsetKey, Value: "1"},
				)
				mockTestTo(t, (*requeryOperator).requery, func(*requeryOperator, context.Context, trace.Span, *schemapb.IDs, []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
					return &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{
						makeTestInt64Field(100, "pk", []int64{1, 2, 3}),
						makeTestInt64Field(101, "ts", []int64{30, 10, 20}),
					}}, segcore.StorageCost{}, nil
				})
			}

			batch, streamed := newTask(request), newTask(proto.Clone(request).(*milvuspb.SearchRequest))
			for _, task := range []*SearchTask{batch, streamed} {
				task.Base = &commonpb.MsgBase{Timestamp: 10}
				task.Nq, task.queryInfos = task.request.GetNq(), nil
				require.NoError(t, task.initSearchRequest(ctx))
				task.IsIterator = task.isIterator
				task.MvccTimestamp = 10
				require.Nil(t, task.rerankMeta)
			}
			require.Equal(t, batch.SerializedExprPlan, streamed.SerializedExprPlan)

			// Exercise both transport modes with identical worker candidates.
			params := paramtable.Get()
			key := params.ProxyCfg.EnableReduceStream.Key
			old := params.ProxyCfg.EnableReduceStream.GetValue()
			t.Cleanup(func() { require.NoError(t, params.Save(key, old)) })
			for _, task := range []*SearchTask{batch, streamed} {
				enable := task == streamed
				inputs := []*internalpb.SearchResults{
					newFinalSearchChunk([]int64{1, 3}, []float32{-0.1, -0.3}, "a"),
					newFinalSearchChunk([]int64{2}, []float32{-0.2}, "b"),
				}
				for _, input := range inputs {
					input.NumQueries, input.TopK, input.MetricType = task.GetNq(), task.GetTopk(), metric.L2
					input.ResultData.TopK = task.GetTopk()
				}
				legacy := &fakeLegacyQueryClient{searchResult: &queryclient.LegacySearchResult{Results: inputs}}
				if enable {
					children := make([]searchreducestream.ReduceStream, 0, len(inputs))
					for _, input := range inputs {
						var chunks []*internalpb.SearchResults
						err := searchreducestream.SplitSearchResult(input, 1, func(chunk *internalpb.SearchResults) error {
							chunks = append(chunks, chunk)
							return nil
						})
						require.NoError(t, err)
						children = append(children, &searchTaskReduceStream{chunks: chunks})
					}
					stream, err := searchreducestream.NewReduceStream(task.SearchRequest, children, 1)
					require.NoError(t, err)
					legacy.searchResult = &queryclient.LegacySearchResult{Stream: stream}
				}
				task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
				require.NoError(t, params.Save(key, strconv.FormatBool(enable)))
				require.NoError(t, task.Execute(ctx))
				require.Equal(t, enable, legacy.lastSearchRequest.AllowStreaming)
				require.NoError(t, task.PostExecute(ctx))
			}
			require.True(t, proto.Equal(batch.result.GetResults(), streamed.result.GetResults()),
				"Batch=%s, ReduceStream=%s", batch.result.GetResults(), streamed.result.GetResults())
			require.Equal(t, batch.result.GetSessionTs(), streamed.result.GetSessionTs())
			if tc.order {
				require.Equal(t, []int64{3, 1}, streamed.result.GetResults().GetIds().GetIntId().GetData())
			}
			if tc.iterate {
				require.Equal(t, uint64(10), streamed.result.GetSessionTs())
			}
		})
	}

	t.Run("ordinary search initializes function chain rerank meta", func(t *testing.T) {
		task := newTask(newFunctionChainRequest())

		require.NoError(t, task.initSearchRequest(ctx))
		meta, ok := task.rerankMeta.(*functionChainRerankMeta)
		require.True(t, ok)
		assert.Equal(t, []string{"ts"}, meta.GetInputFieldNames())
		assert.Equal(t, []int64{101}, meta.GetInputFieldIDs())
	})

	t.Run("ordinary search with function chains keeps default search type", func(t *testing.T) {
		task := newTask(newFunctionChainRequest())

		require.NoError(t, task.initSearchRequest(ctx))
		assert.Equal(t, internalpb.SearchType_DEFAULT, task.SearchType)
	})

	t.Run("ordinary boost-only search uses configured reduction", func(t *testing.T) {
		for _, count := range []int{1, 2} {
			request := newRequest()
			request.FunctionScore = &schemapb.FunctionScore{}
			for range count {
				request.FunctionScore.Functions = append(request.FunctionScore.Functions, &schemapb.FunctionSchema{
					Type:   schemapb.FunctionType_Rerank,
					Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}, {Key: "filter", Value: "ts > 50"}, {Key: "weight", Value: "2"}},
				})
			}
			task := newTask(request)
			require.NoError(t, task.initSearchRequest(ctx))
			require.Nil(t, task.rerankMeta)
			plan := &planpb.PlanNode{}
			require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
			require.Len(t, plan.GetScorers(), count)
			legacy := &fakeLegacyQueryClient{searchResult: &queryclient.LegacySearchResult{}}
			task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
			key := paramtable.Get().ProxyCfg.EnableReduceStream.Key
			original := paramtable.Get().ProxyCfg.EnableReduceStream.GetValue()
			t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(key, original)) })
			for _, enabled := range []bool{false, true} {
				require.NoError(t, paramtable.Get().Save(key, strconv.FormatBool(enabled)))
				require.NoError(t, task.executeByQueryView(ctx))
				require.Equal(t, enabled, legacy.lastSearchRequest.AllowStreaming)
			}
		}
	})

	t.Run("ordinary search rejects order by with function chains", func(t *testing.T) {
		request := newFunctionChainRequest()
		request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: "ts:asc"})
		task := newTask(request)

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "order_by and function rerank cannot be used together")
	})

	t.Run("ordinary search no requery fetches function chain inputs in search plan", func(t *testing.T) {
		task := newTask(newFunctionChainRequest())

		require.NoError(t, task.initSearchRequest(ctx))
		assert.False(t, task.needRequery)

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		assert.ElementsMatch(t, []int64{100, 101}, plan.OutputFieldIds)
	})

	t.Run("ordinary search requery path still fetches function chain inputs in search plan", func(t *testing.T) {
		request := newFunctionChainRequest()
		request.OutputFields = []string{"vec"}
		task := newTask(request)

		require.NoError(t, task.initSearchRequest(ctx))
		assert.True(t, task.needRequery)

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		assert.Equal(t, []int64{101}, plan.OutputFieldIds)
	})

	t.Run("ordinary search keeps function score rerank meta", func(t *testing.T) {
		task := newTask(newFunctionScoreRequest())

		require.NoError(t, task.initSearchRequest(ctx))
		meta, ok := task.rerankMeta.(*funcScoreRerankMeta)
		require.True(t, ok)
		assert.Equal(t, []string{"ts"}, meta.GetInputFieldNames())
		assert.Equal(t, []int64{101}, meta.GetInputFieldIDs())
	})

	t.Run("ordinary search rejects missing function score input field", func(t *testing.T) {
		request := newFunctionScoreRequest()
		request.FunctionScore.Functions[0].InputFieldNames = []string{"missing"}
		task := newTask(request)

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.ErrorContains(t, err, `function score input field missing not found`)
		assert.Nil(t, task.rerankMeta)
	})

	t.Run("advanced search rejects missing function score input field", func(t *testing.T) {
		request := newFunctionScoreRequest()
		request.FunctionScore.Functions[0].InputFieldNames = []string{"missing"}
		task := newTask(request)

		err := task.initAdvancedSearchRequest(ctx)
		require.Error(t, err)
		assert.ErrorContains(t, err, `function score input field missing not found`)
		assert.Nil(t, task.rerankMeta)
	})

	t.Run("search iterator v1 rejects function score", func(t *testing.T) {
		task := newTask(withSearchIteratorV1(newFunctionScoreRequest()))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("search iterator v1 rejects l2 function chain", func(t *testing.T) {
		task := newTask(withSearchIteratorV1(newFunctionChainRequest()))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("search iterator v1 rejects l0 function chain", func(t *testing.T) {
		request, _ := newL0FunctionChainRequest()
		task := newTask(withSearchIteratorV1(request))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("search iterator v1 rejects l1 function chain", func(t *testing.T) {
		request, _ := newL1FunctionChainRequest(mapOp("$score", "expr", columnArg("$score")))
		task := newTask(withSearchIteratorV1(request))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("search iterator v2 rejects function score", func(t *testing.T) {
		task := newTask(withSearchIteratorV2(newFunctionScoreRequest()))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("search iterator v2 rejects l2 function chain", func(t *testing.T) {
		task := newTask(withSearchIteratorV2(newFunctionChainRequest()))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("search iterator v2 rejects l0 function chain", func(t *testing.T) {
		request, _ := newL0FunctionChainRequest()
		task := newTask(withSearchIteratorV2(request))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("search iterator v2 rejects l1 function chain", func(t *testing.T) {
		request, _ := newL1FunctionChainRequest(mapOp("$score", "expr", columnArg("$score")))
		task := newTask(withSearchIteratorV2(request))

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "function rerank is not supported with search iterator")
	})

	t.Run("only worker chains carry the resolved timezone", func(t *testing.T) {
		l0, _ := newL0FunctionChainRequest()
		l1, _ := newL1FunctionChainRequest(l1LimitFunctionChain(3).GetOps()...)
		legacy := newRequest()
		legacy.FunctionScore = &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{
			rerankFunction("boost", map[string]string{"filter": "ts > 15", "weight": "2"}),
		}}
		for _, tc := range []struct {
			name    string
			request *milvuspb.SearchRequest
			want    string
		}{
			{"legacy boost", legacy, ""},
			{"L2 only", newFunctionChainRequest(), ""},
			{"L0", l0, "Asia/Shanghai"},
			{"L1", l1, "Asia/Shanghai"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				task := newTask(tc.request)
				task.resolvedTimezoneStr = "Asia/Shanghai"
				require.NoError(t, task.initSearchRequest(ctx))
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
				require.Equal(t, tc.want, plan.GetPlanOptions().GetResolvedTimezone())
			})
		}
	})

	t.Run("ordinary search routes l0 chain to querynode plan", func(t *testing.T) {
		request, chainPB := newL0FunctionChainRequest()
		task := newTask(request)

		require.NoError(t, task.initSearchRequest(ctx))
		assert.Nil(t, task.rerankMeta)

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		require.Len(t, plan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(chainPB, plan.GetQuerynodeFunctionChains()[0]))
	})

	t.Run("ordinary search routes l1 chain to querynode plan", func(t *testing.T) {
		request, chainPB := newL1FunctionChainRequest(mapOp("$score", "expr", columnArg("$score")))
		task := newTask(request)

		require.NoError(t, task.initSearchRequest(ctx))
		assert.Nil(t, task.rerankMeta)

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		require.Len(t, plan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(chainPB, plan.GetQuerynodeFunctionChains()[0]))
	})

	t.Run("ordinary search routes l0 and l1 chains and keeps l2 rerank meta", func(t *testing.T) {
		request, l0Chain, l1Chain, _ := newMixedFunctionChainRequest()
		task := newTask(request)

		require.NoError(t, task.initSearchRequest(ctx))
		meta, ok := task.rerankMeta.(*functionChainRerankMeta)
		require.True(t, ok)
		assert.Equal(t, []string{"ts"}, meta.GetInputFieldNames())

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		require.Len(t, plan.GetQuerynodeFunctionChains(), 2)
		assert.True(t, proto.Equal(l0Chain, plan.GetQuerynodeFunctionChains()[0]))
		assert.True(t, proto.Equal(l1Chain, plan.GetQuerynodeFunctionChains()[1]))
	})

	t.Run("ordinary search rejects l1 with search aggregation", func(t *testing.T) {
		request, _ := newL1FunctionChainRequest(mapOp("$score", "expr", columnArg("$score")))
		task := newTask(request)
		task.aggCtx = &search_agg.SearchAggregationContext{}

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "L1 function chain is not supported with search_aggregation")
	})

	t.Run("ordinary search allows l1 limit with group by", func(t *testing.T) {
		request, chainPB := newL1FunctionChainRequest(l1LimitFunctionChain(3).GetOps()...)
		request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: "ts"})
		task := newTask(request)

		require.NoError(t, task.initSearchRequest(ctx))
		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		require.Len(t, plan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(chainPB, plan.GetQuerynodeFunctionChains()[0]))
	})

	t.Run("ordinary search allows l1 map with group by", func(t *testing.T) {
		request, chainPB := newL1FunctionChainRequest(mapOp("$score", "expr", columnArg("$score")))
		request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: "ts"})
		task := newTask(request)

		require.NoError(t, task.initSearchRequest(ctx))
		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		require.Len(t, plan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(chainPB, plan.GetQuerynodeFunctionChains()[0]))
	})

	t.Run("ordinary search allows l1 sort with group by", func(t *testing.T) {
		request, chainPB := newL1FunctionChainRequest(&schemapb.FunctionChainOp{
			Op:     chaintypes.OpTypeSort,
			Inputs: []string{"$score"},
			Params: map[string]*schemapb.FunctionParamValue{
				"desc": {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}},
			},
		})
		request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: "ts"})
		task := newTask(request)

		require.NoError(t, task.initSearchRequest(ctx))
		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		require.Len(t, plan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(chainPB, plan.GetQuerynodeFunctionChains()[0]))
	})

	t.Run("ordinary search rejects order by with l0 function chain", func(t *testing.T) {
		request, _ := newL0FunctionChainRequest()
		request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: "ts:asc"})
		task := newTask(request)

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "order_by and function rerank cannot be used together")
	})

	t.Run("ordinary search rejects order by with l1 function chain", func(t *testing.T) {
		request, _ := newL1FunctionChainRequest(mapOp("$score", "expr", columnArg("$score")))
		request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: "ts:asc"})
		task := newTask(request)

		err := task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "order_by and function rerank cannot be used together")
	})
}

func TestSearchTask_HybridFunctionChainRerankMeta(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	schemaInfo := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_hybrid_function_chain_rerank_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ts", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "category", DataType: schemapb.DataType_VarChar},
			{FieldID: 103, Name: "vec1", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 104, Name: "vec2", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	})

	placeholderGroup, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_FloatVector,
			Values: [][]byte{{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		}},
	})
	require.NoError(t, err)

	newSubRequest := func(annsField, metricType string) *milvuspb.SubSearchRequest {
		return &milvuspb.SubSearchRequest{
			Nq:               1,
			PlaceholderGroup: placeholderGroup,
			SearchParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: metricType},
				{Key: ParamsKey, Value: `{"nprobe": 10}`},
				{Key: AnnsFieldKey, Value: annsField},
				{Key: TopKKey, Value: "10"},
			},
		}
	}

	mergeOp := &schemapb.FunctionChainOp{
		Op: chaintypes.OpTypeMerge,
		Params: map[string]*schemapb.FunctionParamValue{
			"strategy": chainStringParam("max"),
		},
	}
	l0Chain := l0FunctionChain(&schemapb.FunctionChainOp{
		Op:      chaintypes.OpTypeMap,
		Outputs: []string{chaintypes.ScoreFieldName},
		Expr: &schemapb.FunctionChainExpr{
			Name: "xgboost",
			Args: []*schemapb.FunctionChainExprArg{columnArg("ts")},
			Params: map[string]*schemapb.FunctionParamValue{
				"model_resource": chainStringParam("test-model"),
			},
		},
	})
	l1Chain := l1LimitFunctionChain(5)
	firstSubRequest := newSubRequest("vec1", metric.IP)
	firstSubRequest.FunctionChains = []*schemapb.FunctionChain{l0Chain, l1Chain}
	task := &SearchTask{
		ctx:            ctx,
		collectionName: "test_hybrid_function_chain_rerank_collection",
		SearchRequest: &internalpb.SearchRequest{
			CollectionID: 1,
			PartitionIDs: []int64{1},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: "test_hybrid_function_chain_rerank_collection",
			SearchParams: []*commonpb.KeyValuePair{
				{Key: LimitKey, Value: "10"},
				{Key: GroupByFieldKey, Value: "category"},
				{Key: GroupSizeKey, Value: "2"},
				// REST includes these empty legacy placeholders even when function_chains is used.
				{Key: RankTypeKey, Value: ""},
				{Key: ParamsKey, Value: "null"},
			},
			SubReqs: []*milvuspb.SubSearchRequest{
				firstSubRequest,
				newSubRequest("vec2", metric.COSINE),
			},
			FunctionChains: []*schemapb.FunctionChain{
				l2FunctionChain(
					mergeOp,
					mapOp(chaintypes.ScoreFieldName, "expr", columnArg(chaintypes.ScoreFieldName), columnArg("ts")),
				),
			},
		},
		schema: schemaInfo,
		tr:     timerecord.NewTimeRecorder("test"),
	}

	require.NoError(t, task.initAdvancedSearchRequest(ctx))
	meta, ok := task.rerankMeta.(*functionChainRerankMeta)
	require.True(t, ok)
	assert.Equal(t, []string{"ts"}, meta.GetInputFieldNames())
	assert.Equal(t, []int64{101}, meta.GetInputFieldIDs())
	assert.True(t, task.needRequery)
	assert.Equal(t, int64(102), task.GroupByFieldId)
	assert.Equal(t, int64(2), task.GroupSize)

	require.Len(t, task.GetSubReqs(), 2)
	for index, subReq := range task.GetSubReqs() {
		assert.Equal(t, int64(102), subReq.GetGroupByFieldId())
		// Sub-searches keep group_size * proxy.hybridSearchGroupSizeFactor
		// entities per group; the final group_by still returns 2.
		assert.Equal(t, int64(6), subReq.GetGroupSize())

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(subReq.GetSerializedExprPlan(), plan))
		assert.Equal(t, int64(2), plan.GetVectorAnns().GetQueryInfo().GetGroupSize())
		assert.Equal(t, int64(6), plan.GetVectorAnns().GetQueryInfo().GetMaxGroupSize())
		assert.Equal(t, []int64{101}, plan.GetOutputFieldIds())
		if index == 0 {
			require.Len(t, plan.GetQuerynodeFunctionChains(), 2)
			assert.True(t, proto.Equal(l0Chain, plan.GetQuerynodeFunctionChains()[0]))
			assert.True(t, proto.Equal(l1Chain, plan.GetQuerynodeFunctionChains()[1]))
		} else {
			assert.Empty(t, plan.GetQuerynodeFunctionChains())
		}
	}
}

func TestSearchTask_HybridSubSearchFunctionChains(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	schemaInfo := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_hybrid_sub_search_function_chains",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	})
	placeholderGroup, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_FloatVector,
			Values: [][]byte{{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		}},
	})
	require.NoError(t, err)

	newSubRequest := func() *milvuspb.SubSearchRequest {
		return &milvuspb.SubSearchRequest{
			Nq:               1,
			PlaceholderGroup: placeholderGroup,
			SearchParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: metric.COSINE},
				{Key: ParamsKey, Value: `{"nprobe": 10}`},
				{Key: AnnsFieldKey, Value: "vec"},
				{Key: TopKKey, Value: "10"},
			},
		}
	}
	newTask := func(chains [][]*schemapb.FunctionChain) *SearchTask {
		subReqs := []*milvuspb.SubSearchRequest{newSubRequest(), newSubRequest()}
		for index, functionChains := range chains {
			subReqs[index].FunctionChains = functionChains
		}
		return &SearchTask{
			ctx:            ctx,
			collectionName: "test_hybrid_sub_search_function_chains",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID: 1,
				PartitionIDs: []int64{1},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_hybrid_sub_search_function_chains",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
				SubReqs: subReqs,
			},
			schema: schemaInfo,
			tr:     timerecord.NewTimeRecorder("test"),
		}
	}

	t.Run("legacy iterator sub-search batch stream parity", func(t *testing.T) {
		task := newTask(nil)
		task.IsAdvanced, task.Nq = true, 1
		sub := task.request.SubReqs[0]
		sub.SearchParams = append(sub.SearchParams, &commonpb.KeyValuePair{Key: IteratorField, Value: "true"})
		require.NoError(t, task.initAdvancedSearchRequest(ctx))
		require.Equal(t, internalpb.SearchType_DEFAULT, task.SubReqs[0].GetSearchType())

		var expected []*milvuspb.SearchResults
		var streams []searchreducestream.ReduceStream
		for i, sub := range task.SubReqs {
			request, err := viewquery.BuildSubSearchRequest(task.SearchRequest, sub)
			require.NoError(t, err)
			input := newFinalSearchChunk([]int64{int64(i + 1)}, []float32{.8}, "a")
			input.NumQueries, input.TopK, input.MetricType = request.GetNq(), request.GetTopk(), request.GetMetricType()
			input.ResultData.TopK = request.GetTopk()
			batchInput := proto.Clone(input.ResultData).(*schemapb.SearchResultData)
			result, err := reduceSearchResultDataNoGroupBy(ctx, []*schemapb.SearchResultData{batchInput},
				request.GetNq(), request.GetTopk(), request.GetMetricType(), schemapb.DataType_Int64, request.GetOffset(), false)
			require.NoError(t, err)
			expected = append(expected, result)
			var chunks []*internalpb.SearchResults
			err = searchreducestream.SplitSearchResult(input, 1, func(chunk *internalpb.SearchResults) error {
				chunks = append(chunks, chunk)
				return nil
			})
			require.NoError(t, err)
			stream, err := searchreducestream.NewReduceStream(request, []searchreducestream.ReduceStream{&searchTaskReduceStream{chunks: chunks}}, 1)
			require.NoError(t, err)
			streams = append(streams, stream)
		}
		params := paramtable.Get()
		item := &params.ProxyCfg.EnableReduceStream
		old := item.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(item.Key, old)) })
		require.NoError(t, params.Save(item.Key, "true"))
		legacy := &fakeLegacyQueryClient{searchResult: &queryclient.LegacySearchResult{SubStreams: streams}}
		task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
		require.NoError(t, task.executeByQueryView(ctx))
		require.True(t, legacy.lastSearchRequest.AllowStreaming)
		for i := range expected {
			actual := task.reducedSubResults[i].GetResults()
			require.True(t, proto.Equal(expected[i].GetResults(), actual),
				"Batch=%s, ReduceStream=%s", expected[i].GetResults(), actual)
		}
	})

	t.Run("routes by index and disables optimization only for chained sub-search", func(t *testing.T) {
		l1Chain := l1LimitFunctionChain(5)
		task := newTask([][]*schemapb.FunctionChain{{l1Chain}, nil})
		task.resolvedTimezoneStr = "Asia/Shanghai"
		task.request.FunctionChains = []*schemapb.FunctionChain{
			l2FunctionChain(&schemapb.FunctionChainOp{
				Op: chaintypes.OpTypeMerge,
				Params: map[string]*schemapb.FunctionParamValue{
					"strategy": chainStringParam("max"),
				},
			}),
		}

		require.NoError(t, task.initAdvancedSearchRequest(ctx))
		require.Len(t, task.GetSubReqs(), 2)
		assert.Equal(t, internalpb.SearchType_DEFAULT, task.GetSubReqs()[0].GetSearchType())
		assert.Equal(t, internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER, task.GetSubReqs()[1].GetSearchType())

		firstPlan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSubReqs()[0].GetSerializedExprPlan(), firstPlan))
		require.Equal(t, "Asia/Shanghai", firstPlan.GetPlanOptions().GetResolvedTimezone())
		require.Len(t, firstPlan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(l1Chain, firstPlan.GetQuerynodeFunctionChains()[0]))

		secondPlan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSubReqs()[1].GetSerializedExprPlan(), secondPlan))
		assert.Empty(t, secondPlan.GetQuerynodeFunctionChains())
		require.Empty(t, secondPlan.GetPlanOptions().GetResolvedTimezone())
	})

	t.Run("keeps distinct chains for the same anns field by request index", func(t *testing.T) {
		l0Chain := l0FunctionChain(mapOp(chaintypes.ScoreFieldName, "xgboost", columnArg("pk")))
		l1Chain := l1LimitFunctionChain(3)
		task := newTask([][]*schemapb.FunctionChain{{l0Chain}, {l1Chain}})

		require.NoError(t, task.initAdvancedSearchRequest(ctx))
		require.Len(t, task.GetSubReqs(), 2)
		assert.Equal(t, internalpb.SearchType_DEFAULT, task.GetSubReqs()[0].GetSearchType())
		assert.Equal(t, internalpb.SearchType_DEFAULT, task.GetSubReqs()[1].GetSearchType())

		firstPlan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSubReqs()[0].GetSerializedExprPlan(), firstPlan))
		require.Len(t, firstPlan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(l0Chain, firstPlan.GetQuerynodeFunctionChains()[0]))

		secondPlan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSubReqs()[1].GetSerializedExprPlan(), secondPlan))
		require.Len(t, secondPlan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(l1Chain, secondPlan.GetQuerynodeFunctionChains()[0]))
	})

	for _, testCase := range []struct {
		name          string
		chain         *schemapb.FunctionChain
		errorFragment string
	}{
		{
			name:          "rejects nested l2 before plan generation",
			chain:         l2FunctionChain(mapOp(chaintypes.ScoreFieldName, "decay", columnArg("pk"))),
			errorFragment: "only support L0 and L1 stages",
		},
		{
			name:          "rejects unspecified nested stage before plan generation",
			chain:         &schemapb.FunctionChain{},
			errorFragment: "stage FunctionChainStageUnspecified is not supported",
		},
		{
			name:          "rejects empty nested l0 before plan generation",
			chain:         l0FunctionChain(),
			errorFragment: "must contain at least one op",
		},
		{
			name:          "rejects empty nested l1 before plan generation",
			chain:         l1FunctionChain(),
			errorFragment: "must contain at least one op",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			task := newTask([][]*schemapb.FunctionChain{
				nil,
				{testCase.chain},
			})

			err := task.initAdvancedSearchRequest(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.Contains(t, err.Error(), "sub-search[1]")
			assert.Contains(t, err.Error(), testCase.errorFragment)
			assert.Nil(t, task.GetSubReqs()[1])
		})
	}

	t.Run("defers stage-valid semantic validation to querynode", func(t *testing.T) {
		invalidL1Chain := l1FunctionChain(&schemapb.FunctionChainOp{Op: chaintypes.OpTypeMerge})
		task := newTask([][]*schemapb.FunctionChain{
			nil,
			{invalidL1Chain},
		})

		require.NoError(t, task.initAdvancedSearchRequest(ctx))
		require.Len(t, task.GetSubReqs(), 2)

		secondPlan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSubReqs()[1].GetSerializedExprPlan(), secondPlan))
		require.Len(t, secondPlan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(invalidL1Chain, secondPlan.GetQuerynodeFunctionChains()[0]))
	})
}

func TestSearchTask_AddHighlightTask(t *testing.T) {
	paramtable.Init()

	// Create a schema with BM25 function
	schema := &schemapb.CollectionSchema{
		Name: "test_highlight_collection",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  100,
				Name:     "text_field",
				DataType: schemapb.DataType_VarChar,
			},
			{
				FieldID:  101,
				Name:     "sparse_field",
				DataType: schemapb.DataType_SparseFloatVector,
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25_func",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"text_field"},
				InputFieldIds:    []int64{100},
				OutputFieldNames: []string{"sparse_field"},
				OutputFieldIds:   []int64{101},
			},
		},
	}

	info := mustNewSchemaInfo(schema)

	placeholder := &commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Type:   commonpb.PlaceholderType_VarChar,
			Values: [][]byte{[]byte("test_str")},
		}},
	}

	placeholderBytes, err := proto.Marshal(placeholder)
	require.NoError(t, err)

	t.Run("ignore dormant analyzer selector for scalar highlighting", func(t *testing.T) {
		scalar := proto.Clone(schema).(*schemapb.CollectionSchema)
		scalar.Functions = nil
		scalar.Fields[0].TypeParams = []*commonpb.KeyValuePair{
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.EnableMatchKey, Value: "true"},
			{Key: "multi_analyzer_params", Value: "{}"},
		}
		id, err := mustNewSchemaInfo(scalar).GetMultiAnalyzerNameFieldID(100)
		require.NoError(t, err)
		require.Zero(t, id)
	})

	t.Run("lexical highlight success", func(t *testing.T) {
		task := &SearchTask{
			schema: info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.NoError(t, err)

		h, ok := task.highlighter.(*LexicalHighlighter)
		require.True(t, ok)
		require.Equal(t, 1, len(h.tasks))
		assert.Equal(t, int64(100), h.tasks[100].FieldId)
		assert.Equal(t, "text_field", h.tasks[100].FieldName)
	})

	t.Run("lexical highlight query adds default analyzer name for multi analyzer", func(t *testing.T) {
		multiAnalyzerSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
		multiAnalyzerSchema.Fields[0].TypeParams = []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "256"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: "multi_analyzer_params", Value: `{
				"by_field": "analyzer",
				"analyzers": {
					"standard": {},
					"default": {}
				}
			}`},
		}
		multiAnalyzerSchema.Fields = append(multiAnalyzerSchema.Fields, &schemapb.FieldSchema{
			FieldID:    102,
			Name:       "analyzer",
			DataType:   schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "256"}},
		})

		task := &SearchTask{
			schema: mustNewSchemaInfo(multiAnalyzerSchema),
		}

		highlighter := &commonpb.Highlighter{
			Type: commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{
				{Key: HighlightSearchTextKey, Value: "true"},
				{Key: HighlightQueryKey, Value: `[{"text":"extra query","type":"TextMatch","field":"text_field"}]`},
			},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "standard")
		assert.NoError(t, err)

		h, ok := task.highlighter.(*LexicalHighlighter)
		require.True(t, ok)
		require.Equal(t, 1, len(h.tasks))
		require.NotNil(t, h.tasks[100])
		assert.Equal(t, []string{"test_str", "extra query"}, h.tasks[100].Texts)
		assert.Equal(t, []string{"standard", "standard"}, h.tasks[100].AnalyzerNames)
		assert.Equal(t, int64(1), h.tasks[100].SearchTextNum)
		require.Len(t, h.tasks[100].Queries, 1)
	})

	t.Run("lexical highlight query requires analyzer name field for multi analyzer", func(t *testing.T) {
		multiAnalyzerSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
		multiAnalyzerSchema.Fields[0].TypeParams = []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "256"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: "multi_analyzer_params", Value: `{
				"by_field": "analyzer",
				"analyzers": {
					"standard": {},
					"default": {}
				}
			}`},
		}
		multiAnalyzerSchema.Fields = append(multiAnalyzerSchema.Fields, &schemapb.FieldSchema{
			FieldID:    102,
			Name:       "analyzer",
			DataType:   schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "256"}},
		}, &schemapb.FieldSchema{
			FieldID: 103, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
		})

		task := &SearchTask{
			schema:                 mustNewSchemaInfo(multiAnalyzerSchema),
			SearchRequest:          &internalpb.SearchRequest{Base: &commonpb.MsgBase{}},
			translatedOutputFields: []string{"id"},
		}

		highlighter := &commonpb.Highlighter{
			Type: commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{
				{Key: HighlightQueryKey, Value: `[{"text":"extra query","type":"TextMatch","field":"text_field"}]`},
			},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.NoError(t, err)

		h, ok := task.highlighter.(*LexicalHighlighter)
		require.True(t, ok)
		require.NotNil(t, h.tasks[100])
		assert.Equal(t, []string{"extra query"}, h.tasks[100].Texts)
		assert.Equal(t, []string{"default"}, h.tasks[100].AnalyzerNames)
		assert.ElementsMatch(t, []int64{100, 102}, h.RequiredFieldIDs())
		op, err := newRequeryOperator(task, nil)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"id", "text_field", "analyzer"}, op.(*requeryOperator).outputFieldNames)
		assert.Equal(t, []string{"id"}, task.translatedOutputFields)
	})

	t.Run("Lexical highlight with custom tags", func(t *testing.T) {
		task := &SearchTask{
			schema: info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}, {Key: "pre_tags", Value: `["<b>"]`}, {Key: "post_tags", Value: `["</b>"]`}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.NoError(t, err)

		h, ok := task.highlighter.(*LexicalHighlighter)
		require.True(t, ok)
		assert.Equal(t, 1, len(h.preTags))
		assert.Equal(t, []byte("<b>"), h.preTags[0])
		assert.Equal(t, 1, len(h.postTags))
		assert.Equal(t, []byte("</b>"), h.postTags[0])
	})

	t.Run("lexical highlight with wrong metric type", func(t *testing.T) {
		task := &SearchTask{
			schema:        info,
			SearchRequest: &internalpb.SearchRequest{},
			request:       &milvuspb.SearchRequest{},
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}},
		}

		err := task.addHighlightTask(highlighter, metric.L2, 101, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("lexical highlight with invalid pre_tags type", func(t *testing.T) {
		task := &SearchTask{
			schema: info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}, {Key: "pre_tags", Value: "not_a_list"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("default lexical highlight but not BM25 field", func(t *testing.T) {
		schemaWithoutBM25 := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:  100,
					Name:     "vector_field",
					DataType: schemapb.DataType_FloatVector,
				},
			},
		}

		info := mustNewSchemaInfo(schemaWithoutBM25)
		task := &SearchTask{
			schema: info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 100, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("highlight without highlight search text", func(t *testing.T) {
		task := &SearchTask{
			schema: info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "false"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.NoError(t, err)
	})

	t.Run("highlight with invalid highlight search key", func(t *testing.T) {
		task := &SearchTask{
			schema: info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "invalid"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("highlight with unknown type", func(t *testing.T) {
		task := &SearchTask{
			schema: info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   4,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("semantic highlight success", func(t *testing.T) {
		task := &SearchTask{
			schema: info,
		}

		queriesJSON, _ := json.Marshal([]string{"test_query"})
		inputFieldsJSON, _ := json.Marshal([]string{"text_field"})

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Semantic,
			Params: []*commonpb.KeyValuePair{{Key: "queries", Value: string(queriesJSON)}, {Key: "input_fields", Value: string(inputFieldsJSON)}},
		}

		mockSemanticHighlight := mockTest(t, highlight.NewSemanticHighlight, &highlight.SemanticHighlight{}, nil)
		defer mockSemanticHighlight.UnPatch()
		task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		require.NotNil(t, task.highlighter)
	})
}

func TestSearchTask_OrderByValidation(t *testing.T) {
	t.Run("hybrid search with order_by should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: RoundDecimalKey, Value: "-1"},
					{Key: LimitKey, Value: "10"},
					{Key: OrderByFieldsKey, Value: "price:asc"},
				},
				SubReqs: []*milvuspb.SubSearchRequest{
					{
						Dsl:              "",
						PlaceholderGroup: nil,
						SearchParams: []*commonpb.KeyValuePair{
							{Key: common.MetricTypeKey, Value: metric.L2},
							{Key: ParamsKey, Value: `{"nprobe": 10}`},
							{Key: AnnsFieldKey, Value: "vec"},
							{Key: TopKKey, Value: "10"},
						},
					},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "price", DataType: schemapb.DataType_Float},
						{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
					},
				},
			},
		}
		qt.schema.SchemaHelper, _ = typeutil.CreateSchemaHelper(qt.schema.CollectionSchema)
		qt.schema.PkField = &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "order_by is not supported for hybrid search")
	})

	t.Run("regular search with order_by and function_score should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: RoundDecimalKey, Value: "-1"},
					{Key: OrderByFieldsKey, Value: "price:asc"},
				},
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{
						{
							Name:             "decay",
							Type:             schemapb.FunctionType_Rerank,
							InputFieldNames:  []string{"price"},
							OutputFieldNames: []string{},
							Params: []*commonpb.KeyValuePair{
								{Key: "reranker", Value: "decay"},
								{Key: "origin", Value: "100"},
								{Key: "scale", Value: "10"},
								{Key: "offset", Value: "0"},
								{Key: "decay", Value: "0.5"},
								{Key: "function", Value: "gauss"},
							},
						},
					},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "price", DataType: schemapb.DataType_Float},
						{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
					},
				},
			},
		}
		qt.schema.SchemaHelper, _ = typeutil.CreateSchemaHelper(qt.schema.CollectionSchema)
		qt.schema.PkField = &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

		err := qt.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "order_by and function rerank cannot be used together")
	})

	t.Run("regular search with multi-field group_by_fields and order_by should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: RoundDecimalKey, Value: "-1"},
					{Key: GroupByFieldsKey, Value: "category,brand"},
					{Key: OrderByFieldsKey, Value: "price:asc"},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "price", DataType: schemapb.DataType_Float},
						{FieldID: 102, Name: "category", DataType: schemapb.DataType_VarChar},
						{FieldID: 103, Name: "brand", DataType: schemapb.DataType_VarChar},
						{FieldID: 104, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
					},
				},
			},
		}
		qt.schema.SchemaHelper, _ = typeutil.CreateSchemaHelper(qt.schema.CollectionSchema)
		qt.schema.PkField = &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

		err := qt.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "order_by_fields is not supported with multi-field group_by_fields")
	})

	t.Run("regular search with invalid order_by direction should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: RoundDecimalKey, Value: "-1"},
					{Key: OrderByFieldsKey, Value: "price:invalid"},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "price", DataType: schemapb.DataType_Float},
						{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
					},
				},
			},
		}
		qt.schema.SchemaHelper, _ = typeutil.CreateSchemaHelper(qt.schema.CollectionSchema)
		qt.schema.PkField = &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

		err := qt.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid order direction")
	})

	t.Run("regular search with non-existent order_by field should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: RoundDecimalKey, Value: "-1"},
					{Key: OrderByFieldsKey, Value: "nonexistent_field:asc"},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "price", DataType: schemapb.DataType_Float},
						{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
					},
				},
			},
		}
		qt.schema.SchemaHelper, _ = typeutil.CreateSchemaHelper(qt.schema.CollectionSchema)
		qt.schema.PkField = &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

		err := qt.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "does not exist in collection schema")
	})

	t.Run("regular search with unsortable order_by field should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: RoundDecimalKey, Value: "-1"},
					{Key: OrderByFieldsKey, Value: "vec:asc"},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "price", DataType: schemapb.DataType_Float},
						{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
					},
				},
			},
		}
		qt.schema.SchemaHelper, _ = typeutil.CreateSchemaHelper(qt.schema.CollectionSchema)
		qt.schema.PkField = &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

		err := qt.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unsortable type")
	})

	t.Run("search with iterator and order_by should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: RoundDecimalKey, Value: "-1"},
					{Key: IteratorField, Value: "True"},
					{Key: OrderByFieldsKey, Value: "price:asc"},
				},
			},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 101, Name: "price", DataType: schemapb.DataType_Float},
						{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
					},
				},
			},
		}
		qt.schema.SchemaHelper, _ = typeutil.CreateSchemaHelper(qt.schema.CollectionSchema)
		qt.schema.PkField = &schemapb.FieldSchema{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}

		err := qt.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "order_by is not supported when using search iterator")
	})
}

// mockHighlighter is a mock implementation of Highlighter interface for testing
type mockHighlighter struct {
	fieldIDs          []int64
	requiredFieldIDs  []int64
	dynamicFieldNames []string
}

func (m *mockHighlighter) AsSearchPipelineOperator(t *SearchTask) (operator, error) {
	return nil, nil
}

func (m *mockHighlighter) FieldIDs() []int64 {
	return m.fieldIDs
}

func (m *mockHighlighter) RequiredFieldIDs() []int64 {
	return m.requiredFieldIDs
}

func (m *mockHighlighter) DynamicFieldNames() []string {
	return m.dynamicFieldNames
}

func TestSearchTask_InitSearchRequestWithHighlighter(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	// Create a schema with dynamic field enabled
	schema := &schemapb.CollectionSchema{
		Name:               "test_highlight_collection",
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableAnalyzerKey, Value: "true"}}},
			{FieldID: 102, Name: "content", DataType: schemapb.DataType_Text, TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableAnalyzerKey, Value: "true"}}},
			{FieldID: 103, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			{FieldID: 104, Name: "embedding", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
			{FieldID: 107, Name: "plain", DataType: schemapb.DataType_VarChar},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 105, Name: "reviews",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 106, Name: "reviews[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
			},
		}},
	}

	schemaInfo := mustNewSchemaInfo(schema)

	t.Run("validates lexical highlight fields before search", func(t *testing.T) {
		planHighlight := func(field string) error {
			task := &SearchTask{schema: schemaInfo}
			highlighter := &commonpb.Highlighter{
				Type: commonpb.HighlightType_Lexical,
				Params: []*commonpb.KeyValuePair{
					{Key: HighlightQueryKey, Value: fmt.Sprintf(`[{"type":"TextMatch","field":%q,"text":"harbor"}]`, field)},
				},
			}
			return task.addHighlightTask(highlighter, metric.L2, 104, nil, "")
		}
		require.NoError(t, planHighlight("title"))
		require.NoError(t, planHighlight("content"))
		err := planHighlight("plain")
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "analyzer is not enabled for highlight field plain")
		for _, field := range []string{"pk", "reviews[body]"} {
			err := planHighlight(field)
			require.Equal(t, int32(1100), merr.Status(err).GetCode(), field)
			require.ErrorContains(t, err, "requires a VarChar or Text field")
			require.ErrorContains(t, err, field)
		}
	})

	t.Run("highlighter adds RequiredFieldIDs to OutputFieldsId", func(t *testing.T) {
		task := &SearchTask{
			ctx:            ctx,
			collectionName: "test_highlight_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:     1,
				PartitionIDs:     []int64{1},
				Dsl:              "",
				PlaceholderGroup: nil,
				DslType:          commonpb.DslType_BoolExprV1,
				OutputFieldsId:   []int64{100}, // pk field
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_highlight_collection",
				OutputFields:   []string{"pk", "title"},
				Dsl:            "",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "embedding"},
					{Key: TopKKey, Value: "10"},
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
				},
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: nil,
				},
				ConsistencyLevel: commonpb.ConsistencyLevel_Session,
			},
			schema:                 schemaInfo,
			translatedOutputFields: []string{"pk", "title"},
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
			// Set up a mock highlighter with specific RequiredFieldIDs
			highlighter: &mockHighlighter{
				fieldIDs:          []int64{101, 102},      // title, content
				requiredFieldIDs:  []int64{101, 102, 103}, // title, content, $meta
				dynamicFieldNames: []string{},
			},
		}

		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)

		// Verify that highlighter's RequiredFieldIDs are added to OutputFieldsId
		assert.Contains(t, task.OutputFieldsId, int64(101)) // title
		assert.Contains(t, task.OutputFieldsId, int64(102)) // content
		assert.Contains(t, task.OutputFieldsId, int64(103)) // $meta
	})

	t.Run("highlighter merges DynamicFieldNames into plan.DynamicFields", func(t *testing.T) {
		task := &SearchTask{
			ctx:            ctx,
			collectionName: "test_highlight_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:     1,
				PartitionIDs:     []int64{1},
				Dsl:              "",
				PlaceholderGroup: nil,
				DslType:          commonpb.DslType_BoolExprV1,
				OutputFieldsId:   []int64{100, 101}, // pk, title
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_highlight_collection",
				OutputFields:   []string{"pk", "title"},
				Dsl:            "",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "embedding"},
					{Key: TopKKey, Value: "10"},
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
				},
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: nil,
				},
				ConsistencyLevel: commonpb.ConsistencyLevel_Session,
			},
			schema:                 schemaInfo,
			translatedOutputFields: []string{"pk", "title"}, // no vector field, so needRequery = false
			userDynamicFields:      []string{"user_field1"},
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
			// Set up a mock highlighter with dynamic field names
			highlighter: &mockHighlighter{
				fieldIDs:          []int64{101},
				requiredFieldIDs:  []int64{101, 103}, // title, $meta
				dynamicFieldNames: []string{"dyn_content", "dyn_summary"},
			},
		}

		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)

		// Verify that needRequery is false (no vector fields in output)
		assert.False(t, task.needRequery)

		// Deserialize the plan to check DynamicFields
		plan := &planpb.PlanNode{}
		err = proto.Unmarshal(task.SerializedExprPlan, plan)
		assert.NoError(t, err)

		// Verify that highlighter's DynamicFieldNames are merged into plan.DynamicFields
		assert.Contains(t, plan.DynamicFields, "user_field1") // original user dynamic field
		assert.Contains(t, plan.DynamicFields, "dyn_content") // from highlighter
		assert.Contains(t, plan.DynamicFields, "dyn_summary") // from highlighter
	})

	t.Run("highlighter with empty DynamicFieldNames does not modify plan.DynamicFields", func(t *testing.T) {
		task := &SearchTask{
			ctx:            ctx,
			collectionName: "test_highlight_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:     1,
				PartitionIDs:     []int64{1},
				Dsl:              "",
				PlaceholderGroup: nil,
				DslType:          commonpb.DslType_BoolExprV1,
				OutputFieldsId:   []int64{100, 101},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_highlight_collection",
				OutputFields:   []string{"pk", "title"},
				Dsl:            "",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "embedding"},
					{Key: TopKKey, Value: "10"},
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
				},
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: nil,
				},
				ConsistencyLevel: commonpb.ConsistencyLevel_Session,
			},
			schema:                 schemaInfo,
			translatedOutputFields: []string{"pk", "title"},
			userDynamicFields:      []string{"user_field1"},
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
			// Highlighter with empty DynamicFieldNames
			highlighter: &mockHighlighter{
				fieldIDs:          []int64{101},
				requiredFieldIDs:  []int64{101},
				dynamicFieldNames: []string{}, // empty
			},
		}

		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)

		// Deserialize the plan
		plan := &planpb.PlanNode{}
		err = proto.Unmarshal(task.SerializedExprPlan, plan)
		assert.NoError(t, err)

		// Only original user dynamic fields should be present
		assert.Equal(t, []string{"user_field1"}, plan.DynamicFields)
	})

	t.Run("highlighter DynamicFields not set when needRequery is true", func(t *testing.T) {
		task := &SearchTask{
			ctx:            ctx,
			collectionName: "test_highlight_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:     1,
				PartitionIDs:     []int64{1},
				Dsl:              "",
				PlaceholderGroup: nil,
				DslType:          commonpb.DslType_BoolExprV1,
				OutputFieldsId:   []int64{100, 104}, // pk, embedding (vector field)
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_highlight_collection",
				OutputFields:   []string{"pk", "embedding"}, // includes vector field
				Dsl:            "",
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "embedding"},
					{Key: TopKKey, Value: "10"},
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
				},
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: nil,
				},
				ConsistencyLevel: commonpb.ConsistencyLevel_Session,
			},
			schema:                 schemaInfo,
			translatedOutputFields: []string{"pk", "embedding"}, // vector field -> needRequery = true
			userDynamicFields:      []string{"user_field1"},
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
			// Highlighter with dynamic field names
			highlighter: &mockHighlighter{
				fieldIDs:          []int64{101},
				requiredFieldIDs:  []int64{101, 103},
				dynamicFieldNames: []string{"dyn_content"},
			},
		}

		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)

		// Verify that needRequery is true (vector field in output)
		assert.True(t, task.needRequery)

		// Deserialize the plan
		plan := &planpb.PlanNode{}
		err = proto.Unmarshal(task.SerializedExprPlan, plan)
		assert.NoError(t, err)

		// When needRequery is true, DynamicFields should NOT be set (the branch is skipped)
		// The DynamicFields will be handled in requery stage instead
		assert.Empty(t, plan.DynamicFields)
	})
}

func TestIsEmbeddingListPlaceholderType(t *testing.T) {
	embListTypes := []commonpb.PlaceholderType{
		commonpb.PlaceholderType_EmbListFloatVector,
		commonpb.PlaceholderType_EmbListFloat16Vector,
		commonpb.PlaceholderType_EmbListBFloat16Vector,
		commonpb.PlaceholderType_EmbListBinaryVector,
		commonpb.PlaceholderType_EmbListInt8Vector,
	}
	for _, pt := range embListTypes {
		assert.True(t, isEmbeddingListPlaceholderType(pt), "expected true for %s", pt.String())
	}

	nonEmbListTypes := []commonpb.PlaceholderType{
		commonpb.PlaceholderType_FloatVector,
		commonpb.PlaceholderType_BinaryVector,
		commonpb.PlaceholderType_Float16Vector,
		commonpb.PlaceholderType_BFloat16Vector,
		commonpb.PlaceholderType_SparseFloatVector,
		commonpb.PlaceholderType_Int8Vector,
		commonpb.PlaceholderType_VarChar,
		commonpb.PlaceholderType(0),
	}
	for _, pt := range nonEmbListTypes {
		assert.False(t, isEmbeddingListPlaceholderType(pt), "expected false for %s", pt.String())
	}
}

func TestSearchTask_ArrayOfVectorGroupBy(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "regular_vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "scalar_field", DataType: schemapb.DataType_VarChar},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 103,
				Name:    "struct_array",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 104, Name: "emb_vec", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
				},
			},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	makePlaceholderGroup := func(phType commonpb.PlaceholderType) []byte {
		phg := &commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{{
				Tag:    "$0",
				Type:   phType,
				Values: [][]byte{{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}}, // 4 floats
			}},
		}
		bs, _ := proto.Marshal(phg)
		return bs
	}

	makeTaskWithGroupByFields := func(annsField string, groupByField string, groupByFields string, phType commonpb.PlaceholderType) *SearchTask {
		params := []*commonpb.KeyValuePair{
			{Key: AnnsFieldKey, Value: annsField},
			{Key: TopKKey, Value: "10"},
			{Key: common.MetricTypeKey, Value: metric.L2},
			{Key: ParamsKey, Value: `{"nprobe": 10}`},
		}
		if groupByField != "" {
			params = append(params, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: groupByField})
		}
		if groupByFields != "" {
			params = append(params, &commonpb.KeyValuePair{Key: GroupByFieldsKey, Value: groupByFields})
		}

		phgBytes := makePlaceholderGroup(phType)
		return &SearchTask{
			ctx:            ctx,
			collectionName: "test_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:     1,
				PartitionIDs:     []int64{1},
				OutputFieldsId:   []int64{100},
				PlaceholderGroup: nil,
				DslType:          commonpb.DslType_BoolExprV1,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				OutputFields:   []string{"pk"},
				SearchParams:   params,
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: phgBytes,
				},
				Nq:               1,
				ConsistencyLevel: commonpb.ConsistencyLevel_Session,
			},
			schema:                 schemaInfo,
			translatedOutputFields: []string{"pk"},
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
		}
	}
	makeTask := func(annsField string, groupByField string, phType commonpb.PlaceholderType) *SearchTask {
		return makeTaskWithGroupByFields(annsField, groupByField, "", phType)
	}

	t.Run("element-level search with group by PK should succeed", func(t *testing.T) {
		task := makeTask("emb_vec", "pk", commonpb.PlaceholderType_FloatVector)
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("element-level search with group by non-PK should fail", func(t *testing.T) {
		task := makeTask("emb_vec", "scalar_field", commonpb.PlaceholderType_FloatVector)
		err := task.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only group by primary key is supported")
		assert.NotContains(t, err.Error(), "embedding list fields")
	})

	t.Run("element-level search with group by PK and non-PK should fail", func(t *testing.T) {
		task := makeTaskWithGroupByFields("emb_vec", "", "pk,scalar_field", commonpb.PlaceholderType_FloatVector)

		err := task.initSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only group by primary key is supported")
		assert.NotContains(t, err.Error(), "embedding list fields")
	})

	t.Run("emblist search with group by should fail", func(t *testing.T) {
		task := makeTask("emb_vec", "pk", commonpb.PlaceholderType_EmbListFloatVector)
		err := task.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "not supported for multi-search-multi")
	})

	t.Run("element-level search without group by should succeed", func(t *testing.T) {
		task := makeTask("emb_vec", "", commonpb.PlaceholderType_FloatVector)
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("regular vector with group by non-PK should succeed", func(t *testing.T) {
		// Group by on non-ArrayOfVector field has no PK restriction
		task := makeTask("regular_vec", "scalar_field", commonpb.PlaceholderType_FloatVector)
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
	})
}

// TestSearchTask_ArrayOfVectorSimpleSearch verifies the placeholder-type-aware
// validation in initSearchRequest for range search and search iterator on
// ArrayOfVector fields:
//   - element-level (plain vector placeholder) is allowed for both features.
//   - embedding-list-level (EmbList placeholder) is rejected for both.
func TestSearchTask_ArrayOfVectorSimpleSearch(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "regular_vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 103,
				Name:    "struct_array",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 104, Name: "emb_vec", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
					{FieldID: 105, Name: typeutil.ConcatStructFieldName("struct_array", "price"), DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
				},
			},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	makePlaceholderGroupWithSize := func(phType commonpb.PlaceholderType, valueSize int) []byte {
		phg := &commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{{
				Tag:    "$0",
				Type:   phType,
				Values: [][]byte{make([]byte, valueSize)},
			}},
		}
		bs, _ := proto.Marshal(phg)
		return bs
	}
	makePlaceholderGroup := func(phType commonpb.PlaceholderType) []byte {
		return makePlaceholderGroupWithSize(phType, 16) // 4 floats
	}

	// paramsJSON is inlined into the ParamsKey field; iterator flags are
	// separate KV pairs to match SDK requests.
	makeTask := func(annsField string, phType commonpb.PlaceholderType, paramsJSON string, withIterator bool, withIteratorV2 bool) *SearchTask {
		params := []*commonpb.KeyValuePair{
			{Key: AnnsFieldKey, Value: annsField},
			{Key: TopKKey, Value: "10"},
			{Key: common.MetricTypeKey, Value: metric.L2},
			{Key: ParamsKey, Value: paramsJSON},
		}
		if withIterator {
			params = append(params, &commonpb.KeyValuePair{Key: IteratorField, Value: "True"})
		}
		if withIteratorV2 {
			params = append(params,
				&commonpb.KeyValuePair{Key: SearchIterV2Key, Value: "True"},
				&commonpb.KeyValuePair{Key: SearchIterBatchSizeKey, Value: "10"},
			)
		}

		phgBytes := makePlaceholderGroup(phType)
		return &SearchTask{
			ctx:            ctx,
			collectionName: "test_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:     1,
				PartitionIDs:     []int64{1},
				OutputFieldsId:   []int64{100},
				PlaceholderGroup: nil,
				DslType:          commonpb.DslType_BoolExprV1,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				OutputFields:   []string{"pk"},
				SearchParams:   params,
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: phgBytes,
				},
				Nq:               1,
				ConsistencyLevel: commonpb.ConsistencyLevel_Session,
			},
			schema:                 schemaInfo,
			translatedOutputFields: []string{"pk"},
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
		}
	}

	const rangeParams = `{"nprobe": 10, "radius": 0.2}`
	const plainParams = `{"nprobe": 10}`

	t.Run("element-nullable vector array rejects only embedding-list search", func(t *testing.T) {
		schema.StructArrayFields[0].Fields[0].ElementNullable = true
		defer func() { schema.StructArrayFields[0].Fields[0].ElementNullable = false }()
		task := makeTask("emb_vec", commonpb.PlaceholderType_EmbListFloatVector, plainParams, false, false)
		task.schema = mustNewSchemaInfo(schema)
		require.ErrorContains(t, task.initSearchRequest(ctx), "embedding-list search is not supported for element-nullable vector array")
		task = makeTask("emb_vec", commonpb.PlaceholderType_FloatVector, plainParams, false, false)
		task.schema = mustNewSchemaInfo(schema)
		require.NoError(t, task.initSearchRequest(ctx))
	})

	t.Run("element-level range search should succeed", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_FloatVector, rangeParams, false, false)
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("element-level dimension mismatch should fail", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_FloatVector, plainParams, false, false)
		task.request.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{
			PlaceholderGroup: makePlaceholderGroupWithSize(commonpb.PlaceholderType_FloatVector, 32),
		}

		err := task.initSearchRequest(ctx)

		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "vector dimension mismatch")
		assert.Contains(t, err.Error(), "emb_vec")
	})

	t.Run("element-level legacy iterator should fail", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_FloatVector, plainParams, true, false)
		err := task.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "legacy search iterator is not supported for element-level search")
		assert.NotContains(t, err.Error(), "embedding list fields")
	})

	t.Run("element-level iterator v2 should succeed", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_FloatVector, plainParams, true, true)
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("emblist range search should fail", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_EmbListFloatVector, rangeParams, false, false)
		err := task.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "range search is not supported for multi-search-multi")
	})

	t.Run("emblist iterator should fail", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_EmbListFloatVector, plainParams, true, false)
		err := task.initSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "search iterator is not supported for multi-search-multi")
	})

	t.Run("emblist dimension mismatch should fail", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_EmbListFloatVector, plainParams, false, false)
		task.request.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{
			PlaceholderGroup: makePlaceholderGroupWithSize(commonpb.PlaceholderType_EmbListFloatVector, 20),
		}

		err := task.initSearchRequest(ctx)

		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "vector dimension mismatch")
		assert.Contains(t, err.Error(), "emb_vec")
	})

	t.Run("regular vector range search should succeed", func(t *testing.T) {
		// Regression: new checks must not impact plain FloatVector fields.
		task := makeTask("regular_vec", commonpb.PlaceholderType_FloatVector, rangeParams, false, false)
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("regular vector dimension mismatch should fail", func(t *testing.T) {
		task := makeTask("regular_vec", commonpb.PlaceholderType_FloatVector, plainParams, false, false)
		task.request.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{
			PlaceholderGroup: makePlaceholderGroupWithSize(commonpb.PlaceholderType_FloatVector, 12),
		}

		err := task.initSearchRequest(ctx)

		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "vector dimension mismatch")
		assert.Contains(t, err.Error(), "regular_vec")
	})

	t.Run("regular vector with element_filter should fail", func(t *testing.T) {
		task := makeTask("regular_vec", commonpb.PlaceholderType_FloatVector, plainParams, false, false)
		task.request.Dsl = `element_filter(struct_array, $[price] > 10)`

		err := task.initSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "element_filter is only supported")
	})

	t.Run("element-level struct vector with element_filter should succeed", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_FloatVector, plainParams, false, false)
		task.request.Dsl = `element_filter(struct_array, $[price] > 10)`

		err := task.initSearchRequest(ctx)

		require.NoError(t, err)
		assert.Equal(t, internalpb.SearchType_DEFAULT, task.GetSearchType())
	})

	t.Run("embedding-list struct vector with element_filter should fail", func(t *testing.T) {
		task := makeTask("emb_vec", commonpb.PlaceholderType_EmbListFloatVector, plainParams, false, false)
		task.request.Dsl = `element_filter(struct_array, $[price] > 10)`

		err := task.initSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "element_filter is only supported")
	})
}

func TestSearchTaskMissingSearchField(t *testing.T) {
	task := &SearchTask{
		schema: mustNewSchemaInfo(&schemapb.CollectionSchema{Name: "test_collection"}),
	}

	t.Run("placeholder conversion", func(t *testing.T) {
		_, _, err := task.convertPlaceholderIfNeeded(nil, 101)

		assert.ErrorIs(t, err, merr.ErrServiceInternal)
		assert.Contains(t, err.Error(), "search field 101 not found")
	})

	t.Run("function output validation", func(t *testing.T) {
		err := task.validateFunctionOutputDimensions(nil, 101)

		assert.ErrorIs(t, err, merr.ErrServiceInternal)
		assert.Contains(t, err.Error(), "search field 101 not found")
	})
}

// TestSearchTask_ArrayOfVectorHybridSearch verifies ArrayOfVector hybrid
// validation. Hybrid struct sub-searches only support plain top-K here.
func TestSearchTask_ArrayOfVectorHybridSearch(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "regular_vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "scalar_field", DataType: schemapb.DataType_VarChar},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 103,
				Name:    "struct_array",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 104, Name: "emb_vec", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
					{FieldID: 105, Name: "emb_text_vec", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
					{FieldID: 106, Name: typeutil.ConcatStructFieldName("struct_array", "price"), DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
				},
			},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	makePlaceholderGroupWithSize := func(phType commonpb.PlaceholderType, valueSize int) []byte {
		phg := &commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{{
				Tag:    "$0",
				Type:   phType,
				Values: [][]byte{make([]byte, valueSize)},
			}},
		}
		bs, _ := proto.Marshal(phg)
		return bs
	}
	makePlaceholderGroup := func(phType commonpb.PlaceholderType) []byte {
		return makePlaceholderGroupWithSize(phType, 16)
	}

	type hybridSubSpec struct {
		annsField    string
		metricType   string
		phType       commonpb.PlaceholderType
		rangeRadius  string
		withIterator bool
	}

	buildHybridTaskWithSubSpecs := func(groupByField string, specs ...hybridSubSpec) *SearchTask {
		subReqs := make([]*milvuspb.SubSearchRequest, 0, len(specs))
		for _, spec := range specs {
			paramsJSON := `{"nprobe": 10}`
			if spec.rangeRadius != "" {
				paramsJSON = `{"nprobe": 10, "radius": ` + spec.rangeRadius + `}`
			}
			subParams := []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: spec.metricType},
				{Key: ParamsKey, Value: paramsJSON},
				{Key: AnnsFieldKey, Value: spec.annsField},
				{Key: TopKKey, Value: "10"},
			}
			if spec.withIterator {
				subParams = append(subParams, &commonpb.KeyValuePair{Key: IteratorField, Value: "True"})
			}
			subReqs = append(subReqs, &milvuspb.SubSearchRequest{
				Dsl:              "",
				PlaceholderGroup: makePlaceholderGroup(spec.phType),
				SearchParams:     subParams,
			})
		}

		outerParams := []*commonpb.KeyValuePair{
			{Key: LimitKey, Value: "10"},
		}
		if groupByField != "" {
			outerParams = append(outerParams, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: groupByField})
		}

		return &SearchTask{
			ctx: ctx,
			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				SearchParams:   outerParams,
				SubReqs:        subReqs,
			},
			schema: schemaInfo,
			tr:     timerecord.NewTimeRecorder("test"),
		}
	}

	buildHybridTaskWithMetric := func(annsField string, metricType string, phType commonpb.PlaceholderType, rangeRadius string, withIterator bool, groupByField string) *SearchTask {
		return buildHybridTaskWithSubSpecs(groupByField, hybridSubSpec{
			annsField:    annsField,
			metricType:   metricType,
			phType:       phType,
			rangeRadius:  rangeRadius,
			withIterator: withIterator,
		})
	}

	buildHybridTask := func(annsField string, rangeRadius string, withIterator bool, groupByField string) *SearchTask {
		return buildHybridTaskWithMetric(annsField, metric.MaxSimL2, commonpb.PlaceholderType_EmbListFloatVector, rangeRadius, withIterator, groupByField)
	}

	buildElementHybridTask := func(annsField string, rangeRadius string, withIterator bool, groupByField string) *SearchTask {
		return buildHybridTaskWithMetric(annsField, metric.L2, commonpb.PlaceholderType_FloatVector, rangeRadius, withIterator, groupByField)
	}

	buildSameStructElementHybridTask := func(groupByField string) *SearchTask {
		return buildHybridTaskWithSubSpecs(groupByField,
			hybridSubSpec{annsField: "emb_vec", metricType: metric.L2, phType: commonpb.PlaceholderType_FloatVector},
			hybridSubSpec{annsField: "emb_text_vec", metricType: metric.L2, phType: commonpb.PlaceholderType_FloatVector},
		)
	}

	t.Run("hybrid element-nullable vector array rejects only embedding-list search", func(t *testing.T) {
		schema.StructArrayFields[0].Fields[0].ElementNullable = true
		defer func() { schema.StructArrayFields[0].Fields[0].ElementNullable = false }()
		qt := buildHybridTask("emb_vec", "", false, "")
		qt.schema = mustNewSchemaInfo(schema)
		require.ErrorContains(t, qt.initAdvancedSearchRequest(ctx), "embedding-list search is not supported for element-nullable vector array")
		qt = buildElementHybridTask("emb_vec", "", false, "")
		qt.schema = mustNewSchemaInfo(schema)
		require.NoError(t, qt.initAdvancedSearchRequest(ctx))
	})

	t.Run("hybrid with ArrayOfVector EmbList metric plain topK should succeed", func(t *testing.T) {
		qt := buildHybridTaskWithMetric("emb_vec", metric.MaxSimCosine, commonpb.PlaceholderType_EmbListFloatVector, "", false, "")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("hybrid sub-request dimension mismatch should fail", func(t *testing.T) {
		qt := buildHybridTaskWithSubSpecs("",
			hybridSubSpec{annsField: "regular_vec", metricType: metric.L2, phType: commonpb.PlaceholderType_FloatVector},
			hybridSubSpec{annsField: "emb_vec", metricType: metric.MaxSimCosine, phType: commonpb.PlaceholderType_EmbListFloatVector},
		)
		qt.request.SubReqs[1].PlaceholderGroup = makePlaceholderGroupWithSize(commonpb.PlaceholderType_EmbListFloatVector, 20)

		err := qt.initAdvancedSearchRequest(ctx)

		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "vector dimension mismatch")
		assert.Contains(t, err.Error(), "emb_vec")
	})

	t.Run("hybrid with ArrayOfVector range search should fail", func(t *testing.T) {
		qt := buildHybridTask("emb_vec", "0.2", false, "")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "range search is not supported for vector array (embedding-list) fields in hybrid search")
	})

	t.Run("hybrid with ArrayOfVector iterator should fail", func(t *testing.T) {
		qt := buildHybridTask("emb_vec", "", true, "")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "search iterator is not supported for vector array (embedding-list) fields in hybrid search")
	})

	t.Run("hybrid with search iterator v2 should fail", func(t *testing.T) {
		qt := buildElementHybridTask("regular_vec", "", true, "")
		qt.request.SubReqs[0].SearchParams = append(qt.request.SubReqs[0].SearchParams,
			&commonpb.KeyValuePair{Key: SearchIterV2Key, Value: "True"},
			&commonpb.KeyValuePair{Key: SearchIterBatchSizeKey, Value: "5"})

		err := qt.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "search iterator v2 is not supported for hybrid search")
	})

	t.Run("hybrid with search iterator v2 on second sub-request should fail", func(t *testing.T) {
		qt := buildElementHybridTask("regular_vec", "", false, "")
		secondSubReq := proto.Clone(qt.request.SubReqs[0]).(*milvuspb.SubSearchRequest)
		secondSubReq.SearchParams = append(secondSubReq.SearchParams,
			&commonpb.KeyValuePair{Key: IteratorField, Value: "True"},
			&commonpb.KeyValuePair{Key: SearchIterV2Key, Value: "True"},
			&commonpb.KeyValuePair{Key: SearchIterBatchSizeKey, Value: "5"})
		qt.request.SubReqs = append(qt.request.SubReqs, secondSubReq)

		err := qt.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "search iterator v2 is not supported for hybrid search")
	})

	t.Run("hybrid with ArrayOfVector group by should fail", func(t *testing.T) {
		qt := buildHybridTask("emb_vec", "", false, "scalar_field")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "group by search is not supported for vector array (embedding-list) fields in hybrid search")
	})

	t.Run("hybrid with ArrayOfVector group by PK should fail for embedding-list", func(t *testing.T) {
		qt := buildHybridTask("emb_vec", "", false, "pk")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "group by search is not supported for vector array (embedding-list) fields in hybrid search")
	})

	t.Run("hybrid with element-level ArrayOfVector plain topK should succeed", func(t *testing.T) {
		qt := buildElementHybridTask("emb_vec", "", false, "")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("hybrid regular vector with element_filter should fail", func(t *testing.T) {
		qt := buildHybridTaskWithMetric("regular_vec", metric.L2, commonpb.PlaceholderType_FloatVector, "", false, "")
		qt.request.SubReqs[0].Dsl = `element_filter(struct_array, $[price] > 10)`

		err := qt.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "element_filter is only supported")
	})

	t.Run("hybrid element-level struct vector with element_filter should succeed", func(t *testing.T) {
		qt := buildElementHybridTask("emb_vec", "", false, "")
		qt.request.SubReqs[0].Dsl = `element_filter(struct_array, $[price] > 10)`

		err := qt.initAdvancedSearchRequest(ctx)

		require.NoError(t, err)
		assert.Equal(t, internalpb.SearchType_DEFAULT, qt.GetSubReqs()[0].GetSearchType())
	})

	t.Run("hybrid with element-level ArrayOfVector range search should succeed", func(t *testing.T) {
		qt := buildElementHybridTask("emb_vec", "0.2", false, "")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.NoError(t, err)
	})

	t.Run("hybrid with element-level ArrayOfVector iterator should fail", func(t *testing.T) {
		qt := buildElementHybridTask("emb_vec", "", true, "")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "search iterator is not supported for vector array (element-level) fields in hybrid search")
	})

	t.Run("hybrid with same-struct element-level ArrayOfVector group by PK should succeed", func(t *testing.T) {
		qt := buildSameStructElementHybridTask("pk")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.NoError(t, err)
		assert.True(t, qt.hybridElementLevel)
		assert.Equal(t, int64(100), qt.GroupByFieldId)
	})

	t.Run("hybrid with element-level ArrayOfVector group by non-PK should fail", func(t *testing.T) {
		qt := buildElementHybridTask("emb_vec", "", false, "scalar_field")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only group by primary key is supported")
	})

	t.Run("hybrid with same-struct element-level ArrayOfVector composite group by should fail", func(t *testing.T) {
		qt := buildSameStructElementHybridTask("")
		qt.request.SearchParams = append(qt.request.SearchParams, &commonpb.KeyValuePair{Key: GroupByFieldsKey, Value: "pk,scalar_field"})
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only group by primary key is supported")
	})

	t.Run("hybrid with mixed element-level ArrayOfVector group by should fail", func(t *testing.T) {
		qt := buildHybridTaskWithSubSpecs("pk",
			hybridSubSpec{annsField: "emb_vec", metricType: metric.L2, phType: commonpb.PlaceholderType_FloatVector},
			hybridSubSpec{annsField: "regular_vec", metricType: metric.L2, phType: commonpb.PlaceholderType_FloatVector},
		)
		err := qt.initAdvancedSearchRequest(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "same-struct element-level")
	})

	t.Run("hybrid with single element-level ArrayOfVector group by PK should succeed", func(t *testing.T) {
		qt := buildElementHybridTask("emb_vec", "", false, "pk")
		err := qt.initAdvancedSearchRequest(ctx)
		assert.NoError(t, err)
		assert.True(t, qt.hybridElementLevel)
	})

	t.Run("hybrid with normal vector advanced controls should succeed", func(t *testing.T) {
		tests := []struct {
			name         string
			rangeRadius  string
			withIterator bool
			groupByField string
		}{
			{name: "range", rangeRadius: "0.2"},
			{name: "iterator", withIterator: true},
			{name: "group by", groupByField: "scalar_field"},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				qt := buildElementHybridTask("regular_vec", test.rangeRadius, test.withIterator, test.groupByField)
				err := qt.initAdvancedSearchRequest(ctx)
				assert.NoError(t, err)
			})
		}
	})
}

func TestSearchTask_StructHybridElementScopeValidation(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	indexMetricParams := func(metricType string) []*commonpb.KeyValuePair {
		return []*commonpb.KeyValuePair{{Key: common.MetricTypeKey, Value: metricType}}
	}
	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "regular_vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 200,
				Name:    "struct_a",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 201, Name: "a_vec", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}, IndexParams: indexMetricParams(metric.IP)},
					{FieldID: 202, Name: "a_text_vec", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}, IndexParams: indexMetricParams(metric.IP)},
				},
			},
			{
				FieldID: 300,
				Name:    "struct_b",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 301, Name: "b_vec", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}, IndexParams: indexMetricParams(metric.L2)},
				},
			},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	makePlaceholderGroup := func(phType commonpb.PlaceholderType) []byte {
		phg := &commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{{
				Tag:    "$0",
				Type:   phType,
				Values: [][]byte{{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
			}},
		}
		bs, _ := proto.Marshal(phg)
		return bs
	}

	type subSpec struct {
		annsField  string
		params     string
		phType     commonpb.PlaceholderType
		metricType string
		omitMetric bool
	}
	makeTask := func(specs ...subSpec) *SearchTask {
		subReqs := make([]*milvuspb.SubSearchRequest, 0, len(specs))
		for _, spec := range specs {
			metricType := spec.metricType
			if metricType == "" {
				metricType = metric.L2
			}
			searchParams := []*commonpb.KeyValuePair{
				{Key: ParamsKey, Value: spec.params},
				{Key: AnnsFieldKey, Value: spec.annsField},
				{Key: TopKKey, Value: "10"},
			}
			if !spec.omitMetric {
				searchParams = append(searchParams, &commonpb.KeyValuePair{Key: common.MetricTypeKey, Value: metricType})
			}
			subReqs = append(subReqs, &milvuspb.SubSearchRequest{
				PlaceholderGroup: makePlaceholderGroup(spec.phType),
				Nq:               1,
				SearchParams:     searchParams,
			})
		}
		return &SearchTask{
			ctx:            ctx,
			collectionName: "test_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:   1,
				PartitionIDs:   []int64{1},
				OutputFieldsId: []int64{100},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				OutputFields:   []string{"pk"},
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
				SubReqs: subReqs,
			},
			schema:                 schemaInfo,
			translatedOutputFields: []string{"pk"},
			tr:                     timerecord.NewTimeRecorder("test"),
		}
	}

	const noScope = `{"nprobe": 10}`
	const maxScope = `{"nprobe": 10, "element_scope": {"collapse": {"strategy": "max"}}}`
	const topKScope = `{"nprobe": 10, "element_scope": {"collapse": {"strategy": "topk_sum", "topk": 2}}}`

	t.Run("rejects element_scope on normal vector sub request", func(t *testing.T) {
		task := makeTask(subSpec{annsField: "regular_vec", params: maxScope, phType: commonpb.PlaceholderType_FloatVector})

		err := task.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "element_scope is only supported")
	})

	t.Run("rejects element_scope on struct embedding-list sub request", func(t *testing.T) {
		task := makeTask(subSpec{annsField: "a_vec", params: maxScope, phType: commonpb.PlaceholderType_EmbListFloatVector})

		err := task.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "element_scope is only supported")
	})

	t.Run("rejects element_scope for same-struct element-level hybrid", func(t *testing.T) {
		task := makeTask(
			subSpec{annsField: "a_vec", params: maxScope, phType: commonpb.PlaceholderType_FloatVector},
			subSpec{annsField: "a_text_vec", params: noScope, phType: commonpb.PlaceholderType_FloatVector},
		)

		err := task.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "same-struct element-level hybrid")
	})

	t.Run("accepts element_scope for row-level hybrid with normal vector", func(t *testing.T) {
		task := makeTask(
			subSpec{annsField: "a_vec", params: topKScope, phType: commonpb.PlaceholderType_FloatVector, metricType: metric.IP},
			subSpec{annsField: "regular_vec", params: noScope, phType: commonpb.PlaceholderType_FloatVector},
		)

		err := task.initAdvancedSearchRequest(ctx)

		require.NoError(t, err)
		require.Len(t, task.hybridSubSearchInfos, 2)
		assert.False(t, task.hybridElementLevel)
		assert.Equal(t, elementCollapseTopKSum, task.hybridSubSearchInfos[0].Collapse.Strategy)
		assert.Equal(t, 2, task.hybridSubSearchInfos[0].Collapse.TopK)
	})

	t.Run("accepts sum collapse with omitted metric type", func(t *testing.T) {
		task := makeTask(
			subSpec{annsField: "a_vec", params: topKScope, phType: commonpb.PlaceholderType_FloatVector, omitMetric: true},
			subSpec{annsField: "regular_vec", params: noScope, phType: commonpb.PlaceholderType_FloatVector},
		)

		err := task.initAdvancedSearchRequest(ctx)

		require.NoError(t, err)
		require.Len(t, task.hybridSubSearchInfos, 2)
		assert.False(t, task.hybridElementLevel)
		assert.Equal(t, elementCollapseTopKSum, task.hybridSubSearchInfos[0].Collapse.Strategy)
		assert.Empty(t, task.queryInfos[0].GetMetricType())
	})

	t.Run("rejects sum collapse with omitted negative index metric", func(t *testing.T) {
		task := makeTask(
			subSpec{annsField: "b_vec", params: topKScope, phType: commonpb.PlaceholderType_FloatVector, omitMetric: true},
			subSpec{annsField: "regular_vec", params: noScope, phType: commonpb.PlaceholderType_FloatVector},
		)

		err := task.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only supported for positively related metrics")
	})

	t.Run("rejects sum collapse on negative metric", func(t *testing.T) {
		task := makeTask(
			subSpec{annsField: "a_vec", params: topKScope, phType: commonpb.PlaceholderType_FloatVector, metricType: metric.L2},
			subSpec{annsField: "regular_vec", params: noScope, phType: commonpb.PlaceholderType_FloatVector},
		)

		err := task.initAdvancedSearchRequest(ctx)

		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only supported for positively related metrics")
	})

	t.Run("accepts element_scope for row-level hybrid across different structs", func(t *testing.T) {
		task := makeTask(
			subSpec{annsField: "a_vec", params: maxScope, phType: commonpb.PlaceholderType_FloatVector},
			subSpec{annsField: "b_vec", params: noScope, phType: commonpb.PlaceholderType_FloatVector},
		)

		err := task.initAdvancedSearchRequest(ctx)

		require.NoError(t, err)
		assert.False(t, task.hybridElementLevel)
		assert.Equal(t, elementCollapseMax, task.hybridSubSearchInfos[0].Collapse.Strategy)
		assert.Equal(t, elementCollapseMax, task.hybridSubSearchInfos[1].Collapse.Strategy)
	})
}

func TestParseElementScope(t *testing.T) {
	tests := []struct {
		name   string
		params string
		errMsg string
	}{
		{
			name:   "unknown strategy",
			params: `{"element_scope": {"collapse": {"strategy": "median"}}}`,
			errMsg: "unsupported element_scope.collapse.strategy",
		},
		{
			name:   "topk strategy requires topk",
			params: `{"element_scope": {"collapse": {"strategy": "topk_avg"}}}`,
			errMsg: "topk is required",
		},
		{
			name:   "topk must be positive",
			params: `{"element_scope": {"collapse": {"strategy": "topk_sum", "topk": 0}}}`,
			errMsg: "topk must be positive",
		},
		{
			name:   "topk invalid for max",
			params: `{"element_scope": {"collapse": {"strategy": "max", "topk": 2}}}`,
			errMsg: "topk is only valid",
		},
		{
			name:   "unknown scope key",
			params: `{"element_scope": {"collapse": {"strategy": "max"}, "mode": "row"}}`,
			errMsg: "unsupported element_scope key",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, _, err := parseAndRemoveElementScope(test.params)
			require.Error(t, err)
			assert.Contains(t, err.Error(), test.errMsg)
		})
	}

	cfg, provided, sanitized, err := parseAndRemoveElementScope(`{"nprobe": 10, "element_scope": {"collapse": {"strategy": "sum"}}}`)
	require.NoError(t, err)
	assert.True(t, provided)
	assert.Equal(t, elementCollapseSum, cfg.Strategy)
	assert.Equal(t, 0, cfg.TopK)
	assert.NotContains(t, sanitized, elementScopeKey)
	assert.Contains(t, sanitized, "nprobe")
}

func TestSearchTask_SearchRequeryPolicy(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
			{FieldID: 102, Name: "title", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "256"}}},
			{FieldID: 103, Name: "v", DataType: schemapb.DataType_Int64},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	buildTask := func(outputFields []string) *SearchTask {
		return &SearchTask{
			ctx:            ctx,
			collectionName: "test_collection",
			SearchRequest: &internalpb.SearchRequest{
				CollectionID:   1,
				PartitionIDs:   []int64{1},
				DslType:        commonpb.DslType_BoolExprV1,
				OutputFieldsId: []int64{},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: "test_collection",
				OutputFields:   outputFields,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "vec"},
					{Key: TopKKey, Value: "10"},
					{Key: common.MetricTypeKey, Value: metric.L2},
					{Key: ParamsKey, Value: `{"nprobe": 10}`},
				},
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: nil,
				},
				ConsistencyLevel: commonpb.ConsistencyLevel_Session,
			},
			schema:                 schemaInfo,
			translatedOutputFields: outputFields,
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
		}
	}

	for _, stream := range []bool{false, true} {
		t.Run("scalar_order_by/stream="+strconv.FormatBool(stream), func(t *testing.T) {
			params := paramtable.Get()
			policy, enabled := params.CommonCfg.SearchRequeryPolicy.GetValue(), params.ProxyCfg.EnableReduceStream.GetValue()
			t.Cleanup(func() {
				require.NoError(t, params.Save(params.CommonCfg.SearchRequeryPolicy.Key, policy))
				require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, enabled))
			})
			require.NoError(t, params.Save(params.CommonCfg.SearchRequeryPolicy.Key, "OutputVector"))
			require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, strconv.FormatBool(stream)))
			task := buildTask([]string{"v"})
			task.Base = &commonpb.MsgBase{Timestamp: 1}
			task.Nq, task.request.Nq = 2, 2
			task.OutputFieldsId, task.userOutputFields = []int64{103}, []string{"v"}
			task.request.SearchParams[1].Value = "1"
			task.request.SearchParams[2].Value = metric.IP
			task.request.SearchParams = append(task.request.SearchParams,
				&commonpb.KeyValuePair{Key: OffsetKey, Value: "1"},
				&commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: "v:asc"})
			require.NoError(t, task.initSearchRequest(ctx))
			require.True(t, task.needRequery)

			// PK 7 has different physical winners across the two queries.
			// Their sort keys fall on opposite sides of PK 8's key.
			chunk := newFinalSearchChunk([]int64{7, 8, 7, 8}, []float32{9, 8, 9, 8}, "v1")
			chunk.NumQueries, chunk.TopK = 2, 2
			chunk.ResultData.NumQueries, chunk.ResultData.TopK, chunk.ResultData.Topks = 2, 2, []int64{2, 2}
			chunk.HitLocations = &internalpb.SearchHitLocations{
				SegmentIds: []int64{11, 11, 11, 11}, SegmentOffsets: []int64{30, 20, 10, 20}, SourceIndices: make([]uint32, 4),
			}
			result := &queryclient.LegacySearchResult{Hits: queryclient.NewSearchHitMaterialization(&offsetTestReader{})}
			if stream {
				result.Stream = &searchTaskReduceStream{chunks: []*internalpb.SearchResults{chunk}}
			} else {
				result.Results = []*internalpb.SearchResults{chunk}
			}
			legacy := &fakeLegacyQueryClient{searchResult: result}
			task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
			require.NoError(t, task.Execute(ctx))
			require.Equal(t, stream, legacy.lastSearchRequest.AllowStreaming)
			require.True(t, legacy.lastSearchRequest.ReturnHitLocations)
			require.NoError(t, task.PostExecute(ctx))
			got := task.result.GetResults()
			require.Equal(t, []int64{7, 8}, got.GetIds().GetIntId().GetData())
			require.Len(t, got.FieldsData, 1)
			require.Equal(t, []int64{30, 20}, got.FieldsData[0].GetScalars().GetLongData().GetData())
		})
	}

	tests := []struct {
		name            string
		policy          string
		outputFields    []string
		expectedRequery bool
	}{
		{
			name:            "always_policy_no_output",
			policy:          "always",
			outputFields:    []string{"pk"},
			expectedRequery: true,
		},
		{
			name:            "always_policy_with_vector",
			policy:          "always",
			outputFields:    []string{"pk", "vec"},
			expectedRequery: true,
		},
		{
			name:            "outputvector_policy_with_vector",
			policy:          "outputvector",
			outputFields:    []string{"pk", "vec"},
			expectedRequery: true,
		},
		{
			name:            "outputvector_policy_without_vector",
			policy:          "outputvector",
			outputFields:    []string{"pk", "title"},
			expectedRequery: false,
		},
		{
			name:            "outputfields_policy_with_scalar",
			policy:          "outputfields",
			outputFields:    []string{"pk", "title"},
			expectedRequery: true,
		},
		{
			name:            "outputfields_policy_no_output",
			policy:          "outputfields",
			outputFields:    []string{},
			expectedRequery: false,
		},
		{
			name:            "default_fallback_to_outputvector_with_vector",
			policy:          "unknown_value",
			outputFields:    []string{"pk", "vec"},
			expectedRequery: true,
		},
		{
			name:            "default_fallback_to_outputvector_without_vector",
			policy:          "unknown_value",
			outputFields:    []string{"pk", "title"},
			expectedRequery: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, tt.policy)
			defer paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, "OutputVector")

			task := buildTask(tt.outputFields)
			err := task.initSearchRequest(ctx)
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedRequery, task.needRequery, tt.name)
		})
	}

	t.Run("case_insensitive_policy", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, "Always")
		defer paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, "OutputVector")

		task := buildTask([]string{"pk"})
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
		assert.True(t, task.needRequery, "policy should be case-insensitive")
	})

	t.Run("outputvector_policy_only_scalar_no_requery", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, "OutputVector")
		defer paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, "OutputVector")

		task := buildTask([]string{"pk"}) // only pk, no vector, no extra output
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
		assert.False(t, task.needRequery, "only pk output should not trigger requery under outputvector policy")
	})

	t.Run("search_aggregation_with_iterator_should_fail", func(t *testing.T) {
		const titleFieldID int64 = 102
		groupFieldIDs := []int64{titleFieldID}
		task := buildTask([]string{"title"})
		task.Nq = 1
		task.OutputFieldsId = []int64{titleFieldID}
		task.GroupByFieldIds = groupFieldIDs
		task.request.SearchParams = append(task.request.SearchParams, &commonpb.KeyValuePair{Key: IteratorField, Value: "True"})
		aggCtx, err := search_agg.NewContext(1, []search_agg.LevelContext{{OwnFieldIDs: groupFieldIDs, Size: 1}}, groupFieldIDs, nil)
		require.NoError(t, err)
		task.aggCtx = aggCtx

		err = task.initSearchRequest(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "search iterator is not supported with search_aggregation")
	})

	t.Run("search_aggregation_forces_no_requery", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, "Always")
		defer paramtable.Get().Save(paramtable.Get().CommonCfg.SearchRequeryPolicy.Key, "OutputVector")

		const titleFieldID int64 = 102
		const titleFieldName = "title"
		groupFieldIDs := []int64{titleFieldID}
		task := buildTask([]string{titleFieldName})
		task.Nq = 1
		task.OutputFieldsId = []int64{titleFieldID}
		task.GroupByFieldIds = groupFieldIDs
		aggCtx, err := search_agg.NewContext(1, []search_agg.LevelContext{{OwnFieldIDs: groupFieldIDs, Size: 1}}, groupFieldIDs, nil)
		require.NoError(t, err)
		task.aggCtx = aggCtx

		err = task.initSearchRequest(ctx)
		require.NoError(t, err)
		require.False(t, task.needRequery)
		assert.Equal(t, internalpb.SearchType_DEFAULT, task.GetSearchType())

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSerializedExprPlan(), plan))
		assert.Equal(t, groupFieldIDs, plan.GetVectorAnns().GetQueryInfo().GetGroupByFieldIds())
		assert.Contains(t, plan.GetOutputFieldIds(), titleFieldID)
		assert.Contains(t, plan.GetOutputFieldIds(), int64(100))
	})

	t.Run("no_non_pk_output_fields_omits_pk_from_plan_output_field_ids", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			outFields       []string
			wantRequestedPK bool
		}{
			{name: "nil_output_fields", outFields: nil, wantRequestedPK: false},
			{name: "explicit_pk_only", outFields: []string{"pk"}, wantRequestedPK: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				translated, userOut, userDyn, _, requestedPK, err := translateOutputFields(tc.outFields, schemaInfo, true)
				require.NoError(t, err)
				require.Equal(t, tc.wantRequestedPK, requestedPK)
				outIDs, err := getOutputFieldIDs(schemaInfo, translated)
				require.NoError(t, err)
				require.Empty(t, outIDs)

				task := buildTask(translated)
				task.Base = &commonpb.MsgBase{Timestamp: 1}
				task.Nq, task.request.Nq = 1, 1
				task.request.OutputFields = tc.outFields
				task.OutputFieldsId = outIDs
				task.userOutputFields = userOut
				task.userDynamicFields = userDyn
				task.userRequestedPkFieldExplicitly = requestedPK

				require.NoError(t, task.initSearchRequest(ctx))
				require.False(t, task.needRequery)

				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(task.GetSerializedExprPlan(), plan))
				assert.Empty(t, plan.GetOutputFieldIds())

				chunk := &internalpb.SearchResults{
					Status:     merr.Success(),
					MetricType: metric.L2,
					NumQueries: 1,
					TopK:       10,
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1,
						TopK:       10,
						Topks:      []int64{2},
						Ids: &schemapb.IDs{
							IdField: &schemapb.IDs_IntId{
								IntId: &schemapb.LongArray{Data: []int64{10, 20}},
							},
						},
						Scores: []float32{0.1, 0.2},
					},
				}
				legacy := &fakeLegacyQueryClient{
					searchResult: &queryclient.LegacySearchResult{
						Results: []*internalpb.SearchResults{chunk},
					},
				}
				task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
				require.NoError(t, task.Execute(ctx))
				require.NoError(t, task.PostExecute(ctx))
				got := task.result.GetResults()
				if tc.wantRequestedPK {
					assert.Equal(t, []string{"pk"}, got.GetOutputFields())
					require.Len(t, got.GetFieldsData(), 1)
					assert.Equal(t, []int64{10, 20}, got.GetFieldsData()[0].GetScalars().GetLongData().GetData())
				} else {
					assert.Empty(t, got.GetOutputFields())
					assert.Empty(t, got.GetFieldsData())
				}
			})
		}
	})

	t.Run("omitted_varchar_pk_enforces_incremental_and_groupby_max_output_size", func(t *testing.T) {
		varcharPKSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name: "varchar_pk_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_VarChar, IsPrimaryKey: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}}},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
				{FieldID: 102, Name: "grp", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "1024"}}},
			},
		})
		widePK1 := strings.Repeat("a", 600)
		widePK2 := strings.Repeat("b", 600)
		widePK3 := strings.Repeat("c", 600)

		for _, stream := range []bool{false, true} {
			t.Run("stream="+strconv.FormatBool(stream), func(t *testing.T) {
				params := paramtable.Get()
				oldStream := params.ProxyCfg.EnableReduceStream.GetValue()
				t.Cleanup(func() {
					require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, oldStream))
				})
				require.NoError(t, params.Save(params.ProxyCfg.EnableReduceStream.Key, strconv.FormatBool(stream)))

				makeChunk := func(pks []string, scores []float32, grpVals []string) *internalpb.SearchResults {
					rd := &schemapb.SearchResultData{
						NumQueries: 1,
						TopK:       10,
						Topks:      []int64{int64(len(pks))},
						Ids: &schemapb.IDs{
							IdField: &schemapb.IDs_StrId{
								StrId: &schemapb.StringArray{Data: pks},
							},
						},
						Scores: scores,
					}
					if len(grpVals) > 0 {
						gbCol := &schemapb.FieldData{
							FieldId:   102,
							FieldName: "grp",
							Type:      schemapb.DataType_VarChar,
							Field: &schemapb.FieldData_Scalars{
								Scalars: &schemapb.ScalarField{
									Data: &schemapb.ScalarField_StringData{
										StringData: &schemapb.StringArray{Data: grpVals},
									},
								},
							},
						}
						rd.GroupByFieldValue = gbCol
						rd.GroupByFieldValues = []*schemapb.FieldData{gbCol}
					}
					return &internalpb.SearchResults{
						Status:     merr.Success(),
						MetricType: metric.L2,
						NumQueries: 1,
						TopK:       10,
						ResultData: rd,
					}
				}

				runChunks := func(outFields []string, groupByField string, maxBytes int64, chunks []*internalpb.SearchResults) (int, error) {
					withTempMaxOutputSize(t, maxBytes)
					translated, userOut, userDyn, _, requestedPK, err := translateOutputFields(outFields, varcharPKSchema, true)
					require.NoError(t, err)
					outIDs, err := getOutputFieldIDs(varcharPKSchema, translated)
					require.NoError(t, err)

					task := buildTask(translated)
					task.schema = varcharPKSchema
					task.Base = &commonpb.MsgBase{Timestamp: 1}
					task.Nq, task.request.Nq = 1, 1
					task.request.OutputFields = outFields
					if groupByField != "" {
						task.request.SearchParams = append(append([]*commonpb.KeyValuePair(nil), task.request.SearchParams...),
							&commonpb.KeyValuePair{Key: GroupByFieldKey, Value: groupByField},
						)
					}
					task.OutputFieldsId = outIDs
					task.userOutputFields = userOut
					task.userDynamicFields = userDyn
					task.userRequestedPkFieldExplicitly = requestedPK
					require.NoError(t, task.initSearchRequest(ctx))
					require.False(t, task.needRequery)
					require.True(t, task.omittedPkFromPlan)

					res := &queryclient.LegacySearchResult{}
					var streamReader *searchTaskReduceStream
					if stream {
						streamReader = &searchTaskReduceStream{chunks: append([]*internalpb.SearchResults(nil), chunks...)}
						res.Stream = streamReader
					} else {
						res.Results = chunks
					}
					task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: &fakeLegacyQueryClient{searchResult: res}}
					if err := task.Execute(ctx); err != nil {
						remaining := 0
						if streamReader != nil {
							remaining = len(streamReader.chunks)
						}
						return remaining, err
					}
					err = task.PostExecute(ctx)
					remaining := 0
					if streamReader != nil {
						remaining = len(streamReader.chunks)
					}
					return remaining, err
				}

				// Both explicit PK-only and empty output_fields enforce maxOutputSize incrementally,
				// stopping mid-stream on chunk 2 before draining chunk 3.
				for _, outFields := range [][]string{{"pk"}, nil} {
					threeChunks := []*internalpb.SearchResults{
						makeChunk([]string{widePK1}, []float32{0.1}, nil),
						makeChunk([]string{widePK2}, []float32{0.2}, nil),
						makeChunk([]string{widePK3}, []float32{0.3}, nil),
					}
					remaining, err := runChunks(outFields, "", 1024, threeChunks)
					require.Error(t, err)
					assert.ErrorIs(t, err, merr.ErrParameterInvalid)
					assert.ErrorContains(t, err, "maxOutputSize")
					if stream {
						assert.Equal(t, 1, remaining, "streaming reducer must stop on chunk 2 without draining chunk 3")
					}

					_, err = runChunks(outFields, "", 2048, []*internalpb.SearchResults{
						makeChunk([]string{widePK1, widePK2}, []float32{0.1, 0.2}, nil),
					})
					require.NoError(t, err)
				}

				// Explicit PK + group-by field combines PK bytes (700) and group-by bytes (700) against maxOutputSize (1024).
				pk700 := strings.Repeat("p", 700)
				grp700 := strings.Repeat("g", 700)
				_, err := runChunks([]string{"pk"}, "grp", 1024, []*internalpb.SearchResults{
					makeChunk([]string{pk700}, []float32{0.1}, []string{grp700}),
				})
				require.Error(t, err)
				assert.ErrorIs(t, err, merr.ErrParameterInvalid)
				assert.ErrorContains(t, err, "maxOutputSize")

				_, err = runChunks([]string{"pk"}, "grp", 2048, []*internalpb.SearchResults{
					makeChunk([]string{pk700}, []float32{0.1}, []string{grp700}),
				})
				require.NoError(t, err)
			})
		}
	})

	t.Run("non_pk_scalar_output_includes_pk_in_plan_output_field_ids", func(t *testing.T) {
		translated, userOut, _, _, requestedPK, err := translateOutputFields([]string{"title"}, schemaInfo, true)
		require.NoError(t, err)
		outIDs, err := getOutputFieldIDs(schemaInfo, translated)
		require.NoError(t, err)

		task := buildTask(translated)
		task.Nq = 1
		task.OutputFieldsId = outIDs
		task.userOutputFields = userOut
		task.userRequestedPkFieldExplicitly = requestedPK

		require.NoError(t, task.initSearchRequest(ctx))
		require.False(t, task.needRequery)

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSerializedExprPlan(), plan))
		assert.ElementsMatch(t, []int64{100, 102}, plan.GetOutputFieldIds())
	})

	t.Run("hybrid_search_no_non_pk_output_fields_omits_pk_from_sub_plans", func(t *testing.T) {
		key := paramtable.Get().CommonCfg.HybridSearchRequeryPolicy.Key
		old := paramtable.Get().CommonCfg.HybridSearchRequeryPolicy.GetValue()
		paramtable.Get().Save(key, "OutputVector")
		t.Cleanup(func() { paramtable.Get().Save(key, old) })

		placeholder, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
			Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 128*4)},
		}}})
		require.NoError(t, err)

		for _, tc := range []struct {
			outFields []string
			wantPlan  []int64
		}{
			{outFields: nil, wantPlan: nil},
			{outFields: []string{"pk"}, wantPlan: nil},
			{outFields: []string{"title"}, wantPlan: []int64{100, 102}},
		} {
			translated, userOut, userDyn, _, requestedPK, err := translateOutputFields(tc.outFields, schemaInfo, true)
			require.NoError(t, err)
			outIDs, err := getOutputFieldIDs(schemaInfo, translated)
			require.NoError(t, err)

			hybridReq := &milvuspb.HybridSearchRequest{
				CollectionName: "test_collection",
				OutputFields:   tc.outFields,
				RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "5"}},
				Requests: []*milvuspb.SearchRequest{
					{
						Nq:          1,
						SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
						SearchParams: []*commonpb.KeyValuePair{
							{Key: AnnsFieldKey, Value: "vec"},
							{Key: TopKKey, Value: "5"},
							{Key: common.MetricTypeKey, Value: metric.L2},
							{Key: ParamsKey, Value: `{"nprobe": 10}`},
						},
					},
					{
						Nq:          1,
						SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
						SearchParams: []*commonpb.KeyValuePair{
							{Key: AnnsFieldKey, Value: "vec"},
							{Key: TopKKey, Value: "5"},
							{Key: common.MetricTypeKey, Value: metric.L2},
							{Key: ParamsKey, Value: `{"nprobe": 10}`},
						},
					},
				},
			}
			task := &SearchTask{
				ctx:            ctx,
				collectionName: "test_collection",
				SearchRequest: &internalpb.SearchRequest{
					Base:           &commonpb.MsgBase{Timestamp: 1},
					CollectionID:   1,
					PartitionIDs:   []int64{1},
					IsAdvanced:     true,
					Nq:             1,
					OutputFieldsId: outIDs,
				},
				request:                        ConvertHybridSearchToSearch(hybridReq),
				schema:                         schemaInfo,
				translatedOutputFields:         translated,
				userOutputFields:               userOut,
				userDynamicFields:              userDyn,
				userRequestedPkFieldExplicitly: requestedPK,
				tr:                             timerecord.NewTimeRecorder("hybrid-output-plan"),
			}
			require.NoError(t, task.initAdvancedSearchRequest(ctx))
			require.False(t, task.needRequery)
			require.Len(t, task.GetSubReqs(), 2)
			for _, sub := range task.GetSubReqs() {
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(sub.GetSerializedExprPlan(), plan))
				if len(tc.wantPlan) == 0 {
					assert.Empty(t, plan.GetOutputFieldIds())
				} else {
					assert.ElementsMatch(t, tc.wantPlan, plan.GetOutputFieldIds())
				}
			}
		}
	})
}

func TestSearchTaskPreExecuteEntityTtlPhysicalTime(t *testing.T) {
	const (
		collectionID   = int64(100)
		partitionID    = int64(200)
		collectionName = "test_search_entity_ttl"
	)
	beginTime := time.Unix(1_700_000_000, 0)
	beginTS := tsoutil.ComposeTSByTime(beginTime)
	olderUpdateTime := beginTime.Add(-10 * time.Minute)
	olderUpdateTS := tsoutil.ComposeTSByTime(olderUpdateTime)
	newerUpdateTime := beginTime.Add(5 * time.Second)
	newerUpdateTS := tsoutil.ComposeTSByTime(newerUpdateTime)
	sessionTime := beginTime.Add(-5 * time.Minute)
	sessionTS := tsoutil.ComposeTSByTime(sessionTime)
	iterSnapshotTime := beginTime.Add(-2 * time.Minute)
	iterSnapshotTS := tsoutil.ComposeTSByTime(iterSnapshotTime)
	gracefulTime := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
	boundedTS := tsoutil.ComposeTSByTime(beginTime.Add(-gracefulTime))
	collectionTTL := time.Hour

	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, collectionName))
	info := &collectionInfo{
		CollID:        collectionID,
		Schema:        schema,
		CollectionTTL: uint64(collectionTTL),
	}
	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, info, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]UniqueID{
		paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(): partitionID,
	}, nil)

	for _, tc := range []struct {
		name          string
		level         commonpb.ConsistencyLevel
		updateTS      uint64
		reqGuarantee  uint64
		isIterator    bool
		wantGuarantee uint64
		wantMvcc      uint64
		wantTTLTime   time.Time
	}{
		{
			name:          "strong",
			level:         commonpb.ConsistencyLevel_Strong,
			updateTS:      olderUpdateTS,
			wantGuarantee: beginTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "strong_newer_schema",
			level:         commonpb.ConsistencyLevel_Strong,
			updateTS:      newerUpdateTS,
			wantGuarantee: newerUpdateTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "bounded",
			level:         commonpb.ConsistencyLevel_Bounded,
			updateTS:      olderUpdateTS,
			wantGuarantee: boundedTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "session",
			level:         commonpb.ConsistencyLevel_Session,
			updateTS:      olderUpdateTS,
			reqGuarantee:  sessionTS,
			wantGuarantee: sessionTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "eventually",
			level:         commonpb.ConsistencyLevel_Eventually,
			updateTS:      olderUpdateTS,
			wantGuarantee: olderUpdateTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "eventually_zero_update_ts",
			level:         commonpb.ConsistencyLevel_Eventually,
			updateTS:      0,
			wantGuarantee: 1,
			wantTTLTime:   beginTime,
		},
		{
			name:          "iterator_first_page",
			level:         commonpb.ConsistencyLevel_Bounded,
			updateTS:      olderUpdateTS,
			isIterator:    true,
			wantGuarantee: beginTS,
			wantMvcc:      beginTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "iterator_subsequent_page",
			level:         commonpb.ConsistencyLevel_Bounded,
			updateTS:      olderUpdateTS,
			reqGuarantee:  iterSnapshotTS,
			isIterator:    true,
			wantGuarantee: iterSnapshotTS,
			wantMvcc:      iterSnapshotTS,
			wantTTLTime:   iterSnapshotTime,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info.UpdateTimestamp = tc.updateTS
			ctx := context.Background()
			searchParams := getValidSearchParams()
			if tc.isIterator {
				searchParams = append(searchParams, &commonpb.KeyValuePair{Key: IteratorField, Value: "True"})
			}
			task := &SearchTask{
				baseTask:       baseTask{MetaCache: newTestCache()},
				ctx:            ctx,
				collectionName: collectionName,
				SearchRequest:  &internalpb.SearchRequest{},
				request: &milvuspb.SearchRequest{
					CollectionName:     collectionName,
					Nq:                 1,
					DslType:            commonpb.DslType_BoolExprV1,
					SearchParams:       searchParams,
					ConsistencyLevel:   tc.level,
					GuaranteeTimestamp: tc.reqGuarantee,
				},
				tr: timerecord.NewTimeRecorder("test-search"),
			}
			require.NoError(t, task.OnEnqueue())
			task.SetTs(beginTS)

			require.NoError(t, task.PreExecute(ctx))
			require.Equal(t, tc.wantGuarantee, task.GetGuaranteeTimestamp())
			require.Equal(t, tc.wantMvcc, task.GetMvccTimestamp())
			require.Equal(t, uint64(tc.wantTTLTime.UnixMilli()*1000), task.GetEntityTtlPhysicalTime())
			require.Equal(t, tsoutil.ComposeTSByTime(tc.wantTTLTime.Add(-collectionTTL)), task.GetCollectionTtlTimestamps())
		})
	}
}
