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
package frontend

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/internal/util/searchagg"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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

func newFinalSearchChunk(ids []int64, scores []float32, channel string) *internalpb.SearchResults {
	return &internalpb.SearchResults{
		Status:       merr.Success(),
		MetricType:   "IP",
		ChannelsMvcc: map[string]uint64{channel: 1},
		ResultData: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       int64(len(ids)),
			Topks:      []int64{int64(len(ids))},
			Scores:     scores,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
			},
		},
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

func getInvalidSearchParams(invalidName string) []*commonpb.KeyValuePair {
	kvs := getValidSearchParams()
	for _, kv := range kvs {
		if kv.GetKey() == invalidName {
			kv.Value = "invalid"
		}
	}
	return kvs
}

func resetSearchParamsValue(kvs []*commonpb.KeyValuePair, keyName string, newVal string) {
	for _, kv := range kvs {
		if kv.GetKey() == keyName {
			kv.Value = newVal
		}
	}
}

const (
	testFloatVecField = "fvec"
	testVarCharField  = "varChar"
)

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
		_, err := appendFinalSearchChunk(output, chunk, seenPerQuery, 1, 2, newSearchScoreInfo(metric.L2, false), false)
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
			_, err := appendFinalSearchChunk(output, chunk, seen, 0, 1, newSearchScoreInfo(metric.IP, false), false)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Empty(t, output.GetScores())
		})
	}
}

func TestConsumeResultStreamStopsAtLastVectorWindow(t *testing.T) {
	request := &internalpb.SearchRequest{Nq: 2, Topk: 3, Offset: 1}
	first := newFinalSearchChunk([]int64{10, 11, 20}, []float32{9, 8, 7}, "v1")
	first.ResultData.NumQueries, first.ResultData.Topks = 2, []int64{2, 1}
	last := newFinalSearchChunk([]int64{21, 22}, []float32{6, 5}, "v1")
	last.ResultData.NumQueries, last.ResultData.Topks = 2, []int64{0, 2}
	stream := &searchTaskReduceStream{chunks: []*internalpb.SearchResults{first, last, nil}}

	result, _, err := (&SearchPlan{Runtime: testSearchRuntime()}).consumeSearchResultStream(stream, request, newSearchScoreInfo(metric.IP, false), func(*internalpb.SearchResults) {})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.Results.Topks)
	require.Equal(t, []int64{11, 21, 22}, result.Results.Ids.GetIntId().GetData())
	require.Len(t, stream.chunks, 1, "Proxy must not pull again to fill the exhausted first vector")
}

func TestConsumeResultStreamPreservesOrderByCandidateWindow(t *testing.T) {
	task := &SearchPlan{
		Runtime:       testSearchRuntime(),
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
			result, info, err := (&SearchPlan{Runtime: testSearchRuntime()}).consumeSearchResultStream(stream, request,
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

func TestSearchPlan_initSearchAggregation(t *testing.T) {
	t.Run("nil spec clears aggregation state", func(t *testing.T) {
		aggCtx, err := searchagg.NewContext(1, []searchagg.LevelContext{{OwnFieldIDs: []int64{101}, Size: 1}}, nil, nil)
		require.NoError(t, err)
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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

func TestSearchPlan_parseSearchInfo(t *testing.T) {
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
				searchInfo, err := parseSearchInfo(test.validParams, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

		searchInfo, err := parseSearchInfo(offsetParam, nil, rank, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

		searchInfo, err := parseSearchInfo(params, schema, testRankParams, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
				searchInfo, err := parseSearchInfo(test.invalidParams, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			searchInfo, err := parseSearchInfo(spRangeFilterOnly, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			searchInfo, err := parseSearchInfo(spBadKey, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
		searchInfo, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

		_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
		assert.Error(t, err)

		searchInfo, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.LargeTopKLimit.GetAsInt64())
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

		searchInfo, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
		assert.NoError(t, err)
		assert.Equal(t, int64(100), searchInfo.planInfo.GetTopk())

		searchInfo, err = parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.LargeTopKLimit.GetAsInt64())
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
		_, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
		assert.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), "exceeds configured max group size"))
		{
			resetSearchParamsValue(normalParam, GroupSizeKey, `10`)
			searchInfo, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.NoError(t, err)
			assert.Equal(t, int64(10), searchInfo.planInfo.GroupSize)
		}
		{
			resetSearchParamsValue(normalParam, GroupSizeKey, `-1`)
			_, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.Error(t, err)
			assert.True(t, strings.Contains(err.Error(), "is negative"))
		}
		{
			resetSearchParamsValue(normalParam, GroupSizeKey, `xxx`)
			_, err := parseSearchInfo(normalParam, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			searchInfo, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			_, err := parseSearchInfo(param, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.Error(t, err)
			assert.ErrorContains(t, err, "roupBy")
		})

		t.Run("iteratorV2 with offset", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   OffsetKey,
				Value: "10",
			})
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.Error(t, err)
			assert.ErrorContains(t, err, "offset")
		})

		t.Run("iteratorV2 invalid token", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			param = append(param, &commonpb.KeyValuePair{
				Key:   SearchIterIdKey,
				Value: "invalid_token",
			})
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			searchInfo, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.NoError(t, err)
			assert.NotEmpty(t, searchInfo.planInfo.SearchIteratorV2Info.Token)
			assert.Equal(t, token.String(), searchInfo.planInfo.SearchIteratorV2Info.Token)
		})

		t.Run("iteratorV2 batch size", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, "1.123")
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is invalid")
		})

		t.Run("iteratorV2 batch size", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, "")
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is required")
		})

		t.Run("iteratorV2 batch size negative", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, "-1")
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is invalid")
		})

		t.Run("iteratorV2 batch size too large", func(t *testing.T) {
			param := generateValidParamsForSearchIteratorV2()
			resetSearchParamsValue(param, SearchIterBatchSizeKey, fmt.Sprintf("%d", paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64()+1))
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.Error(t, err)
			assert.ErrorContains(t, err, "batch size is invalid")

			searchInfo, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.LargeTopKLimit.GetAsInt64())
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
			searchInfo, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			_, err := parseSearchInfo(param, nil, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
		// in TestSearchPlan_ArrayOfVectorSimpleSearch and
		// TestSearchPlan_ArrayOfVectorHybridSearch.
		t.Run("vector array with range search passes parseSearchInfo", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("embeddings_list")

			// Add radius parameter for range search
			resetSearchParamsValue(params, ParamsKey, `{"nprobe": 10, "radius": 0.2}`)

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
		})

		t.Run("normal search on vector array should succeed", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("embeddings_list")

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			assert.NotNil(t, searchInfo.planInfo)
		})

		t.Run("normal vector field with range search should succeed", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("normal_vector")

			// Add radius parameter for range search
			resetSearchParamsValue(params, ParamsKey, `{"nprobe": 10, "radius": 0.2}`)

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			assert.NotNil(t, searchInfo.planInfo)
		})

		t.Run("no anns field specified", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := getValidSearchParams()
			// Don't specify anns field

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
			assert.NoError(t, err)
			assert.NotNil(t, searchInfo)
			// Should not trigger vector array validation without anns field
		})

		t.Run("non-existent anns field", func(t *testing.T) {
			schema := createSchemaWithVectorArray("embeddings_list")
			params := createSearchParams("non_existent_field")

			searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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
			searchInfo, err := parseSearchInfo(searchParams, schema, parsedRankParams, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

		searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

		searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

		searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

		searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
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

				searchInfo, err := parseSearchInfo(params, schema, nil, paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64())
				assert.NoError(t, err)
				assert.NotNil(t, searchInfo.planInfo)

				assert.Equal(t, "/product_info/brand", searchInfo.planInfo.GetJsonPath())
				assert.Equal(t, tc.expectedType, searchInfo.planInfo.GetJsonType())
			})
		}
	})
}

func TestSearchPlan_InitSearchRequestWithStructArrayFields(t *testing.T) {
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
			task := &SearchPlan{
				Runtime:        testSearchRuntime(),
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

				queryInfos: []*planpb.QueryInfo{{}},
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

func TestSearchPlan_L2DynamicInputProjection(t *testing.T) {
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
			translated, userOutputs, dynamicFields, _, _, err := TranslateOutputFields(tc.outputs, schemaInfo, true)
			require.NoError(t, err)
			outputIDs, err := getOutputFieldIDs(schemaInfo, translated)
			require.NoError(t, err)
			task := &SearchPlan{
				Runtime:       testSearchRuntime(),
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

				queryInfos: []*planpb.QueryInfo{{}},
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

func TestSearchPlan_FunctionChainRerankMeta(t *testing.T) {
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
	newTask := func(request *milvuspb.SearchRequest) *SearchPlan {
		translatedOutputFields, _, _, _, _, err := TranslateOutputFields(request.GetOutputFields(), schemaInfo, true)
		require.NoError(t, err)
		outputFieldIDs, err := getOutputFieldIDs(schemaInfo, translatedOutputFields)
		require.NoError(t, err)

		return &SearchPlan{
			Runtime:        testSearchRuntime(),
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

			queryInfos: []*planpb.QueryInfo{{}},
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
		name                             string
		boost, order, iterate, highlight bool
	}{
		{name: "empty_function_score"},
		{name: "empty_function_score_highlight", highlight: true},
		{name: "empty_function_score_order_by", order: true},
		{name: "empty_function_score_iterator_v1", iterate: true},
		{name: "boost_order_by", boost: true, order: true},
		{name: "boost_iterator_v1", boost: true, iterate: true},
	} {
		t.Run(tc.name+"_batch_stream_parity", func(t *testing.T) {
			request := newRequest()
			request.Nq = 1
			request.SearchParams = append(request.SearchParams, &commonpb.KeyValuePair{Key: PipelineTraceKey, Value: "true"})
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
			}

			batch, streamed := newTask(request), newTask(proto.Clone(request).(*milvuspb.SearchRequest))
			for _, task := range []*SearchPlan{batch, streamed} {
				task.Base = &commonpb.MsgBase{Timestamp: 10}
				task.Nq, task.queryInfos = task.request.GetNq(), nil
				require.NoError(t, task.initSearchRequest(ctx))
				task.IsIterator = task.isIterator
				task.MvccTimestamp = 10
				require.Nil(t, task.rerankMeta)
			}
			require.Equal(t, batch.SerializedExprPlan, streamed.SerializedExprPlan)
			if tc.highlight {
				batch.highlighter, streamed.highlighter = &mockHighlighter{}, &mockHighlighter{}
				defer mockey.Mock((*mockHighlighter).Apply).To(func(_ context.Context, _ *SearchPlan, r *milvuspb.SearchResults) (*milvuspb.SearchResults, error) {
					r.Results.HighlightResults = []*commonpb.HighlightResult{{FieldName: "ts"}}
					return r, nil
				}).Build().UnPatch()
			}

			// Exercise both transport modes with identical worker candidates.
			out := map[*SearchPlan]*milvuspb.SearchResults{}
			for _, task := range []*SearchPlan{batch, streamed} {
				enable := task == streamed
				inputs := []*internalpb.SearchResults{
					newFinalSearchChunk([]int64{1, 3}, []float32{-0.1, -0.3}, "a"),
					newFinalSearchChunk([]int64{2}, []float32{-0.2}, "b"),
				}
				for _, input := range inputs {
					input.NumQueries, input.TopK, input.MetricType = task.GetNq(), task.GetTopk(), metric.L2
					input.ResultData.TopK = task.GetTopk()
				}
				scan := &SearchScan[int]{Rows: inputs}
				var original *milvuspb.SearchResults
				if enable {
					children := make([]searchreducestream.ReduceStream, 0, len(inputs))
					for _, input := range inputs {
						chunks, err := searchreducestream.SplitSearchResult(input, 1)
						require.NoError(t, err)
						children = append(children, &searchTaskReduceStream{chunks: chunks})
					}
					stream, err := searchreducestream.NewReduceStream(task.SearchRequest, children, 1)
					require.NoError(t, err)
					var closeErr error
					scan.Candidates, err, closeErr = task.ConsumeSearchStreams(task.SearchRequest, stream, nil, func(*internalpb.SearchResults) {})
					require.NoError(t, err)
					require.NoError(t, closeErr)
					original = proto.CloneOf(scan.Candidates.Results[0])
				}
				r, err := RunSearch(ctx, task, func(context.Context, *internalpb.SearchRequest) (dag.Artifact[*SearchScan[int]], error) {
					return dag.Artifact[*SearchScan[int]]{Value: scan}, nil
				}, func(context.Context, int, *schemapb.IDs, []string) (dag.Artifact[[]*schemapb.FieldData], error) {
					return dag.Artifact[[]*schemapb.FieldData]{Value: []*schemapb.FieldData{makeTestInt64Field(100, "pk", []int64{1, 2, 3}), makeTestInt64Field(101, "ts", []int64{30, 10, 20})}}, nil
				})
				require.NoError(t, err)
				if enable {
					require.True(t, proto.Equal(original, scan.Candidates.Results[0]))
					require.NotSame(t, scan.Candidates.Results[0].Results, r.Result.Results)
				}
				out[task] = r.Result
			}
			require.True(t, proto.Equal(out[batch].GetResults(), out[streamed].GetResults()),
				"Batch=%s, ReduceStream=%s", out[batch].GetResults(), out[streamed].GetResults())
			require.Equal(t, out[batch].GetSessionTs(), out[streamed].GetSessionTs())
			if tc.highlight {
				require.Len(t, out[streamed].Results.HighlightResults, 1)
			}
			if tc.order {
				require.Equal(t, []int64{3, 1}, out[streamed].GetResults().GetIds().GetIntId().GetData())
			}
			if tc.iterate {
				require.Equal(t, uint64(10), out[streamed].GetSessionTs())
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

	t.Run("aggregation only returns buckets", func(t *testing.T) {
		placeholder, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
			Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 128*4)},
		}}})
		require.NoError(t, err)
		ordered := newRequest()
		ordered.SearchParams = append(ordered.SearchParams, &commonpb.KeyValuePair{Key: OrderByFieldsKey, Value: "ts:asc"})
		for name, req := range map[string]*milvuspb.SearchRequest{
			"function_score": newFunctionScoreRequest(), "l2": newFunctionChainRequest(), "order_by": ordered,
		} {
			t.Run(name, func(t *testing.T) {
				req.Nq, req.DslType = 1, commonpb.DslType_BoolExprV1
				req.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder}
				req.OutputFields = []string{"ts"}
				req.SearchAggregation = &commonpb.SearchAggregationSpec{
					Fields: []string{"pk"}, Size: 1, TopHits: &commonpb.TopHitsSpec{Size: 1},
				}
				p, err := CompileSearch(ctx, req, nil, SearchConfig{
					Meta: &model.CollectionMeta{CollectionID: 1, Schema: schemaInfo}, Metadata: explainMetadata{}, Runtime: testSearchRuntime(), Timestamp: 10,
				})
				require.NoError(t, err)
				require.NotNil(t, p.aggCtx)
				require.True(t, p.rerankMeta != nil || len(p.orderByFields) > 0)
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(p.SerializedExprPlan, plan))
				require.ElementsMatch(t, []int64{100, 101}, plan.OutputFieldIds)
				order := mockey.Mock(newOrderByOperator).Build()
				defer order.UnPatch()
				data := &schemapb.SearchResultData{
					NumQueries: 1, TopK: p.Topk, Topks: []int64{1}, Ids: testSearchResultIDs(7), Scores: []float32{-0.5},
					GroupByFieldValues: []*schemapb.FieldData{makeTestInt64Field(100, "pk", []int64{7})},
					FieldsData:         []*schemapb.FieldData{makeTestInt64Field(100, "pk", []int64{7}), makeTestInt64Field(101, "ts", []int64{42})},
				}
				out, err := runFixtureGraph(ctx, p, []*internalpb.SearchResults{{MetricType: metric.L2, ResultData: data}}, nil, nil)
				require.NoError(t, err)
				require.Equal(t, []int64{1}, out.Results.AggTopks)
				require.Len(t, out.Results.AggBuckets, 1)
				require.Len(t, out.Results.AggBuckets[0].Hits, 1)
				hit := out.Results.AggBuckets[0].Hits[0]
				require.EqualValues(t, 7, hit.GetIntPk())
				require.Len(t, hit.Fields, 1)
				require.EqualValues(t, 42, hit.Fields[0].GetIntVal())
				require.Empty(t, out.Results.FieldsData)
				require.Zero(t, order.Times())
			})
		}
	})

	t.Run("ordinary search rejects l1 with search aggregation", func(t *testing.T) {
		request, _ := newL1FunctionChainRequest(mapOp("$score", "expr", columnArg("$score")))
		task := newTask(request)
		task.aggCtx = &searchagg.SearchAggregationContext{}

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

func TestSearchPlan_HybridFunctionChainRerankMeta(t *testing.T) {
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
	task := &SearchPlan{
		Runtime:        testSearchRuntime(),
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

func TestSearchPlan_HybridSubSearchFunctionChains(t *testing.T) {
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
	newTask := func(chains [][]*schemapb.FunctionChain) *SearchPlan {
		subReqs := []*milvuspb.SubSearchRequest{newSubRequest(), newSubRequest()}
		for index, functionChains := range chains {
			subReqs[index].FunctionChains = functionChains
		}
		return &SearchPlan{
			Runtime:        testSearchRuntime(),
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
				request.GetNq(), request.GetTopk(), request.GetMetricType(), schemapb.DataType_Int64, request.GetOffset(), false, task.Runtime.MaxOutputSize)
			require.NoError(t, err)
			expected = append(expected, result)
			chunks, err := searchreducestream.SplitSearchResult(input, 1)
			require.NoError(t, err)
			stream, err := searchreducestream.NewReduceStream(request, []searchreducestream.ReduceStream{&searchTaskReduceStream{chunks: chunks}}, 1)
			require.NoError(t, err)
			streams = append(streams, stream)
		}
		subResults, err, closeErr := task.ConsumeSearchStreams(task.SearchRequest, nil, streams, func(*internalpb.SearchResults) {})
		require.NoError(t, err)
		require.NoError(t, closeErr)
		for i := range expected {
			actual := subResults.Results[i].GetResults()
			require.True(t, proto.Equal(expected[i].GetResults(), actual),
				"Batch=%s, ReduceStream=%s", expected[i].GetResults(), actual)
		}
	})

	t.Run("routes by index and disables optimization only for chained sub-search", func(t *testing.T) {
		l1Chain := l1LimitFunctionChain(5)
		task := newTask([][]*schemapb.FunctionChain{{l1Chain}, nil})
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
		require.Len(t, firstPlan.GetQuerynodeFunctionChains(), 1)
		assert.True(t, proto.Equal(l1Chain, firstPlan.GetQuerynodeFunctionChains()[0]))

		secondPlan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSubReqs()[1].GetSerializedExprPlan(), secondPlan))
		assert.Empty(t, secondPlan.GetQuerynodeFunctionChains())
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

func TestSearchPlan_AddHighlightTask(t *testing.T) {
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
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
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

		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  mustNewSchemaInfo(multiAnalyzerSchema),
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

		task := &SearchPlan{
			Runtime:                testSearchRuntime(),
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
		names, err := task.requeryOutputFields()
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"id", "text_field", "analyzer"}, names)
		assert.Equal(t, []string{"id"}, task.translatedOutputFields)
	})

	t.Run("Lexical highlight with custom tags", func(t *testing.T) {
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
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
		task := &SearchPlan{
			Runtime:       testSearchRuntime(),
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
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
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
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 100, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("highlight without highlight search text", func(t *testing.T) {
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "false"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.NoError(t, err)
	})

	t.Run("highlight with invalid highlight search key", func(t *testing.T) {
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   commonpb.HighlightType_Lexical,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "invalid"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("highlight with unknown type", func(t *testing.T) {
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
		}

		highlighter := &commonpb.Highlighter{
			Type:   4,
			Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}},
		}

		err := task.addHighlightTask(highlighter, metric.BM25, 101, placeholderBytes, "")
		assert.Error(t, err)
	})

	t.Run("semantic highlight success", func(t *testing.T) {
		task := &SearchPlan{
			Runtime: testSearchRuntime(),
			schema:  info,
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

func TestSearchPlan_OrderByValidation(t *testing.T) {
	t.Run("hybrid search with order_by should fail", func(t *testing.T) {
		ctx := context.Background()
		qt := &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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
		qt := &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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
		qt := &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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
		qt := &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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
		qt := &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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
		qt := &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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
		qt := &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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

func TestSearchPlan_ArrayOfVectorGroupBy(t *testing.T) {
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

	makeTaskWithGroupByFields := func(annsField string, groupByField string, groupByFields string, phType commonpb.PlaceholderType) *SearchPlan {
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
		return &SearchPlan{
			Runtime:        testSearchRuntime(),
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

			queryInfos: []*planpb.QueryInfo{{}},
		}
	}
	makeTask := func(annsField string, groupByField string, phType commonpb.PlaceholderType) *SearchPlan {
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

func TestSearchPlan_ArrayOfVectorSimpleSearch(t *testing.T) {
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

	// paramsJSON is inlined into the ParamsKey field; iterator flags are
	// separate KV pairs to match SDK requests.
	makeTask := func(annsField string, phType commonpb.PlaceholderType, paramsJSON string, withIterator bool, withIteratorV2 bool) *SearchPlan {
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
		return &SearchPlan{
			Runtime:        testSearchRuntime(),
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

			queryInfos: []*planpb.QueryInfo{{}},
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

	t.Run("regular vector range search should succeed", func(t *testing.T) {
		// Regression: new checks must not impact plain FloatVector fields.
		task := makeTask("regular_vec", commonpb.PlaceholderType_FloatVector, rangeParams, false, false)
		err := task.initSearchRequest(ctx)
		assert.NoError(t, err)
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

		assert.NoError(t, err)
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

func TestSearchPlan_ArrayOfVectorHybridSearch(t *testing.T) {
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

	type hybridSubSpec struct {
		annsField    string
		metricType   string
		phType       commonpb.PlaceholderType
		rangeRadius  string
		withIterator bool
	}

	buildHybridTaskWithSubSpecs := func(groupByField string, specs ...hybridSubSpec) *SearchPlan {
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

		return &SearchPlan{
			Runtime: testSearchRuntime(),
			ctx:     ctx,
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
		}
	}

	buildHybridTaskWithMetric := func(annsField string, metricType string, phType commonpb.PlaceholderType, rangeRadius string, withIterator bool, groupByField string) *SearchPlan {
		return buildHybridTaskWithSubSpecs(groupByField, hybridSubSpec{
			annsField:    annsField,
			metricType:   metricType,
			phType:       phType,
			rangeRadius:  rangeRadius,
			withIterator: withIterator,
		})
	}

	buildHybridTask := func(annsField string, rangeRadius string, withIterator bool, groupByField string) *SearchPlan {
		return buildHybridTaskWithMetric(annsField, metric.MaxSimL2, commonpb.PlaceholderType_EmbListFloatVector, rangeRadius, withIterator, groupByField)
	}

	buildElementHybridTask := func(annsField string, rangeRadius string, withIterator bool, groupByField string) *SearchPlan {
		return buildHybridTaskWithMetric(annsField, metric.L2, commonpb.PlaceholderType_FloatVector, rangeRadius, withIterator, groupByField)
	}

	buildSameStructElementHybridTask := func(groupByField string) *SearchPlan {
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

		assert.NoError(t, err)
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

func TestSearchPlan_StructHybridElementScopeValidation(t *testing.T) {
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
	makeTask := func(specs ...subSpec) *SearchPlan {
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
		return &SearchPlan{
			Runtime:        testSearchRuntime(),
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

func TestSearchWinningIDs(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name                 string
		hits, lookup, result *schemapb.IDs
		pk                   *schemapb.FieldData
		orderBy              bool
		wantValues           []int64
	}{
		{
			name: "int64", hits: testSearchResultIDs(3, 1, 3, 2), lookup: testSearchResultIDs(3, 1, 2),
			pk:     makeTestInt64Field(100, "pk", []int64{1, 2, 3}),
			result: testSearchResultIDs(3, 1, 3, 2), wantValues: []int64{30, 10, 30, 20},
		},
		{
			name: "varchar_order_by", hits: testSearchResultStringIDs("c", "a", "c", "b"), lookup: testSearchResultStringIDs("c", "a", "b"),
			pk: multiGroupByTestStringField(100, []string{"a", "b", "c"}), orderBy: true,
			result: testSearchResultStringIDs("a", "c", "b", "c"), wantValues: []int64{10, 30, 20, 30},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := testSchema()
			schema.Fields[0].DataType = tc.pk.Type
			p := streamTestPlan(2)
			p.Nq, p.schema = 2, mustNewSchemaInfo(schema)
			p.queryInfos = []*planpb.QueryInfo{{GroupByFieldId: -1, RoundDecimal: -1}}
			p.translatedOutputFields, p.userOutputFields = []string{"val"}, []string{"val"}
			p.needRequery = !tc.orderBy
			if tc.orderBy {
				p.orderByFields = []OrderByField{{FieldName: "val", OutputFieldName: "val", Ascending: true}}
			}
			rows := []*internalpb.SearchResults{{
				Status: merr.Success(), NumQueries: 2, TopK: 2, MetricType: metric.IP,
				ResultData: &schemapb.SearchResultData{
					NumQueries: 2, TopK: 2, Topks: []int64{2, 2}, Ids: tc.hits, Scores: []float32{4, 3, 2, 1},
				},
			}}
			var lookups []*schemapb.IDs
			out, err := RunSearch(t.Context(), p, func(context.Context, *internalpb.SearchRequest) (dag.Artifact[*SearchScan[int]], error) {
				return dag.Artifact[*SearchScan[int]]{Value: &SearchScan[int]{Rows: rows}}, nil
			}, func(_ context.Context, _ int, ids *schemapb.IDs, fields []string) (dag.Artifact[[]*schemapb.FieldData], error) {
				lookups = append(lookups, proto.CloneOf(ids))
				assert.Equal(t, []string{"val"}, fields)
				return dag.Artifact[[]*schemapb.FieldData]{Value: []*schemapb.FieldData{tc.pk, makeTestInt64Field(101, "val", []int64{10, 20, 30})}}, nil
			})
			require.NoError(t, err)
			require.Len(t, lookups, 1)
			assert.True(t, proto.Equal(tc.lookup, lookups[0]), "lookup %v, want %v", lookups[0], tc.lookup)
			got := out.Result.Results
			require.Equal(t, []int64{2, 2}, got.Topks)
			require.True(t, proto.Equal(tc.result, got.Ids), "hits %v, want %v", got.Ids, tc.result)
			require.Len(t, got.FieldsData, 1)
			require.Equal(t, tc.wantValues, got.FieldsData[0].GetScalars().GetLongData().Data)
		})
	}
}

func TestSearchPlan_SearchRequeryPolicy(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()

	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
			{FieldID: 102, Name: "title", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "256"}}},
		},
	}
	schemaInfo := mustNewSchemaInfo(schema)

	buildTask := func(outputFields []string) *SearchPlan {
		return &SearchPlan{
			Runtime:        testSearchRuntime(),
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

			queryInfos: []*planpb.QueryInfo{{}},
		}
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
		aggCtx, err := searchagg.NewContext(1, []searchagg.LevelContext{{OwnFieldIDs: groupFieldIDs, Size: 1}}, groupFieldIDs, nil)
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
		aggCtx, err := searchagg.NewContext(1, []searchagg.LevelContext{{OwnFieldIDs: groupFieldIDs, Size: 1}}, groupFieldIDs, nil)
		require.NoError(t, err)
		task.aggCtx = aggCtx

		err = task.initSearchRequest(ctx)
		require.NoError(t, err)
		require.False(t, task.needRequery)

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.GetSerializedExprPlan(), plan))
		assert.Contains(t, plan.GetOutputFieldIds(), titleFieldID)
		assert.Contains(t, plan.GetOutputFieldIds(), int64(100))
	})
}

func testSearchRuntime() model.RuntimeConfig {
	return model.RuntimeConfig{TopKLimit: 16384, LargeTopKLimit: 65536, MaxOutputSize: 64 << 20}
}

type mockHighlighter struct {
	fieldIDs          []int64
	requiredFieldIDs  []int64
	dynamicFieldNames []string
}

func (m *mockHighlighter) Apply(_ context.Context, _ *SearchPlan, r *milvuspb.SearchResults) (*milvuspb.SearchResults, error) {
	return r, nil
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

func TestSearchProjectedRows(t *testing.T) {
	p := streamTestPlan(3)
	schema := testSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true})
	p.schema = mustNewSchemaInfo(schema)
	p.translatedOutputFields = []string{"vec"}
	p.Runtime.MaxOutputSize = 1
	ids := testSearchResultIDs(3, 1, 3)
	rows := []int64{2, 0, 2}
	vec := &schemapb.FieldData{FieldId: 102, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}}}}}
	fields := []*schemapb.FieldData{makeTestInt64Field(101, "val", []int64{1, 2, 3}), vec}
	require.NoError(t, p.checkOutputSize(ids, fields, rows))
	vec.ValidData = []bool{false, true, true}
	vec.GetVectors().GetFloatVector().Data = []float32{1, 2, 3, 4}
	p.Runtime.MaxOutputSize = 16
	require.NoError(t, p.checkOutputSize(ids, fields, rows))
	p.Runtime.MaxOutputSize--
	require.ErrorIs(t, p.checkOutputSize(ids, fields, rows), merr.ErrParameterInvalid)

	// The order key is hidden. Only the two short PKs on the final page count.
	schema.Fields[0].DataType = schemapb.DataType_VarChar
	p.schema = mustNewSchemaInfo(schema)
	p.translatedOutputFields = nil
	p.userRequestedPkFieldExplicitly = true
	p.Offset = 1
	p.queryInfos = []*planpb.QueryInfo{{GroupByFieldId: -1, RoundDecimal: -1}}
	p.orderByFields = []OrderByField{{FieldName: "val", OutputFieldName: "val", Ascending: true}}
	hits := &Candidates{Results: []*milvuspb.SearchResults{{Results: &schemapb.SearchResultData{
		NumQueries: 1, TopK: 3, Topks: []int64{3}, Ids: testSearchResultStringIDs("bb", "long", "a"), Scores: []float32{3, 2, 1},
	}}}}
	fields = []*schemapb.FieldData{multiGroupByTestStringField(100, []string{"long", "a", "bb"}), fields[0]}
	p.Runtime.MaxOutputSize = 3
	out, err := runFixtureGraph(t.Context(), p, nil, hits, fields)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "bb"}, out.Results.Ids.GetStrId().Data)
	p.Runtime.MaxOutputSize--
	_, err = runFixtureGraph(t.Context(), p, nil, hits, fields)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}
