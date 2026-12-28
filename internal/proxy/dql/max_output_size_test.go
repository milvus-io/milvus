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

package dql

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func withTempMaxOutputSize(t *testing.T, limit int64) {
	t.Helper()
	item := &paramtable.Get().QuotaConfig.MaxOutputSize
	old := item.GetValue()
	paramtable.Get().Save(item.Key, strconv.FormatInt(limit, 10))
	t.Cleanup(func() {
		paramtable.Get().Save(item.Key, old)
	})
}

func makeWideVarCharResult(topK int64, ids []int64, scores []float32, payloadLen int) *schemapb.SearchResultData {
	vals := make([]string, len(ids))
	for i := range vals {
		vals[i] = strings.Repeat("x", payloadLen)
	}
	return &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       topK,
		Topks:      []int64{int64(len(ids))},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		},
		Scores: scores,
		FieldsData: []*schemapb.FieldData{
			{
				FieldId:   101,
				FieldName: "text",
				Type:      schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: vals},
						},
					},
				},
			},
		},
	}
}

func TestReduceSearchResultNoGroupByMaxOutputSize(t *testing.T) {
	ctx := context.Background()

	t.Run("multi_shard_wide_varchar_exceeds_limit", func(t *testing.T) {
		withTempMaxOutputSize(t, 2500)
		s1 := makeWideVarCharResult(6, []int64{1, 2, 3}, []float32{0.9, 0.7, 0.5}, 1000)
		s2 := makeWideVarCharResult(6, []int64{4, 5, 6}, []float32{0.8, 0.6, 0.4}, 1000)
		_, err := reduceSearchResultDataNoGroupBy(ctx, []*schemapb.SearchResultData{s1, s2}, 1, 6, metric.IP, schemapb.DataType_Int64, 0, false)
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.ErrorContains(t, err, "maxOutputSize")
	})

	t.Run("single_shard_offset_zero_enforces_limit", func(t *testing.T) {
		withTempMaxOutputSize(t, 2500)
		s1 := makeWideVarCharResult(3, []int64{1, 2, 3}, []float32{0.9, 0.7, 0.5}, 1000)
		_, err := reduceSearchResultDataNoGroupBy(ctx, []*schemapb.SearchResultData{s1}, 1, 3, metric.IP, schemapb.DataType_Int64, 0, false)
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "maxOutputSize")
	})

	t.Run("single_shard_ignores_internal_hit_ref_marker", func(t *testing.T) {
		withTempMaxOutputSize(t, 0)
		s1 := &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			Scores:     []float32{0.9, 0.8},
		}
		var tags queryclient.HitRowTags
		restore, err := tags.Attach(s1, &internalpb.SearchHitLocations{
			SegmentIds:     []int64{10, 10},
			SegmentOffsets: []int64{0, 1},
		})
		require.NoError(t, err)
		defer restore()

		res, err := reduceSearchResultDataNoGroupBy(ctx, []*schemapb.SearchResultData{s1}, 1, 2, metric.IP, schemapb.DataType_Int64, 0, false)
		require.NoError(t, err)
		require.Equal(t, []int64{1, 2}, res.GetResults().GetIds().GetIntId().GetData())
	})
}

func TestReduceSearchResultGroupByMaxOutputSize(t *testing.T) {
	ctx := context.Background()

	for _, multiField := range []bool{false, true} {
		name := "single_field"
		if multiField {
			name = "multi_field"
		}
		t.Run(name, func(t *testing.T) {
			withTempMaxOutputSize(t, 2500)
			s1 := makeWideVarCharResult(4, []int64{1, 2}, []float32{0.9, 0.7}, 1000)
			s2 := makeWideVarCharResult(4, []int64{3, 4}, []float32{0.8, 0.6}, 1000)
			gb1a := &schemapb.FieldData{FieldId: 201, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20}}}}}}
			gb2a := &schemapb.FieldData{FieldId: 201, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{30, 40}}}}}}
			groupByIDs := []int64{201}
			s1.GroupByFieldValues = []*schemapb.FieldData{gb1a}
			s2.GroupByFieldValues = []*schemapb.FieldData{gb2a}
			if multiField {
				gb1b := &schemapb.FieldData{FieldId: 202, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 1}}}}}}
				gb2b := &schemapb.FieldData{FieldId: 202, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 1}}}}}}
				groupByIDs = []int64{201, 202}
				s1.GroupByFieldValues = append(s1.GroupByFieldValues, gb1b)
				s2.GroupByFieldValues = append(s2.GroupByFieldValues, gb2b)
			}

			_, err := reduceSearchResultDataWithGroupBy(ctx, []*schemapb.SearchResultData{s1, s2}, 1, 4, metric.IP, schemapb.DataType_Int64, 0, 1, groupByIDs, false, false)
			require.Error(t, err)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "maxOutputSize")
		})
	}
}

func TestAppendFinalSearchChunkMaxOutputSizeStopsMidChunk(t *testing.T) {
	chunk := makeWideVarCharResult(5, []int64{1, 2, 3, 4, 5}, []float32{0.9, 0.8, 0.7, 0.6, 0.5}, 1000)
	output := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       5,
		Ids:        &schemapb.IDs{},
		Scores:     make([]float32, 0, 5),
		Topks:      []int64{0},
	}
	seen := []int64{0}

	_, err := appendFinalSearchChunk(output, chunk, seen, 0, 5, 5, newSearchScoreInfo(metric.IP, false), false, 0, 2500)
	require.Error(t, err)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	// Stopped on row 3 (3000 > 2500) instead of copying all 5 rows.
	require.Len(t, output.GetScores(), 2)
}

func makeQueryStringChunk(ids []int64, values []string) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		},
		FieldsData: []*schemapb.FieldData{
			{
				FieldId:   101,
				FieldName: "text",
				Type:      schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: values},
						},
					},
				},
			},
		},
	}
}

func TestConsumeQueryResultStreamMaxOutputSizeChunkSplitParity(t *testing.T) {
	wide := strings.Repeat("a", 1000)
	small := "b"

	type splitCase struct {
		name   string
		chunks []*internalpb.RetrieveResults
	}
	splits := []splitCase{
		{
			name:   "single_chunk_wide_first",
			chunks: []*internalpb.RetrieveResults{makeQueryStringChunk([]int64{1, 2}, []string{wide, small})},
		},
		{
			name: "two_chunks_wide_first",
			chunks: []*internalpb.RetrieveResults{
				makeQueryStringChunk([]int64{1}, []string{wide}),
				makeQueryStringChunk([]int64{2}, []string{small}),
			},
		},
		{
			name: "two_chunks_small_first",
			chunks: []*internalpb.RetrieveResults{
				makeQueryStringChunk([]int64{1}, []string{small}),
				makeQueryStringChunk([]int64{2}, []string{wide}),
			},
		},
	}

	t.Run("rejects_across_all_chunk_splits_above_limit", func(t *testing.T) {
		withTempMaxOutputSize(t, 1000)
		for _, tc := range splits {
			t.Run(tc.name, func(t *testing.T) {
				recv := make([]fakeLegacyQueryRecv, len(tc.chunks))
				for i, c := range tc.chunks {
					recv[i] = fakeLegacyQueryRecv{chunk: c}
				}
				task := &QueryTask{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 4}}
				_, err := task.consumeQueryResultStream(&fakeLegacyQueryStream{recv: recv})
				require.Error(t, err)
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "maxOutputSize")
			})
		}
	})

	t.Run("accepts_across_all_chunk_splits_at_exact_limit", func(t *testing.T) {
		withTempMaxOutputSize(t, 1001)
		for _, tc := range splits {
			t.Run(tc.name, func(t *testing.T) {
				recv := make([]fakeLegacyQueryRecv, len(tc.chunks))
				for i, c := range tc.chunks {
					recv[i] = fakeLegacyQueryRecv{chunk: c}
				}
				task := &QueryTask{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 4}}
				res, err := task.consumeQueryResultStream(&fakeLegacyQueryStream{recv: recv})
				require.NoError(t, err)
				require.Len(t, res.GetFieldsData()[0].GetScalars().GetStringData().GetData(), 2)
			})
		}
	})

	t.Run("rejects_single_wide_first_chunk_exceeding_limit", func(t *testing.T) {
		withTempMaxOutputSize(t, 500)
		task := &QueryTask{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 4}}
		_, err := task.consumeQueryResultStream(&fakeLegacyQueryStream{
			recv: []fakeLegacyQueryRecv{{chunk: makeQueryStringChunk([]int64{1}, []string{wide})}},
		})
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "maxOutputSize")
	})

	t.Run("rejects_single_wide_vector_chunk_exceeding_limit", func(t *testing.T) {
		withTempMaxOutputSize(t, 500)
		// 256 float32s = 1024 bytes > 500 bytes (unsafe.Sizeof([]float32) was 24 bytes).
		vecChunk := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}},
			},
			FieldsData: []*schemapb.FieldData{testFloatVectorFieldData("v", make([]float32, 256), 256)},
		}
		task := &QueryTask{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 4}}
		_, err := task.consumeQueryResultStream(&fakeLegacyQueryStream{
			recv: []fakeLegacyQueryRecv{{chunk: vecChunk}},
		})
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "maxOutputSize")
	})
}
