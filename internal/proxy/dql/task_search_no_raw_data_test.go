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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/roaringfilter"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func noRawDataSearchTestInput(t *testing.T, mode string) (string, []*commonpb.KeyValuePair, []byte) {
	t.Helper()
	schema := noRawDataQueryTestSchema(mode)
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(1), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	pg, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 128*4)},
	}}})
	require.NoError(t, err)
	params := getValidSearchParams()
	resetSearchParamsValue(params, AnnsFieldKey, "vector")
	return schema.GetName(), params, pg
}

func TestNoRawDataSearchGroupingAndAggregation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		request   *milvuspb.SearchRequest
		wantError string
	}{
		{
			name: "legacy group by",
			request: &milvuspb.SearchRequest{SearchParams: []*commonpb.KeyValuePair{
				{Key: GroupByFieldKey, Value: "name"},
			}},
			wantError: "group by is not supported in no-raw-data mode",
		},
		{
			name: "plural group by",
			request: &milvuspb.SearchRequest{SearchParams: []*commonpb.KeyValuePair{
				{Key: GroupByFieldsKey, Value: "name"},
			}},
			wantError: "group by is not supported in no-raw-data mode",
		},
		{
			name: "search aggregation",
			request: &milvuspb.SearchRequest{
				SearchAggregation: &commonpb.SearchAggregationSpec{Fields: []string{"name"}, Size: 1},
			},
			wantError: "search aggregation is not supported in no-raw-data mode",
		},
		{
			name: "advanced outer grouping",
			request: &milvuspb.SearchRequest{
				SearchParams: []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}, {Key: GroupByFieldKey, Value: "name"}},
				SubReqs:      []*milvuspb.SubSearchRequest{{Nq: 1}},
			},
			wantError: "group by is not supported in no-raw-data mode",
		},
		{
			name: "advanced nested grouping",
			request: &milvuspb.SearchRequest{
				SearchParams: []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
				SubReqs: []*milvuspb.SubSearchRequest{{Nq: 1, SearchParams: []*commonpb.KeyValuePair{
					{Key: GroupByFieldsKey, Value: "name"},
				}}},
			},
			wantError: "group by is not supported in no-raw-data mode",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			collectionName, valid, pg := noRawDataSearchTestInput(t, "true")
			if len(tc.request.GetSubReqs()) == 0 {
				tc.request.SearchParams = append(tc.request.SearchParams, valid...)
				tc.request.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg}
			} else {
				tc.request.SubReqs[0].SearchParams = append(tc.request.SubReqs[0].GetSearchParams(), valid...)
				tc.request.SubReqs[0].PlaceholderGroup = pg
			}
			tc.request.Nq = 1
			tc.request.CollectionName = collectionName
			task := &SearchTask{
				baseTask:      baseTask{MetaCache: newTestCache()},
				ctx:           ctx,
				SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}},
				request:       tc.request,
			}
			err := task.PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

func TestNoRawDataSearchOrderBy(t *testing.T) {
	for _, tc := range []struct {
		field  string
		wantID int64
	}{
		{field: common.SourceLocationFieldName},
		{field: "name", wantID: 102},
	} {
		t.Run(tc.field, func(t *testing.T) {
			params := []*commonpb.KeyValuePair{{Key: OrderByFieldsKey, Value: tc.field + ":desc"}}
			fields, err := parseOrderByFields(params, noRawDataQueryTestSchema("true").CollectionSchema)
			if tc.wantID == 0 {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "cannot order by")
				return
			}
			require.NoError(t, err)
			require.Len(t, fields, 1)
			require.Equal(t, tc.wantID, fields[0].FieldID)
		})
	}
}

func TestNoRawDataHybridOriginalSubRequestPolicy(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mode          string
		output        []string
		aggregate     *commonpb.SearchAggregationSpec
		highlight     *commonpb.Highlighter
		functionScore *schemapb.FunctionScore
		wantError     string
	}{
		{name: "ordinary projection", mode: "true", output: []string{"name"}, wantError: "no-raw-data mode"},
		{name: "explicit locator", mode: "true", output: []string{common.SourceLocationFieldName}},
		{name: "aggregation", mode: "true", aggregate: &commonpb.SearchAggregationSpec{Fields: []string{"name"}, Size: 1}, wantError: "search aggregation is not supported in no-raw-data mode"},
		{name: "highlighter", mode: "true", highlight: &commonpb.Highlighter{Type: commonpb.HighlightType_Semantic}, wantError: "highlighting is not supported in no-raw-data mode"},
		{
			name: "function score referencing source location",
			mode: "true",
			functionScore: &schemapb.FunctionScore{
				Functions: []*schemapb.FunctionSchema{{
					Name:            "decay_loc",
					Type:            schemapb.FunctionType_Rerank,
					InputFieldNames: []string{common.SourceLocationFieldName},
					Params:          []*commonpb.KeyValuePair{{Key: "reranker", Value: "decay"}},
				}},
			},
			wantError: common.SourceLocationFieldName,
		},
		{name: "disabled keeps existing behavior", mode: "false", output: []string{"name"}, aggregate: &commonpb.SearchAggregationSpec{Fields: []string{"name"}, Size: 1}, highlight: &commonpb.Highlighter{Type: commonpb.HighlightType_Semantic}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			collectionName, valid, pg := noRawDataSearchTestInput(t, tc.mode)
			request := &milvuspb.HybridSearchRequest{
				CollectionName: collectionName,
				RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
				Requests: []*milvuspb.SearchRequest{{
					Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg}, SearchParams: valid,
					OutputFields: tc.output, SearchAggregation: tc.aggregate, Highlighter: tc.highlight, FunctionScore: tc.functionScore,
				}},
			}
			task, _ := NewHybridSearchTask(ctx, &namespaceRequeryMockNode{}, nil, request, true, timerecord.NewTimeRecorder("HybridSearch"))
			err := task.PreExecute(ctx)
			if tc.wantError != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Empty(t, task.GetOutputFieldsId())
		})
	}

	t.Run("top_level_non_boost_reranker_with_sub_boost_rejects_source_location", func(t *testing.T) {
		ctx := context.Background()
		collectionName, valid, pg := noRawDataSearchTestInput(t, "true")
		request := &milvuspb.HybridSearchRequest{
			CollectionName: collectionName,
			RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
			FunctionScore: &schemapb.FunctionScore{
				Functions: []*schemapb.FunctionSchema{{
					Name:            "model_rerank_loc",
					Type:            schemapb.FunctionType_Rerank,
					InputFieldNames: []string{common.SourceLocationFieldName},
					Params: []*commonpb.KeyValuePair{
						{Key: "reranker", Value: "model"},
						{Key: "provider", Value: "tei"},
						{Key: "queries", Value: `["q"]`},
						{Key: "endpoint", Value: "http://127.0.0.1:8080"},
					},
				}},
			},
			Requests: []*milvuspb.SearchRequest{{
				Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg}, SearchParams: valid,
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{{
						Name:   "sub_boost",
						Type:   schemapb.FunctionType_Rerank,
						Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}, {Key: "weight", Value: "2.0"}},
					}},
				},
			}},
		}
		task, _ := NewHybridSearchTask(ctx, &namespaceRequeryMockNode{}, nil, request, true, timerecord.NewTimeRecorder("HybridSearch"))
		err := task.PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, common.SourceLocationFieldName)

		// Defense-in-depth: newDataFrameInputPlanFromFieldNames also rejects the builtin.
		_, err = newDataFrameInputPlanFromFieldNames(task.schema.CollectionSchema, []string{common.SourceLocationFieldName})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "output-only")
	})
}

func TestNoRawDataSearchRerankChainPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, mode, input string
		advanced          bool
		wantError         string
	}{
		{name: "L2 builtin", mode: "true", input: common.SourceLocationFieldName, wantError: "output-only"},
		{name: "hybrid nested builtin", mode: "true", input: common.SourceLocationFieldName, advanced: true, wantError: "output-only"},
		{name: "ordinary internal dependency", mode: "true", input: "name"},
		{name: "ordinary same-name dependency", mode: "false", input: common.SourceLocationFieldName},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			collectionName, valid, pg := noRawDataSearchTestInput(t, tc.mode)
			functionChain := l2FunctionChain(mapOp(chaintypes.ScoreFieldName, "expr", columnArg(tc.input)))
			request := &milvuspb.SearchRequest{
				CollectionName: collectionName,
				Nq:             1,
				SearchParams:   valid,
				SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg},
				FunctionChains: []*schemapb.FunctionChain{functionChain},
			}
			if tc.advanced {
				functionChain.Stage = schemapb.FunctionChainStage_FunctionChainStageL1Rerank
				request.SearchParams = []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}}
				request.FunctionChains = nil
				request.SubReqs = []*milvuspb.SubSearchRequest{{
					Nq: 1, SearchParams: valid, PlaceholderGroup: pg,
					FunctionChains: []*schemapb.FunctionChain{functionChain},
				}}
			}
			task := NewSearchTask(ctx, &namespaceRequeryMockNode{}, nil, request, true, false, timerecord.NewTimeRecorder("Search"))
			err := task.PreExecute(ctx)
			if tc.wantError != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			require.Empty(t, task.userOutputFields)
			require.Equal(t, []string{tc.input}, task.rerankMeta.GetInputFieldNames())
		})
	}
}

func TestNoRawDataSearchProjection(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mode       string
		fields     []string
		wantIDs    []int64
		explicitPK bool
		reject     bool
	}{
		{name: "omitted", mode: "true"},
		{name: "explicit primary key", mode: "true", fields: []string{common.VirtualPKFieldName}, explicitPK: true},
		{name: "explicit locator", mode: "true", fields: []string{common.SourceLocationFieldName}, wantIDs: []int64{103}},
		{name: "ordinary scalar", mode: "true", fields: []string{"name"}, reject: true},
		{name: "ordinary same name", mode: "false", fields: []string{common.SourceLocationFieldName}, wantIDs: []int64{103}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			collectionName, params, pg := noRawDataSearchTestInput(t, tc.mode)
			request := &milvuspb.SearchRequest{
				CollectionName: collectionName,
				Nq:             1,
				SearchParams:   params,
				SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg},
				OutputFields:   tc.fields,
			}
			task := NewSearchTask(ctx, &namespaceRequeryMockNode{}, nil, request, true, false, timerecord.NewTimeRecorder("Search"))
			err := task.PreExecute(ctx)
			if tc.reject {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "no-raw-data mode")
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.wantIDs, task.GetOutputFieldsId())
			require.Equal(t, tc.explicitPK, task.userRequestedPkFieldExplicitly)
		})
	}
}

func TestNoRawDataSearchHighlighterPolicy(t *testing.T) {
	for _, tc := range []struct {
		mode      string
		wantError string
	}{
		{mode: "true", wantError: "highlighting is not supported in no-raw-data mode"},
		{mode: "false", wantError: "Search highlight only support with metric type"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx := context.Background()
			collectionName, params, pg := noRawDataSearchTestInput(t, tc.mode)
			request := &milvuspb.SearchRequest{
				CollectionName: collectionName,
				Nq:             1,
				SearchParams:   params,
				SearchInput:    &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg},
				Highlighter: &commonpb.Highlighter{
					Type:   commonpb.HighlightType_Lexical,
					Params: []*commonpb.KeyValuePair{{Key: HighlightSearchTextKey, Value: "true"}},
				},
			}
			task := NewSearchTask(ctx, &namespaceRequeryMockNode{}, nil, request, true, false, timerecord.NewTimeRecorder("Search"))
			err := task.PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

func TestNoRawDataSearchPreflightTimestamptzBoostFilter(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name:       "no_raw_tz",
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec", TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "ts", DataType: schemapb.DataType_Timestamptz, ExternalField: "ts", Nullable: true},
			{
				FieldID: 103, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: fmt.Sprint(common.SourceLocationMaxLength)}},
			},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	req := &milvuspb.SearchRequest{
		OutputFields: []string{common.SourceLocationFieldName},
		FunctionScore: &schemapb.FunctionScore{
			Functions: []*schemapb.FunctionSchema{{
				Name: "boost_ts",
				Type: schemapb.FunctionType_Rerank,
				Params: []*commonpb.KeyValuePair{
					{Key: "reranker", Value: "boost"},
					{Key: "weight", Value: "2.0"},
					{Key: "filter", Value: "ts > ISO '2025-01-01T00:00:00Z'"},
				},
			}},
		},
	}
	require.NoError(t, ValidateNoRawDataSearchPreflight(req, schema, helper))
}

func TestNoRawDataSearchPreflightErrorsAndTimezone(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name:       "no_raw_preflight",
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec", TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "ts", DataType: schemapb.DataType_Timestamptz, ExternalField: "ts", Nullable: true},
			{
				FieldID: 103, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: fmt.Sprint(common.SourceLocationMaxLength)}},
			},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	t.Run("invalid_dsl_returns_parameter_invalid", func(t *testing.T) {
		req := &milvuspb.SearchRequest{
			Dsl:          "nonexistent_field == 1",
			DslType:      commonpb.DslType_BoolExprV1,
			OutputFields: []string{common.SourceLocationFieldName},
		}
		err := ValidateNoRawDataSearchPreflight(req, schema, helper)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
	})

	t.Run("invalid_function_score_filter_returns_parameter_invalid", func(t *testing.T) {
		req := &milvuspb.SearchRequest{
			OutputFields: []string{common.SourceLocationFieldName},
			FunctionScore: &schemapb.FunctionScore{
				Functions: []*schemapb.FunctionSchema{{
					Name: "bad_boost",
					Type: schemapb.FunctionType_Rerank,
					Params: []*commonpb.KeyValuePair{
						{Key: "reranker", Value: "boost"},
						{Key: "weight", Value: "2.0"},
						{Key: "filter", Value: "nonexistent_field == 1"},
					},
				}},
			},
		}
		err := ValidateNoRawDataSearchPreflight(req, schema, helper)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
	})

	t.Run("invalid_timezone_rejected", func(t *testing.T) {
		req := &milvuspb.SearchRequest{
			Dsl:          "ts > ISO '2025-01-01T00:00:00'",
			DslType:      commonpb.DslType_BoolExprV1,
			SearchParams: []*commonpb.KeyValuePair{{Key: common.TimezoneKey, Value: "Invalid/Zone"}},
			OutputFields: []string{common.SourceLocationFieldName},
		}
		err := ValidateNoRawDataSearchPreflight(req, schema, helper)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "Time Zone")
	})

	t.Run("valid_timezone_honored_for_dsl_and_function_score", func(t *testing.T) {
		req := &milvuspb.SearchRequest{
			Dsl:          "ts > ISO '2025-01-01T00:00:00'",
			DslType:      commonpb.DslType_BoolExprV1,
			SearchParams: []*commonpb.KeyValuePair{{Key: common.TimezoneKey, Value: "Asia/Shanghai"}},
			OutputFields: []string{common.SourceLocationFieldName},
			FunctionScore: &schemapb.FunctionScore{
				Functions: []*schemapb.FunctionSchema{{
					Name: "boost_ts",
					Type: schemapb.FunctionType_Rerank,
					Params: []*commonpb.KeyValuePair{
						{Key: "reranker", Value: "boost"},
						{Key: "weight", Value: "2.0"},
						{Key: "filter", Value: "ts > ISO '2025-01-01T00:00:00'"},
					},
				}},
			},
		}
		require.NoError(t, ValidateNoRawDataSearchPreflight(req, schema, helper))
	})

	t.Run("hybrid_sub_request_invalid_function_score_returns_parameter_invalid", func(t *testing.T) {
		ctx := context.Background()
		collectionName, valid, pg := noRawDataSearchTestInput(t, "true")
		request := &milvuspb.HybridSearchRequest{
			CollectionName: collectionName,
			RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
			Requests: []*milvuspb.SearchRequest{{
				Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg}, SearchParams: valid,
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{{
						Name: "bad_boost",
						Type: schemapb.FunctionType_Rerank,
						Params: []*commonpb.KeyValuePair{
							{Key: "reranker", Value: "boost"},
							{Key: "weight", Value: "2.0"},
							{Key: "filter", Value: "nonexistent_field == 1"},
						},
					}},
				},
			}},
		}
		task, _ := NewHybridSearchTask(ctx, &namespaceRequeryMockNode{}, nil, request, true, timerecord.NewTimeRecorder("HybridSearch"))
		err := task.PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
	})

	t.Run("hybrid_sub_request_valid_boost_and_nil_function_guard", func(t *testing.T) {
		ctx := context.Background()
		collectionName, valid, pg := noRawDataSearchTestInput(t, "true")

		validReq := &milvuspb.HybridSearchRequest{
			CollectionName: collectionName,
			RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
			Requests: []*milvuspb.SearchRequest{{
				Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg}, SearchParams: valid,
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{{
						Name: "good_boost",
						Type: schemapb.FunctionType_Rerank,
						Params: []*commonpb.KeyValuePair{
							{Key: "reranker", Value: "boost"},
							{Key: "weight", Value: "2.0"},
							{Key: "filter", Value: "name == 'a'"},
						},
					}},
				},
			}},
		}
		validTask, _ := NewHybridSearchTask(ctx, &namespaceRequeryMockNode{}, nil, validReq, true, timerecord.NewTimeRecorder("HybridSearch"))
		require.NoError(t, validTask.PreExecute(ctx))

		nilFuncReq := &milvuspb.HybridSearchRequest{
			CollectionName: collectionName,
			RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
			Requests: []*milvuspb.SearchRequest{{
				Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg}, SearchParams: valid,
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{nil},
				},
			}},
		}
		nilTask, _ := NewHybridSearchTask(ctx, &namespaceRequeryMockNode{}, nil, nilFuncReq, true, timerecord.NewTimeRecorder("HybridSearch"))
		var nilErr error
		require.NotPanics(t, func() {
			nilErr = nilTask.PreExecute(ctx)
		})
		require.ErrorIs(t, nilErr, merr.ErrParameterInvalid)

		nonBoostReq := &milvuspb.HybridSearchRequest{
			CollectionName: collectionName,
			RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
			Requests: []*milvuspb.SearchRequest{{
				Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg}, SearchParams: valid,
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{{
						Name:            "decay_locator",
						Type:            schemapb.FunctionType_Rerank,
						InputFieldNames: []string{common.SourceLocationFieldName},
						Params:          []*commonpb.KeyValuePair{{Key: "reranker", Value: "decay"}},
					}},
				},
			}},
		}
		nonBoostTask, _ := NewHybridSearchTask(ctx, &namespaceRequeryMockNode{}, nil, nonBoostReq, true, timerecord.NewTimeRecorder("HybridSearch"))
		err := nonBoostTask.PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, common.SourceLocationFieldName)
	})
}

func TestNoRawDataSearchPreflightSharesMembershipBudget(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "member_id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	members := make([]int64, 4097)
	for i := range members {
		members[i] = 2 * int64(i)
	}
	blob, err := roaringfilter.Build(members)
	require.NoError(t, err)
	limit := &paramtable.Get().ProxyCfg.MaxMembershipFilterPlanSize
	prev := limit.SwapTempValue(fmt.Sprint(2*(len(blob)-roaringfilter.HeaderSize) - 1))
	defer limit.SwapTempValue(prev)
	const filter = "membership_match(member_id, {bitmap}, type=roaring)"
	req := &milvuspb.SearchRequest{
		Dsl:                filter,
		ExprTemplateValues: map[string]*schemapb.TemplateValue{"bitmap": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: blob}}},
		FunctionScore: &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
			Type: schemapb.FunctionType_Rerank,
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "boost"},
				{Key: "weight", Value: "2.0"},
				{Key: "filter", Value: filter},
			},
		}}},
	}
	require.NoError(t, validateNoRawDataSearchRequestCommon(req, schema, helper, true, false))
	require.NoError(t, validateNoRawDataSearchRequestCommon(req, schema, helper, false, true))
	err = ValidateNoRawDataSearchPreflight(req, schema, helper)
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	require.ErrorContains(t, err, "proxy.maxMembershipFilterPlanSize")
}

func TestNoRawDataHybridSetHybridRequests(t *testing.T) {
	ctx := context.Background()
	collectionName, valid, pg := noRawDataSearchTestInput(t, "true")
	request := &milvuspb.HybridSearchRequest{
		CollectionName: collectionName,
		RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}},
		Requests: []*milvuspb.SearchRequest{{
			Nq:           1,
			SearchInput:  &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: pg},
			SearchParams: valid,
			OutputFields: []string{"name"},
		}},
	}
	newSearchReq := ConvertHybridSearchToSearch(request)
	task := NewSearchTask(ctx, &namespaceRequeryMockNode{}, nil, newSearchReq, true, false, timerecord.NewTimeRecorder("HybridSearch"))
	task.SetHybridRequests(request.GetRequests())
	err := task.PreExecute(ctx)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "no-raw-data mode")
}
