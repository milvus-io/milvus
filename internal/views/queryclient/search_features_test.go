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

package queryclient

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/function/models/zilliz"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
)

func TestStandaloneSearchGroupAndOrder(t *testing.T) {
	for _, tc := range []string{"order", "group", "legacy group"} {
		t.Run(tc, func(t *testing.T) {
			enableQueryStream(t, false)
			c := booksClient(t, searchCollection(t, 7), func(r *queryScanRequest) (*queryScanResult, error) {
				assert.Equal(t, "order", tc)
				assert.NotNil(t, r.Plans)
				assert.Contains(t, r.Req.OutputFieldsId, int64(101))
				rows := booksRows(3, 4)
				rows.FieldsData[0] = shardTestField(101, 30, 10)
				return scanResult(rows), nil
			})
			req := booksSearch(t)
			if tc == "order" {
				req.OutputFields = []string{"tenant"}
				req.OrderBy = []OrderByField{{Name: "tenant"}}
				cfg := &paramtable.Get().CommonCfg.SearchRequeryPolicy
				previous := cfg.SwapTempValue("outputvector")
				defer cfg.SwapTempValue(previous)
				explanation, err := c.ExplainSearch(t.Context(), req)
				require.NoError(t, err)
				require.Len(t, explanation.OutputFields, 2)
				require.Equal(t, "id", explanation.OutputFields[0].Name)
				require.Equal(t, "tenant", explanation.OutputFields[1].Name)
			} else {
				req.GroupBy = &GroupByRequest{Fields: []string{"tenant"}, GroupSize: 1}
				req.Wire.LegacyGroupByWire = tc == "legacy group"
			}
			scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
				row := newTestSearchChunk(2, []int64{3, 4}, []float32{.9, .8})
				values := shardTestField(101, 30, 10)
				if tc == "order" {
					assert.Contains(t, r.Req.OutputFieldsId, int64(101))
					row.ResultData.FieldsData = []*schemapb.FieldData{values}
				} else {
					assert.EqualValues(t, 101, r.Req.GroupByFieldId)
					row.ResultData.GroupByFieldValues = []*schemapb.FieldData{values}
				}
				return &searchScanResult{Results: []*internalpb.SearchResults{row}, Plans: []frame.ShardPlan{{}}}, nil
			})
			out, err := c.Search(t.Context(), req)
			require.NoError(t, err)
			data := out.Result.Results
			if tc == "order" {
				require.Equal(t, []int64{4, 3}, data.Ids.GetIntId().Data)
				require.Equal(t, []float32{.8, .9}, data.Scores)
				require.Equal(t, []int64{10, 30}, queryField(data.FieldsData, "tenant").GetScalars().GetLongData().GetData())
				return
			}
			require.Equal(t, []int64{3, 4}, data.Ids.GetIntId().Data)
			value := data.GetGroupByFieldValue()
			if !req.Wire.LegacyGroupByWire {
				require.Len(t, data.GroupByFieldValues, 1)
				value = data.GroupByFieldValues[0]
			}
			require.Equal(t, []int64{30, 10}, value.GetScalars().GetLongData().GetData())
		})
	}
}

func TestStandaloneSearchProjection(t *testing.T) {
	enableQueryStream(t, false)
	meta := searchCollection(t, 1)
	schema := meta.Schema.CollectionSchema
	schema.Fields[1].Nullable = true
	schema.EnableDynamicField = true
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true})
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "clips", FieldID: 200, Fields: []*schemapb.FieldSchema{
		{Name: "clips[size]", FieldID: 201, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}}
	meta.Schema = calcSchema(schema)
	c := booksClient(t, meta, nil)
	req := booksSearch(t)
	req.OutputFields = []string{"id", "tenant", "owner", "clips"}
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		var plan planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
		assert.Equal(t, []string{"owner"}, plan.GetDynamicFields())
		assert.ElementsMatch(t, []int64{100, 101, 103, 201}, plan.OutputFieldIds)
		row := newTestSearchChunk(2, []int64{3}, []float32{.7})
		tenant := shardTestField(101, 0)
		tenant.ValidData = []bool{false}
		child := shardTestPercentileField([]int64{12, 34})
		child.FieldId, child.FieldName = 201, "clips[size]"
		dyn := testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_JSON, "$meta", 103, [][]byte{[]byte(`{"owner":"A"}`)})
		dyn.IsDynamic = true
		row.ResultData.FieldsData = []*schemapb.FieldData{tenant, child, dyn}
		return searchRows(row), nil
	})
	out, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	fields := out.Result.Results.FieldsData
	require.Equal(t, []bool{false}, queryField(fields, "tenant").GetValidData())
	require.True(t, queryField(fields, "$meta").GetIsDynamic())
	require.Equal(t, [][]byte{[]byte(`{"owner":"A"}`)}, queryField(fields, "$meta").GetScalars().GetJsonData().GetData())
	require.Equal(t, []int64{3}, queryField(fields, "id").GetScalars().GetLongData().GetData())
	clips := queryField(fields, "clips").GetStructArrays().GetFields()
	require.Len(t, clips, 1)
	require.Equal(t, "size", clips[0].FieldName)
	require.Equal(t, []int64{12, 34}, clips[0].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())
}

func TestStandaloneSearchHighlight(t *testing.T) {
	for _, kind := range []commonpb.HighlightType{commonpb.HighlightType_Lexical, commonpb.HighlightType_Semantic} {
		t.Run(kind.String(), func(t *testing.T) {
			enableQueryStream(t, false)
			meta := searchCollection(t, 9)
			schema := meta.Schema.CollectionSchema
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "body", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "enable_analyzer", Value: "true"}}})
			meta.Schema = calcSchema(schema)
			c := booksClient(t, meta, nil)
			req := booksSearch(t)
			req.Highlight = &HighlightRequest{Type: kind}
			const document = "four books"
			if kind == commonpb.HighlightType_Lexical {
				req.Highlight.Params = map[string]string{
					HighlightQueryKey: `[{"type":"TextMatch","field":"body","text":"books"}]`, PreTagsKey: `["<b>"]`, PostTagsKey: `["</b>"]`,
					FragmentSizeKey: "50", FragmentOffsetKey: "0", FragmentNumKey: "1", HighlightSearchTextKey: "false",
				}
				c.cfg.AnalyzerClient = &testSearchAnalyzer{}
				analyzer := mockey.Mock((*testSearchAnalyzer).RunAnalyzer).To(func(_ context.Context, r *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error) {
					assert.Equal(t, [][]byte{[]byte("books"), []byte(document)}, r.Placeholder)
					assert.Equal(t, meta.VChannels[0], r.GetFieldAnalyzer().GetVchannel())
					assert.EqualValues(t, 9, r.GetFieldAnalyzer().GetReadSchemaVersion())
					assert.EqualValues(t, 1, r.GetHighlight().GetQueryTextNum())
					return &streamingpb.StreamingNodeRunAnalyzerResponse{Status: merr.Success(), Result: &streamingpb.StreamingNodeRunAnalyzerResponse_Highlight{Highlight: &streamingpb.HighlightResult{Results: []*streamingpb.HighlightRowResult{{Fragments: []*streamingpb.HighlightFragment{{EndOffset: 10, Offsets: []int64{5, 10}}}}}}}}, nil
				}).Build()
				defer analyzer.UnPatch()
			} else {
				req.Highlight.Params = map[string]string{"queries": `["books"]`, "input_fields": `["body"]`, models.ModelDeploymentIDKey: "local-test"}
				provider := mockey.Mock(zilliz.NewZilliClient).Return(&zilliz.ZillizClient{}, nil).Build()
				defer provider.UnPatch()
				model := mockey.Mock((*zilliz.ZillizClient).Highlight).To(func(_ context.Context, query string, docs []string, _ map[string]string) ([][]string, [][]float32, error) {
					assert.Equal(t, "books", query)
					assert.Equal(t, []string{document}, docs)
					return [][]string{{"books"}}, [][]float32{{.85}}, nil
				}).Build()
				defer model.UnPatch()
			}
			scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
				assert.Contains(t, r.Req.OutputFieldsId, int64(103))
				row := newTestSearchChunk(2, []int64{3}, []float32{.8})
				row.ResultData.FieldsData = []*schemapb.FieldData{testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_VarChar, "body", 103, []string{document})}
				return searchRows(row), nil
			})
			out, err := c.Search(t.Context(), req)
			require.NoError(t, err)
			require.Empty(t, out.Result.Results.FieldsData, "an internal input must not leak into projection")
			cols := out.Result.Results.HighlightResults
			require.Len(t, cols, 1)
			require.Equal(t, "body", cols[0].FieldName)
			require.Len(t, cols[0].Datas, 1)
			if kind == commonpb.HighlightType_Lexical {
				require.Equal(t, []string{"four <b>books</b>"}, cols[0].Datas[0].Fragments)
			} else {
				require.Equal(t, []string{"books"}, cols[0].Datas[0].Fragments)
				require.Equal(t, []float32{.85}, cols[0].Datas[0].Scores)
			}
		})
	}
}

func tenantDecayScore() *schemapb.FunctionScore {
	return &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
		Name: "decay", Type: schemapb.FunctionType_Rerank, InputFieldNames: []string{"tenant"},
		Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "decay"}, {Key: "origin", Value: "100"}, {Key: "scale", Value: "10"}, {Key: "function", Value: "gauss"}},
	}}}
}

func TestStandaloneSearchRerankFetchedField(t *testing.T) {
	enableQueryStream(t, false)
	meta := searchCollection(t, 9)
	plans := []frame.ShardPlan{{}}
	queries := 0
	c := booksClient(t, meta, func(r *queryScanRequest) (*queryScanResult, error) {
		queries++
		assert.Equal(t, plans, r.Plans)
		assert.Same(t, meta.Schema.CollectionSchema, r.Schema)
		assert.Contains(t, r.Req.OutputFieldsId, int64(101))
		rows := booksRows(3, 4)
		rows.FieldsData[0] = shardTestField(101, 5, 100)
		return scanResult(rows), nil
	})
	req := booksSearch(t)
	req.SubRequests = []SubSearchRequest{req.SubSearchRequest}
	req.FunctionScore = tenantDecayScore()
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		assert.True(t, r.Req.IsAdvanced)
		row := newTestSearchChunk(2, []int64{3, 4}, []float32{.9, .8})
		result := &internalpb.SearchResults{IsAdvanced: true, NumQueries: 1, SubResults: []*internalpb.SubSearchResults{{ResultData: row.ResultData, NumQueries: 1, TopK: 2, MetricType: "IP"}}}
		return &searchScanResult{Results: []*internalpb.SearchResults{result}, Plans: plans}, nil
	})
	out, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, queries)
	require.Equal(t, []int64{4, 3}, out.Result.Results.Ids.GetIntId().Data)
	require.Empty(t, out.Result.Results.FieldsData)
}

func TestStandaloneSearchPartitionKey(t *testing.T) {
	enableQueryStream(t, false)
	meta := searchCollection(t, 3)
	schema := meta.Schema.CollectionSchema
	schema.Fields[1].IsPartitionKey = true
	meta.Schema = calcSchema(schema)
	meta.PartitionKeyIsolation = true
	meta.IndexedPartitionNames = []string{"p0", "p1", "p2"}
	c := booksClient(t, meta, func(r *queryScanRequest) (*queryScanResult, error) {
		assert.Empty(t, r.Req.PartitionIDs, "the ANN predicate must not constrain the source vector lookup")
		return scanResult(lookupVectors([]bool{false, true, false}, 2, 20)), nil
	})
	var routed [][]int64
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		assert.Len(t, r.Req.PartitionIDs, 1)
		routed = append(routed, append([]int64{}, r.Req.PartitionIDs...))
		return searchRows(newTestSearchChunk(2, []int64{6}, []float32{.7})), nil
	})
	req := booksSearch(t)
	req.Expr = "tenant == 7"
	req.AnnsField = ""
	first, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, first.Binding.PartitionIDs, 1)
	req.IDs = booksRows(1, 2, 3).Ids
	req.PlaceholderGroup = nil
	second, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 0}, second.Result.Results.Topks)
	require.Equal(t, first.Binding.PartitionIDs, second.Binding.PartitionIDs)
	require.Len(t, routed, 2)
	require.Equal(t, routed[0], routed[1])
	req.Expr = "id == 6"
	_, err = c.Search(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "partition key")
	req.Expr = "tenant =="
	_, err = c.Search(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	req.IDs = nil
	req.PlaceholderGroup = booksSearch(t).PlaceholderGroup
	_, err = c.Search(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Len(t, routed, 2)

	// Explain runs partition isolation on the same prepared predicate.
	req.Expr = "id == 6"
	explanation, err := c.ExplainSearch(t.Context(), req)
	require.Nil(t, explanation)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "partition key")
	require.Len(t, routed, 2)
}

func TestStandaloneSearchRejectsInvalidInputs(t *testing.T) {
	c := booksClient(t, searchCollection(t, 3), nil)
	scanSearch(t, func(*searchScanRequest) (*searchScanResult, error) {
		t.Error("invalid search reached scan")
		return nil, merr.ErrServiceInternal
	})
	cases := []struct {
		name   string
		mutate func(*SearchRequest)
		target error
	}{
		{"wrong pk type", func(r *SearchRequest) {
			r.IDs = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"foo"}}}}
		}, merr.ErrParameterInvalid},
		{"hybrid ids", func(r *SearchRequest) {
			r.IDs = booksRows(1).Ids
			r.SubRequests = []SubSearchRequest{r.SubSearchRequest}
		}, merr.ErrParameterInvalid},
		{"retained", func(r *SearchRequest) { r.Time.Retained = &frame.ExecutionMeta{Plans: []frame.ShardPlan{}} }, merr.ErrServiceInternal},
		{"unknown group", func(r *SearchRequest) { r.GroupBy = &GroupByRequest{Fields: []string{"unknown"}} }, merr.ErrFieldNotFound},
		{"group size", func(r *SearchRequest) { r.GroupBy = &GroupByRequest{Fields: []string{"tenant"}, GroupSize: -1} }, merr.ErrParameterInvalid},
		{"window", func(r *SearchRequest) { r.TopK = paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64(); r.Offset = 1 }, merr.ErrParameterInvalid},
		{"precision", func(r *SearchRequest) { r.RoundDecimal = 7 }, merr.ErrParameterInvalid},
		{"offset in iterator", func(r *SearchRequest) {
			r.Offset = 1
			r.Iterator = &IteratorSpec{SearchV2: &planpb.SearchIteratorV2Info{BatchSize: 2}}
		}, merr.ErrParameterInvalid},
		{"bad token", func(r *SearchRequest) {
			r.Iterator = &IteratorSpec{SearchV2: &planpb.SearchIteratorV2Info{BatchSize: 2, Token: "invalid"}}
		}, merr.ErrParameterInvalid},
		{"hybrid precision", func(r *SearchRequest) { r.SubRequests = []SubSearchRequest{r.SubSearchRequest}; r.RoundDecimal = -2 }, merr.ErrParameterInvalid},
		{"hybrid group", func(r *SearchRequest) {
			r.SubRequests = []SubSearchRequest{r.SubSearchRequest}
			r.GroupBy = &GroupByRequest{Fields: []string{"vec"}}
		}, merr.ErrParameterInvalid},
		{"hybrid limit", func(r *SearchRequest) { r.SubRequests = []SubSearchRequest{r.SubSearchRequest}; r.TopK = -1 }, merr.ErrParameterInvalid},
		{"highlight field", func(r *SearchRequest) {
			r.Highlight = &HighlightRequest{Type: commonpb.HighlightType_Lexical, Params: map[string]string{HighlightQueryKey: `[{"text":"book","type":"TextMatch","field":"missing"}]`}}
		}, merr.ErrParameterInvalid},
		{"bad semantic request", func(r *SearchRequest) { r.Highlight = &HighlightRequest{Type: commonpb.HighlightType_Semantic} }, merr.ErrParameterInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := booksSearch(t)
			tc.mutate(req)
			req.Time.BeginTs = 123456789
			_, err := c.Search(t.Context(), req)
			require.ErrorIs(t, err, tc.target)
		})
	}
}

func TestSearchHighlightValidation(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{PreTagsKey, "[]"},
		{PostTagsKey, "[]"},
		{PostTagsKey, "bad json"},
		{FragmentSizeKey, "0"},
		{FragmentNumKey, "-1"},
		{FragmentOffsetKey, "-1"},
		{HighlightQueryKey, "{"},
		{HighlightQueryKey, "[null]"},
		{HighlightQueryKey, "[{}]"},
		{HighlightQueryKey, `[{"text":123}]`},
		{HighlightQueryKey, `[{"text":"x"}]`},
		{HighlightQueryKey, `[{"text":"x","type":0}]`},
		{HighlightQueryKey, `[{"text":"x","type":"unknown"}]`},
		{HighlightQueryKey, `[{"text":"x","type":"TextMatch"}]`},
		{HighlightQueryKey, `[{"text":"x","type":"TextMatch","field":1}]`},
	} {
		_, err := NewLexicalHighlighter(&HighlightRequest{Params: map[string]string{tc.key: tc.value}})
		require.ErrorIs(t, err, merr.ErrParameterInvalid, "%s %q", tc.key, tc.value)
	}
	compiler := &searchCompiler{}
	for _, value := range [][]byte{nil, {0xff}, booksSearch(t).PlaceholderGroup} {
		_, err := compiler.getBM25SearchTexts(value)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
}

func TestSearchElementScopeValidation(t *testing.T) {
	for _, input := range []string{
		`[]`, `{"other":1}`, `{"collapse":[]}`, `{"collapse":{"x":1}}`,
		`{"collapse":{"strategy":33}}`, `{"collapse":{"strategy":"min"}}`,
		`{"collapse":{"strategy":"topk_sum","topk":"a"}}`, `{"collapse":{"strategy":"topk_sum","topk":0}}`,
		`{"collapse":{"strategy":"avg","topk":2}}`,
	} {
		_, err := parseElementScope([]byte(input))
		require.ErrorIs(t, err, merr.ErrParameterInvalid, input)
	}
	for _, input := range []string{`{}`, `{"collapse":{}}`, `{"collapse":{"strategy":"topk_sum"}}`} {
		_, err := parseElementScope([]byte(input))
		require.ErrorIs(t, err, merr.ErrParameterMissing, input)
	}
}

func TestStandaloneSearchPostRankProjection(t *testing.T) {
	for _, name := range []string{"searchWithRerank", "searchWithRerankRequery", "hybridSearchWithRequeryPipe"} {
		t.Run(name, func(t *testing.T) {
			enableQueryStream(t, false)
			cfg := &paramtable.Get().CommonCfg.SearchRequeryPolicy
			policy := "always"
			if name == "hybridSearchWithRequeryPipe" {
				cfg = &paramtable.Get().CommonCfg.HybridSearchRequeryPolicy
			}
			if name == "searchWithRerank" {
				policy = "outputVector"
			}
			old := cfg.SwapTempValue(policy)
			defer cfg.SwapTempValue(old)
			reads := 0
			client := booksClient(t, searchCollection(t, 2), func(r *queryScanRequest) (*queryScanResult, error) {
				reads++
				assert.NotNil(t, r.Plans)
				assert.Contains(t, r.Req.OutputFieldsId, int64(101))
				rows := booksRows(3)
				rows.FieldsData[0] = shardTestField(101, 17)
				return scanResult(rows), nil
			})
			req := booksSearch(t)
			req.OutputFields = []string{"tenant"}
			req.TraceEnabled = true
			var stages []dag.NodeID
			req.Observer.OnTrace = func(_ context.Context, pipe string, ids []dag.NodeID, _ []any) {
				assert.Equal(t, name, pipe)
				stages = ids
			}
			if name == "hybridSearchWithRequeryPipe" {
				req.SubRequests = []SubSearchRequest{req.SubSearchRequest}
				req.SubRequests[0].TopK = 0
				req.TopK = 1
				req.Rerank = &RerankRequest{Strategy: "rrf", Params: []byte(`{"k":60}`)}
			} else {
				req.FunctionChains = []*schemapb.FunctionChain{l2LimitFunctionChain(1)}
			}
			scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
				row := newTestSearchChunk(2, []int64{3, 4}, []float32{.9, .8})
				if name == "searchWithRerank" {
					row.ResultData.FieldsData = []*schemapb.FieldData{shardTestField(101, 17, 22)}
				}
				if r.Req.IsAdvanced {
					assert.EqualValues(t, 1, r.Req.SubReqs[0].Topk)
					one := newTestSearchChunk(1, []int64{3}, []float32{.9})
					row = &internalpb.SearchResults{IsAdvanced: true, NumQueries: 1, SubResults: []*internalpb.SubSearchResults{{ResultData: one.ResultData, NumQueries: 1, TopK: 1, MetricType: "IP"}}}
				}
				return &searchScanResult{Results: []*internalpb.SearchResults{row}, Plans: []frame.ShardPlan{{}}}, nil
			})
			out, err := client.Search(t.Context(), req)
			require.NoError(t, err)
			require.Contains(t, stages, dag.NodeID("rerank"))
			if name == "searchWithRerank" {
				require.Zero(t, reads)
				require.Contains(t, stages, dag.NodeID("reduced_fields"))
			} else {
				require.Equal(t, 1, reads)
				require.Contains(t, stages, dag.NodeID("requery"))
			}
			require.Equal(t, []int64{3}, out.Result.Results.Ids.GetIntId().Data)
			require.Equal(t, []int64{17}, queryField(out.Result.Results.FieldsData, "tenant").GetScalars().GetLongData().GetData())
		})
	}
}

func TestStandaloneSearchInlineRerank(t *testing.T) {
	enableQueryStream(t, false)
	cfg := &paramtable.Get().CommonCfg.SearchRequeryPolicy
	previous := cfg.SwapTempValue("always")
	defer cfg.SwapTempValue(previous)
	c := booksClient(t, searchCollection(t, 5), func(r *queryScanRequest) (*queryScanResult, error) {
		// The ranker has already consumed tenant. No second copy is needed.
		assert.NotContains(t, r.Req.OutputFieldsId, int64(101))
		return scanResult(&internalpb.RetrieveResults{
			Ids: shardTestIDs(3, 4), FieldsData: []*schemapb.FieldData{shardTestField(100, 3, 4)},
		}), nil
	})
	req := booksSearch(t)
	req.FunctionScore = tenantDecayScore()
	req.TraceEnabled = true
	var stages []dag.NodeID
	req.Observer.OnTrace = func(_ context.Context, name string, ids []dag.NodeID, _ []any) {
		assert.Equal(t, "searchWithRerankRequery", name)
		stages = ids
	}
	scanSearch(t, func(r *searchScanRequest) (*searchScanResult, error) {
		var expr planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &expr))
		assert.Equal(t, []int64{101}, expr.OutputFieldIds)
		row := newTestSearchChunk(2, []int64{3, 4}, []float32{.9, .8})
		row.ResultData.FieldsData = []*schemapb.FieldData{shardTestField(101, 5, 100)}
		return &searchScanResult{Results: []*internalpb.SearchResults{row}, Plans: []frame.ShardPlan{{}}}, nil
	})
	out, err := c.Search(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []int64{4, 3}, out.Result.Results.Ids.GetIntId().Data)
	require.Empty(t, out.Result.Results.FieldsData)
	require.Equal(t, []dag.NodeID{"search_reduce", "rerank", "requery", "organize", "end"}, stages)
}
