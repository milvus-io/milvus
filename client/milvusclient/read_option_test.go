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

package milvusclient

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
)

type SearchOptionSuite struct {
	suite.Suite
}

type nonSupportData struct{}

func (d nonSupportData) Serialize() []byte {
	return []byte{}
}

func (d nonSupportData) Dim() int {
	return 0
}

func (d nonSupportData) FieldType() entity.FieldType {
	return entity.FieldType(0)
}

func (s *SearchOptionSuite) TestBasic() {
	collName := "search_opt_basic"

	topK := rand.Intn(100) + 1
	opt := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})})

	rerankerFunction := entity.NewFunction().WithName("time_decay").WithInputFields("timestamp").WithType(entity.FunctionTypeRerank).
		WithParam("reranker", "decay").
		WithParam("function", "gauss").
		WithParam("origin", 1754995249).
		WithParam("scale", 7*24*60*60).
		WithParam("offset", 24*60*60).
		WithParam("decay", 0.5)

	opt = opt.WithANNSField("test_field").WithOutputFields("ID", "Value").WithConsistencyLevel(entity.ClStrong).WithFilter("ID > 1000").WithGroupByField("group_field").WithGroupSize(10).WithStrictGroupSize(true).WithFunctionReranker(rerankerFunction)
	req, err := opt.Request()
	s.Require().NoError(err)

	s.Equal(collName, req.GetCollectionName())
	s.Equal("ID > 1000", req.GetDsl())
	s.ElementsMatch([]string{"ID", "Value"}, req.GetOutputFields())
	searchParams := entity.KvPairsMap(req.GetSearchParams())
	annField, ok := searchParams[spAnnsField]
	s.Require().True(ok)
	s.Equal("test_field", annField)
	groupField, ok := searchParams[spGroupBy]
	s.Require().True(ok)
	s.Equal("group_field", groupField)
	groupSize, ok := searchParams[spGroupSize]
	s.Require().True(ok)
	s.Equal("10", groupSize)
	spStrictGroupSize, ok := searchParams[spStrictGroupSize]
	s.Require().True(ok)
	s.Equal("true", spStrictGroupSize)

	functionScore := req.GetFunctionScore()
	s.Len(functionScore.GetFunctions(), 1)

	opt = NewSearchOption(collName, topK, []entity.Vector{nonSupportData{}})
	_, err = opt.Request()
	s.Error(err)
}

func (s *SearchOptionSuite) TestFunctionScore() {
	collName := "search_opt_function_score"
	topK := 10

	boostFn1 := entity.NewFunction().WithName("boost1").WithType(entity.FunctionTypeRerank).
		WithParam("reranker", "boost").
		WithParam("weight", 2.0).
		WithParam("filter", "int64_field > 0")
	boostFn2 := entity.NewFunction().WithName("boost2").WithType(entity.FunctionTypeRerank).
		WithParam("reranker", "boost").
		WithParam("weight", 0.5)

	score := entity.NewFunctionScore().
		AddFunction(boostFn1).
		AddFunction(boostFn2).
		WithParam("boost_mode", "sum").
		WithParam("function_mode", "multiply")

	s.Run("search", func() {
		req, err := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithFunctionScore(score).
			Request()
		s.Require().NoError(err)

		fs := req.GetFunctionScore()
		s.Require().NotNil(fs)
		s.Len(fs.GetFunctions(), 2)
		s.Equal(map[string]string{"boost_mode": "sum", "function_mode": "multiply"}, entity.KvPairsMap(fs.GetParams()))
		s.Equal("boost", entity.KvPairsMap(fs.GetFunctions()[0].GetParams())["reranker"])
		s.Equal("2", entity.KvPairsMap(fs.GetFunctions()[0].GetParams())["weight"])
		s.Equal("int64_field > 0", entity.KvPairsMap(fs.GetFunctions()[0].GetParams())["filter"])
	})

	s.Run("search_with_function_reranker_appends", func() {
		req, err := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithFunctionReranker(boostFn1).
			WithFunctionReranker(boostFn2).
			Request()
		s.Require().NoError(err)

		fs := req.GetFunctionScore()
		s.Require().NotNil(fs)
		s.Len(fs.GetFunctions(), 2)
		s.Empty(fs.GetParams())
	})

	s.Run("hybrid_search", func() {
		req, err := NewHybridSearchOption(collName, topK, NewAnnRequest("vector", topK, entity.FloatVector([]float32{0.1, 0.2}))).
			WithFunctionScore(score).
			HybridRequest()
		s.Require().NoError(err)

		fs := req.GetFunctionScore()
		s.Require().NotNil(fs)
		s.Len(fs.GetFunctions(), 2)
		s.Equal(map[string]string{"boost_mode": "sum", "function_mode": "multiply"}, entity.KvPairsMap(fs.GetParams()))
	})

	s.Run("hybrid_search_with_function_rerankers_appends", func() {
		req, err := NewHybridSearchOption(collName, topK, NewAnnRequest("vector", topK, entity.FloatVector([]float32{0.1, 0.2}))).
			WithFunctionRerankers(boostFn1).
			WithFunctionRerankers(boostFn2).
			HybridRequest()
		s.Require().NoError(err)

		fs := req.GetFunctionScore()
		s.Require().NotNil(fs)
		s.Len(fs.GetFunctions(), 2)
		s.Empty(fs.GetParams())
	})

	s.Run("no_function_score", func() {
		req, err := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			Request()
		s.Require().NoError(err)
		s.Nil(req.GetFunctionScore())
	})

	s.Run("shared_score_not_aliased", func() {
		shared := entity.NewFunctionScore().
			AddFunction(boostFn1).
			WithParam("boost_mode", "sum")

		optA := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithFunctionScore(shared)
		optB := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithFunctionScore(shared)

		// mutating the shared score after building options must not leak into them
		shared.AddFunction(boostFn2)
		shared.WithParam("function_mode", "multiply")

		reqA, err := optA.Request()
		s.Require().NoError(err)
		fsA := reqA.GetFunctionScore()
		s.Len(fsA.GetFunctions(), 1, "options must not accumulate functions from a shared score")
		s.Equal(map[string]string{"boost_mode": "sum"}, entity.KvPairsMap(fsA.GetParams()))

		reqB, err := optB.Request()
		s.Require().NoError(err)
		s.Len(reqB.GetFunctionScore().GetFunctions(), 1)
	})

	s.Run("empty_score_errors", func() {
		empty := entity.NewFunctionScore().WithParam("boost_mode", "sum")

		_, err := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithFunctionScore(empty).
			Request()
		s.Error(err)
		s.Contains(err.Error(), "no functions")

		_, err = NewHybridSearchOption(collName, topK, NewAnnRequest("vector", topK, entity.FloatVector([]float32{0.1, 0.2}))).
			WithFunctionScore(empty).
			HybridRequest()
		s.Error(err)
		s.Contains(err.Error(), "no functions")
	})

	s.Run("nil_score_noop", func() {
		req, err := NewSearchOption(collName, topK, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithFunctionReranker(boostFn1).
			WithFunctionScore(nil).
			Request()
		s.Require().NoError(err)
		s.Nil(req.GetFunctionScore(), "nil score must clear any accumulated functions")

		hybridReq, err := NewHybridSearchOption(collName, topK, NewAnnRequest("vector", topK, entity.FloatVector([]float32{0.1, 0.2}))).
			WithFunctionScore(nil).
			HybridRequest()
		s.Require().NoError(err)
		s.Nil(hybridReq.GetFunctionScore())
	})
}

func (s *SearchOptionSuite) TestHybridSearchTimezoneAndTimeFields() {
	collName := "hybrid_timezone_option"
	vector := entity.FloatVector([]float32{0.1, 0.2})

	hybridReq, err := NewHybridSearchOption(collName, 10, NewAnnRequest("vector", 10, vector)).
		WithTimezone("Asia/Shanghai").
		WithTimeFields("year, month, day").
		HybridRequest()
	s.Require().NoError(err)

	params := entity.KvPairsMap(hybridReq.GetRankParams())
	s.Equal("Asia/Shanghai", params[spTimezone])
	s.Equal("year, month, day", params[spTimeFields])
}

func (s *SearchOptionSuite) TestWithNamespace() {
	collName := "namespace_read_option"
	namespace := "tenant_a"

	searchReq, err := NewSearchOption(collName, 10, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
		WithNamespace(namespace).
		Request()
	s.Require().NoError(err)
	s.Equal(namespace, searchReq.GetNamespace())

	queryReq, err := NewQueryOption(collName).
		WithNamespace(namespace).
		Request()
	s.Require().NoError(err)
	s.Equal(namespace, queryReq.GetNamespace())

	hybridReq, err := NewHybridSearchOption(collName, 10, NewAnnRequest("vector", 10, entity.FloatVector([]float32{0.1, 0.2}))).
		WithNamespace(namespace).
		HybridRequest()
	s.Require().NoError(err)
	s.Equal(namespace, hybridReq.GetNamespace())
}

func (s *SearchOptionSuite) TestWithRLSContext() {
	const principal = "alice"
	vector := entity.FloatVector([]float32{0.1, 0.2})

	searchReq, err := NewSearchOption("collection", 10, []entity.Vector{vector}).
		WithRLSPrincipal(principal).
		WithSkipRLS(true).
		Request()
	s.Require().NoError(err)
	s.Equal(principal, searchReq.GetRlsPrincipal())
	s.True(searchReq.GetSkipRls())

	hybridReq, err := NewHybridSearchOption("collection", 10, NewAnnRequest("vector", 10, vector)).
		WithRLSPrincipal(principal).
		WithSkipRLS(true).
		HybridRequest()
	s.Require().NoError(err)
	s.Equal(principal, hybridReq.GetRlsPrincipal())
	s.True(hybridReq.GetSkipRls())
	s.Empty(hybridReq.GetRequests()[0].GetRlsPrincipal())
	s.False(hybridReq.GetRequests()[0].GetSkipRls())

	queryReq, err := NewQueryOption("collection").
		WithRLSPrincipal(principal).
		WithSkipRLS(true).
		Request()
	s.Require().NoError(err)
	s.Equal(principal, queryReq.GetRlsPrincipal())
	s.True(queryReq.GetSkipRls())
}

func (s *SearchOptionSuite) TestQueryOrderByFields() {
	collName := "query_order_by"

	queryReq, err := NewQueryOption(collName).
		WithFilter("price > 50").
		WithOutputFields("category", "approx_percentile(price, 0.5, 512)").
		WithGroupByFields("category", "region").
		WithOrderByFields("category:desc", "region:asc").
		WithOffset(3).
		WithLimit(10).
		Request()
	s.Require().NoError(err)
	s.Equal([]string{"category", "approx_percentile(price, 0.5, 512)"}, queryReq.GetOutputFields())

	queryParams := entity.KvPairsMap(queryReq.GetQueryParams())
	s.Equal("category,region", queryParams[spGroupByFields])
	s.Equal("category:desc,region:asc", queryParams[spOrderByFields])
	s.Equal("3", queryParams[spOffset])
	s.Equal("10", queryParams[spLimit])
}

func (s *SearchOptionSuite) TestQueryOrderByPercentile() {
	req, err := NewQueryOption("logs").
		WithGroupByFields("service").
		WithOrderByFields("percentile_cont(val, 0.95)", "approx_percentile(val, 0.95, 512):desc:nulls_last", "count(*):desc").
		Request()
	s.Require().NoError(err)
	params := entity.KvPairsMap(req.GetQueryParams())
	s.Equal("percentile_cont(val, 0.95),approx_percentile(val, 0.95, 512):desc:nulls_last,count(*):desc", params[spOrderByFields])
}

func (s *SearchOptionSuite) TestNewDQLParams() {
	collName := "dql_params"

	s.Run("search round_decimal_timezone_order_by", func() {
		req, err := NewSearchOption(collName, 0, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithRoundDecimal(3).
			WithTimezone("Asia/Shanghai").
			WithTimeFields("year, month, day").
			WithOrderByFields("price:desc", "name:asc").
			Request()
		s.Require().NoError(err)

		params := entity.KvPairsMap(req.GetSearchParams())
		s.Equal("3", params[spRoundDecimal])
		s.Equal("Asia/Shanghai", params[spTimezone])
		s.Equal("year, month, day", params[spTimeFields])
		s.Equal("price:desc,name:asc", params[spOrderByFields])
		// the caller's limit is passed through untouched: the server validates
		// the range [1, 16384], and the SDK does not inject a default
		s.Equal("0", params[spTopK])
	})

	s.Run("search round_decimal defaults to -1", func() {
		req, err := NewSearchOption(collName, 10, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			Request()
		s.Require().NoError(err)
		params := entity.KvPairsMap(req.GetSearchParams())
		s.Equal("-1", params[spRoundDecimal])
	})

	s.Run("search highlighter lexical", func() {
		hl := entity.NewLexicalHighlighter().
			WithParam("pre_tags", []string{"<b>"}).
			WithParam("post_tags", []string{"</b>"}).
			WithParam("fragment_size", 300).
			WithParam("highlight_search_text", true)
		req, err := NewSearchOption(collName, 10, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithHighlighter(hl).
			Request()
		s.Require().NoError(err)

		h := req.GetHighlighter()
		s.Require().NotNil(h)
		s.Equal(commonpb.HighlightType_Lexical, h.GetType())
		params := entity.KvPairsMap(h.GetParams())
		s.Equal(`["<b>"]`, params["pre_tags"])
		s.Equal("300", params["fragment_size"])
		s.Equal("true", params["highlight_search_text"])
	})

	s.Run("search highlighter semantic", func() {
		hl := entity.NewSemanticHighlighter([]string{"query"}, []string{"text"}).
			WithParam("threshold", 0.5)
		req, err := NewSearchOption(collName, 10, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithANNSField("vector").
			WithHighlighter(hl).
			Request()
		s.Require().NoError(err)

		h := req.GetHighlighter()
		s.Require().NotNil(h)
		s.Equal(commonpb.HighlightType_Semantic, h.GetType())
		params := entity.KvPairsMap(h.GetParams())
		s.Equal(`["query"]`, params["queries"])
		s.Equal(`["text"]`, params["input_fields"])
		s.Equal("0.5", params["threshold"])
	})

	s.Run("query default output fields and new params", func() {
		req, err := NewQueryOption(collName).
			WithFilter("id > 0").
			WithTimezone("UTC").
			WithTimeFields("year, month, day").
			WithIgnoreGrowing(true).
			WithGroupByFields("category", "region").
			Request()
		s.Require().NoError(err)

		// no default output fields are injected: empty stays empty so the
		// server returns only the primary key (established SDK behavior)
		s.Empty(req.GetOutputFields())
		params := entity.KvPairsMap(req.GetQueryParams())
		s.Equal("UTC", params[spTimezone])
		s.Equal("year, month, day", params[spTimeFields])
		s.Equal("true", params[spIgnoreGrowing])
		s.Equal("category,region", params[spGroupByFields])
	})

	s.Run("query preserves explicit output fields", func() {
		req, err := NewQueryOption(collName).
			WithOutputFields("id", "name").
			Request()
		s.Require().NoError(err)
		s.Equal([]string{"id", "name"}, req.GetOutputFields())
	})
}

func (s *SearchOptionSuite) TestQueryCalcDistance() {
	queryReq, err := NewQueryOption("collection").
		WithFilter("pk >= 0").
		WithCalcDistance(map[string]any{
			"metric_type": "IP",
			"field":       "vec",
			"vector":      []float32{1, 2, 3, 4},
			"output_name": "distance",
		}).
		Request()
	s.Require().NoError(err)

	queryParams := entity.KvPairsMap(queryReq.GetQueryParams())
	raw, ok := queryParams["calc_distance"]
	s.Require().True(ok)
	var parsed map[string]any
	s.Require().NoError(json.Unmarshal([]byte(raw), &parsed))
	s.Equal("IP", parsed["metric_type"])
	s.Equal("vec", parsed["field"])
	s.Equal("distance", parsed["output_name"])
	vector, ok := parsed["vector"].([]any)
	s.Require().True(ok)
	s.Len(vector, 4)

	// vector expression string is preserved as-is
	queryReq, err = NewQueryOption("collection").
		WithCalcDistance(map[string]any{
			"metric_type": "IP",
			"field":       "vec",
			"vector":      "pk == 2",
			"output_name": "distance",
		}).
		Request()
	s.Require().NoError(err)
	raw, ok = entity.KvPairsMap(queryReq.GetQueryParams())["calc_distance"]
	s.Require().True(ok)
	s.Contains(raw, `"vector":"pk == 2"`)

	// a []byte binary reference must be encoded as a numeric array, not a
	// base64 string the server would misread as the expression form
	queryReq, err = NewQueryOption("collection").
		WithCalcDistance(map[string]any{
			"metric_type": "HAMMING",
			"field":       "vec",
			"vector":      []byte{15, 170},
			"output_name": "distance",
		}).
		Request()
	s.Require().NoError(err)
	raw, ok = entity.KvPairsMap(queryReq.GetQueryParams())["calc_distance"]
	s.Require().True(ok)
	s.Contains(raw, `"vector":[15,170]`)
	s.NotContains(raw, "D6o=")

	// NaN in the vector cannot be JSON-encoded; Request() must surface the error
	_, err = NewQueryOption("collection").
		WithCalcDistance(map[string]any{"vector": []float32{float32(math.NaN())}}).
		Request()
	s.Error(err)

	// a corrected WithCalcDistance call after a failed marshal must recover:
	// the stale err is cleared so Request() succeeds again
	queryReq, err = NewQueryOption("collection").
		WithCalcDistance(map[string]any{"vector": []float32{float32(math.NaN())}}).
		WithCalcDistance(map[string]any{
			"metric_type": "IP",
			"field":       "vec",
			"vector":      []float32{1, 2, 3, 4},
			"output_name": "distance",
		}).
		Request()
	s.Require().NoError(err)
	raw, ok = entity.KvPairsMap(queryReq.GetQueryParams())["calc_distance"]
	s.Require().True(ok)
	s.Contains(raw, `"vector":[1,2,3,4]`)
}

func (s *SearchOptionSuite) TestIndexHints() {
	collName := "index_hints_read_option"
	vec := entity.FloatVector([]float32{0.1, 0.2})

	s.Run("search_default_omitted", func() {
		req, err := NewSearchOption(collName, 10, []entity.Vector{vec}).Request()
		s.Require().NoError(err)
		params := entity.KvPairsMap(req.GetSearchParams())
		_, hasHints := params[spIndexHints]
		_, hasStrict := params[spIndexHintStrict]
		s.False(hasHints)
		s.False(hasStrict)
	})

	s.Run("search_hints_and_strict", func() {
		names := []string{"idx_a", "idx_b"}
		opt := NewSearchOption(collName, 10, []entity.Vector{vec}).
			WithFilter("age > 18").
			WithIndexHints(names...)
		// Mutating caller slice after WithIndexHints must not affect the built request.
		names[0] = "mutated"

		req, err := opt.Request()
		s.Require().NoError(err)
		params := entity.KvPairsMap(req.GetSearchParams())
		s.Equal(`["idx_a","idx_b"]`, params[spIndexHints])
		_, hasStrict := params[spIndexHintStrict]
		s.False(hasStrict)

		reqStrictTrue, err := opt.WithIndexHintStrict(true).Request()
		s.Require().NoError(err)
		paramsTrue := entity.KvPairsMap(reqStrictTrue.GetSearchParams())
		s.Equal(`["idx_a","idx_b"]`, paramsTrue[spIndexHints])
		s.Equal("true", paramsTrue[spIndexHintStrict])

		reqStrictFalse, err := opt.WithIndexHintStrict(false).Request()
		s.Require().NoError(err)
		paramsFalse := entity.KvPairsMap(reqStrictFalse.GetSearchParams())
		s.Equal("false", paramsFalse[spIndexHintStrict])
	})

	s.Run("search_empty_hints_and_custom_search_param_override", func() {
		emptyReq, err := NewSearchOption(collName, 10, []entity.Vector{vec}).
			WithIndexHints().
			Request()
		s.Require().NoError(err)
		s.Equal("[]", entity.KvPairsMap(emptyReq.GetSearchParams())[spIndexHints])

		// WithSearchParam wins regardless of whether it was called before or after WithIndexHints.
		overrideReq, err := NewSearchOption(collName, 10, []entity.Vector{vec}).
			WithSearchParam(spIndexHints, `["custom_idx"]`).
			WithSearchParam(spIndexHintStrict, "true").
			WithIndexHints("idx_ignored").
			WithIndexHintStrict(false).
			Request()
		s.Require().NoError(err)
		overrideParams := entity.KvPairsMap(overrideReq.GetSearchParams())
		s.Equal(`["custom_idx"]`, overrideParams[spIndexHints])
		s.Equal("true", overrideParams[spIndexHintStrict])
	})

	s.Run("ann_request", func() {
		ann := NewAnnRequest("vec", 5, vec).
			WithFilter("tag == 'hot'").
			WithIndexHints("idx_1", "idx_2").
			WithIndexHintStrict(true)
		req, err := ann.searchRequest()
		s.Require().NoError(err)
		params := entity.KvPairsMap(req.GetSearchParams())
		s.Equal(`["idx_1","idx_2"]`, params[spIndexHints])
		s.Equal("true", params[spIndexHintStrict])

		var nilSlice []string
		optOutReq, err := NewAnnRequest("vec", 5, vec).WithIndexHints(nilSlice...).searchRequest()
		s.Require().NoError(err)
		optOutParams := entity.KvPairsMap(optOutReq.GetSearchParams())
		s.Equal("[]", optOutParams[spIndexHints])
		_, hasStrict := optOutParams[spIndexHintStrict]
		s.False(hasStrict)
	})

	s.Run("hybrid_search_outer_and_sub_overrides", func() {
		defaultHybrid, err := NewHybridSearchOption(collName, 10, NewAnnRequest("vec", 5, vec)).HybridRequest()
		s.Require().NoError(err)
		defaultRankParams := entity.KvPairsMap(defaultHybrid.GetRankParams())
		_, hasOuterHints := defaultRankParams[spIndexHints]
		_, hasOuterStrict := defaultRankParams[spIndexHintStrict]
		s.False(hasOuterHints)
		s.False(hasOuterStrict)

		// Sub 0: inherits outer hints & strict (no hint KVs emitted on sub-request).
		subInherit := NewAnnRequest("vec1", 5, vec).WithFilter("a == 1")
		// Sub 1: overrides both hints and strict.
		subOverride := NewAnnRequest("vec2", 5, vec).
			WithFilter("b == 2").
			WithIndexHints("idx_sub_b").
			WithIndexHintStrict(false)
		// Sub 2: explicitly opts out of outer hints via empty WithIndexHints().
		subOptOut := NewAnnRequest("vec3", 5, vec).
			WithFilter("c == 3").
			WithIndexHints()

		outerSlice := []string{"idx_first"}
		hybridOpt := NewHybridSearchOption(collName, 10, subInherit, subOverride, subOptOut).
			WithReranker(NewRRFReranker()).
			WithOffset(2).
			WithIndexHints(outerSlice...).
			WithIndexHints("idx_outer_1", "idx_outer_2").
			WithIndexHintStrict(true)
		outerSlice[0] = "mutated"

		hybridReq, err := hybridOpt.HybridRequest()
		s.Require().NoError(err)

		// Verify RankParams has no duplicate index_hints keys and preserves reranker/limit/offset.
		hintKeyCount := 0
		strictKeyCount := 0
		for _, kv := range hybridReq.GetRankParams() {
			switch kv.GetKey() {
			case spIndexHints:
				hintKeyCount++
			case spIndexHintStrict:
				strictKeyCount++
			}
		}
		s.Equal(1, hintKeyCount)
		s.Equal(1, strictKeyCount)

		rankParams := entity.KvPairsMap(hybridReq.GetRankParams())
		s.Equal(`["idx_outer_1","idx_outer_2"]`, rankParams[spIndexHints])
		s.Equal("true", rankParams[spIndexHintStrict])
		s.Equal("10", rankParams[spLimit])
		s.Equal("2", rankParams[spOffset])
		s.Equal(rrfRerankType, rankParams[rerankType])

		s.Require().Len(hybridReq.GetRequests(), 3)

		sub0Params := entity.KvPairsMap(hybridReq.GetRequests()[0].GetSearchParams())
		_, sub0HasHints := sub0Params[spIndexHints]
		_, sub0HasStrict := sub0Params[spIndexHintStrict]
		s.False(sub0HasHints)
		s.False(sub0HasStrict)

		sub1Params := entity.KvPairsMap(hybridReq.GetRequests()[1].GetSearchParams())
		s.Equal(`["idx_sub_b"]`, sub1Params[spIndexHints])
		s.Equal("false", sub1Params[spIndexHintStrict])

		sub2Params := entity.KvPairsMap(hybridReq.GetRequests()[2].GetSearchParams())
		s.Equal("[]", sub2Params[spIndexHints])
		_, sub2HasStrict := sub2Params[spIndexHintStrict]
		s.False(sub2HasStrict)
	})

	s.Run("query_hints_and_strict", func() {
		defaultQuery, err := NewQueryOption(collName).WithFilter("id > 0").Request()
		s.Require().NoError(err)
		defaultParams := entity.KvPairsMap(defaultQuery.GetQueryParams())
		_, hasHints := defaultParams[spIndexHints]
		_, hasStrict := defaultParams[spIndexHintStrict]
		s.False(hasHints)
		s.False(hasStrict)

		hintsOnly, err := NewQueryOption(collName).
			WithFilter("id > 0").
			WithIndexHints("idx_q1", "idx_q2").
			Request()
		s.Require().NoError(err)
		hintsOnlyParams := entity.KvPairsMap(hintsOnly.GetQueryParams())
		s.Equal(`["idx_q1","idx_q2"]`, hintsOnlyParams[spIndexHints])
		_, hasStrict = hintsOnlyParams[spIndexHintStrict]
		s.False(hasStrict)

		strictQuery, err := NewQueryOption(collName).
			WithFilter("id > 0").
			WithLimit(20).
			WithIndexHints("idx_q1").
			WithIndexHintStrict(true).
			Request()
		s.Require().NoError(err)
		strictParams := entity.KvPairsMap(strictQuery.GetQueryParams())
		s.Equal(`["idx_q1"]`, strictParams[spIndexHints])
		s.Equal("true", strictParams[spIndexHintStrict])
		s.Equal("20", strictParams[spLimit])

		nonStrictQuery, err := NewQueryOption(collName).
			WithIndexHints().
			WithIndexHintStrict(false).
			Request()
		s.Require().NoError(err)
		nonStrictParams := entity.KvPairsMap(nonStrictQuery.GetQueryParams())
		s.Equal("[]", nonStrictParams[spIndexHints])
		s.Equal("false", nonStrictParams[spIndexHintStrict])
	})
}

func (s *SearchOptionSuite) TestWithExplainParams() {
	s.Run("default_level_and_omitted_format", func() {
		base := []*commonpb.KeyValuePair{
			{Key: spLimit, Value: "10"},
		}
		got, err := withExplainParams(base, ExplainOption{})
		s.Require().NoError(err)
		s.Len(base, 1) // input slice is not mutated
		params := entity.KvPairsMap(got)
		s.Equal("10", params[spLimit])
		s.Equal("summary", params[spExplain])
		_, hasFormat := params[spExplainFormat]
		s.False(hasFormat)
	})

	s.Run("replaces_existing_without_mutating_input", func() {
		existingExplain := &commonpb.KeyValuePair{Key: spExplain, Value: "summary"}
		existingFormat := &commonpb.KeyValuePair{Key: spExplainFormat, Value: "text"}
		base := []*commonpb.KeyValuePair{
			{Key: spLimit, Value: "5"},
			existingExplain,
			existingFormat,
		}
		got, err := withExplainParams(base, ExplainOption{
			Level:  ExplainLevelDetail,
			Format: ExplainFormatJSON,
		})
		s.Require().NoError(err)

		// Input entries are untouched.
		s.Equal("summary", existingExplain.GetValue())
		s.Equal("text", existingFormat.GetValue())

		explainCount := 0
		formatCount := 0
		for _, kv := range got {
			switch kv.GetKey() {
			case spExplain:
				explainCount++
			case spExplainFormat:
				formatCount++
			}
		}
		s.Equal(1, explainCount)
		s.Equal(1, formatCount)

		params := entity.KvPairsMap(got)
		s.Equal("detail", params[spExplain])
		s.Equal("json", params[spExplainFormat])
	})

	s.Run("rejects_invalid_level", func() {
		for _, bad := range []ExplainLevel{"false", "true", "default", "verbose", "SUMMARY"} {
			got, err := withExplainParams(nil, ExplainOption{Level: bad})
			s.Error(err, "level %q should be rejected", bad)
			s.Nil(got)
		}
	})
}

func (s *SearchOptionSuite) TestPlaceHolder() {
	type testCase struct {
		tag         string
		input       []entity.Vector
		expectError bool
		expectType  commonpb.PlaceholderType
	}

	sparse, err := entity.NewSliceSparseEmbedding([]uint32{0, 10, 12}, []float32{0.1, 0.2, 0.3})
	s.Require().NoError(err)

	cases := []*testCase{
		{
			tag:        "empty_input",
			input:      nil,
			expectType: commonpb.PlaceholderType_None,
		},
		{
			tag:        "float_vector",
			input:      []entity.Vector{entity.FloatVector([]float32{0.1, 0.2, 0.3})},
			expectType: commonpb.PlaceholderType_FloatVector,
		},
		{
			tag:        "sparse_vector",
			input:      []entity.Vector{sparse},
			expectType: commonpb.PlaceholderType_SparseFloatVector,
		},
		{
			tag:        "fp16_vector",
			input:      []entity.Vector{entity.Float16Vector([]byte{})},
			expectType: commonpb.PlaceholderType_Float16Vector,
		},
		{
			tag:        "bf16_vector",
			input:      []entity.Vector{entity.BFloat16Vector([]byte{})},
			expectType: commonpb.PlaceholderType_BFloat16Vector,
		},
		{
			tag:        "binary_vector",
			input:      []entity.Vector{entity.BinaryVector([]byte{})},
			expectType: commonpb.PlaceholderType_BinaryVector,
		},
		{
			tag:        "int8_vector",
			input:      []entity.Vector{entity.Int8Vector([]int8{})},
			expectType: commonpb.PlaceholderType_Int8Vector,
		},
		{
			tag:        "text",
			input:      []entity.Vector{entity.Text("abc")},
			expectType: commonpb.PlaceholderType_VarChar,
		},
		{
			tag:        "emb_list_float",
			input:      []entity.Vector{entity.FloatVectorArray{entity.FloatVector([]float32{0.1, 0.2})}},
			expectType: commonpb.PlaceholderType_EmbListFloatVector,
		},
		{
			tag:        "emb_list_fp16",
			input:      []entity.Vector{entity.Float16VectorArray{entity.Float16Vector([]byte{})}},
			expectType: commonpb.PlaceholderType_EmbListFloat16Vector,
		},
		{
			tag:        "emb_list_bf16",
			input:      []entity.Vector{entity.BFloat16VectorArray{entity.BFloat16Vector([]byte{})}},
			expectType: commonpb.PlaceholderType_EmbListBFloat16Vector,
		},
		{
			tag:        "emb_list_binary",
			input:      []entity.Vector{entity.BinaryVectorArray{entity.BinaryVector([]byte{})}},
			expectType: commonpb.PlaceholderType_EmbListBinaryVector,
		},
		{
			tag:        "emb_list_int8",
			input:      []entity.Vector{entity.Int8VectorArray{entity.Int8Vector([]int8{})}},
			expectType: commonpb.PlaceholderType_EmbListInt8Vector,
		},
		{
			tag:         "non_supported",
			input:       []entity.Vector{nonSupportData{}},
			expectError: true,
		},
	}
	for _, tc := range cases {
		s.Run(tc.tag, func() {
			phv, err := vector2Placeholder(tc.input)
			if tc.expectError {
				s.Error(err)
			} else {
				s.NoError(err)
				s.Equal(tc.expectType, phv.GetType())
			}
		})
	}
}

func (s *SearchOptionSuite) TestSearchAggregationOption() {
	opt := NewSearchOption("coll", 100, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
		WithSearchAggregation(
			NewSearchAggregation([]string{"brand"}, 3).
				WithMetric("count_all", "count", "*").
				WithTopHits(NewTopHits(2).WithSort("_score", "asc")),
		)

	req, err := opt.Request()
	s.Require().NoError(err)
	s.NotNil(req.GetSearchAggregation())
	s.Equal([]string{"brand"}, req.GetSearchAggregation().GetFields())
	s.EqualValues(3, req.GetSearchAggregation().GetSize())
	s.Equal("count", req.GetSearchAggregation().GetMetrics()["count_all"].GetOp())
}

func (s *SearchOptionSuite) TestSearchAggregationRejectsConflictingOptions() {
	base := func() *searchOption {
		return NewSearchOption("coll", 10, []entity.Vector{entity.FloatVector([]float32{0.1, 0.2})}).
			WithSearchAggregation(NewSearchAggregation([]string{"brand"}, 3))
	}

	cases := []struct {
		name string
		opt  *searchOption
		msg  string
	}{
		{
			name: "legacy group by field",
			opt:  base().WithGroupByField("brand"),
			msg:  "search_aggregation and group_by_field/group_size are mutually exclusive",
		},
		{
			name: "legacy group size",
			opt:  base().WithGroupSize(2),
			msg:  "search_aggregation and group_by_field/group_size are mutually exclusive",
		},
		{
			name: "legacy strict group size",
			opt:  base().WithStrictGroupSize(true),
			msg:  "search_aggregation and group_by_field/group_size are mutually exclusive",
		},
		{
			name: "offset",
			opt:  base().WithOffset(1),
			msg:  "offset is not supported with search_aggregation",
		},
		{
			name: "raw offset param",
			opt:  base().WithSearchParam("offset", "1"),
			msg:  "offset is not supported with search_aggregation",
		},
		{
			name: "raw group_by_field param",
			opt:  base().WithSearchParam("group_by_field", "brand"),
			msg:  "group_by_field and search_aggregation cannot be used simultaneously",
		},
		{
			name: "raw group_by_fields param",
			opt:  base().WithSearchParam("group_by_fields", "brand,color"),
			msg:  "group_by_fields and search_aggregation cannot be used simultaneously",
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			_, err := tc.opt.Request()
			s.Require().Error(err)
			s.Contains(err.Error(), tc.msg)
		})
	}
}

func TestSearchOption(t *testing.T) {
	suite.Run(t, new(SearchOptionSuite))
}

func TestAny2TmplValue(t *testing.T) {
	t.Run("primitives", func(t *testing.T) {
		t.Run("int", func(t *testing.T) {
			v := rand.Int()
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			assert.EqualValues(t, v, val.GetInt64Val())
		})

		t.Run("int32", func(t *testing.T) {
			v := rand.Int31()
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			assert.EqualValues(t, v, val.GetInt64Val())
		})

		t.Run("int64", func(t *testing.T) {
			v := rand.Int63()
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			assert.EqualValues(t, v, val.GetInt64Val())
		})

		t.Run("float32", func(t *testing.T) {
			v := rand.Float32()
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			assert.EqualValues(t, v, val.GetFloatVal())
		})

		t.Run("float64", func(t *testing.T) {
			v := rand.Float64()
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			assert.EqualValues(t, v, val.GetFloatVal())
		})

		t.Run("bool", func(t *testing.T) {
			val, err := any2TmplValue(true)
			assert.NoError(t, err)
			assert.True(t, val.GetBoolVal())
		})

		t.Run("string", func(t *testing.T) {
			v := fmt.Sprintf("%v", rand.Int())
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			assert.EqualValues(t, v, val.GetStringVal())
		})
	})

	t.Run("slice", func(t *testing.T) {
		t.Run("int", func(t *testing.T) {
			l := rand.Intn(10) + 1
			v := make([]int, 0, l)
			for i := 0; i < l; i++ {
				v = append(v, rand.Int())
			}
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			data := val.GetArrayVal().GetLongData().GetData()
			assert.Equal(t, l, len(data))
			for i, val := range data {
				assert.EqualValues(t, v[i], val)
			}
		})

		t.Run("int32", func(t *testing.T) {
			l := rand.Intn(10) + 1
			v := make([]int32, 0, l)
			for i := 0; i < l; i++ {
				v = append(v, rand.Int31())
			}
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			data := val.GetArrayVal().GetLongData().GetData()
			assert.Equal(t, l, len(data))
			for i, val := range data {
				assert.EqualValues(t, v[i], val)
			}
		})

		t.Run("int64", func(t *testing.T) {
			l := rand.Intn(10) + 1
			v := make([]int64, 0, l)
			for i := 0; i < l; i++ {
				v = append(v, rand.Int63())
			}
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			data := val.GetArrayVal().GetLongData().GetData()
			assert.Equal(t, l, len(data))
			for i, val := range data {
				assert.EqualValues(t, v[i], val)
			}
		})

		t.Run("float32", func(t *testing.T) {
			l := rand.Intn(10) + 1
			v := make([]float32, 0, l)
			for i := 0; i < l; i++ {
				v = append(v, rand.Float32())
			}
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			data := val.GetArrayVal().GetDoubleData().GetData()
			assert.Equal(t, l, len(data))
			for i, val := range data {
				assert.EqualValues(t, v[i], val)
			}
		})

		t.Run("float64", func(t *testing.T) {
			l := rand.Intn(10) + 1
			v := make([]float64, 0, l)
			for i := 0; i < l; i++ {
				v = append(v, rand.Float64())
			}
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			data := val.GetArrayVal().GetDoubleData().GetData()
			assert.Equal(t, l, len(data))
			for i, val := range data {
				assert.EqualValues(t, v[i], val)
			}
		})

		t.Run("bool", func(t *testing.T) {
			l := rand.Intn(10) + 1
			v := make([]bool, 0, l)
			for i := 0; i < l; i++ {
				v = append(v, rand.Int()%2 == 0)
			}
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			data := val.GetArrayVal().GetBoolData().GetData()
			assert.Equal(t, l, len(data))
			for i, val := range data {
				assert.EqualValues(t, v[i], val)
			}
		})

		t.Run("string", func(t *testing.T) {
			l := rand.Intn(10) + 1
			v := make([]string, 0, l)
			for i := 0; i < l; i++ {
				v = append(v, fmt.Sprintf("%v", rand.Int()))
			}
			val, err := any2TmplValue(v)
			assert.NoError(t, err)
			data := val.GetArrayVal().GetStringData().GetData()
			assert.Equal(t, l, len(data))
			for i, val := range data {
				assert.EqualValues(t, v[i], val)
			}
		})
	})

	t.Run("unsupported", func(*testing.T) {
		_, err := any2TmplValue(struct{}{})
		assert.Error(t, err)

		_, err = any2TmplValue([]struct{}{})
		assert.Error(t, err)
	})
}

func (s *SearchOptionSuite) TestSearchByIDs() {
	collName := "search_by_ids_test"
	limit := 10

	s.Run("int64_ids", func() {
		ids := column.NewColumnInt64("id", []int64{1, 2, 3, 4, 5})
		opt := NewSearchByIDsOption(collName, limit, ids)
		opt = opt.WithANNSField("vector_field").WithConsistencyLevel(entity.ClStrong)

		req, err := opt.Request()
		s.Require().NoError(err)

		s.Equal(collName, req.GetCollectionName())
		s.Equal(int64(5), req.GetNq()) // 5 IDs
		s.NotNil(req.GetIds())
		s.Equal([]int64{1, 2, 3, 4, 5}, req.GetIds().GetIntId().GetData())
	})

	s.Run("varchar_ids", func() {
		ids := column.NewColumnVarChar("id", []string{"a", "b", "c"})
		opt := NewSearchByIDsOption(collName, limit, ids)

		req, err := opt.Request()
		s.Require().NoError(err)

		s.Equal(int64(3), req.GetNq()) // 3 IDs
		s.NotNil(req.GetIds())
		s.Equal([]string{"a", "b", "c"}, req.GetIds().GetStrId().GetData())
	})

	s.Run("empty_ids_error", func() {
		ids := column.NewColumnInt64("id", []int64{})
		opt := NewSearchByIDsOption(collName, limit, ids)

		_, err := opt.Request()
		s.Error(err)
		s.Contains(err.Error(), "cannot be empty")
	})

	s.Run("with_filter", func() {
		ids := column.NewColumnInt64("id", []int64{1, 2, 3})
		opt := NewSearchByIDsOption(collName, limit, ids).
			WithFilter("status == 'active'").
			WithANNSField("vector")

		req, err := opt.Request()
		s.Require().NoError(err)

		s.Equal("status == 'active'", req.GetDsl())
		s.Equal(int64(3), req.GetNq())
	})

	s.Run("with_output_fields", func() {
		ids := column.NewColumnInt64("id", []int64{1, 2})
		opt := NewSearchByIDsOption(collName, limit, ids).
			WithOutputFields("id", "name", "vector")

		req, err := opt.Request()
		s.Require().NoError(err)

		s.ElementsMatch([]string{"id", "name", "vector"}, req.GetOutputFields())
	})

	s.Run("single_id", func() {
		ids := column.NewColumnInt64("id", []int64{42})
		opt := NewSearchByIDsOption(collName, limit, ids)

		req, err := opt.Request()
		s.Require().NoError(err)

		s.Equal(int64(1), req.GetNq())
		s.Equal([]int64{42}, req.GetIds().GetIntId().GetData())
	})

	s.Run("unsupported_id_type_error", func() {
		// Float column is not a valid primary key type
		ids := column.NewColumnFloat("id", []float32{1.0, 2.0})
		opt := NewSearchByIDsOption(collName, limit, ids)

		_, err := opt.Request()
		s.Error(err)
		s.Contains(err.Error(), "failed to convert IDs column")
		s.Contains(err.Error(), "unsupported primary key type")
	})
}

func TestColumn2IDs(t *testing.T) {
	t.Run("int64_column", func(t *testing.T) {
		col := column.NewColumnInt64("pk", []int64{100, 200, 300})
		ids, err := column2IDs(col)
		assert.NoError(t, err)
		assert.NotNil(t, ids.GetIntId())
		assert.Equal(t, []int64{100, 200, 300}, ids.GetIntId().GetData())
	})

	t.Run("varchar_column", func(t *testing.T) {
		col := column.NewColumnVarChar("pk", []string{"id1", "id2", "id3"})
		ids, err := column2IDs(col)
		assert.NoError(t, err)
		assert.NotNil(t, ids.GetStrId())
		assert.Equal(t, []string{"id1", "id2", "id3"}, ids.GetStrId().GetData())
	})

	t.Run("string_column", func(t *testing.T) {
		col := column.NewColumnString("pk", []string{"str1", "str2"})
		ids, err := column2IDs(col)
		assert.NoError(t, err)
		assert.NotNil(t, ids.GetStrId())
		assert.Equal(t, []string{"str1", "str2"}, ids.GetStrId().GetData())
	})

	t.Run("nil_column_error", func(t *testing.T) {
		_, err := column2IDs(nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot be nil")
	})

	t.Run("unsupported_type_error", func(t *testing.T) {
		col := column.NewColumnFloat("pk", []float32{1.0, 2.0})
		_, err := column2IDs(col)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported primary key type")
	})
}

func TestAnnRequestWithIDs(t *testing.T) {
	t.Run("basic_with_ids", func(t *testing.T) {
		ids := column.NewColumnInt64("pk", []int64{1, 2, 3})
		req := NewAnnRequest("vector_field", 10)
		req.WithIDs(ids)

		searchReq, err := req.searchRequest()
		assert.NoError(t, err)
		assert.Equal(t, int64(3), searchReq.GetNq())
		assert.NotNil(t, searchReq.GetIds())
	})

	t.Run("ids_override_vectors", func(t *testing.T) {
		// When IDs are set, vectors should be ignored
		vectors := []entity.Vector{entity.FloatVector([]float32{0.1, 0.2, 0.3})}
		ids := column.NewColumnInt64("pk", []int64{1, 2})

		req := NewAnnRequest("vector_field", 10, vectors...)
		req.WithIDs(ids)

		searchReq, err := req.searchRequest()
		assert.NoError(t, err)
		// Nq should be based on IDs count, not vectors count
		assert.Equal(t, int64(2), searchReq.GetNq())
		assert.NotNil(t, searchReq.GetIds())
		assert.Nil(t, searchReq.GetPlaceholderGroup())
	})

	t.Run("with_search_params", func(t *testing.T) {
		ids := column.NewColumnInt64("pk", []int64{1, 2, 3})
		req := NewAnnRequest("vector_field", 10).
			WithIDs(ids).
			WithSearchParam("nprobe", "16").
			WithFilter("category == 'A'")

		searchReq, err := req.searchRequest()
		assert.NoError(t, err)
		assert.Equal(t, "category == 'A'", searchReq.GetDsl())

		params := entity.KvPairsMap(searchReq.GetSearchParams())
		assert.Equal(t, "16", params["nprobe"])
	})
}
