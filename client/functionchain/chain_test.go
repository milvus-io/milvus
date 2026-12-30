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

package functionchain

import (
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestPythonParity(t *testing.T) {
	chains := map[string]*FunctionChain{
		"rerank": NewFunctionChain(L2Rerank).WithName("fresh_popular").
			Map("freshness", Decay(Col("published_at"), "exp", 1700000000, 86400)).
			Map("$score", NumCombine(Col("$score"), Col("freshness")).WithParam("mode", "weighted").WithParam("weights", []float64{0.7, 0.3})).
			Map("$score", RoundDecimal(Col("$score"), 4)).SortBy(Col("$score"), true, Col("$id")).Limit(10, 2),
		"boost": NewFunctionChain(L0Rerank).
			Map("boost", BoostScore(2.5).WithParam("filter", "category == 1").WithParam("random_score", map[string]any{"field": "id", "seed": int64(42)})).
			Map("$score", NumCombine(Col("$score"), Col("boost")).WithParam("mode", "multiply").WithParam("null_policy", "skip")),
		"grep":     NewFunctionChain(QueryScan).WithName("grep").WithOutputColumns("matches").Grep("content", "-i -e 'timeout'"),
		"rrf":      NewFunctionChain(L2Rerank).Merge("rrf", MergeOptions{Weights: []float64{0.7, 0.3}}),
		"weighted": NewFunctionChain(L2Rerank).Merge("weighted", MergeOptions{Weights: []float64{0.7, 0.3}}),
		"xgboost":  NewFunctionChain(L0Rerank).Map("$score", XGBoost("model", Col("price"), Col("popularity")).WithParam("output", "raw")),
		"model":    NewFunctionChain(L2Rerank).Map("$score", RerankModel(Col("text"), []string{"query"}).WithParam("provider", "voyageai")),
		"literals": NewFunctionChain(PostProcess).Map("out", NewExpr("custom", Col("text"), "literal", true, int64(-12), 1.25, []byte{0, 255}, []any{1, "x"}, map[string]any{"nested": []bool{true, false}})),
	}
	for name, c := range chains {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile("testdata/" + name + ".json")
			require.NoError(t, err)
			expected := &schemapb.FunctionChain{}
			require.NoError(t, protojson.Unmarshal(data, expected))
			actual, err := c.ProtoMessage()
			require.NoError(t, err)
			require.True(t, proto.Equal(expected, actual), "expected %s, got %s", expected, actual)
		})
	}
}

func TestValidation(t *testing.T) {
	tests := map[string]*FunctionChain{
		"stage":        NewFunctionChain(Stage(123)),
		"empty column": NewFunctionChain(L2Rerank).Map("x", NewExpr("custom", Col(""))),
		"map":          NewFunctionChain(L2Rerank).Map("", NewExpr("x")),
		"nil expr":     NewFunctionChain(L2Rerank).Map("x", nil),
		"limit":        NewFunctionChain(L2Rerank).Limit(0),
		"offset":       NewFunctionChain(L2Rerank).Limit(1, -1),
		"sort":         NewFunctionChain(L2Rerank).Sort(""),
		"tie":          NewFunctionChain(L2Rerank).SortBy("x", true, ""),
		"grep stage":   NewFunctionChain(L2Rerank).Grep("text", "x"),
		"output stage": NewFunctionChain(L2Rerank).WithName("x").WithOutputColumns("out"),
		"output name":  NewFunctionChain(QueryScan).WithOutputColumns("out"),
		"duplicate":    NewFunctionChain(QueryScan).WithName("x").WithOutputColumns("out", "out"),
		"reserved":     NewFunctionChain(QueryScan).WithName("x").WithOutputColumns("_original_idx"),
		"nil literal":  NewFunctionChain(L2Rerank).Map("x", NewExpr("x", nil)),
		"overflow":     NewFunctionChain(L2Rerank).Map("x", NewExpr("x", uint64(math.MaxUint64))),
		"object key":   NewFunctionChain(L2Rerank).Map("x", NewExpr("x", map[string]any{"": 1})),
		"unsupported":  NewFunctionChain(L2Rerank).Map("x", NewExpr("x", make(chan int))),
	}
	var nilChain *FunctionChain
	tests["nil chain"] = nilChain
	for name, c := range tests {
		t.Run(name, func(t *testing.T) { _, err := c.ProtoMessage(); require.Error(t, err) })
	}
	cycle := map[string]any{}
	cycle["self"] = cycle
	_, err := NewExpr("x", cycle).ProtoMessage()
	require.Error(t, err)
}

func TestHelperValidation(t *testing.T) {
	for _, e := range []*Expr{NumCombine(Col("a")), NumCombine(Col("a"), Col("b")).WithParam("mode", "weighted"), NumCombine(Col("a"), Col("b")).WithParam("weights", []float64{1, 2}), NumCombine(Col("a"), Col("b")).WithParam("mode", "weighted").WithParam("weights", []bool{true, false}), Decay(Col("x"), "bad", 0, 1), Decay(Col("x"), "exp", true, 1), RoundDecimal(Col("x"), 7), XGBoost("", Col("x")), XGBoost("model"), XGBoost("model", Col("x")).WithParam("output", "bad"), RerankModel(Col("x"), nil), RerankModel(Col("x"), []string{""})} {
		_, err := e.ProtoMessage()
		require.Error(t, err)
	}
}

func TestSerializationSnapshot(t *testing.T) {
	b := []byte{1, 2}
	c := NewFunctionChain(L2Rerank).Map("x", NewExpr("custom", b)).Sort("x").Limit(2)
	p, err := c.ProtoMessage()
	require.NoError(t, err)
	b[0] = 9
	c.Limit(1)
	p.Ops[1].Inputs[0] = "changed"
	require.Equal(t, byte(1), p.Ops[0].Expr.Args[0].GetLiteral().GetBytesValue()[0])
	q, err := c.ProtoMessage()
	require.NoError(t, err)
	require.Equal(t, "x", q.Ops[1].Inputs[0])
	require.Len(t, p.Ops, 3)
	require.Len(t, q.Ops, 4)
	k := 0
	norm := false
	p, err = NewFunctionChain(L2Rerank).Merge("rrf", MergeOptions{K: &k, NormScore: &norm}).ProtoMessage()
	require.NoError(t, err)
	require.Zero(t, p.Ops[0].Params["k"].GetInt64Value())
	require.False(t, p.Ops[0].Params["norm_score"].GetBoolValue())
}

func TestIntegerWeightsNormalizeToDouble(t *testing.T) {
	p, err := NumCombine(Col("a"), Col("b")).WithParam("mode", "weighted").WithParam("weights", []any{1, 2}).ProtoMessage()
	require.NoError(t, err)
	require.IsType(t, &schemapb.FunctionParamValue_DoubleValue{}, p.Params["weights"].GetArrayValue().Values[0].Value)
	require.Equal(t, 2.0, p.Params["weights"].GetArrayValue().Values[1].GetDoubleValue())
}

func TestBoostScoreParameters(t *testing.T) {
	for _, weight := range []float64{0, -2, 2.5, math.MaxFloat32} {
		p, err := BoostScore(weight).ProtoMessage()
		require.NoError(t, err)
		require.Equal(t, "boost_score", p.Name)
		require.Empty(t, p.Args)
		require.Len(t, p.Params, 1)
		require.IsType(t, &schemapb.FunctionParamValue_DoubleValue{}, p.Params["weight"].Value)
		require.Equal(t, weight, p.Params["weight"].GetDoubleValue())
	}
	for _, random := range []map[string]any{{}, {"seed": int64(0)}, {"field": "id"}, {"field": "id", "seed": int64(math.MinInt64)}} {
		p, err := BoostScore(1).WithParam("filter", "id > 0").WithParam("random_score", random).ProtoMessage()
		require.NoError(t, err)
		require.Equal(t, "id > 0", p.Params["filter"].GetStringValue())
		require.Len(t, p.Params["random_score"].GetObjectValue().Fields, len(random))
	}
	p, err := BoostScore(1).WithParam("weight", int64(3)).ProtoMessage()
	require.NoError(t, err)
	require.EqualValues(t, 3, p.Params["weight"].GetInt64Value())
}

func TestBoostScoreValidation(t *testing.T) {
	for name, e := range map[string]*Expr{
		"nan":                   BoostScore(math.NaN()),
		"infinite":              BoostScore(math.Inf(1)),
		"overflow":              BoostScore(math.MaxFloat64),
		"boolean weight":        BoostScore(1).WithParam("weight", true),
		"string weight":         BoostScore(1).WithParam("weight", "2"),
		"filter type":           BoostScore(1).WithParam("filter", 3),
		"random type":           BoostScore(1).WithParam("random_score", []int{1}),
		"random nil":            BoostScore(1).WithParam("random_score", nil),
		"seed type":             BoostScore(1).WithParam("random_score", map[string]any{"seed": 1.5}),
		"seed overflow":         BoostScore(1).WithParam("random_score", map[string]any{"seed": uint64(math.MaxUint64)}),
		"field type":            BoostScore(1).WithParam("random_score", map[string]any{"field": 1}),
		"unknown random option": BoostScore(1).WithParam("random_score", map[string]any{"unknown": 1}),
	} {
		t.Run(name, func(t *testing.T) { _, err := e.ProtoMessage(); require.Error(t, err) })
	}
	e := BoostScore(1)
	e.Args = []any{Col("$seg_offset")}
	_, err := e.ProtoMessage()
	require.ErrorContains(t, err, "does not accept public arguments")
	e.Args = nil
	delete(e.Params, "weight")
	_, err = e.ProtoMessage()
	require.ErrorContains(t, err, "weight")
}

func TestNumCombineMixedArgs(t *testing.T) {
	p, err := NumCombine(2, Col("score"), 0.5).WithParam("mode", "weighted_avg").WithParam("weights", []int{0, 1, 2}).WithParam("null_policy", "skip").ProtoMessage()
	require.NoError(t, err)
	require.Equal(t, int64(2), p.Args[0].GetLiteral().GetInt64Value())
	require.Equal(t, "score", p.Args[1].GetColumn().GetName())
	require.Equal(t, 0.5, p.Args[2].GetLiteral().GetDoubleValue())
	require.Equal(t, 2.0, p.Params["weights"].GetArrayValue().Values[2].GetDoubleValue())

	col := Col("score")
	for _, e := range []*Expr{
		NumCombine(col).WithParam("min_value", 0),
		NumCombine(col).WithParam("max_value", 1.5),
		NumCombine(col, 0).WithParam("mode", "first").WithParam("null_policy", "as_zero"),
		NumCombine(col, 1).WithParam("mode", "weighted").WithParam("weights", []int{-1, 2}),
	} {
		_, err := e.ProtoMessage()
		require.NoError(t, err)
	}
}

func TestNumCombineInvalidParams(t *testing.T) {
	col := Col("score")
	for _, e := range []*Expr{
		NumCombine(1, 2), NumCombine(col, Col("")), NumCombine(col, nil),
		NumCombine(col, "2"), NumCombine(col, true), NumCombine(col, []byte{1}),
		NumCombine(col, uint(1)), NumCombine(col, uint64(math.MaxUint64)), NumCombine(col, Stage(1)),
		NumCombine(col, math.NaN()), NumCombine(col, math.Inf(1)),
		NumCombine(col, 1).WithParam("mode", "unknown"),
		NumCombine(col, 1).WithParam("null_policy", "unknown"),
		NumCombine(col).WithParam("min_value", nil),
		NumCombine(col).WithParam("max_value", math.Inf(1)),
		NumCombine(col).WithParam("min_value", 2).WithParam("max_value", 1),
		NumCombine(col, 1).WithParam("mode", "weighted_avg"),
		NumCombine(col, 1).WithParam("mode", "weighted_avg").WithParam("weights", []int{1}),
		NumCombine(col, 1).WithParam("mode", "weighted_avg").WithParam("weights", []int{1, -1}),
		NumCombine(col, 1).WithParam("mode", "weighted").WithParam("weights", []float64{1, math.NaN()}),
	} {
		_, err := e.ProtoMessage()
		require.Error(t, err, "%v", e)
	}
}
