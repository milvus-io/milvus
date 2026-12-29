/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package chain

import (
	"math"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMMRFieldOptionsBothAPIs(t *testing.T) {
	paramtable.Init()
	names := []string{"dense", "aux", "sparse"}
	for _, tc := range []struct {
		name string
		fs   map[string]string
		fc   map[string]*schemapb.FunctionParamValue
		want []MMRField
	}{
		{
			name: "equal by default",
			want: []MMRField{{Name: "dense", Weight: 1.0 / 3}, {Name: "aux", Weight: 1.0 / 3}, {Name: "sparse", Weight: 1.0 / 3}},
		},
		{
			name: "shared similarity",
			fs:   map[string]string{"similarity": "cosine", "weights": "[2,1,1]"},
			fc: map[string]*schemapb.FunctionParamValue{
				"similarity": stringParam("cosine"), "weights": arrayParam(intParam(2), intParam(1), doubleParam(1)),
			},
			want: []MMRField{{Name: "dense", Similarity: metric.COSINE, Weight: 0.5}, {Name: "aux", Similarity: metric.COSINE, Weight: 0.25}, {Name: "sparse", Similarity: metric.COSINE, Weight: 0.25}},
		},
		{
			name: "negligible weight rounds to zero before projection",
			fs:   map[string]string{"weights": "[1e-250,0,1e250]", "similarity": "IP"},
			fc: map[string]*schemapb.FunctionParamValue{
				"weights":    arrayParam(doubleParam(1e-250), intParam(0), doubleParam(1e250)),
				"similarity": stringParam("IP"),
			},
			want: []MMRField{{Name: "sparse", Similarity: metric.IP, Weight: 1}},
		},
		{
			name: "zero weight does not shift later metrics",
			fs:   map[string]string{"similarity": `["l2", "cosine", "ip"]`, "weights": "[0.7,0,0.3]"},
			fc: map[string]*schemapb.FunctionParamValue{
				"similarity": arrayParam(stringParam("L2"), stringParam("COSINE"), stringParam("IP")),
				"weights":    arrayParam(doubleParam(.7), intParam(0), doubleParam(.3)),
			},
			want: []MMRField{{Name: "dense", Similarity: metric.L2, Weight: .7}, {Name: "sparse", Similarity: metric.IP, Weight: .3}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fn := mmrFunction(tc.fs, names...)
			op := &OperatorRepr{Type: types.OpTypeMMR, Inputs: names, Params: tc.fc}
			a, err := ParseMMRFunction(fn, 4)
			require.NoError(t, err)
			w, err := PrepareMMRChain(op, 4)
			require.NoError(t, err)
			require.Equal(t, tc.want, a.Fields)
			require.Equal(t, tc.want, op.preparedMMR.Fields)
			require.Equal(t, a.CandidateSize, w)
		})
	}
}

func TestMMRRejectsInvalidFieldOptionsBothAPIs(t *testing.T) {
	paramtable.Init()
	names := []string{"vec", "vec2"}
	for _, tc := range []struct {
		name, key, value string
		typed            *schemapb.FunctionParamValue
	}{
		{"empty", "weights", "[]", arrayParam()},
		{"empty list of metrics", "similarity", "[]", arrayParam()},
		{"length", "weights", "[1]", arrayParam(intParam(1))},
		{"overflowing sum", "weights", "[1e308,1e308]", arrayParam(doubleParam(1e308), doubleParam(1e308))},
		{"negative", "weights", "[-0.1,1]", arrayParam(doubleParam(-.1), intParam(1))},
		{"zero total", "weights", "[0,0]", arrayParam(intParam(0), doubleParam(0))},
		{"scalar", "weights", "0.5", doubleParam(.5)},
		{"strings", "weights", `["1","2"]`, arrayParam(stringParam("1"), stringParam("2"))},
		{"unset", "weights", "[1,null]", arrayParam(intParam(1), nil)},
		{"nan", "weights", "[1,NaN]", arrayParam(intParam(1), doubleParam(math.NaN()))},
		{"infinity", "weights", "[1,1e999]", arrayParam(intParam(1), doubleParam(math.Inf(1)))},
		{"missing metric", "similarity", `["COSINE"]`, arrayParam(stringParam("COSINE"))},
		{"empty metric", "similarity", `["COSINE",""]`, arrayParam(stringParam("COSINE"), stringParam(""))},
		{"invalid metric type", "similarity", `["COSINE",1]`, arrayParam(stringParam("COSINE"), intParam(1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseMMRFunction(mmrFunction(map[string]string{tc.key: tc.value}, names...), 2)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.key)
			_, err = PrepareMMRChain(&OperatorRepr{Type: types.OpTypeMMR, Inputs: names, Params: map[string]*schemapb.FunctionParamValue{tc.key: tc.typed}}, 2)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.key)
		})
	}
	for _, names := range [][]string{nil, {"vec", "vec"}, {"vec", ""}} {
		_, err := ParseMMRFunction(&schemapb.FunctionSchema{InputFieldNames: names}, 2)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		_, err = PrepareMMRChain(&OperatorRepr{Type: types.OpTypeMMR, Inputs: names}, 2)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
}

func TestMMRFieldMetricsIndependentOfRoutes(t *testing.T) {
	paramtable.Init()
	schema := mmrCollSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID: 104, Name: "lexical", DataType: schemapb.DataType_SparseFloatVector,
	}, &schemapb.FieldSchema{
		FieldID: 105, Name: "bits", DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "64"}},
	})
	sp := NewSearchParams(1, 2, 0, -1)
	sp.AnnsFields = []string{"lexical", "vec"}
	metrics := []string{metric.IP, metric.COSINE}
	names := []string{"vec", "vec2", "lexical"}
	weights := []*schemapb.FunctionParamValue{intParam(3), intParam(0), intParam(1)}
	mmr := mmrFunction(map[string]string{"weights": "[3,0,1]"}, names...)
	rrf := &schemapb.FunctionSchema{Type: schemapb.FunctionType_Rerank, Params: []*commonpb.KeyValuePair{
		{Key: "reranker", Value: "rrf"}, {Key: "weights", Value: "[0.2,0.8]"},
	}}
	fs := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{rrf, mmr}}
	fc, err := BuildRerankChain(schema, fs, metrics, sp, memory.DefaultAllocator)
	require.NoError(t, err)
	require.Equal(t, []float64{.2, .8}, fc.operators[0].(*MergeOp).weights)
	cfg := fc.operators[1].(*MMROp).Config()
	require.Empty(t, cfg.RelevanceMetric)
	want := []MMRField{{Name: "vec", Similarity: metric.COSINE, Weight: .75}, {Name: "lexical", Similarity: metric.IP, Weight: .25}}
	require.Equal(t, want, cfg.Fields)
	require.Equal(t, []string{"vec", "lexical", types.ScoreFieldName}, fc.operators[1].Inputs())
	repr := &OperatorRepr{Type: types.OpTypeMMR, Inputs: names, Params: map[string]*schemapb.FunctionParamValue{"weights": arrayParam(weights...)}}
	op, err := NewMMROpFromReprWithContext(repr, types.FunctionBuildContext{Search: &types.SearchRuntimeInfo{
		MetricTypes: metrics,
		ResolveMMRSimilarity: func(name, override string) (string, error) {
			return sp.ResolveMMRSimilarity(schema, metrics, name, override)
		},
	}})
	require.NoError(t, err)
	require.Equal(t, want, op.(*MMROp).Config().Fields)

	// Hamming relevance uses the ANN field dimension even when that field
	// appears after a different vector in the diversity inputs.
	sp.AnnsFields = []string{"bits"}
	fs.Functions = []*schemapb.FunctionSchema{mmrFunction(map[string]string{"similarity": `["COSINE","HAMMING"]`}, "vec", "bits")}
	fc, err = BuildRerankChain(schema, fs, []string{metric.HAMMING}, sp, memory.DefaultAllocator)
	require.NoError(t, err)
	cfg = fc.operators[0].(*MMROp).Config()
	require.Equal(t, "bits", cfg.RelevanceField)
	require.Equal(t, metric.HAMMING, cfg.RelevanceMetric)
	require.False(t, cfg.ScoreDescending)
	fs.Functions = []*schemapb.FunctionSchema{mmrFunction(map[string]string{"similarity": "COSINE"}, "vec", "bits")}
	_, err = BuildRerankChain(schema, fs, []string{metric.HAMMING}, sp, memory.DefaultAllocator)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "bits")
}
