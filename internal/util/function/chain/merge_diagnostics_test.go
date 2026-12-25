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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/milvus-io/milvus/internal/util/function/chain/types"
)

func TestFusionChunkCounts(t *testing.T) {
	a, b, c, d := candidateKey{intID: 1}, candidateKey{intID: 2}, candidateKey{intID: 3}, candidateKey{intID: 4}
	e0, e1 := candidateKey{intID: 1, hasElement: true}, candidateKey{intID: 1, hasElement: true, elementIndex: 1}
	s := candidateKey{kind: candidateIDString, stringID: "1"}
	for _, tc := range []struct {
		name   string
		inputs [][]candidateKey
		unique int
		shared int64
	}{
		{"overlap", [][]candidateKey{{a, b, c}, {b, c, d}}, 4, 2},
		{"duplicates", [][]candidateKey{{a, a, b}, {b, b, c}, {b, d}}, 4, 1},
		{"empty", [][]candidateKey{{}, {}, {}}, 0, 0},
		{"one_branch", [][]candidateKey{{a, a, b}}, 2, 0},
		{"element_identity", [][]candidateKey{{e0, e1}, {e1, a}}, 3, 1},
		{"id_type", [][]candidateKey{{a}, {s}}, 2, 0},
		{"three_branches", [][]candidateKey{{a}, {a}, {a}}, 1, 1},
		{"empty_branch", [][]candidateKey{{a}, {}, {a}}, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counts := fusionChunkCounts{seen: make(map[candidateKey]fusionCandidateState)}
			for i, keys := range tc.inputs {
				for _, key := range keys {
					counts.observe(key, i)
				}
			}
			require.Len(t, counts.seen, tc.unique)
			require.Equal(t, tc.shared, counts.shared)
		})
	}
}

func (s *MergeHelperTestSuite) TestMergeDiagnostics() {
	first := s.createDF([]int64{1, 1, 2, 1}, []float32{1, 0.9, 0.8, 1}, []int64{3, 1})
	defer first.Release()
	second := s.createDF([]int64{2, 3, 1}, []float32{1, 0.9, 1}, []int64{2, 1})
	defer second.Release()
	inputs := []*DataFrame{first, second}

	for _, strategy := range []MergeStrategy{MergeStrategyRRF, MergeStrategyWeighted} {
		for _, enabled := range []bool{false, true} {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder), sdktrace.WithSampler(sdktrace.AlwaysSample()))
			ctx, span := provider.Tracer("test").Start(context.Background(), "merge")
			op := NewMergeOp(strategy, WithWeights([]float64{0.5, 0.5}), WithMergeDiagnostics(enabled))
			out, err := op.ExecuteMulti(types.NewFuncContextWithContext(ctx, s.pool), inputs)
			s.Require().NoError(err)
			baseline, err := NewMergeOp(strategy, WithWeights([]float64{0.5, 0.5})).ExecuteMulti(types.NewFuncContext(s.pool), inputs)
			s.Require().NoError(err)
			got, err := ToSearchResultData(out)
			out.Release()
			s.Require().NoError(err)
			want, err := ToSearchResultData(baseline)
			baseline.Release()
			s.Require().NoError(err)
			s.Equal(want.GetIds(), got.GetIds())
			s.Equal(want.GetScores(), got.GetScores())
			s.Equal(want.GetTopks(), got.GetTopks())

			span.End()
			events := recorder.Ended()[0].Events()
			if !enabled {
				s.Empty(events)
				continue
			}
			s.Require().Len(events, 1)
			s.Equal("function_chain.merge.diagnostics", events[0].Name)
			attrs := make(map[attribute.Key]attribute.Value)
			for _, kv := range events[0].Attributes {
				attrs[kv.Key] = kv.Value
			}
			s.Len(attrs, 7)
			s.Equal([]int64{4, 3}, attrs["merge.input_rows"].AsInt64Slice())
			s.Equal(int64(4), attrs["merge.unique_candidates"].AsInt64())
			s.Equal(int64(2), attrs["merge.shared_candidates"].AsInt64())
			s.Equal(int64(2), attrs["merge.single_input_candidates"].AsInt64())
			s.Equal(int64(2), attrs["merge.query_chunks"].AsInt64())
			s.GreaterOrEqual(attrs["merge.elapsed_ns"].AsInt64(), int64(0))
			s.Equal(string(strategy), attrs["merge.strategy"].AsString())
		}
	}
}

func (s *MergeHelperTestSuite) TestMergeDiagnosticsWithoutSpan() {
	first := s.createDF([]int64{1, 2}, []float32{1, 0.9}, []int64{2})
	defer first.Release()
	op := NewMergeOp(MergeStrategyRRF, WithMergeDiagnostics(true))
	out, err := op.ExecuteMulti(types.NewFuncContext(s.pool), []*DataFrame{first})
	s.Require().NoError(err)
	defer out.Release()
	result, err := ToSearchResultData(out)
	s.Require().NoError(err)
	s.Equal([]int64{1, 2}, result.GetIds().GetIntId().GetData())
}
