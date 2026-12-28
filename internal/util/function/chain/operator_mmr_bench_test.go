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
	"math/rand"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// BenchmarkMMR includes conversion of one reduced query, greedy selection and
// the post-selection column pruning used by the Proxy.
func BenchmarkMMR(b *testing.B) {
	paramtable.Init()
	const dim = 768
	for _, tc := range []struct {
		name   string
		window int
		limit  int
		unique int
		lambda float64
		fields int
	}{
		{"100x10", 100, 10, 100, 0.5, 1},
		{"1024x100", 1024, 100, 1024, 0.5, 1},
		{"1024x100/duplicates", 1024, 100, 32, 0.5, 1},
		{"1024x100/pure_relevance", 1024, 100, 1024, 1, 1},
		{"100x10/two_fields", 100, 10, 100, 0.5, 2},
		{"1024x100/two_fields", 1024, 100, 1024, 0.5, 2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rng := rand.New(rand.NewSource(42))
			ids := make([]int64, tc.window)
			scores := make([]float32, tc.window)
			for i := range ids {
				ids[i] = int64(i + 1)
				scores[i] = 1 - float32(i)/float32(tc.window)
			}
			data := &schemapb.SearchResultData{
				NumQueries: 1, TopK: int64(tc.window), Topks: []int64{int64(tc.window)},
				Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
				Scores: scores,
			}
			fields := make([]MMRField, tc.fields)
			for f := range fields {
				vectors := make([]float32, tc.window*dim)
				for i := range ids {
					v := vectors[i*dim : (i+1)*dim]
					if i < tc.unique {
						for j := range v {
							v[j] = float32(rng.NormFloat64())
						}
					} else {
						copy(v, vectors[(i%tc.unique)*dim:])
					}
				}
				name := []string{mmrTestField, "vec2"}[f]
				fields[f] = MMRField{Name: name, Similarity: "COSINE", Weight: 1 / float64(tc.fields)}
				data.FieldsData = append(data.FieldsData, &schemapb.FieldData{
					FieldId: int64(102 + f), FieldName: name, Type: schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						Dim:  dim,
						Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectors}},
					}},
				})
			}
			plan := mmrVectorPlan(data)
			op, err := NewMMROp(MMRConfig{
				Fields: fields, Lambda: tc.lambda, CandidateSize: int64(tc.window), SelectCount: int64(tc.limit),
				RelevanceMetric: "COSINE", ScoreDescending: true,
			})
			if err != nil {
				b.Fatal(err)
			}
			fc := NewFuncChainWithAllocator(memory.DefaultAllocator).SetStage(types.StageL2Rerank)
			fc.Add(op)
			opts := ExecuteOptions{EnableColumnPruning: true}
			b.ReportAllocs()
			for b.Loop() {
				df, err := FromSearchResultData(data, memory.DefaultAllocator, plan)
				if err != nil {
					b.Fatal(err)
				}
				out, err := fc.ExecuteWithOptions(context.Background(), opts, df)
				df.Release()
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}
