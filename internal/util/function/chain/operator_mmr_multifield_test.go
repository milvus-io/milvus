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

package chain

import (
	"context"
	"math"
	"math/bits"
	"math/rand"
	"sort"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func mmrMultiFrame(t *testing.T, alloc memory.Allocator, scores []float32, topks []int64, fields ...*schemapb.FieldData) *DataFrame {
	t.Helper()
	ids := make([]int64, len(scores))
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	data := &schemapb.SearchResultData{
		NumQueries: int64(len(topks)), TopK: topks[0], Topks: topks, Scores: scores,
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
		FieldsData: fields,
	}
	frame, err := FromSearchResultData(data, alloc, mmrVectorPlan(data))
	require.NoError(t, err)
	return frame
}

func mmrBitsField(id int64, name string, values []byte) *schemapb.FieldData {
	return &schemapb.FieldData{
		Type: schemapb.DataType_BinaryVector, FieldName: name, FieldId: id,
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 8, Data: &schemapb.VectorField_BinaryVector{BinaryVector: values},
		}},
	}
}

func TestMMRMultiFieldPairBeforeMax(t *testing.T) {
	paramtable.Init()
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	df := mmrMultiFrame(t, alloc, []float32{1, 0.9, 0.8, 0.7}, []int64{4},
		mmrBitsField(102, "a", []byte{0, 255, 0, 15}),
		mmrBitsField(103, "b", []byte{0, 255, 255, 15}))
	defer df.Release()

	// Rows 1 and 2 are opposites. Row 3 matches row 1 on a and row 2 on b.
	// The maximum over weighted pairs is 0.5, not 1.0. Row 4 also has 0.5
	// similarity to both, so relevance breaks the tie for equal weights.
	for _, tc := range []struct {
		weight float64
		want   []int64
	}{
		{0.5, []int64{1, 2, 3, 4}},
		{0.8, []int64{1, 2, 4, 3}},
	} {
		out := runMMR(t, alloc, MMRConfig{
			Fields: []MMRField{
				{Name: "a", Similarity: "HAMMING", Weight: tc.weight},
				{Name: "b", Similarity: "HAMMING", Weight: 1 - tc.weight},
			},
			Lambda: 0.1, CandidateSize: 4, ScoreDescending: true,
		}, df)
		got := mmrIDs(t, out)[0]
		out.Release()
		require.Equal(t, tc.want, got)
	}
}

func TestMMRMultiFieldEmptyListsKeepOtherWeights(t *testing.T) {
	paramtable.Init()
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	lists := &schemapb.FieldData{
		Type: schemapb.DataType_ArrayOfVector, FieldId: 102, FieldName: "lists",
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 2, Data: &schemapb.VectorField_VectorArray{VectorArray: &schemapb.VectorArray{
				Dim: 2, ElementType: schemapb.DataType_FloatVector,
				Data: []*schemapb.VectorField{{}, {}, {}},
			}},
		}},
	}
	df := mmrMultiFrame(t, alloc, []float32{1, 0.8, 0}, []int64{3}, lists, mmrBitsField(103, "bits", []byte{0, 0, 255}))
	defer df.Release()
	for _, tc := range []struct {
		lambda float64
		want   []int64
	}{
		{0, []int64{1, 3, 2}},   // Nonempty field still diversifies.
		{0.5, []int64{1, 2, 3}}, // Its weight stays 0.25, even when lists are empty.
	} {
		out := runMMR(t, alloc, MMRConfig{
			Fields: []MMRField{
				{Name: "lists", Similarity: "MAX_SIM", Weight: 0.75},
				{Name: "bits", Similarity: "HAMMING", Weight: 0.25},
			},
			Lambda: tc.lambda, CandidateSize: 3, ScoreDescending: true, MaxSimilarityOps: 24,
		}, df)
		got := mmrIDs(t, out)[0]
		out.Release()
		require.Equal(t, tc.want, got)
	}
}

// Recompute every selected pair every round, without sharing the operator's
// normalization, pruning or progress state.
func referenceMultiMMR(scores []float32, dense [][2]float32, valid []bool, codes []byte, lambda float64, w int) []int64 {
	order := make([]int, len(scores))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return scores[order[i]] < scores[order[j]] })
	order = order[:w]
	var chosen []int
	var ids []int64
	for len(order) > 0 {
		best, bestScore := 0, math.Inf(-1)
		for pos, i := range order {
			var redundancy float64
			for _, j := range chosen {
				hamming := bits.OnesCount8(codes[i] ^ codes[j])
				pair := 0.75 * (1 - float64(hamming)/8)
				if valid[i] && valid[j] {
					dot := dense[i][0]*dense[j][0] + dense[i][1]*dense[j][1]
					pair += 0.25 * (0.5 + math.Atan(float64(dot))/math.Pi)
				}
				redundancy = max(redundancy, pair)
			}
			score := lambda*(1-float64(scores[i])/8) - (1-lambda)*redundancy
			if score > bestScore {
				best, bestScore = pos, score
			}
		}
		chosen = append(chosen, order[best])
		ids = append(ids, int64(order[best]+1))
		order = append(order[:best], order[best+1:]...)
	}
	return ids
}

func TestMMRMultiFieldMatchesReference(t *testing.T) {
	paramtable.Init()
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	rng := rand.New(rand.NewSource(490))
	const n, w = 40, 27
	for seed := range 8 {
		scores := make([]float32, n)
		codes := make([]byte, n)
		dense := make([][2]float32, n)
		valid := make([]bool, n)
		var compact []float32
		for i := range scores {
			scores[i] = float32(rng.Intn(9))
			codes[i] = byte(rng.Intn(256))
			valid[i] = rng.Intn(4) != 0
			if valid[i] {
				dense[i] = [2]float32{float32(rng.Intn(5) - 2), float32(rng.Intn(5) - 2)}
				compact = append(compact, dense[i][:]...)
			}
		}
		field := &schemapb.FieldData{
			Type: schemapb.DataType_FloatVector, FieldId: 102, FieldName: "dense", ValidData: valid,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: compact}},
			}},
		}
		df := mmrMultiFrame(t, alloc, scores, []int64{n}, mmrBitsField(103, "bits", codes), field)
		for _, lambda := range []float64{0, 0.3, 0.5, 0.9, 1} {
			want := referenceMultiMMR(scores, dense, valid, codes, lambda, w)
			for _, k := range []int64{1, 7, w} {
				out := runMMR(t, alloc, MMRConfig{
					Fields: []MMRField{
						{Name: "dense", Similarity: "IP", Weight: 0.25},
						{Name: "bits", Similarity: "HAMMING", Weight: 0.75},
					},
					Lambda: lambda, CandidateSize: w, SelectCount: k,
					RelevanceMetric: "HAMMING", RelevanceField: "bits",
				}, df)
				got := mmrIDs(t, out)[0]
				out.Release()
				require.Equal(t, want[:k], got, "trial %d, lambda %g, k %d", seed, lambda, k)
			}
		}
		df.Release()
	}
}

func TestMMRMultiFieldPairAllocations(t *testing.T) {
	ctx := context.Background()
	cols := mmrColumns{fields: []mmrColumn{
		{
			weight: 0.5, sim: &mmrSimilarity{dataType: schemapb.DataType_FloatVector, kind: mmrCosine, dim: 2},
			candidates: []mmrVector{{dense: []float32{1, 0}}, {dense: []float32{0, 1}}},
		},
		{
			weight: 0.5, sim: &mmrSimilarity{dataType: schemapb.DataType_BinaryVector, kind: mmrHamming, dim: 8},
			candidates: []mmrVector{{bin: []byte{0}}, {bin: []byte{255}}},
		},
	}}
	var got float64
	var err error
	allocs := testing.AllocsPerRun(100, func() { got, err = cols.similarity(ctx, 0, 1) })
	require.NoError(t, err)
	require.Equal(t, 0.25, got)
	require.Zero(t, allocs)
}
