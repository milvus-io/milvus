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
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type SortOpTestSuite struct {
	suite.Suite
	pool *memory.CheckedAllocator
}

func (s *SortOpTestSuite) SetupTest() {
	s.pool = memory.NewCheckedAllocator(memory.NewGoAllocator())
}

func (s *SortOpTestSuite) TearDownTest() {
	s.pool.AssertSize(s.T(), 0)
}

func TestSortOpTestSuite(t *testing.T) {
	suite.Run(t, new(SortOpTestSuite))
}

func (s *SortOpTestSuite) TestSpecialFloatOrdering() {
	for _, dataType := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64} {
		for _, withNull := range []bool{false, true} {
			for _, desc := range []bool{false, true} {
				for _, tieBreak := range []string{"", types.IDFieldName} {
					s.Run(fmt.Sprintf("%s/null=%t/desc=%t/tie=%s", dataType.Name(), withNull, desc, tieBreak), func() {
						ids := []int64{9, 3, 1, 4, 5, 6}
						values := []float64{math.NaN(), 3, math.NaN(), 1, math.Inf(1), math.Inf(-1)}
						valid := []bool{true, true, true, true, true, true}
						if withNull {
							ids = append(ids, 7, 2)
							values = append(values, 0, 0)
							valid = append(valid, false, false)
						}
						ib := array.NewInt64Builder(s.pool)
						ib.AppendValues(ids, nil)
						idArray := ib.NewArray()
						ib.Release()
						sb := array.NewBuilder(s.pool, dataType)
						switch b := sb.(type) {
						case *array.Float32Builder:
							for i, v := range values {
								if valid[i] {
									b.Append(float32(v))
								} else {
									b.AppendNull()
								}
							}
						case *array.Float64Builder:
							b.AppendValues(values, valid)
						}
						scoreArray := sb.NewArray()
						sb.Release()
						builder := NewDataFrameBuilder().SetChunkSizes([]int64{int64(len(ids))})
						s.Require().NoError(builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idArray}))
						s.Require().NoError(builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreArray}))
						df := builder.Build()
						defer df.Release()
						ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
						result, err := ExecuteOperator(ctx, df, newSortOp(types.ScoreFieldName, desc, tieBreak))
						s.Require().NoError(err)
						defer result.Release()
						want := []int64{6, 4, 3, 5}
						nanIDs := []int64{9, 1}
						if tieBreak != "" {
							nanIDs = []int64{1, 9}
						}
						finiteOffset := int64(1)
						if desc {
							want = append(nanIDs, 5, 3, 4, 6)
							finiteOffset = 3
						} else {
							want = append(want, nanIDs...)
						}
						if withNull {
							if tieBreak != "" {
								want = append(want, 2, 7)
							} else {
								want = append(want, 7, 2)
							}
						}
						s.Equal(want, result.Column(types.IDFieldName).Chunk(0).(*array.Int64).Int64Values())
						if dataType.ID() == arrow.FLOAT32 {
							// Export only finite candidates; nonfinite final scores stay invalid.
							limited, err := ExecuteOperator(ctx, result, NewLimitOp(2, finiteOffset))
							s.Require().NoError(err)
							defer limited.Release()
							exported, err := ToSearchResultData(limited)
							s.Require().NoError(err)
							s.Equal(want[finiteOffset:finiteOffset+2], exported.Ids.GetIntId().Data)
						}
					})
				}
			}
		}
	}
}

// createSortTestDF creates a simple DataFrame with $id, $score columns and the given chunk sizes.
func (s *SortOpTestSuite) createSortTestDF(ids []int64, scores []float64, chunkSizes []int64) *DataFrame {
	builder := NewDataFrameBuilder()

	builder.SetChunkSizes(chunkSizes)

	offset := 0
	idChunks := make([]arrow.Array, len(chunkSizes))
	scoreChunks := make([]arrow.Array, len(chunkSizes))
	for i, size := range chunkSizes {
		idBuilder := array.NewInt64Builder(s.pool)
		scoreBuilder := array.NewFloat64Builder(s.pool)
		for j := 0; j < int(size); j++ {
			idBuilder.Append(ids[offset+j])
			scoreBuilder.Append(scores[offset+j])
		}
		idChunks[i] = idBuilder.NewArray()
		idBuilder.Release()
		scoreChunks[i] = scoreBuilder.NewArray()
		scoreBuilder.Release()
		offset += int(size)
	}

	err := builder.AddColumnFromChunks(types.IDFieldName, idChunks)
	s.Require().NoError(err)
	err = builder.AddColumnFromChunks(types.ScoreFieldName, scoreChunks)
	s.Require().NoError(err)

	return builder.Build()
}

func (s *SortOpTestSuite) TestSortDescending() {
	df := s.createSortTestDF(
		[]int64{1, 2, 3, 4},
		[]float64{0.1, 0.9, 0.5, 0.3},
		[]int64{4},
	)
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	s.Equal(int64(4), result.NumRows())
	scoreCol := result.Column(types.ScoreFieldName)
	scores := scoreCol.Chunk(0).(*array.Float64)
	// Should be sorted descending: 0.9, 0.5, 0.3, 0.1
	s.InDelta(0.9, scores.Value(0), 1e-9)
	s.InDelta(0.5, scores.Value(1), 1e-9)
	s.InDelta(0.3, scores.Value(2), 1e-9)
	s.InDelta(0.1, scores.Value(3), 1e-9)
}

func (s *SortOpTestSuite) TestSortAscending() {
	df := s.createSortTestDF(
		[]int64{1, 2, 3, 4},
		[]float64{0.9, 0.1, 0.5, 0.3},
		[]int64{4},
	)
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, false, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	scoreCol := result.Column(types.ScoreFieldName)
	scores := scoreCol.Chunk(0).(*array.Float64)
	// Should be sorted ascending: 0.1, 0.3, 0.5, 0.9
	s.InDelta(0.1, scores.Value(0), 1e-9)
	s.InDelta(0.3, scores.Value(1), 1e-9)
	s.InDelta(0.5, scores.Value(2), 1e-9)
	s.InDelta(0.9, scores.Value(3), 1e-9)
}

func (s *SortOpTestSuite) TestSortWithAllNullScores() {
	builder := NewDataFrameBuilder()
	builder.SetChunkSizes([]int64{3})

	idBuilder := array.NewInt64Builder(s.pool)
	idBuilder.AppendValues([]int64{1, 2, 3}, nil)
	idChunk := idBuilder.NewArray()
	idBuilder.Release()

	scoreBuilder := array.NewFloat64Builder(s.pool)
	scoreBuilder.AppendNull()
	scoreBuilder.AppendNull()
	scoreBuilder.AppendNull()
	scoreChunk := scoreBuilder.NewArray()
	scoreBuilder.Release()

	err := builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idChunk})
	s.Require().NoError(err)
	err = builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreChunk})
	s.Require().NoError(err)

	df := builder.Build()
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	// All nulls - should still have 3 rows and not panic
	s.Equal(int64(3), result.NumRows())
	scoreCol := result.Column(types.ScoreFieldName)
	scores := scoreCol.Chunk(0)
	for i := 0; i < 3; i++ {
		s.True(scores.IsNull(i))
	}
}

func (s *SortOpTestSuite) TestSortNullsLastDescending() {
	// Scores: null, 0.9, null, 0.1, 0.5  IDs: 1, 2, 3, 4, 5
	// DESC: non-null descending first, then nulls at the end
	// Expected: 0.9(2), 0.5(5), 0.1(4), null(1), null(3)
	builder := NewDataFrameBuilder()
	builder.SetChunkSizes([]int64{5})

	idBuilder := array.NewInt64Builder(s.pool)
	idBuilder.AppendValues([]int64{1, 2, 3, 4, 5}, nil)
	idChunk := idBuilder.NewArray()
	idBuilder.Release()

	scoreBuilder := array.NewFloat64Builder(s.pool)
	scoreBuilder.AppendNull()
	scoreBuilder.Append(0.9)
	scoreBuilder.AppendNull()
	scoreBuilder.Append(0.1)
	scoreBuilder.Append(0.5)
	scoreChunk := scoreBuilder.NewArray()
	scoreBuilder.Release()

	err := builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idChunk})
	s.Require().NoError(err)
	err = builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreChunk})
	s.Require().NoError(err)

	df := builder.Build()
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float64)
	s.InDelta(0.9, scores.Value(0), 1e-9)
	s.InDelta(0.5, scores.Value(1), 1e-9)
	s.InDelta(0.1, scores.Value(2), 1e-9)
	s.True(scores.IsNull(3))
	s.True(scores.IsNull(4))
}

func (s *SortOpTestSuite) TestSortNullsLastAscending() {
	// Scores: null, 0.9, null, 0.1, 0.5  IDs: 1, 2, 3, 4, 5
	// ASC: non-null ascending first, then nulls at the end
	// Expected: 0.1(4), 0.5(5), 0.9(2), null(1), null(3)
	builder := NewDataFrameBuilder()
	builder.SetChunkSizes([]int64{5})

	idBuilder := array.NewInt64Builder(s.pool)
	idBuilder.AppendValues([]int64{1, 2, 3, 4, 5}, nil)
	idChunk := idBuilder.NewArray()
	idBuilder.Release()

	scoreBuilder := array.NewFloat64Builder(s.pool)
	scoreBuilder.AppendNull()
	scoreBuilder.Append(0.9)
	scoreBuilder.AppendNull()
	scoreBuilder.Append(0.1)
	scoreBuilder.Append(0.5)
	scoreChunk := scoreBuilder.NewArray()
	scoreBuilder.Release()

	err := builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idChunk})
	s.Require().NoError(err)
	err = builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreChunk})
	s.Require().NoError(err)

	df := builder.Build()
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, false, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float64)
	s.InDelta(0.1, scores.Value(0), 1e-9)
	s.InDelta(0.5, scores.Value(1), 1e-9)
	s.InDelta(0.9, scores.Value(2), 1e-9)
	s.True(scores.IsNull(3))
	s.True(scores.IsNull(4))
}

func (s *SortOpTestSuite) TestSortMultiChunkIndependent() {
	// Two chunks (two queries), each sorted independently
	df := s.createSortTestDF(
		[]int64{1, 2, 3, 4, 5, 6},
		[]float64{0.1, 0.9, 0.5, 0.8, 0.2, 0.6},
		[]int64{3, 3},
	)
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	// Chunk 0 sorted desc: 0.9, 0.5, 0.1
	scores0 := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float64)
	s.InDelta(0.9, scores0.Value(0), 1e-9)
	s.InDelta(0.5, scores0.Value(1), 1e-9)
	s.InDelta(0.1, scores0.Value(2), 1e-9)

	// Chunk 1 sorted desc: 0.8, 0.6, 0.2
	scores1 := result.Column(types.ScoreFieldName).Chunk(1).(*array.Float64)
	s.InDelta(0.8, scores1.Value(0), 1e-9)
	s.InDelta(0.6, scores1.Value(1), 1e-9)
	s.InDelta(0.2, scores1.Value(2), 1e-9)
}

func (s *SortOpTestSuite) TestSortColumnNotFound() {
	df := s.createSortTestDF([]int64{1}, []float64{0.5}, []int64{1})
	defer df.Release()

	op := newSortOp("nonexistent", true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	_, err := ExecuteOperator(ctx, df, op)
	s.Error(err)
	s.Contains(err.Error(), "not found")
}

func (s *SortOpTestSuite) TestSortEmptyChunk() {
	builder := NewDataFrameBuilder()
	builder.SetChunkSizes([]int64{0})

	idBuilder := array.NewInt64Builder(s.pool)
	idChunk := idBuilder.NewArray()
	idBuilder.Release()

	scoreBuilder := array.NewFloat64Builder(s.pool)
	scoreChunk := scoreBuilder.NewArray()
	scoreBuilder.Release()

	err := builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idChunk})
	s.Require().NoError(err)
	err = builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreChunk})
	s.Require().NoError(err)

	df := builder.Build()
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	s.Equal(int64(0), result.NumRows())
}

func (s *SortOpTestSuite) TestSortInputsIncludeTieBreak() {
	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	s.Equal([]string{types.ScoreFieldName, types.IDFieldName}, op.Inputs())
	s.Empty(op.Outputs())
}

func (s *SortOpTestSuite) TestSortFromReprUsesInputsAndDefaultsTieBreak() {
	op, err := NewSortOpFromRepr(&OperatorRepr{
		Inputs: []string{types.ScoreFieldName},
		Params: map[string]*schemapb.FunctionParamValue{
			"desc": {Value: &schemapb.FunctionParamValue_BoolValue{BoolValue: true}},
		},
	})
	s.Require().NoError(err)
	s.Equal([]string{types.ScoreFieldName, types.IDFieldName}, op.Inputs())
	s.Equal("Sort($score DESC, $id ASC)", op.String())

	op, err = NewSortOpFromRepr(&OperatorRepr{
		Inputs: []string{types.ScoreFieldName, "tie"},
	})
	s.Require().NoError(err)
	s.Equal([]string{types.ScoreFieldName, "tie"}, op.Inputs())
	s.Equal("Sort($score ASC, tie ASC)", op.String())
}

func (s *SortOpTestSuite) TestSortFromReprRejectsInvalidInputs() {
	_, err := NewSortOpFromRepr(&OperatorRepr{})
	s.Require().Error(err)
	s.Contains(err.Error(), "column is required")

	_, err = NewSortOpFromRepr(&OperatorRepr{Inputs: []string{"score", "tie", "extra"}})
	s.Require().Error(err)
	s.Contains(err.Error(), "expects at most 2 input columns")
}

func (s *SortOpTestSuite) TestSortTieBreakByID() {
	// All scores are equal (0.5), IDs are 5, 3, 1, 4, 2
	// After sort descending by score with tie-break by $id ascending:
	// expected order by ID: 1, 2, 3, 4, 5
	df := s.createSortTestDF(
		[]int64{5, 3, 1, 4, 2},
		[]float64{0.5, 0.5, 0.5, 0.5, 0.5},
		[]int64{5},
	)
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	idCol := result.Column(types.IDFieldName)
	ids := idCol.Chunk(0).(*array.Int64)
	s.Equal(int64(1), ids.Value(0))
	s.Equal(int64(2), ids.Value(1))
	s.Equal(int64(3), ids.Value(2))
	s.Equal(int64(4), ids.Value(3))
	s.Equal(int64(5), ids.Value(4))
}

func (s *SortOpTestSuite) TestSortTieBreakNullsLast() {
	builder := NewDataFrameBuilder().SetChunkSizes([]int64{7})
	addColumn := func(name string, values []int64, valid []bool) {
		b := array.NewInt64Builder(s.pool)
		defer b.Release()
		b.AppendValues(values, valid)
		s.Require().NoError(builder.AddColumnFromChunks(name, []arrow.Array{b.NewArray()}))
	}
	addColumn(types.IDFieldName, []int64{1, 2, 3, 4, 5, 6, 7}, nil)
	addColumn("price", []int64{10, 10, 10, 20, 20, 0, 0}, []bool{true, true, true, true, true, false, false})
	addColumn("discount", []int64{0, 2, 0, 3, 1, 0, 4}, []bool{false, true, false, true, true, false, true})
	df := builder.Build()
	defer df.Release()

	// Ties use ascending discounts with nulls last, even when both prices are null.
	for _, tc := range []struct {
		desc bool
		want []int64
	}{
		{false, []int64{2, 1, 3, 5, 4, 7, 6}},
		{true, []int64{5, 4, 2, 1, 3, 7, 6}},
	} {
		s.Run(fmt.Sprintf("desc=%t", tc.desc), func() {
			ctx := types.NewFuncContextFull(context.TODO(), s.pool, "post_process")
			result, err := ExecuteOperator(ctx, df, newSortOp("price", tc.desc, "discount"))
			s.Require().NoError(err)
			defer result.Release()
			s.Equal(tc.want, result.Column(types.IDFieldName).Chunk(0).(*array.Int64).Int64Values())
		})
	}
}

func (s *SortOpTestSuite) TestSortTieBreakPartialTies() {
	// Scores: 0.9, 0.5, 0.5, 0.5, 0.1 with IDs: 10, 30, 20, 40, 50
	// Expected: ID 10 (0.9), then 20, 30, 40 (0.5 sorted by ID asc), then 50 (0.1)
	df := s.createSortTestDF(
		[]int64{10, 30, 20, 40, 50},
		[]float64{0.9, 0.5, 0.5, 0.5, 0.1},
		[]int64{5},
	)
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	idCol := result.Column(types.IDFieldName)
	ids := idCol.Chunk(0).(*array.Int64)
	s.Equal(int64(10), ids.Value(0)) // score 0.9
	s.Equal(int64(20), ids.Value(1)) // score 0.5, smallest ID
	s.Equal(int64(30), ids.Value(2)) // score 0.5
	s.Equal(int64(40), ids.Value(3)) // score 0.5
	s.Equal(int64(50), ids.Value(4)) // score 0.1
}

func (s *SortOpTestSuite) TestSortFastPathFloat32DescWithInt64TieBreak() {
	builder := NewDataFrameBuilder()
	builder.SetChunkSizes([]int64{4})

	idBuilder := array.NewInt64Builder(s.pool)
	idBuilder.AppendValues([]int64{3, 2, 1, 4}, nil)
	idChunk := idBuilder.NewArray()
	idBuilder.Release()

	scoreBuilder := array.NewFloat32Builder(s.pool)
	scoreBuilder.AppendValues([]float32{0.5, 0.9, 0.5, 0.7}, nil)
	scoreChunk := scoreBuilder.NewArray()
	scoreBuilder.Release()

	s.Require().NoError(builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idChunk}))
	s.Require().NoError(builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreChunk}))
	df := builder.Build()
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, types.IDFieldName)
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	ids := result.Column(types.IDFieldName).Chunk(0).(*array.Int64)
	s.Equal(int64(2), ids.Value(0))
	s.Equal(int64(4), ids.Value(1))
	s.Equal(int64(1), ids.Value(2))
	s.Equal(int64(3), ids.Value(3))
}

func (s *SortOpTestSuite) TestSortIgnoresNonComparableTieBreakAndStringHelpers() {
	builder := NewDataFrameBuilder()
	builder.SetChunkSizes([]int64{3})

	idBuilder := array.NewInt64Builder(s.pool)
	idBuilder.AppendValues([]int64{3, 2, 1}, nil)
	idChunk := idBuilder.NewArray()
	idBuilder.Release()

	scoreBuilder := array.NewFloat64Builder(s.pool)
	scoreBuilder.AppendValues([]float64{0.5, 0.5, 0.5}, nil)
	scoreChunk := scoreBuilder.NewArray()
	scoreBuilder.Release()

	boolBuilder := array.NewBooleanBuilder(s.pool)
	boolBuilder.AppendValues([]bool{true, false, true}, nil)
	boolChunk := boolBuilder.NewArray()
	boolBuilder.Release()

	s.Require().NoError(builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idChunk}))
	s.Require().NoError(builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreChunk}))
	s.Require().NoError(builder.AddColumnFromChunks("bool_tie", []arrow.Array{boolChunk}))
	df := builder.Build()
	defer df.Release()

	op := newSortOp(types.ScoreFieldName, true, "bool_tie")
	s.Equal("Sort($score DESC, bool_tie ASC)", op.String())
	ctx := types.NewFuncContextFull(context.TODO(), s.pool, "rerank")
	result, err := ExecuteOperator(ctx, df, op)
	s.Require().NoError(err)
	defer result.Release()

	ids := result.Column(types.IDFieldName).Chunk(0).(*array.Int64)
	s.Equal(int64(3), ids.Value(0))
	s.Equal(int64(2), ids.Value(1))
	s.Equal(int64(1), ids.Value(2))

	emptyOp := &SortOp{}
	s.Empty(emptyOp.Column())

	// A user can select a Bool column (including a projected JSON path), but
	// sorting it must fail as an input error, including after a wire round trip.
	_, err = NewFuncChainWithAllocator(s.pool).
		SetStage(types.StageL1Rerank).
		Sort("bool_tie", false, types.IDFieldName).
		Execute(df)
	s.Require().ErrorIs(err, merr.ErrParameterInvalid)
	s.Equal(merr.InputError, merr.GetErrorType(merr.Error(merr.Status(err))))
	s.False(merr.Status(err).GetRetriable())
}

func TestSortOpScalarFloatingTotalOrder(t *testing.T) {
	ids := []int64{91, 8, 5, 3, 90, 4, 6, 2, 10, 9}
	floatValues := []float32{math.Float32frombits(0x7fc00001), float32(math.Inf(1)), 0, float32(math.Inf(-1)), math.Float32frombits(0xffc00002), math.Float32frombits(0x80000000), 1, -1, 0, 0}
	doubleValues := []float64{math.Float64frombits(0x7ff8000000000001), math.Inf(1), 0, math.Inf(-1), math.Float64frombits(0xfff8000000000002), math.Copysign(0, -1), 1, -1, 0, 0}
	// Equal ranks encode the expected equality classes without depending on
	// either comparator implementation: all NaNs tie, as do signed zeros.
	ranks := []int{5, 4, 2, 0, 5, 2, 3, 1}
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		for _, desc := range []bool{false, true} {
			for _, nullable := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/desc=%t/nullable=%t", dataType, desc, nullable), func(t *testing.T) {
					pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
					defer pool.AssertSize(t, 0)
					n := 8
					var valid []bool
					if nullable {
						n = 10
						valid = []bool{true, true, true, true, true, true, true, true, false, false}
					}
					var values arrow.Array
					if dataType == schemapb.DataType_Float {
						b := array.NewFloat32Builder(pool)
						b.AppendValues(floatValues[:n], valid)
						values = b.NewArray()
						b.Release()
					} else {
						b := array.NewFloat64Builder(pool)
						b.AppendValues(doubleValues[:n], valid)
						values = b.NewArray()
						b.Release()
					}
					idBuilder := array.NewInt64Builder(pool)
					idBuilder.AppendValues(ids[:n], nil)
					idArray := idBuilder.NewArray()
					idBuilder.Release()
					builder := NewDataFrameBuilder()
					defer builder.Release()
					builder.SetChunkSizes([]int64{int64(n)})
					require.NoError(t, builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idArray}))
					require.NoError(t, builder.AddColumnFromChunks("scalar_field", []arrow.Array{values}))
					builder.SetFieldType("scalar_field", dataType)
					df := builder.Build()
					defer df.Release()

					less, fast := makeArrayRowLess(values, idArray, desc)
					require.Equal(t, dataType == schemapb.DataType_Float && desc && !nullable, fast)
					for i, rankI := range ranks {
						for j, rankJ := range ranks {
							want := 0
							if rankI < rankJ {
								want = -1
							} else if rankI > rankJ {
								want = 1
							}
							require.Equal(t, want, compareArrayValues(values, i, j), "rows %d/%d", i, j)
							if fast {
								require.Equal(t, want > 0 || (want == 0 && ids[i] < ids[j]), less(i, j), "fast rows %d/%d", i, j)
							}
						}
					}

					op := newSortOp("scalar_field", desc, types.IDFieldName)
					result, err := ExecuteOperator(types.NewFuncContextFull(context.Background(), pool, "rerank"), df, op)
					require.NoError(t, err)
					defer result.Release()
					want := []int64{3, 2, 4, 5, 6, 8, 90, 91}
					if desc {
						want = []int64{90, 91, 8, 6, 4, 5, 2, 3}
					}
					if nullable {
						want = append(want, 9, 10)
					}
					require.Equal(t, want, result.Column(types.IDFieldName).Chunk(0).(*array.Int64).Int64Values())
					got := result.Column("scalar_field").Chunk(0)
					for row, id := range want {
						for original, originalID := range ids[:n] {
							if id != originalID {
								continue
							}
							require.Equal(t, original >= 8, got.IsNull(row))
							if got.IsNull(row) {
								continue
							}
							if dataType == schemapb.DataType_Float {
								require.Equal(t, math.Float32bits(floatValues[original]), math.Float32bits(got.(*array.Float32).Value(row)))
							} else {
								require.Equal(t, math.Float64bits(doubleValues[original]), math.Float64bits(got.(*array.Float64).Value(row)))
							}
						}
					}
				})
			}
		}
	}
}
