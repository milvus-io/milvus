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

package execution

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	boostnative "github.com/milvus-io/milvus/internal/util/function/boost/native"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/expr"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
)

func TestBoostScoreColumn(t *testing.T) {
	require.Equal(t, "boost_score_0", boostScoreColumn(0))
	require.Equal(t, "boost_score_3", boostScoreColumn(3))
}

func withBoostScoreCheckedAllocator(t *testing.T) {
	oldBinding := newL0ScoringSegment
	newL0ScoringSegment = func(s segments.Segment, r *segcore.SearchRequest) boostnative.Segment {
		return &testScoringSegment{s, r, segments.AsyncComputeScorerScoresOnChunkedOffsets}
	}
	t.Cleanup(func() { newL0ScoringSegment = oldBinding })
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	oldAllocator := defaultAllocator
	defaultAllocator = pool
	t.Cleanup(func() {
		defaultAllocator = oldAllocator
		pool.AssertSize(t, 0)
	})
}

func makeBoostScoreTestDF(t *testing.T, ids []int64, scores []float32, offsets []int64, chunkSizes []int64) *chain.DataFrame {
	builder := chain.NewDataFrameBuilder()
	builder.SetChunkSizes(chunkSizes)

	idChunks := make([]arrow.Array, len(chunkSizes))
	scoreChunks := make([]arrow.Array, len(chunkSizes))
	offsetChunks := make([]arrow.Array, len(chunkSizes))

	pos := 0
	for chunkIdx, size := range chunkSizes {
		idBuilder := array.NewInt64Builder(defaultAllocator)
		scoreBuilder := array.NewFloat32Builder(defaultAllocator)
		offsetBuilder := array.NewInt64Builder(defaultAllocator)
		for rowIdx := int64(0); rowIdx < size; rowIdx++ {
			idBuilder.Append(ids[pos])
			scoreBuilder.Append(scores[pos])
			offsetBuilder.Append(offsets[pos])
			pos++
		}
		idChunks[chunkIdx] = idBuilder.NewArray()
		scoreChunks[chunkIdx] = scoreBuilder.NewArray()
		offsetChunks[chunkIdx] = offsetBuilder.NewArray()
		idBuilder.Release()
		scoreBuilder.Release()
		offsetBuilder.Release()
	}

	require.NoError(t, builder.AddColumnFromChunks(types.IDFieldName, idChunks))
	require.NoError(t, builder.AddColumnFromChunks(types.ScoreFieldName, scoreChunks))
	require.NoError(t, builder.AddColumnFromChunks(types.SegOffsetFieldName, offsetChunks))
	return builder.Build()
}

func addBoostScorePruningColumns(t *testing.T, df *chain.DataFrame) (*chain.DataFrame, string) {
	builder := chain.NewDataFrameBuilder()
	builder.SetChunkSizes(df.ChunkSizes())
	require.NoError(t, builder.AddColumnFrom(df, types.IDFieldName))
	require.NoError(t, builder.AddColumnFrom(df, types.ScoreFieldName))
	require.NoError(t, builder.AddColumnFrom(df, types.SegOffsetFieldName))

	elementIndicesBuilder := array.NewInt32Builder(defaultAllocator)
	elementIndicesBuilder.AppendValues([]int32{0, 1, 2}, nil)
	elementIndicesArr := elementIndicesBuilder.NewArray()
	elementIndicesBuilder.Release()
	require.NoError(t, builder.AddColumnFromChunks(elementIndicesCol, []arrow.Array{elementIndicesArr}))

	groupByCol := groupByColumnName(100)
	groupByBuilder := array.NewInt64Builder(defaultAllocator)
	groupByBuilder.AppendValues([]int64{1000, 2000, 3000}, nil)
	groupByArr := groupByBuilder.NewArray()
	groupByBuilder.Release()
	require.NoError(t, builder.AddColumnFromChunks(groupByCol, []arrow.Array{groupByArr}))

	userFieldBuilder := array.NewInt64Builder(defaultAllocator)
	userFieldBuilder.AppendValues([]int64{7, 8, 9}, nil)
	userFieldArr := userFieldBuilder.NewArray()
	userFieldBuilder.Release()
	require.NoError(t, builder.AddColumnFromChunks("user_field", []arrow.Array{userFieldArr}))

	df.Release()
	return builder.Build(), groupByCol
}

func makeBoostScoreTestTask(t *testing.T, plan *planpb.PlanNode) *Search {
	if plan.GetVectorAnns().GetQueryInfo().GetMetricType() == "" {
		plan.Node = &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				QueryInfo: &planpb.QueryInfo{MetricType: metric.COSINE},
			},
		}
	}

	blob, err := proto.Marshal(plan)
	require.NoError(t, err)
	return &Search{
		ctx: context.Background(),
		req: &querypb.SearchRequest{
			Req: &internalpb.SearchRequest{
				SerializedExprPlan: blob,
			},
		},
	}
}

type boostScoreOutput struct {
	scores   []float32
	hasScore []bool
}

func mockBoostScoreSegmentFactory(outputs ...boostScoreOutput) func(boostScoreFunc, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction) boostnative.Segment {
	call := 0
	return func(boostScoreFunc, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction) boostnative.Segment {
		idx := call
		call++
		return testScoreSegmentFunc(func(ctx context.Context, offsets *arrow.Chunked, _ *planpb.ScoreFunction) (*arrow.Chunked, error) {
			chunks := make([]arrow.Array, 0, len(offsets.Chunks()))
			pos := 0
			for _, offsetChunk := range offsets.Chunks() {
				builder := array.NewFloat32Builder(defaultAllocator)
				for rowIdx := 0; rowIdx < offsetChunk.Len(); rowIdx++ {
					if outputs[idx].hasScore[pos] {
						builder.Append(outputs[idx].scores[pos])
					} else {
						builder.AppendNull()
					}
					pos++
				}
				chunk := builder.NewArray()
				builder.Release()
				chunks = append(chunks, chunk)
			}
			return newBoostScoreTestChunked(chunks), nil
		})
	}
}

func newBoostScoreTestChunked(chunks []arrow.Array) *arrow.Chunked {
	result := arrow.NewChunked(arrow.PrimitiveTypes.Float32, chunks)
	for _, chunk := range chunks {
		chunk.Release()
	}
	return result
}

func newConstantBoostScoreTestChunked(offsets *arrow.Chunked, score float32) *arrow.Chunked {
	chunks := make([]arrow.Array, 0, len(offsets.Chunks()))
	for _, offsetChunk := range offsets.Chunks() {
		builder := array.NewFloat32Builder(defaultAllocator)
		for rowIdx := 0; rowIdx < offsetChunk.Len(); rowIdx++ {
			builder.Append(score)
		}
		chunk := builder.NewArray()
		builder.Release()
		chunks = append(chunks, chunk)
	}
	return newBoostScoreTestChunked(chunks)
}

func TestBuildBoostScoreChainSkipsFunctionCombineForSingleScorer(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = mockBoostScoreSegmentFactory(boostScoreOutput{
		scores:   []float32{2.0},
		hasScore: []bool{true},
	})
	defer func() { boostScoreSegmentFactory = oldFactory }()

	df := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
	defer df.Release()

	boostChain, err := buildBoostScoreChain(
		df,
		nil,
		nil,
		[]*planpb.ScoreFunction{{Weight: 1}},
		segments.ComputeScorerScoresOnChunkedOffsets,
		expr.ModeSum,
		expr.ModeMultiply,
	)
	require.NoError(t, err)

	result, err := boostChain.ExecuteWithOptions(context.Background(), chain.ExecuteOptions{EnableColumnPruning: true}, df)
	require.NoError(t, err)
	defer result.Release()

	require.Nil(t, result.Column(boostScoreColumn(0)))
	require.Nil(t, result.Column(functionScoreColumn))
	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.InDelta(t, 1.0, scores.Value(0), 1e-6)
}

func TestBuildBoostScoreChainCombinesMultipleScorers(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = mockBoostScoreSegmentFactory(
		boostScoreOutput{scores: []float32{2.0}, hasScore: []bool{true}},
		boostScoreOutput{scores: []float32{3.0}, hasScore: []bool{true}},
	)
	defer func() { boostScoreSegmentFactory = oldFactory }()

	df := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
	defer df.Release()

	boostChain, err := buildBoostScoreChain(
		df,
		nil,
		nil,
		[]*planpb.ScoreFunction{{Weight: 1}, {Weight: 1}},
		segments.ComputeScorerScoresOnChunkedOffsets,
		expr.ModeSum,
		expr.ModeMultiply,
	)
	require.NoError(t, err)

	result, err := boostChain.ExecuteWithOptions(context.Background(), chain.ExecuteOptions{EnableColumnPruning: true}, df)
	require.NoError(t, err)
	defer result.Release()

	require.Nil(t, result.Column(boostScoreColumn(0)))
	require.Nil(t, result.Column(boostScoreColumn(1)))
	require.Nil(t, result.Column(functionScoreColumn))
	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.InDelta(t, 2.5, scores.Value(0), 1e-6)
}

func TestApplyBoostScoresPrunesTempsAndPreservesReduceSystemColumns(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = mockBoostScoreSegmentFactory(boostScoreOutput{
		scores:   []float32{1.0, 10.0, 2.0},
		hasScore: []bool{true, true, false},
	})
	defer func() { boostScoreSegmentFactory = oldFactory }()

	df := makeBoostScoreTestDF(t,
		[]int64{1, 2, 3},
		[]float32{0.5, 0.2, 0.9},
		[]int64{10, 20, 30},
		[]int64{3},
	)
	df, groupByCol := addBoostScorePruningColumns(t, df)
	segDFs := []*chain.DataFrame{df}

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1}},
		ScoreOption: &planpb.ScoreOption{
			BoostMode: planpb.BoostMode_BoostModeMultiply,
		},
	})

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil}, nil))
	defer segDFs[0].Release()

	result := segDFs[0]
	ids := result.Column(types.IDFieldName).Chunk(0).(*array.Int64)
	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.False(t, result.HasColumn(boostScoreColumn(0)))
	require.False(t, result.HasColumn(functionScoreColumn))
	require.False(t, result.HasColumn("user_field"))
	require.True(t, result.HasColumn(types.IDFieldName))
	require.True(t, result.HasColumn(types.ScoreFieldName))
	require.True(t, result.HasColumn(types.SegOffsetFieldName))
	require.True(t, result.HasColumn(elementIndicesCol))
	require.True(t, result.HasColumn(groupByCol))
	require.Equal(t, int64(2), ids.Value(0))
	require.InDelta(t, 2.0, scores.Value(0), 1e-6)
	require.Equal(t, int64(3), ids.Value(1))
	require.InDelta(t, 0.9, scores.Value(1), 1e-6)
	require.Equal(t, int64(1), ids.Value(2))
	require.InDelta(t, 0.5, scores.Value(2), 1e-6)
}

func TestApplyBoostScoresMultipleScorersCombinesScoresAndSorts(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = mockBoostScoreSegmentFactory(
		boostScoreOutput{scores: []float32{2.0, 0.0, 3.0}, hasScore: []bool{true, false, true}},
		boostScoreOutput{scores: []float32{4.0, 5.0, 0.0}, hasScore: []bool{true, true, false}},
	)
	defer func() { boostScoreSegmentFactory = oldFactory }()

	df := makeBoostScoreTestDF(t,
		[]int64{1, 2, 3},
		[]float32{0.5, 0.2, 0.9},
		[]int64{10, 20, 30},
		[]int64{3},
	)
	segDFs := []*chain.DataFrame{df}

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1}, {Weight: 2}},
		ScoreOption: &planpb.ScoreOption{
			FunctionMode: planpb.FunctionMode_FunctionModeSum,
			BoostMode:    planpb.BoostMode_BoostModeSum,
		},
	})

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil}, nil))
	defer segDFs[0].Release()

	result := segDFs[0]
	ids := result.Column(types.IDFieldName).Chunk(0).(*array.Int64)
	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.Nil(t, result.Column(functionScoreColumn))
	require.Equal(t, int64(1), ids.Value(0))
	require.InDelta(t, 6.5, scores.Value(0), 1e-6)
	require.Equal(t, int64(2), ids.Value(1))
	require.InDelta(t, 5.2, scores.Value(1), 1e-6)
	require.Equal(t, int64(3), ids.Value(2))
	require.InDelta(t, 3.9, scores.Value(2), 1e-6)
}

func TestApplyBoostScoresNoScorersNoop(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	df := makeBoostScoreTestDF(t,
		[]int64{1},
		[]float32{0.5},
		[]int64{10},
		[]int64{1},
	)
	defer df.Release()
	segDFs := []*chain.DataFrame{df}
	task := makeBoostScoreTestTask(t, &planpb.PlanNode{})

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil}, nil))
	require.Same(t, df, segDFs[0])
}

func TestApplyBoostScoresDistanceMetricKeepsInternalScoreDescending(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = mockBoostScoreSegmentFactory(boostScoreOutput{
		scores:   []float32{1.0, 1.0, 0.25},
		hasScore: []bool{true, true, true},
	})
	defer func() { boostScoreSegmentFactory = oldFactory }()

	df := makeBoostScoreTestDF(t,
		[]int64{1, 2, 3},
		[]float32{0.0, -0.4, -0.8},
		[]int64{10, 20, 30},
		[]int64{3},
	)
	segDFs := []*chain.DataFrame{df}

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				QueryInfo: &planpb.QueryInfo{MetricType: metric.L2},
			},
		},
		Scorers: []*planpb.ScoreFunction{{Weight: 1}},
		ScoreOption: &planpb.ScoreOption{
			BoostMode: planpb.BoostMode_BoostModeMultiply,
		},
	})

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil}, nil))
	defer segDFs[0].Release()

	result := segDFs[0]
	ids := result.Column(types.IDFieldName).Chunk(0).(*array.Int64)
	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.Equal(t, int64(1), ids.Value(0))
	require.InDelta(t, 0.0, scores.Value(0), 1e-6)
	require.Equal(t, int64(3), ids.Value(1))
	require.InDelta(t, -0.2, scores.Value(1), 1e-6)
	require.Equal(t, int64(2), ids.Value(2))
	require.InDelta(t, -0.4, scores.Value(2), 1e-6)
}

func TestApplyBoostScoresDistanceMetricSumKeepsInternalScoreDescending(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = mockBoostScoreSegmentFactory(boostScoreOutput{
		scores:   []float32{0.0, 0.0, 0.7},
		hasScore: []bool{false, false, true},
	})
	defer func() { boostScoreSegmentFactory = oldFactory }()

	df := makeBoostScoreTestDF(t,
		[]int64{1, 2, 3},
		[]float32{0.0, -0.4, -0.8},
		[]int64{10, 20, 30},
		[]int64{3},
	)
	segDFs := []*chain.DataFrame{df}

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				QueryInfo: &planpb.QueryInfo{MetricType: metric.L2},
			},
		},
		Scorers: []*planpb.ScoreFunction{{Weight: 1}},
		ScoreOption: &planpb.ScoreOption{
			BoostMode: planpb.BoostMode_BoostModeSum,
		},
	})

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil}, nil))
	defer segDFs[0].Release()

	result := segDFs[0]
	ids := result.Column(types.IDFieldName).Chunk(0).(*array.Int64)
	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.Equal(t, int64(1), ids.Value(0))
	require.InDelta(t, 0.0, scores.Value(0), 1e-6)
	require.Equal(t, int64(3), ids.Value(1))
	require.InDelta(t, -0.1, scores.Value(1), 1e-6)
	require.Equal(t, int64(2), ids.Value(2))
	require.InDelta(t, -0.4, scores.Value(2), 1e-6)
}

func TestApplyBoostScoresMultipleScorersAllMissKeepOriginalScores(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = mockBoostScoreSegmentFactory(
		boostScoreOutput{scores: []float32{0.0, 0.0}, hasScore: []bool{false, false}},
		boostScoreOutput{scores: []float32{0.0, 0.0}, hasScore: []bool{false, false}},
	)
	defer func() { boostScoreSegmentFactory = oldFactory }()

	df := makeBoostScoreTestDF(t,
		[]int64{1, 2},
		[]float32{0.3, 0.7},
		[]int64{10, 20},
		[]int64{2},
	)
	segDFs := []*chain.DataFrame{df}

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1}, {Weight: 2}},
		ScoreOption: &planpb.ScoreOption{
			FunctionMode: planpb.FunctionMode_FunctionModeSum,
			BoostMode:    planpb.BoostMode_BoostModeSum,
		},
	})

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil}, nil))
	defer segDFs[0].Release()

	result := segDFs[0]
	ids := result.Column(types.IDFieldName).Chunk(0).(*array.Int64)
	scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
	require.Nil(t, result.Column(functionScoreColumn))
	require.Equal(t, int64(2), ids.Value(0))
	require.InDelta(t, 0.7, scores.Value(0), 1e-6)
	require.Equal(t, int64(1), ids.Value(1))
	require.InDelta(t, 0.3, scores.Value(1), 1e-6)
}

func TestExtractPlanScorers(t *testing.T) {
	t.Run("empty plan", func(t *testing.T) {
		scorers, err := extractPlanScorers(nil)
		require.NoError(t, err)
		require.Empty(t, scorers)
	})

	t.Run("no scorers", func(t *testing.T) {
		blob, err := proto.Marshal(&planpb.PlanNode{})
		require.NoError(t, err)

		scorers, err := extractPlanScorers(blob)
		require.NoError(t, err)
		require.Empty(t, scorers)
	})

	t.Run("one scorer", func(t *testing.T) {
		plan := &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 2.5}},
		}
		blob, err := proto.Marshal(plan)
		require.NoError(t, err)

		scorers, err := extractPlanScorers(blob)
		require.NoError(t, err)
		require.Len(t, scorers, 1)
		require.Equal(t, float32(2.5), scorers[0].GetWeight())
	})

	t.Run("multiple scorers", func(t *testing.T) {
		plan := &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 1}, {Weight: 3}},
		}
		blob, err := proto.Marshal(plan)
		require.NoError(t, err)

		scorers, err := extractPlanScorers(blob)
		require.NoError(t, err)
		require.Len(t, scorers, 2)
		require.Equal(t, float32(1), scorers[0].GetWeight())
		require.Equal(t, float32(3), scorers[1].GetWeight())
	})

	t.Run("invalid plan", func(t *testing.T) {
		_, err := extractPlanScorers([]byte{0xff, 0x01})
		require.Error(t, err)
	})
}

func TestApplyBoostScoresUsesAsyncBoostScoreFunc(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	defer func() { boostScoreSegmentFactory = oldFactory }()

	boostScoreSegmentFactory = func(scoreFunc boostScoreFunc, segment segments.Segment, searchReq *segcore.SearchRequest, scorer *planpb.ScoreFunction) boostnative.Segment {
		require.Equal(t,
			reflect.ValueOf(segments.AsyncComputeScorerScoresOnChunkedOffsets).Pointer(),
			reflect.ValueOf(scoreFunc).Pointer(),
		)
		return testScoreSegmentFunc(func(ctx context.Context, offsets *arrow.Chunked, _ *planpb.ScoreFunction) (*arrow.Chunked, error) {
			return newConstantBoostScoreTestChunked(offsets, 1.0), nil
		})
	}

	df := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
	segDFs := []*chain.DataFrame{df}

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1}},
		ScoreOption: &planpb.ScoreOption{
			BoostMode: planpb.BoostMode_BoostModeMultiply,
		},
	})

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil}, nil))
	defer segDFs[0].Release()
}

func TestApplyBoostScoresRunsSegmentsConcurrently(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	defer func() { boostScoreSegmentFactory = oldFactory }()

	var started atomic.Int32
	var releaseBoth sync.Once
	bothStarted := make(chan struct{})
	boostScoreSegmentFactory = func(boostScoreFunc, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction) boostnative.Segment {
		return testScoreSegmentFunc(func(ctx context.Context, offsets *arrow.Chunked, _ *planpb.ScoreFunction) (*arrow.Chunked, error) {
			if started.Add(1) == 2 {
				releaseBoth.Do(func() { close(bothStarted) })
			}

			select {
			case <-bothStarted:
			case <-ctx.Done():
				return nil, ctx.Err()
			}

			return newConstantBoostScoreTestChunked(offsets, 1.0), nil
		})
	}

	df1 := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
	df2 := makeBoostScoreTestDF(t, []int64{2}, []float32{0.7}, []int64{20}, []int64{1})
	segDFs := []*chain.DataFrame{df1, df2}

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1}},
		ScoreOption: &planpb.ScoreOption{
			BoostMode: planpb.BoostMode_BoostModeMultiply,
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	task.ctx = ctx

	require.NoError(t, task.applyBoostScores(segDFs, []segments.Segment{nil, nil}, nil))
	defer segDFs[0].Release()
	defer segDFs[1].Release()
	require.Equal(t, int32(2), started.Load())
}

func TestApplyBoostScoresReleasesBoostedFramesOnError(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	oldFactory := boostScoreSegmentFactory
	defer func() { boostScoreSegmentFactory = oldFactory }()

	var calls atomic.Int32
	boostScoreSegmentFactory = func(boostScoreFunc, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction) boostnative.Segment {
		return testScoreSegmentFunc(func(ctx context.Context, offsets *arrow.Chunked, _ *planpb.ScoreFunction) (*arrow.Chunked, error) {
			if calls.Add(1) == 1 {
				return newConstantBoostScoreTestChunked(offsets, 1.0), nil
			}
			return nil, errors.New("mock boost failure")
		})
	}

	df1 := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
	df2 := makeBoostScoreTestDF(t, []int64{2}, []float32{0.7}, []int64{20}, []int64{1})
	segDFs := []*chain.DataFrame{df1, df2}
	defer df1.Release()
	defer df2.Release()

	task := makeBoostScoreTestTask(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1}},
		ScoreOption: &planpb.ScoreOption{
			BoostMode: planpb.BoostMode_BoostModeMultiply,
		},
	})

	require.Error(t, task.applyBoostScores(segDFs, []segments.Segment{nil, nil}, nil))
}

func TestPrepareBoostScore(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		prepared, err := prepareBoostScore(nil)
		require.NoError(t, err)
		require.Nil(t, prepared)

		prepared, err = prepareBoostScore(&planpb.PlanNode{})
		require.NoError(t, err)
		require.Nil(t, prepared)
	})

	t.Run("valid", func(t *testing.T) {
		plan := &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 1}, {Weight: 2}},
			ScoreOption: &planpb.ScoreOption{
				FunctionMode: planpb.FunctionMode_FunctionModeSum,
				BoostMode:    planpb.BoostMode_BoostModeMultiply,
			},
		}

		prepared, err := prepareBoostScore(plan)
		require.NoError(t, err)
		require.NotNil(t, prepared)
		require.Len(t, prepared.Operators, 4)
		require.NotNil(t, prepared.Operators[0].Function.Prepared)
		require.Equal(t, expr.ModeSum, prepared.Operators[2].Function.Params["mode"].GetStringValue())
		require.Equal(t, expr.ModeMultiply, prepared.Operators[3].Function.Params["mode"].GetStringValue())
	})

	t.Run("invalid modes", func(t *testing.T) {
		_, err := prepareBoostScore(&planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 1}},
			ScoreOption: &planpb.ScoreOption{
				FunctionMode: planpb.FunctionMode(999),
			},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown function mode")

		_, err = prepareBoostScore(&planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 1}},
			ScoreOption: &planpb.ScoreOption{
				FunctionMode: planpb.FunctionMode_FunctionModeSum,
				BoostMode:    planpb.BoostMode(999),
			},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown boost mode")
	})
}

func TestBoostScoreModeConversions(t *testing.T) {
	functionMode, err := functionModeToScoreCombineMode(planpb.FunctionMode_FunctionModeMultiply)
	require.NoError(t, err)
	require.Equal(t, expr.ModeMultiply, functionMode)

	functionMode, err = functionModeToScoreCombineMode(planpb.FunctionMode_FunctionModeSum)
	require.NoError(t, err)
	require.Equal(t, expr.ModeSum, functionMode)

	_, err = functionModeToScoreCombineMode(planpb.FunctionMode(999))
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown function mode")

	boostMode, err := boostModeToScoreCombineMode(planpb.BoostMode_BoostModeMultiply)
	require.NoError(t, err)
	require.Equal(t, expr.ModeMultiply, boostMode)

	boostMode, err = boostModeToScoreCombineMode(planpb.BoostMode_BoostModeSum)
	require.NoError(t, err)
	require.Equal(t, expr.ModeSum, boostMode)

	_, err = boostModeToScoreCombineMode(planpb.BoostMode(999))
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown boost mode")
}

func TestApplyBoostScoresValidationErrors(t *testing.T) {
	t.Run("segment count mismatch", func(t *testing.T) {
		task := &Search{}
		err := task.applyBoostScores(nil, []segments.Segment{nil}, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "does not match segment count")
	})

	t.Run("invalid serialized plan", func(t *testing.T) {
		task := &Search{
			req: &querypb.SearchRequest{
				Req: &internalpb.SearchRequest{SerializedExprPlan: []byte{0xff, 0x01}},
			},
		}
		err := task.applyBoostScores(nil, nil, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to parse search plan scorers")
	})

	t.Run("invalid function mode", func(t *testing.T) {
		withBoostScoreCheckedAllocator(t)
		df := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
		defer df.Release()

		task := makeBoostScoreTestTask(t, &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 1}},
			ScoreOption: &planpb.ScoreOption{
				FunctionMode: planpb.FunctionMode(999),
				BoostMode:    planpb.BoostMode_BoostModeMultiply,
			},
		})
		err := task.applyBoostScores([]*chain.DataFrame{df}, []segments.Segment{nil}, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown function mode")
	})

	t.Run("invalid boost mode", func(t *testing.T) {
		withBoostScoreCheckedAllocator(t)
		df := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
		defer df.Release()

		task := makeBoostScoreTestTask(t, &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 1}},
			ScoreOption: &planpb.ScoreOption{
				FunctionMode: planpb.FunctionMode_FunctionModeSum,
				BoostMode:    planpb.BoostMode(999),
			},
		})
		err := task.applyBoostScores([]*chain.DataFrame{df}, []segments.Segment{nil}, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unknown boost mode")
	})

	t.Run("nil dataframe", func(t *testing.T) {
		task := makeBoostScoreTestTask(t, &planpb.PlanNode{
			Scorers: []*planpb.ScoreFunction{{Weight: 1}},
			ScoreOption: &planpb.ScoreOption{
				BoostMode: planpb.BoostMode_BoostModeMultiply,
			},
		})
		err := task.applyBoostScores([]*chain.DataFrame{nil}, []segments.Segment{nil}, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "DataFrame 0 is nil")
	})
}

func TestBuildBoostScoreChainPropagatesBuilderErrors(t *testing.T) {
	withBoostScoreCheckedAllocator(t)

	df := makeBoostScoreTestDF(t, []int64{1}, []float32{0.5}, []int64{10}, []int64{1})
	defer df.Release()

	oldFactory := boostScoreSegmentFactory
	boostScoreSegmentFactory = func(boostScoreFunc, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction) boostnative.Segment {
		return nil
	}
	defer func() { boostScoreSegmentFactory = oldFactory }()

	fc, err := buildBoostScoreChain(df, nil, nil, []*planpb.ScoreFunction{{Weight: 1}}, segments.ComputeScorerScoresOnChunkedOffsets, expr.ModeSum, expr.ModeMultiply)
	require.NoError(t, err)
	_, err = fc.Execute(df)
	require.ErrorContains(t, err, "segment binding is nil")
	_, err = legacyBoostChainRepr([]*planpb.ScoreFunction{{Weight: 1}, {Weight: 2}}, "bad-mode", expr.ModeMultiply)
	require.ErrorContains(t, err, "invalid mode")
	_, err = legacyBoostChainRepr([]*planpb.ScoreFunction{{Weight: 1}}, expr.ModeSum, "bad-mode")
	require.ErrorContains(t, err, "invalid mode")
}

// Legacy test fixtures now build the same representation as production.
type boostScoreFunc func(context.Context, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction, *arrow.Chunked) (*arrow.Chunked, error)

var boostScoreSegmentFactory = func(f boostScoreFunc, s segments.Segment, r *segcore.SearchRequest, scorer *planpb.ScoreFunction) boostnative.Segment {
	return testScoreSegmentFunc(func(ctx context.Context, offsets *arrow.Chunked, _ *planpb.ScoreFunction) (*arrow.Chunked, error) {
		return f(ctx, s, r, scorer, offsets)
	})
}

type testScoringSegment struct {
	segment segments.Segment
	request *segcore.SearchRequest
	score   boostScoreFunc
}

func (s *testScoringSegment) ComputeScores(ctx context.Context, offsets *arrow.Chunked, req *planpb.ScoreFunction) (*arrow.Chunked, error) {
	segment := boostScoreSegmentFactory(s.score, s.segment, s.request, req)
	if segment == nil {
		return nil, fmt.Errorf("segment binding is nil")
	}
	return segment.ComputeScores(ctx, offsets, req)
}

func buildBoostScoreChain(_ *chain.DataFrame, segment segments.Segment, request *segcore.SearchRequest, scorers []*planpb.ScoreFunction, score boostScoreFunc, functionMode, boostMode string) (*chain.FuncChain, error) {
	repr, err := legacyBoostChainRepr(scorers, functionMode, boostMode)
	if err != nil {
		return nil, err
	}
	fc, err := chain.FuncChainFromReprWithContext(repr, defaultAllocator, types.FunctionBuildContext{L0: &types.L0BuildContext{Segment: &testScoringSegment{segment, request, score}}})
	if err != nil {
		return nil, err
	}
	return appendL0RerankReduceContract(fc), nil
}

func (t *Search) applyBoostScores(dfs []*chain.DataFrame, segments []segments.Segment, request *segcore.SearchRequest) error {
	if len(dfs) != len(segments) {
		return fmt.Errorf("DataFrame count does not match segment count")
	}
	plan, err := extractPlanWithScorers(t.req.GetReq().GetSerializedExprPlan())
	if err != nil {
		return fmt.Errorf("failed to parse search plan scorers: %w", err)
	}
	repr, err := prepareBoostScore(plan)
	if err != nil {
		return err
	}
	if repr == nil {
		return nil
	}
	return t.applyPublicL0Rerank(dfs, &preparedL0Rerank{chain: repr}, &l0SegmentBinding{segments, request})
}

// testScoreSegmentFunc supplies the native interface directly, without a runner
// constructor or alternate expression execution path.
type testScoreSegmentFunc func(context.Context, *arrow.Chunked, *planpb.ScoreFunction) (*arrow.Chunked, error)

func (f testScoreSegmentFunc) ComputeScores(ctx context.Context, offsets *arrow.Chunked, req *planpb.ScoreFunction) (*arrow.Chunked, error) {
	return f(ctx, offsets, req)
}

func TestLegacyBoostChainReusesPreparedScorer(t *testing.T) {
	scorer := &planpb.ScoreFunction{Weight: 2}
	repr, err := legacyBoostChainRepr([]*planpb.ScoreFunction{scorer}, expr.ModeSum, expr.ModeMultiply)
	require.NoError(t, err)
	prepared, ok := repr.Operators[0].Function.Prepared.(*planpb.ScoreFunction)
	require.True(t, ok)
	require.Same(t, scorer, prepared)
	_, err = legacyBoostChainRepr([]*planpb.ScoreFunction{nil}, expr.ModeSum, expr.ModeMultiply)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

// Candidate 0 matches both scorers, 1 only the first, 2 only the second,
// and 3 neither. A zero weight is a real score and must not act as a miss.
type boostParitySegment struct{}

func (boostParitySegment) ComputeScores(_ context.Context, _ *arrow.Chunked, scorer *planpb.ScoreFunction) (*arrow.Chunked, error) {
	builder := array.NewFloat32Builder(defaultAllocator)
	defer builder.Release()
	if scorer.Weight == 0 {
		builder.AppendValues([]float32{0, 0, 0, 0}, []bool{true, true, false, false})
	} else {
		builder.AppendValues([]float32{3, 0, 3, 0}, []bool{true, false, true, false})
	}
	values := builder.NewArray()
	defer values.Release()
	return arrow.NewChunked(arrow.PrimitiveTypes.Float32, []arrow.Array{values}), nil
}

func TestPublicBoostChainMatchesLegacyCombinationModes(t *testing.T) {
	withBoostScoreCheckedAllocator(t)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	for _, functionMode := range []string{"sum", "multiply"} {
		for _, boostMode := range []string{"sum", "multiply"} {
			t.Run(functionMode+"/"+boostMode, func(t *testing.T) {
				boost := func(name string, weight float64) *schemapb.FunctionChainOp {
					return executiontest.MapOpWithParams(name, "boost_score", map[string]*schemapb.FunctionParamValue{
						"weight": {Value: &schemapb.FunctionParamValue_DoubleValue{DoubleValue: weight}},
					})
				}
				combine := func(output, mode string, inputs ...string) *schemapb.FunctionChainOp {
					args := make([]*schemapb.FunctionChainExprArg, 0, len(inputs))
					for _, input := range inputs {
						args = append(args, executiontest.ColumnArg(input))
					}
					return executiontest.MapOpWithParams(output, "num_combine", map[string]*schemapb.FunctionParamValue{
						"mode": executiontest.StringParam(mode), "null_policy": executiontest.StringParam("skip"),
					}, args...)
				}
				plan := &planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{executiontest.L0FunctionChain(
					boost("a", 0), boost("b", 3), combine("combined", functionMode, "a", "b"), combine("$score", boostMode, "$score", "combined"),
				)}}
				public, err := prepareQueryNodeFunctionChainsFromPlan(plan, schema)
				require.NoError(t, err)
				legacy, err := legacyBoostChainRepr([]*planpb.ScoreFunction{{Weight: 0}, {Weight: 3}}, functionMode, boostMode)
				require.NoError(t, err)
				expected := []float32{0, 0, 0, 4}
				aggregate := []float32{3, 0, 3}
				if functionMode == "multiply" {
					aggregate[0] = 0
				}
				for i := range aggregate {
					expected[i] = float32(i+1) + aggregate[i]
					if boostMode == "multiply" {
						expected[i] = float32(i+1) * aggregate[i]
					}
				}
				for _, repr := range []*chain.ChainRepr{legacy, public.l0.chain} {
					fc, err := chain.FuncChainFromReprWithContext(repr, defaultAllocator, types.FunctionBuildContext{L0: &types.L0BuildContext{Segment: boostParitySegment{}}})
					require.NoError(t, err)
					df := makeBoostScoreTestDF(t, []int64{1, 2, 3, 4}, []float32{1, 2, 3, 4}, []int64{0, 1, 2, 3}, []int64{4})
					result, err := fc.Execute(df)
					require.NoError(t, err)
					scores := result.Column(types.ScoreFieldName).Chunk(0).(*array.Float32)
					require.Zero(t, scores.NullN())
					require.Equal(t, expected, scores.Float32Values())
					if result != df {
						result.Release()
					}
					df.Release()
				}
			})
		}
	}
}

func largeSearchPlan(tb testing.TB) []byte {
	tb.Helper()
	term := &planpb.TermExpr{}
	for i := int64(0); i < 2000; i++ {
		term.Values = append(term.Values, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: i}})
	}
	plan := &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
		Predicates: &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: term}},
	}}}
	blob, err := proto.Marshal(plan)
	require.NoError(tb, err)
	return blob
}

func TestScanSearchPlan(t *testing.T) {
	fields := (&planpb.PlanNode{}).ProtoReflect().Descriptor().Fields()
	for name, num := range map[protoreflect.Name]protoreflect.FieldNumber{
		"vector_anns": planNodeFieldVectorAnns, "predicates": planNodeFieldPredicates, "query": planNodeFieldQuery,
		"plan_options": planNodeFieldPlanOptions,
		"scorers":      planNodeFieldScorers, "score_option": planNodeFieldScoreOption, "querynode_function_chains": planNodeFieldQuerynodeFunctionChains,
	} {
		require.Equal(t, num, fields.ByName(name).Number())
	}
	require.EqualValues(t, vectorAnnsFieldQueryInfo, (&planpb.VectorANNS{}).ProtoReflect().Descriptor().Fields().ByName("query_info").Number())
	wrongType := protowire.AppendVarint(protowire.AppendTag(nil, planNodeFieldQuerynodeFunctionChains, protowire.VarintType), 1)
	options, err := proto.Marshal(&planpb.PlanNode{PlanOptions: &planpb.PlanOption{ResolvedTimezone: "Asia/Shanghai"}})
	require.NoError(t, err)
	for _, blob := range [][]byte{nil, {}, largeSearchPlan(t), wrongType, options} {
		allocations := testing.AllocsPerRun(100, func() {
			plan, err := extractPlanWithScorers(blob)
			scorers, info, scanErr := scanSearchPlan(blob, true)
			if plan != nil || err != nil || scorers != nil || info != nil || scanErr != nil {
				t.Fatal("unexpected search plan fields", plan, err, scorers, info, scanErr)
			}
		})
		require.Zero(t, allocations)
	}
	first := &planpb.PlanNode{Scorers: []*planpb.ScoreFunction{{}}, ScoreOption: &planpb.ScoreOption{BoostMode: planpb.BoostMode_BoostModeSum}, QuerynodeFunctionChains: []*schemapb.FunctionChain{{}}}
	blob, err := proto.Marshal(first)
	require.NoError(t, err)
	second := &planpb.PlanNode{ScoreOption: &planpb.ScoreOption{FunctionMode: planpb.FunctionMode_FunctionModeSum}}
	tail, err := proto.Marshal(second)
	require.NoError(t, err)
	blob = append(blob, tail...)
	actual, err := extractPlanWithScorers(blob)
	require.NoError(t, err)
	proto.Merge(first, second)
	require.True(t, proto.Equal(first, actual))
	require.True(t, searchSchedule(1, actual, nil).Separate)
	oversized := protowire.AppendTag(nil, protowire.MaxValidNumber+1, protowire.VarintType)
	oversized = protowire.AppendVarint(oversized, 0)
	for _, bad := range [][]byte{{0x80}, {0x0a, 2, 1}, {0x32, 2}, {0x0c}, oversized} {
		require.Error(t, proto.Unmarshal(bad, &planpb.PlanNode{}))
		_, err = extractPlanWithScorers(bad)
		require.Error(t, err)
		_, _, err = scanSearchPlan(bad, true)
		require.Error(t, err)
	}
	_, err = extractPlanWithScorers([]byte{0x32, 1, 0xff})
	require.Error(t, err)
}

func TestScanSearchPlanMergesChainOptions(t *testing.T) {
	encode := func(plan *planpb.PlanNode) []byte {
		t.Helper()
		data, err := proto.Marshal(plan)
		require.NoError(t, err)
		return data
	}
	blob := encode(&planpb.PlanNode{PlanOptions: &planpb.PlanOption{ResolvedTimezone: "Asia/Shanghai"}})
	blob = append(blob, encode(&planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{}}})...)
	blob = append(blob, encode(&planpb.PlanNode{PlanOptions: &planpb.PlanOption{CollectFeatureBits: true}})...)
	plan, _, err := scanSearchPlan(blob, true)
	require.NoError(t, err)
	require.Equal(t, "Asia/Shanghai", plan.GetPlanOptions().GetResolvedTimezone())
	require.True(t, plan.GetPlanOptions().GetCollectFeatureBits())
	blob = protowire.AppendBytes(protowire.AppendTag(blob, planNodeFieldPlanOptions, protowire.BytesType), []byte{0xff})
	_, err = extractPlanWithScorers(blob)
	require.Error(t, err)
}

func TestSearchScheduleFromWire(t *testing.T) {
	encode := func(info *planpb.QueryInfo) []byte {
		t.Helper()
		blob, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{QueryInfo: info}}})
		require.NoError(t, err)
		return blob
	}
	blob := append(largeSearchPlan(t), encode(&planpb.QueryInfo{SearchTopkRatio: 2, StrictGroupSize: true})...)
	blob = append(blob, encode(&planpb.QueryInfo{RefineTopkRatio: 3, GroupSize: 2})...)
	plan, info, err := scanSearchPlan(blob, true)
	require.NoError(t, err)
	require.Nil(t, plan)
	require.Equal(t, SearchSchedule{Refine: true, Separate: true}, searchSchedule(1, plan, info))
	require.Equal(t, SearchSchedule{Refine: true}, searchSchedule(2, plan, info))
	info.GroupSize = 1
	require.False(t, searchSchedule(1, plan, info).Separate)
	info.SearchIteratorV2Info = &planpb.SearchIteratorV2Info{}
	require.True(t, searchSchedule(1, plan, info).Separate)

	replacement, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}})
	require.NoError(t, err)
	_, info, err = scanSearchPlan(append(blob, replacement...), true)
	require.NoError(t, err)
	require.Nil(t, info)
	for _, bad := range [][]byte{{0x0a, 1, 0xff}, {0x0a, 3, 0x22, 1, 0xff}} {
		_, _, err = scanSearchPlan(bad, true)
		require.Error(t, err)
	}
}

func BenchmarkExtractPlanWithScorers(b *testing.B) {
	blob := largeSearchPlan(b)
	b.Run("wire", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := extractPlanWithScorers(blob); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("unmarshal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := proto.Unmarshal(blob, &planpb.PlanNode{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
