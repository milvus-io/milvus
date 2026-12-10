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
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// distanceDF builds a reduce input with a $distance column: one chunk per query.
func distanceDF(t *testing.T, chunks ...[]float32) *chain.DataFrame {
	t.Helper()
	pool := memory.NewGoAllocator()
	arrays := make([]arrow.Array, len(chunks))
	sizes := make([]int64, len(chunks))
	for i, values := range chunks {
		b := array.NewFloat32Builder(pool)
		b.AppendValues(values, nil)
		arrays[i] = b.NewArray()
		b.Release()
		sizes[i] = int64(len(values))
	}
	builder := chain.NewDataFrameBuilder()
	defer builder.Release()
	builder.SetChunkSizes(sizes)
	require.NoError(t, builder.AddColumnFromChunks(distanceColumnName, arrays))
	return builder.Build()
}

func TestPlacementProjectionItems(t *testing.T) {
	plan := &planpb.PlanNode{ProjectionItems: []*planpb.ProjectionItem{
		{OutputId: -1000, VirtualColumn: planpb.VirtualColumn_VirtualColumnSegmentID},
		{OutputId: -1001, VirtualColumn: planpb.VirtualColumn_VirtualColumnScore},
		{OutputId: -1002, VirtualColumn: planpb.VirtualColumn_VirtualColumnSegmentOffset},
		{OutputId: -1003, VirtualColumn: planpb.VirtualColumn_VirtualColumnDistance},
	}}
	items := placementProjectionItems(plan)
	require.Len(t, items, 3)
	require.Equal(t, []int64{-1000, -1002, -1003}, []int64{items[0].GetOutputId(), items[1].GetOutputId(), items[2].GetOutputId()})
	require.Empty(t, placementProjectionItems(nil))
	require.Empty(t, placementProjectionItems(&planpb.PlanNode{}))
}

func TestSearchPlacementAppendColumns(t *testing.T) {
	// Two segments, two queries. Query 0 merges rows from both inputs, query
	// 1 takes rows from the second input only.
	sources := [][]segmentSource{
		{{InputIdx: 1, SegOffset: 7, OriginalIdx: 0}, {InputIdx: 0, SegOffset: 3, OriginalIdx: 1}, {InputIdx: 1, SegOffset: 9, OriginalIdx: 1}},
		{{InputIdx: 1, SegOffset: 2, OriginalIdx: 1}},
	}
	df0 := distanceDF(t, []float32{0.5, 0.25}, []float32{})
	df1 := distanceDF(t, []float32{0.125, 0.75}, []float32{1.5, 2.5})
	segDFs := []*chain.DataFrame{df0, df1}

	p := &searchPlacement{
		items: []*planpb.ProjectionItem{
			{OutputId: -1000, VirtualColumn: planpb.VirtualColumn_VirtualColumnSegmentID},
			{OutputId: -1001, VirtualColumn: planpb.VirtualColumn_VirtualColumnSegmentOffset},
			{OutputId: -1002, VirtualColumn: planpb.VirtualColumn_VirtualColumnDistance},
			{OutputId: -1003, VirtualColumn: planpb.VirtualColumn_VirtualColumnSegmentID},
		},
		segmentIDs: []int64{501, 502},
	}
	reduced := &mergeResult{Sources: sources}
	require.NoError(t, p.gatherDistances(reduced, segDFs, 0))
	require.Equal(t, [][]float32{{0.125, 0.25, 0.75}, {2.5}}, reduced.Distances)
	// A reduce range that starts at the second query reads the second chunk.
	second := &mergeResult{Sources: sources[1:]}
	require.NoError(t, p.gatherDistances(second, segDFs, 1))

	// The segment frames are gone by the time the columns are built.
	df0.Release()
	df1.Release()
	result := &schemapb.SearchResultData{FieldsData: []*schemapb.FieldData{{FieldId: 101}}}
	require.NoError(t, p.appendColumns(reduced, result))
	require.Len(t, result.FieldsData, 5)
	require.Equal(t, int64(-1000), result.FieldsData[1].GetFieldId())
	require.Equal(t, schemapb.DataType_Int64, result.FieldsData[1].GetType())
	require.Equal(t, []int64{502, 501, 502, 502}, result.FieldsData[1].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{7, 3, 9, 2}, result.FieldsData[2].GetScalars().GetLongData().GetData())
	require.Equal(t, schemapb.DataType_Float, result.FieldsData[3].GetType())
	require.Equal(t, []float32{0.125, 0.25, 0.75, 2.5}, result.FieldsData[3].GetScalars().GetFloatData().GetData())
	require.Equal(t, []int64{502, 501, 502, 502}, result.FieldsData[4].GetScalars().GetLongData().GetData())
	ranged := &schemapb.SearchResultData{}
	require.NoError(t, p.appendColumns(second, ranged))
	require.Equal(t, []float32{2.5}, ranged.FieldsData[2].GetScalars().GetFloatData().GetData())

	// No rows: the columns are present and empty.
	empty, none := &schemapb.SearchResultData{}, &mergeResult{}
	require.NoError(t, p.gatherDistances(none, nil, 0))
	require.NoError(t, p.appendColumns(none, empty))
	require.Len(t, empty.FieldsData, 4)
	require.Empty(t, empty.FieldsData[0].GetScalars().GetLongData().GetData())
	require.Empty(t, empty.FieldsData[2].GetScalars().GetFloatData().GetData())

	// A request without such items is untouched.
	var absent *searchPlacement
	require.NoError(t, absent.gatherDistances(reduced, nil, 0))
	require.NoError(t, absent.appendColumns(reduced, empty))
	require.Len(t, empty.FieldsData, 4)

	// Without a $distance item the reduce inputs are not read.
	noDistance := &searchPlacement{items: p.items[:2], segmentIDs: p.segmentIDs}
	plain := &mergeResult{Sources: sources}
	require.NoError(t, noDistance.gatherDistances(plain, nil, 0))
	require.Nil(t, plain.Distances)
	require.NoError(t, noDistance.appendColumns(plain, &schemapb.SearchResultData{}))
}

func TestSearchPlacementErrors(t *testing.T) {
	df := distanceDF(t, []float32{0.5})
	defer df.Release()
	segID := []*planpb.ProjectionItem{{OutputId: -1000, VirtualColumn: planpb.VirtualColumn_VirtualColumnSegmentID}}
	offset := []*planpb.ProjectionItem{{OutputId: -1000, VirtualColumn: planpb.VirtualColumn_VirtualColumnSegmentOffset}}
	distance := []*planpb.ProjectionItem{{OutputId: -1000, VirtualColumn: planpb.VirtualColumn_VirtualColumnDistance}}
	run := func(items []*planpb.ProjectionItem, dfs []*chain.DataFrame, sources ...[]segmentSource) error {
		p := &searchPlacement{items: items, segmentIDs: []int64{501}}
		reduced := &mergeResult{Sources: sources}
		if err := p.gatherDistances(reduced, dfs, 0); err != nil {
			return err
		}
		return p.appendColumns(reduced, &schemapb.SearchResultData{})
	}
	one := func(src segmentSource) []segmentSource { return []segmentSource{src} }
	require.ErrorContains(t, run(segID, nil, one(segmentSource{InputIdx: 1})), "reduce input 1 out of range")
	require.ErrorContains(t, run(offset, nil, one(segmentSource{InputIdx: 0, SegOffset: -1})), "segment offset is not available")
	require.ErrorContains(t, run(distance, nil, one(segmentSource{InputIdx: 0})), "reduce input 0 is not available")
	require.ErrorContains(t, run(distance, []*chain.DataFrame{df}, one(segmentSource{InputIdx: 0, OriginalIdx: 4})), "row 4 out of range")
	require.ErrorContains(t, run(distance, []*chain.DataFrame{df}, nil, one(segmentSource{InputIdx: 0})), "query 1 out of range")

	noColumn := chain.NewDataFrameBuilder()
	noColumn.SetChunkSizes([]int64{0})
	bare := noColumn.Build()
	defer bare.Release()
	require.ErrorContains(t, run(distance, []*chain.DataFrame{bare}, one(segmentSource{InputIdx: 0})), "has no $distance column")

	// Distances that do not match the rows are reported, not padded.
	p := &searchPlacement{items: distance, segmentIDs: []int64{501}}
	mismatch := &mergeResult{Sources: [][]segmentSource{{{InputIdx: 0}}}}
	require.ErrorContains(t, p.appendColumns(mismatch, &schemapb.SearchResultData{}), "0 values for 1 result rows")
}

func TestExtractSliceKeepsDistances(t *testing.T) {
	reduced := &mergeResult{
		DF: distanceDF(t, []float32{0.1, 0.2, 0.3}, []float32{1.1}, []float32{2.1, 2.2}),
		Sources: [][]segmentSource{
			{{SegOffset: 1}, {SegOffset: 2}, {SegOffset: 3}},
			{{SegOffset: 11}},
			{{SegOffset: 21}, {SegOffset: 22}},
		},
		Distances: [][]float32{{0.1, 0.2, 0.3}, {1.1}, {2.1, 2.2}},
	}
	defer reduced.DF.Release()
	cut, err := extractSlice(reduced, 0, 2, 2)
	require.NoError(t, err)
	defer cut.DF.Release()
	require.Equal(t, [][]segmentSource{{{SegOffset: 1}, {SegOffset: 2}}, {{SegOffset: 11}}}, cut.Sources)
	require.Equal(t, [][]float32{{0.1, 0.2}, {1.1}}, cut.Distances)
	whole, err := extractSlice(reduced, 2, 1, 10)
	require.NoError(t, err)
	defer whole.DF.Release()
	require.Equal(t, [][]segmentSource{{{SegOffset: 21}, {SegOffset: 22}}}, whole.Sources)
	require.Equal(t, [][]float32{{2.1, 2.2}}, whole.Distances)

	reduced.Distances = nil
	without, err := extractSlice(reduced, 0, 1, 1)
	require.NoError(t, err)
	defer without.DF.Release()
	require.Nil(t, without.Distances)
}
