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

package reducestream

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSplitRetrieveResult(t *testing.T) {
	result := newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	result.ReqID = 100
	result.AllRetrieveCount = 3
	result.HasMoreResult = true

	chunks, err := SplitRetrieveResult(result, queryChunkBytes(t, result, 2))

	require.NoError(t, err)
	require.Len(t, chunks, 2)
	require.Equal(t, []int64{1, 2}, chunks[0].GetIds().GetIntId().GetData())
	require.Equal(t, []int64{10, 20}, chunks[0].GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.Equal(t, int64(100), chunks[0].GetReqID())
	require.Equal(t, int64(3), chunks[0].GetAllRetrieveCount())
	require.True(t, chunks[0].GetHasMoreResult())
	require.Equal(t, []int64{3}, chunks[1].GetIds().GetIntId().GetData())
	require.Equal(t, []int64{30}, chunks[1].GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.Zero(t, chunks[1].GetReqID())
	require.Zero(t, chunks[1].GetAllRetrieveCount())
	require.False(t, chunks[1].GetHasMoreResult())
}

func TestQueryStreamComputedColumnValidation(t *testing.T) {
	valid := newQueryTestChunk([]int64{1}, []int64{10})
	valid.ComputedResults = []*schemapb.FieldData{proto.Clone(valid.FieldsData[0]).(*schemapb.FieldData)}
	valid.ComputedResults[0].FieldName = "matches"
	for name, mutate := range map[string]func(*internalpb.RetrieveResults){
		"missing_name": func(r *internalpb.RetrieveResults) { r.ComputedResults[0].FieldName = "" },
		"duplicate_name": func(r *internalpb.RetrieveResults) {
			r.ComputedResults = append(r.ComputedResults, r.ComputedResults[0])
		},
		"wrong_length":   func(r *internalpb.RetrieveResults) { r.ComputedResults[0].GetScalars().GetLongData().Data = nil },
		"wrong_type":     func(r *internalpb.RetrieveResults) { r.ComputedResults[0].Type = schemapb.DataType_JSON },
		"wrong_validity": func(r *internalpb.RetrieveResults) { r.ComputedResults[0].ValidData = []bool{true, false} },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := proto.Clone(valid).(*internalpb.RetrieveResults)
			mutate(invalid)
			_, err := SplitRetrieveResult(invalid, 1)
			require.Error(t, err)
			// Reject malformed columns even on a row that would lose timestamp deduplication.
			invalid.FieldsData = append(invalid.FieldsData, makeTimestampField([]int64{1}))
			winner := proto.Clone(valid).(*internalpb.RetrieveResults)
			winner.FieldsData = append(winner.FieldsData, makeTimestampField([]int64{10}))
			child := &queryTestStream{recv: []queryTestRecv{{chunk: winner}, {chunk: invalid}}}
			stream, err := NewShardReduceStream(&internalpb.RetrieveRequest{Limit: 1}, nil, []ReduceStream{child}, 1)
			require.NoError(t, err)
			_, err = stream.Recv()
			require.Error(t, err)
			require.Equal(t, 1, child.closeCalls)
			require.NoError(t, stream.Close())
		})
	}
	for name, mutate := range map[string]func(*internalpb.RetrieveResults){
		"missing_columns": func(r *internalpb.RetrieveResults) { r.ComputedResults = nil },
		"different_name":  func(r *internalpb.RetrieveResults) { r.ComputedResults[0].FieldName = "other" },
		"different_type": func(r *internalpb.RetrieveResults) {
			r.ComputedResults[0].Type = schemapb.DataType_VarChar
			r.ComputedResults[0].GetScalars().Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"x"}}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, reverse := range []bool{false, true} {
				first, second := proto.Clone(valid).(*internalpb.RetrieveResults), proto.Clone(valid).(*internalpb.RetrieveResults)
				mutate(second)
				if reverse {
					first, second = second, first
				}
				second.Ids.GetIntId().Data[0] = 2
				stream, err := NewReduceStream(&internalpb.RetrieveRequest{Limit: 2}, nil,
					[]ReduceStream{&queryTestStream{recv: []queryTestRecv{{chunk: first}, {chunk: second}}}}, 1)
				require.NoError(t, err)
				_, err = stream.Recv()
				require.NoError(t, err)
				_, err = stream.Recv()
				require.ErrorContains(t, err, "computed")
				require.NoError(t, stream.Close())
			}
		})
	}
}

func TestQueryStreamPreservesNullableFields(t *testing.T) {
	result := newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	result.FieldsData = append(result.FieldsData,
		&schemapb.FieldData{
			Type: schemapb.DataType_VarChar, FieldId: 102,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, false, true},
				Data:      &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "", "b"}}},
			}},
		},
		&schemapb.FieldData{
			Type: schemapb.DataType_FloatVector, FieldId: 103,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: 2, ValidData: []bool{true, false, true},
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}},
			}},
		},
	)
	chunks, err := SplitRetrieveResult(result, 1)
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	for i, chunk := range chunks {
		require.Equal(t, []bool{i != 1}, chunk.GetFieldsData()[1].GetScalars().GetValidData())
		require.Equal(t, []bool{i != 1}, chunk.GetFieldsData()[2].GetVectors().GetValidData())
	}
	child := &queryTestStream{}
	for _, chunk := range chunks {
		child.recv = append(child.recv, queryTestRecv{chunk: chunk})
	}
	stream, err := NewReduceStream(&internalpb.RetrieveRequest{Limit: 3}, nil, []ReduceStream{child}, 1<<20)
	require.NoError(t, err)
	merged, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []bool{true, false, true}, merged.GetFieldsData()[1].GetScalars().GetValidData())
	require.Equal(t, []string{"a", "", "b"}, merged.GetFieldsData()[1].GetScalars().GetStringData().GetData())
	require.Equal(t, []bool{true, false, true}, merged.GetFieldsData()[2].GetVectors().GetValidData())
	require.Equal(t, []float32{1, 2, 3, 4}, merged.GetFieldsData()[2].GetVectors().GetFloatVector().GetData())
	require.NoError(t, stream.Close())
}

func TestSplitRetrieveResultAcceptsUnitThatCrossesThreshold(t *testing.T) {
	result := newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	chunkBytes := queryChunkBytes(t, result, 2) - 1

	chunks, err := SplitRetrieveResult(result, chunkBytes)
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	require.Equal(t, []int64{1, 2}, queryTestIDs(chunks[0]))
	require.Equal(t, []int64{3}, queryTestIDs(chunks[1]))
}

func TestSplitRetrieveResultEmitsOversizedUnitAlone(t *testing.T) {
	largeID := int64(1 << 56)
	result := newQueryTestChunk([]int64{1, largeID}, []int64{10, largeID})
	result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
		Type: schemapb.DataType_VarChar, FieldId: 102,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "a much larger row"}}},
		}},
	})
	firstUnitBytes := queryChunkBytes(t, result, 1)
	largeUnitBytes := queryChunkBytes(t, result, 2) - firstUnitBytes
	chunkBytes := firstUnitBytes + 1
	require.Greater(t, largeUnitBytes, chunkBytes)

	chunks, err := SplitRetrieveResult(result, chunkBytes)
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	require.Equal(t, []int64{1}, queryTestIDs(chunks[0]))
	require.Equal(t, []int64{largeID}, queryTestIDs(chunks[1]))
}

func TestSplitRetrieveResultWithGroupedUnits(t *testing.T) {
	result := newGroupQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	result.ReqID = 100
	result.AllRetrieveCount = 6

	chunks, err := SplitRetrieveResult(result, queryChunkBytes(t, result, 2))

	require.NoError(t, err)
	require.Len(t, chunks, 2)
	require.Nil(t, chunks[0].GetIds())
	require.Equal(t, []int64{1, 2}, chunks[0].GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{10, 20}, chunks[0].GetFieldsData()[1].GetScalars().GetLongData().GetData())
	require.Equal(t, int64(100), chunks[0].GetReqID())
	require.Equal(t, int64(6), chunks[0].GetAllRetrieveCount())
	require.Equal(t, []int64{3}, chunks[1].GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.Zero(t, chunks[1].GetReqID())
}

func TestSplitRetrieveResultOversizedUnitAfterEmptyPayload(t *testing.T) {
	ids := []string{"", "a long key"}
	result := &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: ids}}},
	}
	chunks, err := SplitRetrieveResult(result, 1)
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	for i, chunk := range chunks {
		require.Equal(t, ids[i:i+1], chunk.GetIds().GetStrId().GetData())
	}
}

func TestSplitRetrieveResultIncludesElementIndexBytes(t *testing.T) {
	result := makeElementLevelResult([]int64{1, 2}, []int64{10, 20}, [][]int32{{0}, {1, 2, 3, 4, 5, 6, 7, 8}})
	const expectedBytes = 8 + 8 + 4 // int64 PK, int64 timestamp, one int32 index.
	require.Equal(t, expectedBytes, queryChunkBytes(t, result, 1))
	chunks, err := SplitRetrieveResult(result, expectedBytes+1)
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	for i, chunk := range chunks {
		require.True(t, chunk.GetElementLevel())
		require.Equal(t, []int64{int64(i + 1)}, queryTestIDs(chunk))
		require.Equal(t, result.GetElementIndices()[i], chunk.GetElementIndices()[0])
	}
}

func TestOrderedReduceStreamElementFilter(t *testing.T) {
	for _, chunkBytes := range []int{1, 1 << 20} {
		left := makeElementLevelResult([]int64{1, 3}, []int64{10, 10}, [][]int32{{0, 2, 4}, {1}})
		right := makeElementLevelResult([]int64{2, 4}, []int64{10, 10}, [][]int32{{1, 3}, {0}})
		children := make([]ReduceStream, 0, 2)
		for _, input := range []*internalpb.RetrieveResults{left, right} {
			input.Status = merr.Success()
			chunks, err := SplitRetrieveResult(input, 1)
			require.NoError(t, err)
			child := &queryTestStream{}
			for _, chunk := range chunks {
				child.recv = append(child.recv, queryTestRecv{chunk: chunk})
			}
			children = append(children, child)
		}
		stream, err := NewReduceStream(&internalpb.RetrieveRequest{Limit: 4}, nil, children, chunkBytes)
		require.NoError(t, err)
		var results []*internalpb.RetrieveResults
		for {
			chunk, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			require.True(t, chunk.GetElementLevel())
			results = append(results, chunk)
		}
		require.NoError(t, stream.Close())
		var ids []int64
		for _, chunk := range results {
			ids = append(ids, queryTestIDs(chunk)...)
		}
		require.Equal(t, []int64{1, 2, 3, 4}, ids)
		got, err := queryutil.NewSortAndCheckPKPageOperator(0, nil, 3, 1).Run(context.Background(), nil, results)
		require.NoError(t, err)
		batch, err := queryutil.NewSortAndCheckPKPageOperator(0, nil, 3, 1).Run(context.Background(), nil, []*internalpb.RetrieveResults{left, right})
		require.NoError(t, err)
		require.True(t, proto.Equal(batch[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)))
	}
}

func TestOrderedReduceStreamValidatesElementChunks(t *testing.T) {
	for _, inconsistent := range []bool{false, true} {
		chunk := makeElementLevelResult([]int64{1}, []int64{10}, [][]int32{{0}})
		chunk.Status = merr.Success()
		children := []ReduceStream{&queryTestStream{recv: []queryTestRecv{{chunk: chunk}}}}
		if inconsistent {
			children = append(children, &queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{2}, []int64{20})}}})
		} else {
			chunk.ElementIndices = nil
		}
		stream, err := NewReduceStream(&internalpb.RetrieveRequest{Limit: 10}, nil, children, 1)
		require.NoError(t, err)
		_, err = stream.Recv()
		require.ErrorContains(t, err, "element")
		require.NoError(t, stream.Close())
	}
}

func TestOrderedReduceStreamEmptyElementResult(t *testing.T) {
	input := makeElementLevelResult(nil, nil, nil)
	input.Status, input.HasMoreResult = merr.Success(), true
	stream, err := NewReduceStream(&internalpb.RetrieveRequest{Limit: 1}, nil, []ReduceStream{
		&queryTestStream{recv: []queryTestRecv{{chunk: input}}},
	}, 1)
	require.NoError(t, err)
	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.True(t, chunk.GetElementLevel())
	require.True(t, chunk.GetHasMoreResult())
	require.Empty(t, queryTestIDs(chunk))
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())
}

func TestOrderedReduceStreamMergesChildChunks(t *testing.T) {
	childA := &queryTestStream{recv: []queryTestRecv{
		{chunk: newQueryTestChunk([]int64{1, 3}, []int64{10, 30})},
		{chunk: newQueryTestChunk([]int64{5}, []int64{50})},
	}}
	childB := &queryTestStream{recv: []queryTestRecv{
		{chunk: newQueryTestChunk([]int64{2, 4, 6}, []int64{20, 40, 60})},
	}}
	stream, err := NewReduceStream(
		&internalpb.RetrieveRequest{IsIterator: true, Limit: 5},
		nil,
		[]ReduceStream{childA, childB},
		queryChunkBytes(t, newQueryTestChunk([]int64{1, 2}, []int64{10, 20}), 2),
	)
	require.NoError(t, err)

	first, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, queryTestIDs(first))

	second, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, queryTestIDs(second))

	third, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{5, 6}, queryTestIDs(third))

	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, childA.closeCount())
	require.Equal(t, 1, childB.closeCount())
}

func TestOrderedReduceStreamUnlimitedQuery(t *testing.T) {
	req := &internalpb.RetrieveRequest{Limit: typeutil.Unlimited}
	stream, err := NewReduceStream(req, nil, nil, 1)
	require.NoError(t, err)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())

	req.OrderByFields = []*planpb.OrderByField{{FieldId: 101}}
	_, err = NewReduceStream(req, nil, nil, 1)
	require.Error(t, err)
}

func TestOrderedReduceStreamAcceptsBoundedOrdinaryQuery(t *testing.T) {
	child := &queryTestStream{recv: []queryTestRecv{
		{chunk: newQueryTestChunk([]int64{1, 2}, []int64{10, 20})},
	}}
	stream, err := NewReduceStream(
		&internalpb.RetrieveRequest{Limit: 2},
		nil,
		[]ReduceStream{child},
		queryChunkBytes(t, child.recv[0].chunk, 2),
	)
	require.NoError(t, err)

	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, queryTestIDs(chunk))
}

func TestOrderedReduceStreamMergesByOrderByField(t *testing.T) {
	childA := &queryTestStream{recv: []queryTestRecv{
		{chunk: newQueryTestChunk([]int64{4, 2}, []int64{10, 30})},
	}}
	childB := &queryTestStream{recv: []queryTestRecv{
		{chunk: newQueryTestChunk([]int64{3, 1}, []int64{20, 40})},
	}}
	stream, err := NewReduceStream(
		&internalpb.RetrieveRequest{
			Limit: 4,
			OrderByFields: []*planpb.OrderByField{
				{FieldId: 101, Ascending: true},
			},
		},
		nil,
		[]ReduceStream{childA, childB},
		queryChunkBytes(t, newQueryTestChunk([]int64{4, 3, 2, 1}, []int64{10, 20, 30, 40}), 4),
	)
	require.NoError(t, err)

	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{4, 3, 2, 1}, queryTestIDs(chunk))
	require.Equal(t, []int64{10, 20, 30, 40}, chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func TestOrderedReduceStreamDefersOversizedUnitToNextChunk(t *testing.T) {
	largeID := int64(1 << 56)
	result := newQueryTestChunk([]int64{1, largeID}, []int64{10, largeID})
	result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
		Type: schemapb.DataType_VarChar, FieldId: 102,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "a much larger row"}}},
		}},
	})
	child := &queryTestStream{recv: []queryTestRecv{{chunk: result}}}
	firstUnitBytes := queryChunkBytes(t, result, 1)
	chunkBytes := firstUnitBytes + 1
	largeUnitBytes := queryChunkBytes(t, result, 2) - firstUnitBytes
	require.Greater(t, largeUnitBytes, chunkBytes)

	stream, err := NewReduceStream(
		&internalpb.RetrieveRequest{IsIterator: true, Limit: 2},
		nil,
		[]ReduceStream{child},
		chunkBytes,
	)
	require.NoError(t, err)
	first, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1}, queryTestIDs(first))
	second, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{largeID}, queryTestIDs(second))
}

func TestOrderedReduceStreamRejectsDuplicatePK(t *testing.T) {
	childA := &queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{1}, []int64{10})}}}
	childB := &queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{1}, []int64{20})}}}
	stream, err := NewReduceStream(
		&internalpb.RetrieveRequest{IsIterator: true, Limit: 2},
		nil,
		[]ReduceStream{childA, childB},
		queryChunkBytes(t, newQueryTestChunk([]int64{1, 1}, []int64{10, 20}), 2),
	)
	require.NoError(t, err)

	chunk, err := stream.Recv()

	require.Nil(t, chunk)
	require.Error(t, err)
	require.Equal(t, 1, childA.closeCount())
	require.Equal(t, 1, childB.closeCount())
}

func TestUnOrderedReduceStreamGlobalPartials(t *testing.T) {
	for _, tail := range []string{"eof", "error", "canceled", "malformed"} {
		t.Run(tail, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64}}}
			request := &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}}}
			payload := func(values []int64) *internalpb.RetrieveResults {
				result := newGroupQueryTestChunk(nil, values)
				result.FieldsData = result.FieldsData[1:]
				return result
			}
			first, second := payload([]int64{30}), payload([]int64{60})
			first.AllRetrieveCount = 2
			second.AllRetrieveCount = 3
			first.ScannedTotalBytes, second.ScannedTotalBytes = 10, 20
			first.MvccTimestamp, second.MvccTimestamp = 10, 15
			child := &queryTestStream{recv: []queryTestRecv{
				{chunk: first}, {chunk: &internalpb.RetrieveResults{Status: merr.Success()}}, {chunk: second},
			}}
			var wantErr error
			switch tail {
			case "error":
				wantErr = merr.ErrServiceUnavailable
				child.recv = append(child.recv, queryTestRecv{err: wantErr})
			case "canceled":
				wantErr = context.Canceled
				child.recv = append(child.recv, queryTestRecv{err: wantErr})
			case "malformed":
				wantErr = merr.ErrServiceInternal
				child.recv = append(child.recv, queryTestRecv{chunk: payload([]int64{1, 2})})
			}
			stream, err := NewReduceStream(request, schema, []ReduceStream{child}, 1)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, stream.Close()) })
			chunk, err := stream.Recv()
			if wantErr != nil {
				require.ErrorIs(t, err, wantErr)
				require.Nil(t, chunk) // Even a late error must not expose a partial aggregate.
			} else {
				require.NoError(t, err)
				require.Equal(t, []int64{90}, chunk.FieldsData[0].GetScalars().GetLongData().GetData())
				require.EqualValues(t, 5, chunk.GetAllRetrieveCount())
				require.EqualValues(t, 30, chunk.GetScannedTotalBytes())
				require.EqualValues(t, 15, chunk.GetMvccTimestamp())
				_, err = stream.Recv()
				require.ErrorIs(t, err, io.EOF)
			}
			require.Equal(t, 1, child.closeCount())
		})
	}
}

func TestGroupedQueryWorkerOrdersBeforeLimit(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "region", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "city", DataType: schemapb.DataType_Int64},
	}}
	for _, tc := range []struct {
		name  string
		order []*planpb.OrderByField
		limit int64
		want  [][]int64
	}{
		{"plain", nil, 1, [][]int64{{4}, {2}}},
		{"unlimited", nil, typeutil.Unlimited, [][]int64{{4, 8, 9, 9}, {2, 7, 1, 8}}},
		{"city_desc_then_region", []*planpb.OrderByField{{FieldId: 101, NullsFirst: true}}, 1, [][]int64{{9}, {1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &internalpb.RetrieveRequest{GroupByFieldIds: []int64{101, 100}, Limit: tc.limit, OrderByFields: tc.order}
			order, err := orderby.ConvertFromPlanOrderByFields(req.OrderByFields, schema)
			require.NoError(t, err)
			pipeline, err := queryutil.BuildQueryReducePipeline(queryutil.PipelineNameQN, schema, req.Limit, 0, order, req.GroupByFieldIds, nil, 1<<20, nil, nil)
			require.NoError(t, err)
			segments := []*internalpb.RetrieveResults{
				newGroupQueryTestChunk([]int64{8, 7}, []int64{9, 8}),
				newGroupQueryTestChunk([]int64{1, 2}, []int64{9, 4}),
			}
			for _, segment := range segments {
				segment.FieldsData[0], segment.FieldsData[1] = segment.FieldsData[1], segment.FieldsData[0]
			}
			msg, err := pipeline.Run(t.Context(), nil, queryutil.OpMsg{queryutil.PipelineInput: segments})
			require.NoError(t, err)
			fields := msg[queryutil.PipelineOutput].(*internalpb.RetrieveResults).GetFieldsData()
			for col, want := range tc.want {
				require.Equal(t, want, fields[col].GetScalars().GetLongData().GetData())
			}
		})
	}
}

func TestOrderedReduceStreamMergesGroupedChunks(t *testing.T) {
	childA := &queryTestStream{recv: []queryTestRecv{
		{chunk: newGroupQueryTestChunk([]int64{1, 2}, []int64{2, 3})},
		{chunk: newGroupQueryTestChunk([]int64{3}, []int64{4})},
	}}
	childA.recv[0].chunk.AllRetrieveCount = 5
	childB := &queryTestStream{recv: []queryTestRecv{
		{chunk: newGroupQueryTestChunk([]int64{1, 3}, []int64{5, 6})},
	}}
	childB.recv[0].chunk.AllRetrieveCount = 6
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	req := &internalpb.RetrieveRequest{
		Limit:           typeutil.Unlimited,
		GroupByFieldIds: []int64{100},
		Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 101}},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
	}
	batch := agg.NewGroupAggReducer(req.GroupByFieldIds, req.Aggregates, req.Limit, schema)
	partials, err := batch.DecodeInternalResults([]*internalpb.RetrieveResults{childA.recv[0].chunk, childA.recv[1].chunk, childB.recv[0].chunk})
	require.NoError(t, err)
	want, err := batch.Merge(t.Context(), partials)
	require.NoError(t, err)
	stream, err := NewReduceStream(req, schema, []ReduceStream{childA, childB}, 1<<20)
	require.NoError(t, err)
	require.IsType(t, &OrderedReduceStream{}, stream)

	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Nil(t, chunk.GetIds())
	require.Equal(t, int64(11), chunk.GetAllRetrieveCount())
	groups := chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData()
	counts := chunk.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	require.Equal(t, []int64{1, 2, 3}, groups)
	require.Equal(t, []int64{7, 3, 10}, counts)
	batchKeys := want.GetFieldDatas()[0].GetScalars().GetLongData().GetData()
	require.ElementsMatch(t, batchKeys, groups)
	for i, key := range batchKeys {
		require.Equal(t, counts[key-1], want.GetFieldDatas()[1].GetScalars().GetLongData().GetData()[i])
	}

	chunk, err = stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, childA.closeCount())
	require.Equal(t, 1, childB.closeCount())
}

func TestOrderedGroupsStopWithoutReadingTail(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
	}}
	req := &internalpb.RetrieveRequest{
		GroupByFieldIds: []int64{100},
		Limit:           2,
		Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 100}},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
	}
	for _, budget := range []int{1, 1 << 20} {
		var workers []*queryTestStream
		var shards []ReduceStream
		for range 2 {
			var children []ReduceStream
			for range 2 {
				worker := &queryTestStream{recv: []queryTestRecv{
					{chunk: newGroupQueryTestChunk([]int64{1}, []int64{3})},
					{chunk: newGroupQueryTestChunk([]int64{2}, []int64{5})},
					{err: io.ErrUnexpectedEOF},
				}}
				children = append(children, worker)
				workers = append(workers, worker)
			}
			shard, err := NewShardReduceStream(req, schema, children, budget)
			require.NoError(t, err)
			shards = append(shards, shard)
		}
		root, err := NewReduceStream(req, schema, shards, budget)
		require.NoError(t, err)
		var keys, counts []int64
		for len(keys) < 2 {
			out, err := root.Recv()
			require.NoError(t, err)
			keys = append(keys, out.FieldsData[0].GetScalars().GetLongData().GetData()...)
			counts = append(counts, out.FieldsData[1].GetScalars().GetLongData().GetData()...)
			if budget == 1 && len(keys) == 1 {
				for _, worker := range workers {
					require.Len(t, worker.recv, 2, "first group should not need the next Chunk")
				}
			}
		}
		require.Equal(t, []int64{1, 2}, keys)
		require.Equal(t, []int64{12, 20}, counts)
		for _, worker := range workers {
			require.Equal(t, 1, worker.closeCount())
			require.Len(t, worker.recv, 1)
		}
		_, err = root.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
}

func TestOrderedGroupsOversizedLastUnit(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "key", DataType: schemapb.DataType_VarChar}}}
	req := &internalpb.RetrieveRequest{
		Limit:           2,
		GroupByFieldIds: []int64{100},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
	}
	keys := []string{"a", "b much larger than the chunk"}
	field := &schemapb.FieldData{Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
		Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: keys}},
	}}}
	worker := &queryTestStream{recv: []queryTestRecv{
		{chunk: &internalpb.RetrieveResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{field}, AllRetrieveCount: 10}},
		{err: io.ErrUnexpectedEOF},
	}}
	stream, err := NewReduceStream(req, schema, []ReduceStream{worker}, 8)
	require.NoError(t, err)
	for i, key := range keys {
		out, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []string{key}, out.FieldsData[0].GetScalars().GetStringData().GetData())
		if i == 0 {
			require.EqualValues(t, 10, out.GetAllRetrieveCount())
		} else {
			require.Zero(t, out.GetAllRetrieveCount())
		}
	}
	require.Equal(t, 1, worker.closeCount())
}

func TestOrderedGroupsMaxGroupsAppliesToVisitedKeys(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64}}}
	for _, limit := range []int64{2, typeutil.Unlimited} {
		req := &internalpb.RetrieveRequest{
			GroupByFieldIds: []int64{100},
			Limit:           limit,
			OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
		}
		var children []ReduceStream
		for _, keys := range [][]int64{{1, 3}, {2, 4}} {
			partial := newGroupQueryTestChunk(keys, nil)
			partial.FieldsData = partial.FieldsData[:1]
			children = append(children, &queryTestStream{recv: []queryTestRecv{{chunk: partial}}})
		}
		root, err := NewReduceStream(req, schema, children, 1<<20)
		require.NoError(t, err)
		root.(*OrderedReduceStream).groups.maxGroups = 2
		out, err := root.Recv()
		if limit == typeutil.Unlimited {
			require.ErrorContains(t, err, "too many groups (3)")
		} else {
			require.NoError(t, err)
			require.Equal(t, []int64{1, 2}, out.FieldsData[0].GetScalars().GetLongData().GetData())
		}
		require.NoError(t, root.Close())
	}
}

func TestOrderedGroupReduceStreamEmptyChildren(t *testing.T) {
	for _, test := range []struct {
		name        string
		emptyShard  bool
		emptyWorker bool
		withData    bool
	}{
		{name: "empty_shard", emptyShard: true, withData: true},
		{name: "empty_worker", emptyWorker: true, withData: true},
		{name: "all_empty_shards", emptyShard: true},
		{name: "all_empty_worker_and_shard", emptyShard: true, emptyWorker: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
			}}
			request := &internalpb.RetrieveRequest{
				Limit:           typeutil.Unlimited,
				GroupByFieldIds: []int64{100},
				Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 101}},
				OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
			}
			children := make([]ReduceStream, 0, 3)
			if test.emptyShard {
				for range 2 {
					shard, err := NewReduceStream(request, schema, nil, 1)
					require.NoError(t, err)
					children = append(children, shard)
				}
			}
			var expectedCount, expectedBytes, expectedCost, expectedMVCC int64
			if test.emptyWorker {
				payload, err := agg.NewGroupAggReducer(request.GroupByFieldIds, request.Aggregates, -1, schema).EncodePartial(&agg.PartialAggregationResult{})
				require.NoError(t, err)
				payload.Status = merr.Success()
				payload.AllRetrieveCount = 3
				payload.ScannedTotalBytes = 11
				payload.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 101}
				payload.HasMoreResult = true
				payload.MvccTimestamp = 20
				chunks, err := SplitRetrieveResult(payload, 1)
				require.NoError(t, err)
				require.Len(t, chunks, 1)
				worker := &queryTestStream{recv: []queryTestRecv{{chunk: chunks[0]}}}
				shard, err := NewReduceStream(request, schema, []ReduceStream{worker}, 1)
				require.NoError(t, err)
				children = append(children, shard)
				expectedCount, expectedBytes, expectedCost, expectedMVCC = 3, 11, 101, 20
			}
			if test.withData {
				payload := newGroupQueryTestChunk([]int64{7}, []int64{2})
				payload.AllRetrieveCount = 2
				payload.ScannedTotalBytes = 13
				payload.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 202}
				payload.MvccTimestamp = 30
				worker := &queryTestStream{recv: []queryTestRecv{{chunk: payload}}}
				shard, err := NewReduceStream(request, schema, []ReduceStream{worker}, 1)
				require.NoError(t, err)
				children = append(children, shard)
				expectedCount += 2
				expectedBytes += 13
				expectedCost += 202
				expectedMVCC = 30
			}
			root, err := NewReduceStream(request, schema, children, 1)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, root.Close()) })
			result, err := root.Recv()
			require.NoError(t, err)
			require.Len(t, result.GetFieldsData(), 2)
			groups := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
			counts := result.GetFieldsData()[1].GetScalars().GetLongData().GetData()
			if test.withData {
				require.Equal(t, []int64{7}, groups)
				require.Equal(t, []int64{2}, counts)
			} else {
				require.Empty(t, groups)
				require.Empty(t, counts)
			}
			require.Equal(t, expectedCount, result.GetAllRetrieveCount())
			require.Equal(t, expectedBytes, result.GetScannedTotalBytes())
			require.Equal(t, expectedCost, result.GetCostAggregation().GetTotalRelatedDataSize())
			require.Equal(t, uint64(expectedMVCC), result.GetMvccTimestamp())
			require.Equal(t, test.emptyWorker, result.GetHasMoreResult())
			result, err = root.Recv()
			require.Nil(t, result)
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestOrderedGroupReduceStreamPartialContracts(t *testing.T) {
	for _, test := range []struct {
		name    string
		op      planpb.AggregateOp
		value   int64
		average bool
	}{
		{name: "sum", op: planpb.AggregateOp_sum, value: 210},
		{name: "min", op: planpb.AggregateOp_min, value: 60},
		{name: "max", op: planpb.AggregateOp_max, value: 150},
		{name: "avg", op: planpb.AggregateOp_sum, value: 90, average: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64, Nullable: true},
			}}
			request := &internalpb.RetrieveRequest{
				Limit:           typeutil.Unlimited,
				GroupByFieldIds: []int64{100},
				Aggregates:      []*planpb.Aggregate{{Op: test.op, FieldId: 101}},
				OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
			}
			if test.average {
				request.Aggregates = append(request.Aggregates, &planpb.Aggregate{Op: planpb.AggregateOp_count, FieldId: 101})
			}
			payload := func(groups, values, counts []int64, validity []bool) *internalpb.RetrieveResults {
				result := newGroupQueryTestChunk(groups, values)
				typeutil.SetFieldDataValidData(result.FieldsData[1], validity)
				if test.average {
					count := newGroupQueryTestChunk(groups, counts).FieldsData[1]
					result.FieldsData = append(result.FieldsData, count)
				}
				return result
			}
			first := int64(150)
			if test.average {
				first = 30
			}
			inputs := [][]*internalpb.RetrieveResults{
				{{Status: merr.Success(), AllRetrieveCount: 3}, payload([]int64{7, 9}, []int64{0, 0}, []int64{0, 0}, []bool{false, false})},
				{payload([]int64{7, 8}, []int64{first, 0}, []int64{2, 1}, []bool{true, true})},
				{payload([]int64{7}, []int64{60}, []int64{3}, []bool{true})},
			}
			inputs[1][0].AllRetrieveCount = 4
			shards := make([]ReduceStream, 0, len(inputs))
			for _, chunks := range inputs {
				worker := &queryTestStream{}
				for _, chunk := range chunks {
					split, err := SplitRetrieveResult(chunk, 1)
					require.NoError(t, err)
					for _, part := range split {
						worker.recv = append(worker.recv, queryTestRecv{chunk: part})
					}
				}
				shard, err := NewReduceStream(request, schema, []ReduceStream{worker}, 1)
				require.NoError(t, err)
				shards = append(shards, shard)
			}
			root, err := NewReduceStream(request, schema, shards, 1)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, root.Close()) })
			seen := map[int64]bool{}
			var count int64
			for {
				chunk, err := root.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				count += chunk.GetAllRetrieveCount()
				group := chunk.FieldsData[0].GetScalars().GetLongData().GetData()[0]
				require.False(t, seen[group])
				seen[group] = true
				field := chunk.FieldsData[1]
				validity := typeutil.GetFieldDataValidData(field)
				require.Equal(t, validity, field.GetValidData())
				require.Equal(t, validity, field.GetScalars().GetValidData())
				if group == 9 {
					require.Equal(t, []bool{false}, validity)
				} else {
					require.Equal(t, []bool{true}, validity)
					want := int64(0)
					if group == 7 {
						want = test.value
					}
					require.Equal(t, []int64{want}, field.GetScalars().GetLongData().GetData())
				}
				if test.average {
					average, err := agg.ComputeAvgFromSumAndCount(field, chunk.FieldsData[2])
					require.NoError(t, err)
					switch group {
					case 7:
						require.Equal(t, []float64{18}, average.GetScalars().GetDoubleData().GetData())
					case 9:
						require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(average))
					}
				}
			}
			require.Len(t, seen, 3)
			require.Equal(t, int64(7), count)
		})
	}
}

// TestUnOrderedReduceStreamMergesVarianceState streams the (mean, count, m2)
// state of var_pop in 1-row chunks through 2 shards, global and grouped, and
// checks the merged variance, including a group whose only state is empty.
func TestUnOrderedReduceStreamMergesVarianceState(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Double, Nullable: true},
	}}
	double := func(fieldID int64, data []float64, valid []bool) *schemapb.FieldData {
		field := &schemapb.FieldData{
			Type: schemapb.DataType_Double, FieldId: fieldID,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: data}},
			}},
		}
		typeutil.SetFieldDataValidData(field, valid)
		return field
	}
	// payload encodes 1 (mean, count, m2) state per group. A group with count 0
	// has NULL mean and m2.
	payload := func(groupBy bool, groups []int64, means []float64, counts []int64, m2s []float64) *internalpb.RetrieveResults {
		valid := make([]bool, len(counts))
		for i, n := range counts {
			valid[i] = n > 0
		}
		result := newGroupQueryTestChunk(groups, counts)
		fields := []*schemapb.FieldData{double(101, means, valid), result.FieldsData[1], double(101, m2s, valid)}
		if groupBy {
			fields = append([]*schemapb.FieldData{result.FieldsData[0]}, fields...)
		}
		result.FieldsData = fields
		return result
	}
	for _, mode := range []string{"global", "grouped", "ordered_grouped"} {
		t.Run(mode, func(t *testing.T) {
			groupBy := mode != "global"
			ordered := mode == "ordered_grouped"
			request := &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{
				{Op: planpb.AggregateOp_mean, FieldId: 101},
				{Op: planpb.AggregateOp_count, FieldId: 101},
				{Op: planpb.AggregateOp_m2, FieldId: 101},
			}}
			// Values: group 7 holds 1, 2 on shard 0 and 3, 4 on shard 1, group 8
			// holds 10, and group 9 has no values. The global query sees 1 to 4.
			inputs := [][]*internalpb.RetrieveResults{
				{payload(groupBy, []int64{7}, []float64{1.5}, []int64{2}, []float64{0.5})},
				{
					payload(groupBy, []int64{9}, []float64{0}, []int64{0}, []float64{0}),
					payload(groupBy, []int64{7}, []float64{3.5}, []int64{2}, []float64{0.5}),
				},
			}
			want := map[int64]float64{0: 1.25}
			if groupBy {
				request.GroupByFieldIds = []int64{100}
				request.Limit = typeutil.Unlimited
				inputs[0] = append(inputs[0], payload(groupBy, []int64{8}, []float64{10}, []int64{1}, []float64{0}))
				want = map[int64]float64{7: 1.25, 8: 0}
			}
			if ordered {
				request.OrderByFields = []*planpb.OrderByField{{FieldId: 100, Ascending: true}}
				inputs[1][0], inputs[1][1] = inputs[1][1], inputs[1][0]
			}
			shards := make([]ReduceStream, 0, len(inputs))
			for _, chunks := range inputs {
				worker := &queryTestStream{}
				for _, chunk := range chunks {
					split, err := SplitRetrieveResult(chunk, 1)
					require.NoError(t, err)
					for _, part := range split {
						worker.recv = append(worker.recv, queryTestRecv{chunk: part})
					}
				}
				shard, err := NewReduceStream(request, schema, []ReduceStream{worker}, 1)
				require.NoError(t, err)
				shards = append(shards, shard)
			}
			root, err := NewReduceStream(request, schema, shards, 1)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, root.Close()) })
			got := map[int64]float64{}
			nulls := 0
			for {
				chunk, err := root.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				cols := chunk.GetFieldsData()
				varPop, err := agg.ComputeVarianceFromCountAndM2("var_pop", cols[len(cols)-2], cols[len(cols)-1])
				require.NoError(t, err)
				group := int64(0)
				if groupBy {
					group = cols[0].GetScalars().GetLongData().GetData()[0]
				}
				if !typeutil.GetFieldDataValidData(varPop)[0] {
					nulls++
					continue
				}
				got[group] = varPop.GetScalars().GetDoubleData().GetData()[0]
			}
			require.Equal(t, want, got)
			require.Equal(t, map[bool]int{false: 0, true: 1}[groupBy], nulls)
		})
	}
}

func TestOrderedGroupReduceStreamRejectsMalformedPartials(t *testing.T) {
	for _, test := range []string{"column_count", "row_count", "validity_count"} {
		t.Run(test, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
			}}
			request := &internalpb.RetrieveRequest{
				Limit:           typeutil.Unlimited,
				GroupByFieldIds: []int64{100},
				Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
				OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
			}
			payload := newGroupQueryTestChunk([]int64{1}, []int64{2})
			switch test {
			case "column_count":
				payload.FieldsData = payload.FieldsData[:1]
			case "row_count":
				payload.FieldsData[1].GetScalars().GetLongData().Data = nil
			case "validity_count":
				typeutil.SetFieldDataValidData(payload.FieldsData[1], []bool{true, false})
			}
			child := &queryTestStream{recv: []queryTestRecv{{chunk: payload}}}
			stream, err := NewReduceStream(request, schema, []ReduceStream{child}, 64)
			require.NoError(t, err)
			chunk, err := stream.Recv()
			require.Nil(t, chunk)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Equal(t, 1, child.closeCount())
			require.Nil(t, stream.(*OrderedReduceStream).groups)
		})
	}
}

func TestOrderedGroupReduceStreamRejectsUnorderedKeys(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	request := &internalpb.RetrieveRequest{
		Limit:           typeutil.Unlimited,
		GroupByFieldIds: []int64{100},
		Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
	}
	for _, test := range []struct {
		name      string
		chunks    []*internalpb.RetrieveResults
		chunkSize int
		wantFirst []int64
	}{
		{
			name:      "out_of_order_in_chunk",
			chunks:    []*internalpb.RetrieveResults{newGroupQueryTestChunk([]int64{2, 1}, []int64{20, 10})},
			chunkSize: 64,
		},
		{
			name:      "duplicate_in_chunk",
			chunks:    []*internalpb.RetrieveResults{newGroupQueryTestChunk([]int64{1, 1, 2}, []int64{10, 20, 30})},
			chunkSize: 64,
		},
		{
			name: "duplicate_across_chunks",
			chunks: []*internalpb.RetrieveResults{
				newGroupQueryTestChunk([]int64{1}, []int64{10}),
				newGroupQueryTestChunk([]int64{1}, []int64{20}),
			},
			chunkSize: 1,
			wantFirst: []int64{1},
		},
		{
			name: "out_of_order_across_chunks",
			chunks: []*internalpb.RetrieveResults{
				newGroupQueryTestChunk([]int64{2}, []int64{20}),
				newGroupQueryTestChunk([]int64{1}, []int64{10}),
			},
			chunkSize: 1,
			wantFirst: []int64{2},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			recvs := make([]queryTestRecv, 0, len(test.chunks))
			for _, c := range test.chunks {
				recvs = append(recvs, queryTestRecv{chunk: c})
			}
			child := &queryTestStream{recv: recvs}
			stream, err := NewReduceStream(request, schema, []ReduceStream{child}, test.chunkSize)
			require.NoError(t, err)
			if len(test.wantFirst) > 0 {
				first, err := stream.Recv()
				require.NoError(t, err)
				require.Equal(t, test.wantFirst, first.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			}
			chunk, err := stream.Recv()
			require.Nil(t, chunk)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Equal(t, 1, child.closeCount())
			require.Nil(t, stream.(*OrderedReduceStream).groups)
		})
	}
}

func TestOrderedGroupReduceStreamTerminalEOFAndLateMetadata(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	request := &internalpb.RetrieveRequest{
		Limit:           typeutil.Unlimited,
		GroupByFieldIds: []int64{100},
		Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
	}

	t.Run("terminal_eof", func(t *testing.T) {
		first := newGroupQueryTestChunk([]int64{1}, []int64{10})
		first.AllRetrieveCount = 3
		child := &queryTestStream{recv: []queryTestRecv{{chunk: first}}}
		stream, err := NewReduceStream(request, schema, []ReduceStream{child}, 1)
		require.NoError(t, err)
		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, int64(3), chunk.GetAllRetrieveCount())
		chunk, err = stream.Recv()
		require.Nil(t, chunk)
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 1, child.closeCount())
	})

	t.Run("late_metadata_not_discarded", func(t *testing.T) {
		first := newGroupQueryTestChunk([]int64{1}, []int64{10})
		child := &queryTestStream{recv: []queryTestRecv{{chunk: first}}}
		stream, err := NewReduceStream(request, schema, []ReduceStream{child}, 1)
		require.NoError(t, err)
		_, err = stream.Recv()
		require.NoError(t, err)

		rs := stream.(*OrderedReduceStream)
		rs.metadataEmitted = false
		rs.metadata = &internalpb.RetrieveResults{
			Status:           merr.Success(),
			AllRetrieveCount: 5,
			MvccTimestamp:    42,
		}

		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, int64(5), chunk.GetAllRetrieveCount())
		require.Equal(t, uint64(42), chunk.GetMvccTimestamp())
		require.True(t, rs.metadataEmitted)
		require.Nil(t, rs.metadata)
		require.Equal(t, 1, child.closeCount())

		chunk, err = stream.Recv()
		require.Nil(t, chunk)
		require.ErrorIs(t, err, io.EOF)
	})
}

func TestOrderedGroupReduceStreamLimitValidation(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}

	for _, limit := range []int64{0, -2} {
		request := &internalpb.RetrieveRequest{
			Limit:           limit,
			GroupByFieldIds: []int64{100},
			Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
		}
		_, err := NewReduceStream(request, schema, nil, 64)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}

	request := &internalpb.RetrieveRequest{
		Limit:           typeutil.Unlimited,
		GroupByFieldIds: []int64{100},
		Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: false}},
	}
	child := &queryTestStream{recv: []queryTestRecv{{chunk: newGroupQueryTestChunk([]int64{2, 1}, []int64{20, 10})}}}
	stream, err := NewReduceStream(request, schema, []ReduceStream{child}, 64)
	require.NoError(t, err)
	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{2, 1}, chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestOrderedGroupReduceStreamDrainsOutputChunksQueue(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	request := &internalpb.RetrieveRequest{
		Limit:           2,
		GroupByFieldIds: []int64{100},
		Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
	}
	child := &queryTestStream{}
	stream, err := NewReduceStream(request, schema, []ReduceStream{child}, 64)
	require.NoError(t, err)

	rs := stream.(*OrderedReduceStream)
	rs.groups.produced = 2
	rs.outputChunks = []*internalpb.RetrieveResults{
		newGroupQueryTestChunk([]int64{1}, []int64{10}),
		newGroupQueryTestChunk([]int64{2}, []int64{20}),
	}

	first, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{1}, first.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.False(t, rs.finished)
	require.Equal(t, 0, child.closeCount())
	require.Len(t, rs.outputChunks, 1)

	second, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{2}, second.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.True(t, rs.finished)
	require.Nil(t, rs.outputChunks)
	require.Equal(t, 1, child.closeCount())

	eofChunk, err := stream.Recv()
	require.Nil(t, eofChunk)
	require.ErrorIs(t, err, io.EOF)
}

func TestGroupReduceStreamFallsBackWithoutCompleteOrder(t *testing.T) {
	makeStringSumChunk := func(keys []string, vals []int64) *internalpb.RetrieveResults {
		return &internalpb.RetrieveResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: keys}},
				}}},
				{Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}},
				}}},
			},
			AllRetrieveCount: int64(len(keys)),
		}
	}

	t.Run("unordered_empty_order_by_fields_drains_all_children", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "group", DataType: schemapb.DataType_VarChar},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
		}}
		request := &internalpb.RetrieveRequest{
			Limit:           1,
			GroupByFieldIds: []int64{100},
			Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
		}
		childA := &queryTestStream{recv: []queryTestRecv{{chunk: makeStringSumChunk([]string{"B", "A"}, []int64{1, 3})}}}
		childB := &queryTestStream{recv: []queryTestRecv{{chunk: makeStringSumChunk([]string{"A"}, []int64{2})}}}

		stream, err := NewReduceStream(request, schema, []ReduceStream{childA, childB}, 1<<20)
		require.NoError(t, err)
		require.IsType(t, &UnOrderedReduceStream{}, stream)

		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []string{"A"}, chunk.GetFieldsData()[0].GetScalars().GetStringData().GetData())
		require.Equal(t, []int64{5}, chunk.GetFieldsData()[1].GetScalars().GetLongData().GetData())

		eofChunk, err := stream.Recv()
		require.Nil(t, eofChunk)
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 1, childA.closeCount())
		require.Equal(t, 1, childB.closeCount())
	})

	t.Run("partial_multi_key_order_falls_back", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "g1", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "g2", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "v", DataType: schemapb.DataType_Int64},
		}}
		makeMultiChunk := func(g1, g2, v []int64) *internalpb.RetrieveResults {
			c := newGroupQueryTestChunk(g1, g2)
			c.FieldsData = append(c.FieldsData, newGroupQueryTestChunk(g1, v).FieldsData[1])
			return c
		}
		request := &internalpb.RetrieveRequest{
			Limit:           1,
			GroupByFieldIds: []int64{100, 101},
			Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 102}},
			OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true}},
		}
		childA := &queryTestStream{recv: []queryTestRecv{{chunk: makeMultiChunk([]int64{1, 1}, []int64{20, 10}, []int64{2, 3})}}}
		childB := &queryTestStream{recv: []queryTestRecv{{chunk: makeMultiChunk([]int64{1}, []int64{10}, []int64{4})}}}

		stream, err := NewReduceStream(request, schema, []ReduceStream{childA, childB}, 1<<20)
		require.NoError(t, err)
		require.IsType(t, &UnOrderedReduceStream{}, stream)

		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []int64{1}, chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData())
		require.Equal(t, []int64{10}, chunk.GetFieldsData()[1].GetScalars().GetLongData().GetData())
		require.Equal(t, []int64{7}, chunk.GetFieldsData()[2].GetScalars().GetLongData().GetData())
	})

	t.Run("complete_reordered_group_keys_use_ordered_stream", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "g1", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "g2", DataType: schemapb.DataType_Int64},
		}}
		request := &internalpb.RetrieveRequest{
			Limit:           1,
			GroupByFieldIds: []int64{100, 101},
			OrderByFields: []*planpb.OrderByField{
				{FieldId: 101, Ascending: true},
				{FieldId: 100, Ascending: true},
			},
		}
		stream, err := NewReduceStream(request, schema, nil, 64)
		require.NoError(t, err)
		require.IsType(t, &OrderedReduceStream{}, stream)
		require.NoError(t, stream.Close())
	})
}

func makeTimestampField(timestamps []int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		Type: schemapb.DataType_Int64, FieldName: "timestamp", FieldId: common.TimeStampField,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: timestamps}},
		}},
	}
}

func makeElementLevelResult(pks, timestamps []int64, elemIndices [][]int32) *internalpb.RetrieveResults {
	indices := make([]*internalpb.ElementIndices, len(elemIndices))
	for i, elements := range elemIndices {
		indices[i] = &internalpb.ElementIndices{Indices: elements}
	}
	return &internalpb.RetrieveResults{
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
		FieldsData: []*schemapb.FieldData{{
			Type: schemapb.DataType_Int64, FieldId: common.TimeStampField,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: timestamps}},
			}},
		}},
		ElementLevel: true, ElementIndices: indices,
	}
}

func newQueryTestChunk(ids, values []int64) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:    schemapb.DataType_Int64,
				FieldId: 101,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
					},
				},
			},
		},
	}
}

func newGroupQueryTestChunk(groups, values []int64) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				Type:    schemapb.DataType_Int64,
				FieldId: 100,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: groups}},
				}},
			},
			{
				Type:    schemapb.DataType_Int64,
				FieldId: 101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
				}},
			},
		},
	}
}

func queryChunkBytes(t *testing.T, result *internalpb.RetrieveResults, unitCount int) int {
	t.Helper()
	buffer := orderedChildBuffer{sizeRow: queryutil.NewOrderedRowSizeCalculator(result.GetFieldsData(), result.GetComputedResults(), nil).RowSize}
	bytes := 0
	for row := 0; row < unitCount; row++ {
		unitBytes, err := buffer.reducibleByteSize(queryReduceUnit{result: result, rowIndex: int64(row)})
		require.NoError(t, err)
		bytes += unitBytes
	}
	return bytes
}

func queryTestIDs(result *internalpb.RetrieveResults) []int64 {
	return result.GetIds().GetIntId().GetData()
}

type queryTestRecv struct {
	chunk *internalpb.RetrieveResults
	err   error
}

type queryTestStream struct {
	mu         sync.Mutex
	recv       []queryTestRecv
	closeCalls int
}

func (s *queryTestStream) Recv() (*internalpb.RetrieveResults, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.recv) == 0 {
		return nil, io.EOF
	}
	next := s.recv[0]
	s.recv = s.recv[1:]
	return next.chunk, next.err
}

func (s *queryTestStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return nil
}

func (*queryTestStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, errors.New("not implemented")
}

func (s *queryTestStream) closeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeCalls
}
