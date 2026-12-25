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

	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, queryChunkBytes(t, result, 2), func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})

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
			err := SplitRetrieveResult(invalid, 1, func(*internalpb.RetrieveResults) error { return nil })
			require.Error(t, err)
			// Reject malformed columns even on a row that would lose timestamp deduplication.
			invalid.FieldsData = append(invalid.FieldsData, makeTimestampField([]int64{1}))
			winner := proto.Clone(valid).(*internalpb.RetrieveResults)
			winner.FieldsData = append(winner.FieldsData, makeTimestampField([]int64{10}))
			child := &queryTestStream{recv: []queryTestRecv{{chunk: winner}, {chunk: invalid}}}
			stream, err := NewShardReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 1}, nil, []ReduceStream{child}, 1)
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
				stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 2}, nil,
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
	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, 1, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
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
	stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 3}, nil, []ReduceStream{child}, 1<<20)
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

	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, chunkBytes, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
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

	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, chunkBytes, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	require.Equal(t, []int64{1}, queryTestIDs(chunks[0]))
	require.Equal(t, []int64{largeID}, queryTestIDs(chunks[1]))
}

func TestSplitRetrieveResultWithGroupedUnits(t *testing.T) {
	result := newGroupQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	result.ReqID = 100
	result.AllRetrieveCount = 6

	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, queryChunkBytes(t, result, 2), func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})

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
	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, 1, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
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
	var chunks []*internalpb.RetrieveResults
	err := SplitRetrieveResult(result, expectedBytes+1, func(chunk *internalpb.RetrieveResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	for i, chunk := range chunks {
		require.True(t, chunk.GetElementLevel())
		require.Equal(t, []int64{int64(i + 1)}, queryTestIDs(chunk))
		require.Equal(t, result.GetElementIndices()[i], chunk.GetElementIndices()[0])
	}
}

func TestSplitRetrieveResultReusesSingleChunk(t *testing.T) {
	for _, shape := range []string{"plain", "nullable", "grouped", "elements", "string_pk", "computed", "empty"} {
		t.Run(shape, func(t *testing.T) {
			var result *internalpb.RetrieveResults
			switch shape {
			case "plain":
				result = newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
			case "nullable":
				result = newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
				result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
					Type: schemapb.DataType_FloatVector, FieldId: 200,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						Dim: 2, ValidData: []bool{true, false, true},
						Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}},
					}},
				})
			case "grouped":
				result = newGroupQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
			case "elements":
				result = makeElementLevelResult([]int64{1, 2}, []int64{10, 20}, [][]int32{{0}, {1, 2}})
			case "string_pk":
				result = &internalpb.RetrieveResults{
					Status: merr.Success(),
					Ids:    &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b"}}}},
					FieldsData: []*schemapb.FieldData{{
						Type: schemapb.DataType_Int64, FieldId: 101,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20}}},
						}},
					}},
				}
			case "computed":
				result = newQueryTestChunk([]int64{1, 2}, []int64{10, 20})
				comp := proto.Clone(result.FieldsData[0]).(*schemapb.FieldData)
				comp.FieldName = "score"
				result.ComputedResults = []*schemapb.FieldData{comp}
			case "empty":
				result = &internalpb.RetrieveResults{
					Status:           merr.Success(),
					Ids:              &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}},
					AllRetrieveCount: 0,
				}
			}
			result.ReqID = 42
			result.AllRetrieveCount = 5
			result.HasMoreResult = true
			result.MvccTimestamp = 99
			result.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 123}
			before := proto.Clone(result)

			var chunks []*internalpb.RetrieveResults
			err := SplitRetrieveResult(result, 256*1024, func(chunk *internalpb.RetrieveResults) error {
				chunks = append(chunks, chunk)
				return nil
			})
			require.NoError(t, err)
			require.Len(t, chunks, 1)
			require.Same(t, result, chunks[0])
			require.True(t, proto.Equal(before, result))
		})
	}
}

func TestSplitRetrieveResultSingleChunkThreshold(t *testing.T) {
	result := newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	firstBytes := queryChunkBytes(t, result, 1)
	allBytes := queryChunkBytes(t, result, 3)
	for _, tc := range []struct {
		name       string
		input      *internalpb.RetrieveResults
		chunkBytes int
		wantChunks int
	}{
		{"below", result, allBytes + 1, 1},
		{"exact", result, allBytes, 1},
		{"crossed_by_last_unit", result, allBytes - 1, 1},
		{"multiple", result, firstBytes, 3},
		{"oversized_unit", newQueryTestChunk([]int64{1}, []int64{10}), 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var chunks []*internalpb.RetrieveResults
			err := SplitRetrieveResult(tc.input, tc.chunkBytes, func(chunk *internalpb.RetrieveResults) error {
				chunks = append(chunks, chunk)
				return nil
			})
			require.NoError(t, err)
			require.Len(t, chunks, tc.wantChunks)
			if tc.wantChunks == 1 {
				require.Same(t, tc.input, chunks[0])
			} else {
				for i, chunk := range chunks {
					require.NotSame(t, tc.input, chunk)
					require.Equal(t, []int64{int64(i + 1)}, queryTestIDs(chunk))
				}
			}
		})
	}
}

func TestSplitRetrieveResultSingleChunkStillValidates(t *testing.T) {
	t.Run("non_ok_status", func(t *testing.T) {
		result := newQueryTestChunk([]int64{1}, []int64{10})
		result.Status = merr.Status(merr.WrapErrServiceInternalMsg("failed"))
		emitted := 0
		err := SplitRetrieveResult(result, 256*1024, func(*internalpb.RetrieveResults) error {
			emitted++
			return nil
		})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Zero(t, emitted)
	})
	t.Run("missing_element_indices", func(t *testing.T) {
		result := newQueryTestChunk([]int64{1, 2}, []int64{10, 20})
		result.ElementLevel = true
		emitted := 0
		err := SplitRetrieveResult(result, 256*1024, func(*internalpb.RetrieveResults) error {
			emitted++
			return nil
		})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Zero(t, emitted)
	})
	t.Run("nil_callback", func(t *testing.T) {
		err := SplitRetrieveResult(newQueryTestChunk([]int64{1}, []int64{10}), 256*1024, nil)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	})
}

func TestSplitRetrieveResultStopsOnSendError(t *testing.T) {
	result := newQueryTestChunk([]int64{1, 2, 3}, []int64{10, 20, 30})
	sendErr := errors.New("stream canceled")
	emitted := 0
	err := SplitRetrieveResult(result, 1, func(chunk *internalpb.RetrieveResults) error {
		emitted++
		if emitted == 1 {
			require.Equal(t, []int64{1}, queryTestIDs(chunk))
			return sendErr
		}
		return nil
	})
	require.ErrorIs(t, err, sendErr)
	require.Equal(t, 1, emitted)
}

func TestOrderedReduceStreamElementFilter(t *testing.T) {
	for _, chunkBytes := range []int{1, 1 << 20} {
		left := makeElementLevelResult([]int64{1, 3}, []int64{10, 10}, [][]int32{{0, 2, 4}, {1}})
		right := makeElementLevelResult([]int64{2, 4}, []int64{10, 10}, [][]int32{{1, 3}, {0}})
		children := make([]ReduceStream, 0, 2)
		for _, input := range []*internalpb.RetrieveResults{left, right} {
			input.Status = merr.Success()
			var chunks []*internalpb.RetrieveResults
			err := SplitRetrieveResult(input, 1, func(chunk *internalpb.RetrieveResults) error {
				chunks = append(chunks, chunk)
				return nil
			})
			require.NoError(t, err)
			child := &queryTestStream{}
			for _, chunk := range chunks {
				child.recv = append(child.recv, queryTestRecv{chunk: chunk})
			}
			children = append(children, child)
		}
		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 4}, nil, children, chunkBytes)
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
		// PK 1 (3 elements) + PK 2 (2 elements) = 5 elements satisfies Limit=4.
		require.Equal(t, []int64{1, 2}, ids)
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
		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 10}, nil, children, 1)
		require.NoError(t, err)
		_, err = stream.Recv()
		require.ErrorContains(t, err, "element")
		require.NoError(t, stream.Close())
	}
}

func TestOrderedReduceStreamEmptyElementResult(t *testing.T) {
	input := makeElementLevelResult(nil, nil, nil)
	input.Status, input.HasMoreResult = merr.Success(), true
	stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 1}, nil, []ReduceStream{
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
		t.Context(),
		&internalpb.RetrieveRequest{IsIterator: true, Limit: 6},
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
	stream, err := NewReduceStream(t.Context(), req, nil, nil, 1)
	require.NoError(t, err)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, stream.Close())

	req.OrderByFields = []*planpb.OrderByField{{FieldId: 101}}
	_, err = NewReduceStream(t.Context(), req, nil, nil, 1)
	require.Error(t, err)
}

func TestOrderedReduceStreamAcceptsBoundedOrdinaryQuery(t *testing.T) {
	child := &queryTestStream{recv: []queryTestRecv{
		{chunk: newQueryTestChunk([]int64{1, 2}, []int64{10, 20})},
	}}
	stream, err := NewReduceStream(
		t.Context(),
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
		t.Context(),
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
		t.Context(),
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
		t.Context(),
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
			stream, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{child}, 1)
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

func TestUnOrderedReduceStreamMergesGroupedChunks(t *testing.T) {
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
	stream, err := NewReduceStream(
		t.Context(),
		&internalpb.RetrieveRequest{
			Limit:           1, // All group contributions must be merged before Proxy applies LIMIT.
			GroupByFieldIds: []int64{100},
			Aggregates: []*planpb.Aggregate{
				{Op: planpb.AggregateOp_count, FieldId: 101},
			},
		},
		schema,
		[]ReduceStream{childA, childB},
		1<<20,
	)
	require.NoError(t, err)
	require.IsType(t, &UnOrderedReduceStream{}, stream)

	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Nil(t, chunk.GetIds())
	require.Equal(t, int64(11), chunk.GetAllRetrieveCount())
	groups := chunk.GetFieldsData()[0].GetScalars().GetLongData().GetData()
	counts := chunk.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	actual := make(map[int64]int64, len(groups))
	for i, group := range groups {
		actual[group] = counts[i]
	}
	require.Equal(t, map[int64]int64{1: 7, 2: 3, 3: 10}, actual)

	chunk, err = stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, childA.closeCount())
	require.Equal(t, 1, childB.closeCount())
}

func TestUnOrderedReduceStreamEmptyChildren(t *testing.T) {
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
				GroupByFieldIds: []int64{100},
				Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 101}},
			}
			children := make([]ReduceStream, 0, 3)
			if test.emptyShard {
				for range 2 {
					shard, err := NewReduceStream(t.Context(), request, schema, nil, 1)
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
				var chunks []*internalpb.RetrieveResults
				err = SplitRetrieveResult(payload, 1, func(chunk *internalpb.RetrieveResults) error {
					chunks = append(chunks, chunk)
					return nil
				})
				require.NoError(t, err)
				require.Len(t, chunks, 1)
				worker := &queryTestStream{recv: []queryTestRecv{{chunk: chunks[0]}}}
				shard, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{worker}, 1)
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
				shard, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{worker}, 1)
				require.NoError(t, err)
				children = append(children, shard)
				expectedCount += 2
				expectedBytes += 13
				expectedCost += 202
				expectedMVCC = 30
			}
			root, err := NewReduceStream(t.Context(), request, schema, children, 1)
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

func TestUnOrderedReduceStreamPartialContracts(t *testing.T) {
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
			request := &internalpb.RetrieveRequest{GroupByFieldIds: []int64{100}, Aggregates: []*planpb.Aggregate{{Op: test.op, FieldId: 101}}}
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
				{{Status: merr.Success(), AllRetrieveCount: 3}, payload([]int64{7, 9}, []int64{0, 0}, []int64{0, 0}, []bool{false, false}), payload([]int64{7, 8}, []int64{first, 0}, []int64{2, 1}, []bool{true, true})},
				{payload([]int64{7}, []int64{60}, []int64{3}, []bool{true})},
			}
			inputs[1][0].AllRetrieveCount = 4
			shards := make([]ReduceStream, 0, len(inputs))
			for _, chunks := range inputs {
				worker := &queryTestStream{}
				for _, chunk := range chunks {
					err := SplitRetrieveResult(chunk, 1, func(part *internalpb.RetrieveResults) error {
						worker.recv = append(worker.recv, queryTestRecv{chunk: part})
						return nil
					})
					require.NoError(t, err)
				}
				shard, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{worker}, 1)
				require.NoError(t, err)
				shards = append(shards, shard)
			}
			root, err := NewReduceStream(t.Context(), request, schema, shards, 1)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, root.Close()) })
			seen := map[int64]bool{}
			var count int64
			mapping, err := agg.NewAggregationFieldMap([]string{"avg(value)"}, nil, []agg.LogicalAggregate{agg.NewAvgAggregate(101, "avg(value)")})
			require.NoError(t, err)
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
					fields, err := mapping.Finalize(chunk.FieldsData[1:3])
					require.NoError(t, err)
					average := fields[0]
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
	for _, groupBy := range []bool{false, true} {
		t.Run(map[bool]string{false: "global", true: "grouped"}[groupBy], func(t *testing.T) {
			count, err := agg.NewAggregate("count", 101, "count(value)", schemapb.DataType_Double)
			require.NoError(t, err)
			variance, err := agg.NewAggregate("var_pop", 101, "var_pop(value)", schemapb.DataType_Double)
			require.NoError(t, err)
			ops := []agg.LogicalAggregate{count, variance}
			plan, err := agg.CompileAggregationPlan(ops)
			require.NoError(t, err)
			require.Len(t, plan.Physical, 3)
			request := &internalpb.RetrieveRequest{Aggregates: plan.Physical}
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
				inputs[0] = append(inputs[0], payload(groupBy, []int64{8}, []float64{10}, []int64{1}, []float64{0}))
				want = map[int64]float64{7: 1.25, 8: 0}
			}
			shards := make([]ReduceStream, 0, len(inputs))
			for _, chunks := range inputs {
				worker := &queryTestStream{}
				for _, chunk := range chunks {
					err := SplitRetrieveResult(chunk, 1, func(part *internalpb.RetrieveResults) error {
						worker.recv = append(worker.recv, queryTestRecv{chunk: part})
						return nil
					})
					require.NoError(t, err)
				}
				shard, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{worker}, 1)
				require.NoError(t, err)
				shards = append(shards, shard)
			}
			root, err := NewReduceStream(t.Context(), request, schema, shards, 1)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, root.Close()) })
			got := map[int64]float64{}
			nulls := 0
			mapping, err := plan.FieldMap([]string{"var_pop(value)", "count(value)"}, nil)
			require.NoError(t, err)
			for {
				chunk, err := root.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				cols := chunk.GetFieldsData()
				fields, err := mapping.Finalize(cols[len(cols)-3:])
				require.NoError(t, err)
				varPop := fields[0]
				group := int64(0)
				if groupBy {
					group = cols[0].GetScalars().GetLongData().GetData()[0]
				}
				wantCount := map[int64]int64{0: 4, 7: 4, 8: 1, 9: 0}
				require.Equal(t, []int64{wantCount[group]}, fields[1].GetScalars().GetLongData().GetData())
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

func TestUnOrderedReduceStreamRejectsMalformedPartials(t *testing.T) {
	for _, test := range []string{"column_count", "row_count", "validity_count"} {
		t.Run(test, func(t *testing.T) {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
			}}
			request := &internalpb.RetrieveRequest{GroupByFieldIds: []int64{100}, Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}}}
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
			stream, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{child}, 64)
			require.NoError(t, err)
			chunk, err := stream.Recv()
			require.Nil(t, chunk)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Equal(t, 1, child.closeCount())
			require.Nil(t, stream.(*UnOrderedReduceStream).outputBuffer)
		})
	}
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

func TestGroupedAggregationStreamCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	child := &queryTestStream{recv: []queryTestRecv{{chunk: newGroupQueryTestChunk([]int64{1}, []int64{2})}}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	req := &internalpb.RetrieveRequest{GroupByFieldIds: []int64{100}, Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 101}}}
	stream, err := NewShardReduceStream(ctx, req, schema, []ReduceStream{child}, 1024)
	require.NoError(t, err)
	cancel()
	_, err = stream.Recv()
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, stream.Close())
	require.Equal(t, 1, child.closeCount())
}

func TestSplitRetrieveResultRangeSlicesBounded(t *testing.T) {
	ids := []string{"pk-0", "pk-1", "pk-2"}
	strs := []string{"alpha", "beta", "gamma"}
	jsons := [][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`), []byte(`{"c":3}`)}
	elems := []*internalpb.ElementIndices{{Indices: []int32{0}}, {Indices: []int32{1}}, {Indices: []int32{2}}}
	result := &internalpb.RetrieveResults{
		Status:         merr.Success(),
		ElementLevel:   true,
		Ids:            &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: ids}}},
		ElementIndices: elems,
		FieldsData: []*schemapb.FieldData{
			{
				Type: schemapb.DataType_VarChar, FieldId: 101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: strs}},
				}},
			},
			{
				Type: schemapb.DataType_JSON, FieldId: 102,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: jsons}},
				}},
			},
			{
				// Nullable all-null field with omitted backing Data slice must not panic.
				Type: schemapb.DataType_VarChar, FieldId: 103,
				ValidData: []bool{false, false, false},
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{}},
				}},
			},
		},
	}

	var gotIDs, gotStrs []string
	var gotJSONs [][]byte
	chunkIndex := 0
	err := SplitRetrieveResult(result, 1, func(chunk *internalpb.RetrieveResults) error {
		// Bounded 3-index sub-slice: cap equals len so chunks cannot clobber neighbors.
		require.Equal(t, len(chunk.GetIds().GetStrId().GetData()), cap(chunk.GetIds().GetStrId().GetData()))
		gotIDs = append(gotIDs, chunk.GetIds().GetStrId().GetData()...)
		gotStrs = append(gotStrs, chunk.GetFieldsData()[0].GetScalars().GetStringData().GetData()...)
		gotJSONs = append(gotJSONs, chunk.GetFieldsData()[1].GetScalars().GetJsonData().GetData()...)
		chunkIndex++
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, chunkIndex)
	require.Equal(t, []string{"pk-0", "pk-1", "pk-2"}, gotIDs)
	require.Equal(t, []string{"alpha", "beta", "gamma"}, gotStrs)
	require.Equal(t, [][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`), []byte(`{"c":3}`)}, gotJSONs)
	require.Equal(t, []string{"pk-0", "pk-1", "pk-2"}, ids)
	require.Equal(t, []string{"alpha", "beta", "gamma"}, strs)
	require.Equal(t, [][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`), []byte(`{"c":3}`)}, jsons)
	require.Len(t, elems, 3)
}

func TestOrderedReduceStreamPlainQueryLimitAndDuplicatePKInvariance(t *testing.T) {
	// Duplicate PK=2 on the LIMIT=2 boundary must fail across both small and large chunkBytes.
	for _, chunkBytes := range []int{1, 1 << 20} {
		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 2}, nil, []ReduceStream{
			&queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{1, 2}, []int64{10, 20})}}},
			&queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{2, 3}, []int64{20, 30})}}},
		}, chunkBytes)
		require.NoError(t, err)
		var gotErr error
		for {
			_, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				gotErr = recvErr
				break
			}
		}
		require.ErrorIs(t, gotErr, merr.ErrDataIntegrity, "chunkBytes=%d", chunkBytes)
		require.NoError(t, stream.Close())
	}

	// Duplicate PK=3 beyond LIMIT=2 must succeed identically across small and large chunkBytes.
	for _, chunkBytes := range []int{1, 1 << 20} {
		childA := &queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{1, 3}, []int64{10, 30})}}}
		childB := &queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{2, 3}, []int64{20, 30})}}}
		stream, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 2}, nil, []ReduceStream{childA, childB}, chunkBytes)
		require.NoError(t, err)
		var got []int64
		for {
			chunk, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			require.NoError(t, recvErr, "chunkBytes=%d", chunkBytes)
			got = append(got, queryTestIDs(chunk)...)
		}
		require.Equal(t, []int64{1, 2}, got, "chunkBytes=%d", chunkBytes)
		require.Equal(t, 1, childA.closeCount())
		require.Equal(t, 1, childB.closeCount())
	}

	// Unlimited plain Query still scans past row 2 and rejects duplicate PK=3.
	unlimited, err := NewReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: typeutil.Unlimited}, nil, []ReduceStream{
		&queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{1, 3}, []int64{10, 30})}}},
		&queryTestStream{recv: []queryTestRecv{{chunk: newQueryTestChunk([]int64{2, 3}, []int64{20, 30})}}},
	}, 1)
	require.NoError(t, err)
	var unlimitedErr error
	for {
		_, recvErr := unlimited.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			unlimitedErr = recvErr
			break
		}
	}
	require.ErrorIs(t, unlimitedErr, merr.ErrDataIntegrity)
	require.NoError(t, unlimited.Close())
}

func TestSplitRetrieveResultValidatesBoundsAndCompactNullableCursor(t *testing.T) {
	t.Run("rejects_truncated_vector_before_emitting_chunk0", func(t *testing.T) {
		buf := make([]float32, 2, 8) // len=2 (< 2 rows * dim=2), cap=8
		buf[0], buf[1] = 1, 2
		res := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			FieldsData: []*schemapb.FieldData{{
				FieldId: 101,
				Type:    schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim:  2,
					Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: buf}},
				}},
			}},
		}
		for _, chunkBytes := range []int{1, 1 << 20} {
			emitted := 0
			err := SplitRetrieveResult(res, chunkBytes, func(*internalpb.RetrieveResults) error {
				emitted++
				return nil
			})
			require.Error(t, err, "chunkBytes=%d", chunkBytes)
			require.Zero(t, emitted, "chunkBytes=%d must fail before emitting chunk 0", chunkBytes)
		}
	})

	t.Run("rejects_short_valid_data_before_emitting_chunk0", func(t *testing.T) {
		valid := make([]bool, 1, 4)
		valid[0] = true
		res := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			FieldsData: []*schemapb.FieldData{{
				FieldId:   101,
				Type:      schemapb.DataType_Int64,
				ValidData: valid,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20}}},
				}},
			}},
		}
		emitted := 0
		err := SplitRetrieveResult(res, 1, func(*internalpb.RetrieveResults) error {
			emitted++
			return nil
		})
		require.Error(t, err)
		require.Zero(t, emitted)
	})

	t.Run("compact_nullable_vector_sequential_chunks_match_rows", func(t *testing.T) {
		res := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}}}},
			FieldsData: []*schemapb.FieldData{{
				FieldId:   101,
				Type:      schemapb.DataType_FloatVector,
				ValidData: []bool{true, false, true, false, true},
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim: 2,
					Data: &schemapb.VectorField_FloatVector{
						FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4, 5, 6}},
					},
				}},
			}},
		}
		var chunks []*internalpb.RetrieveResults
		err := SplitRetrieveResult(res, 1, func(chunk *internalpb.RetrieveResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 5)
		wantValid := [][]bool{{true}, {false}, {true}, {false}, {true}}
		wantData := [][]float32{{1, 2}, {}, {3, 4}, {}, {5, 6}}
		for i, chunk := range chunks {
			fd := chunk.GetFieldsData()[0]
			require.Equal(t, wantValid[i], fd.GetValidData())
			require.Equal(t, wantData[i], fd.GetVectors().GetFloatVector().GetData())
		}
	})

	t.Run("copy_chunks_decouples_in_process_backing_arrays", func(t *testing.T) {
		ids := []string{"pk-0", "pk-1", "pk-2"}
		vals := []string{"alpha", "beta", "gamma"}
		res := &internalpb.RetrieveResults{
			Status: merr.Success(),
			Ids:    &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: ids}}},
			FieldsData: []*schemapb.FieldData{{
				Type: schemapb.DataType_VarChar, FieldId: 101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: vals}},
				}},
			}},
		}
		var chunks []*internalpb.RetrieveResults
		err := splitRetrieveResult(res, 1, true, func(chunk *internalpb.RetrieveResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 3)
		// Mutating the source backing arrays must not affect copied chunks,
		// proving Chunk 0..2 own independent backing slices and do not pin res.
		ids[0], ids[1], ids[2] = "x", "y", "z"
		vals[0], vals[1], vals[2] = "x", "y", "z"
		require.Equal(t, []string{"pk-0"}, chunks[0].GetIds().GetStrId().GetData())
		require.Equal(t, []string{"alpha"}, chunks[0].GetFieldsData()[0].GetScalars().GetStringData().GetData())
		require.Equal(t, []string{"pk-2"}, chunks[2].GetIds().GetStrId().GetData())
		require.Equal(t, []string{"gamma"}, chunks[2].GetFieldsData()[0].GetScalars().GetStringData().GetData())
	})
}

func TestUnOrderedReduceStreamDistinctArrays(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "name", DataType: schemapb.DataType_VarChar, Nullable: true},
	}}
	count, err := agg.NewAggregate("count", 101, "count(distinct name)", schemapb.DataType_VarChar)
	require.NoError(t, err)
	distinct, err := agg.WithDistinct(count, schemapb.DataType_VarChar)
	require.NoError(t, err)
	plan, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{distinct})
	require.NoError(t, err)
	request := &internalpb.RetrieveRequest{Aggregates: plan.Physical, GroupByFieldIds: []int64{100}}
	var shards []ReduceStream
	for _, names := range [][]string{{"b", "a"}, {"c", "b"}} {
		chunk := newGroupQueryTestChunk([]int64{7, 8}, []int64{0, 0})
		col := &schemapb.ArrayArray{ElementType: schemapb.DataType_VarChar}
		for _, row := range [][]string{names, nil} {
			col.Data = append(col.Data, &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: row}}})
		}
		chunk.FieldsData[1] = &schemapb.FieldData{
			Type: schemapb.DataType_Array, FieldId: 101,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: col}}},
		}
		worker := &queryTestStream{}
		err := SplitRetrieveResult(chunk, 1, func(part *internalpb.RetrieveResults) error {
			worker.recv = append(worker.recv, queryTestRecv{chunk: part})
			return nil
		})
		require.NoError(t, err)
		require.Len(t, worker.recv, 2)
		shard, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{worker}, 1)
		require.NoError(t, err)
		shards = append(shards, shard)
	}
	root, err := NewReduceStream(t.Context(), request, schema, shards, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	m, err := plan.FieldMap([]string{"group", "count(distinct name)"}, []string{"group"})
	require.NoError(t, err)
	got := map[int64]int64{}
	for {
		chunk, err := root.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		out, err := m.Finalize(chunk.GetFieldsData())
		require.NoError(t, err)
		got[out[0].GetScalars().GetLongData().Data[0]] = out[1].GetScalars().GetLongData().Data[0]
	}
	require.Equal(t, map[int64]int64{7: 3, 8: 0}, got)
}

func TestUnOrderedReduceStreamSinglePartialRequiresMerge(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	reduce := func(req *internalpb.RetrieveRequest, input *internalpb.RetrieveResults) []*schemapb.FieldData {
		child := &queryTestStream{recv: []queryTestRecv{{chunk: input}}}
		stream, err := NewReduceStream(t.Context(), req, schema, []ReduceStream{child}, 1024)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, stream.Close()) })
		result, err := stream.Recv()
		require.NoError(t, err)
		return result.FieldsData
	}

	// Even a single grouped chunk can contain multiple rows for one key.
	grouped := &internalpb.RetrieveRequest{
		GroupByFieldIds: []int64{100},
		Aggregates:      []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 101}},
	}
	fields := reduce(grouped, newGroupQueryTestChunk([]int64{7, 7}, []int64{2, 3}))
	require.Equal(t, []int64{7}, fields[0].GetScalars().GetLongData().Data)
	require.Equal(t, []int64{5}, fields[1].GetScalars().GetLongData().Data)

	// Retained operators must still run their merge and export logic at EOF.
	op, err := agg.NewPercentileAggregate("percentile_disc", 101, "p50", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	plan, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{op})
	require.NoError(t, err)
	words := []int64{1, 7, 1, 7, 1}
	summary := newGroupQueryTestChunk(nil, words).FieldsData[1].GetScalars()
	array := &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: []*schemapb.ScalarField{summary}}
	chunk := &internalpb.RetrieveResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{{
		Type: schemapb.DataType_Array, FieldId: 101,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: array}}},
	}}}
	fields = reduce(&internalpb.RetrieveRequest{Aggregates: plan.Physical}, chunk)
	require.Equal(t, []bool{true}, typeutil.GetFieldDataValidData(fields[0]))
	require.Equal(t, words, fields[0].GetScalars().GetArrayData().Data[0].GetLongData().Data)
}

func TestGlobalDistinctStreamSkipsIdentityRows(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	count, err := agg.NewAggregate("count", 101, "count(value)", schemapb.DataType_Int64)
	require.NoError(t, err)
	distinct, err := agg.WithDistinct(count, schemapb.DataType_Int64)
	require.NoError(t, err)
	plan, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{distinct})
	require.NoError(t, err)
	reducer := agg.NewGroupAggReducer(nil, plan.Physical, -1, schema)
	chunk := func(n int64, values ...int64) *internalpb.RetrieveResults {
		wire, err := reducer.EncodePartial(&agg.PartialAggregationResult{})
		require.NoError(t, err)
		wire.Status = merr.Success()
		wire.AllRetrieveCount = n
		wire.FieldsData[0].GetScalars().GetArrayData().Data[0].GetLongData().Data = values
		return wire
	}
	reduce := func(chunks ...*internalpb.RetrieveResults) *internalpb.RetrieveResults {
		child := &queryTestStream{}
		for _, c := range chunks {
			child.recv = append(child.recv, queryTestRecv{chunk: c})
		}
		req := &internalpb.RetrieveRequest{Aggregates: plan.Physical}
		stream, err := NewReduceStream(t.Context(), req, schema, []ReduceStream{child}, 256<<10)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, stream.Close()) })
		out, err := stream.Recv()
		require.NoError(t, err)
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
		return out
	}
	values := chunk(3, 8, 5)
	out := reduce(chunk(0), values, chunk(4))
	require.EqualValues(t, 7, out.AllRetrieveCount)
	require.Same(t, values.FieldsData[0].GetScalars().GetArrayData(), out.FieldsData[0].GetScalars().GetArrayData())

	out = reduce(chunk(0), chunk(4))
	require.EqualValues(t, 4, out.AllRetrieveCount)
	a := out.FieldsData[0].GetScalars().GetArrayData()
	require.Len(t, a.Data, 1)
	require.NotNil(t, a.Data[0].GetLongData())
	require.Empty(t, a.Data[0].GetLongData().Data)
}

func TestUnOrderedReduceStreamGlobalDistinctAcrossChunks(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	sum, err := agg.NewAggregate("sum", 101, "sum(value)", schemapb.DataType_Int64)
	require.NoError(t, err)
	distinct, err := agg.WithDistinct(sum, schemapb.DataType_Int64)
	require.NoError(t, err)
	plan, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{sum, distinct})
	require.NoError(t, err)
	child := &queryTestStream{}
	for i := int64(0); i < 33; i++ {
		chunk := newGroupQueryTestChunk(nil, []int64{i + i + 1})
		set := &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: []*schemapb.ScalarField{
			{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{i + 1, i}}}},
		}}
		chunk.FieldsData = []*schemapb.FieldData{chunk.FieldsData[1], {
			Type: schemapb.DataType_Array, FieldId: 101,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: set}}},
		}}
		child.recv = append(child.recv, queryTestRecv{chunk: chunk})
	}
	request := &internalpb.RetrieveRequest{Aggregates: plan.Physical}
	stream, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{child}, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stream.Close()) })
	result, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []int64{33 * 33}, result.FieldsData[0].GetScalars().GetLongData().Data)
	values := result.FieldsData[1].GetScalars().GetArrayData().Data[0].GetLongData().Data
	expected := make([]int64, 34)
	for i := range expected {
		expected[i] = int64(i)
	}
	require.ElementsMatch(t, expected, values)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)

	// Only one nonempty contribution reaches the next level. Metadata-only
	// chunks on either side must not force another set build and sort.
	first := &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: 2}
	last := &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: 3}
	shard := &queryTestStream{recv: []queryTestRecv{{chunk: first}, {chunk: result}, {chunk: last}}}
	root, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{shard}, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	single, err := root.Recv()
	require.NoError(t, err)
	require.Equal(t, result.GetAllRetrieveCount()+5, single.GetAllRetrieveCount())
	require.NotSame(t, result.FieldsData[1], single.FieldsData[1])
	require.Same(t, result.FieldsData[1].GetScalars().GetArrayData(), single.FieldsData[1].GetScalars().GetArrayData())
	require.Equal(t, []int64{33 * 33}, single.FieldsData[0].GetScalars().GetLongData().Data)
	_, err = root.Recv()
	require.ErrorIs(t, err, io.EOF)

	// A malformed later chunk must discard the accumulated global state.
	bad := proto.Clone(result).(*internalpb.RetrieveResults)
	bad.FieldsData[1].GetScalars().GetArrayData().Data[0] = nil
	late := &queryTestStream{recv: []queryTestRecv{{chunk: result}, {chunk: bad}}}
	failed, err := NewReduceStream(t.Context(), request, schema, []ReduceStream{late}, 1)
	require.NoError(t, err)
	got, err := failed.Recv()
	require.Nil(t, got)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, 1, late.closeCount())
	require.Nil(t, failed.(*UnOrderedReduceStream).outputBuffer)
}
