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
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type fakeStreamRecv struct {
	chunk *internalpb.SearchResults
	err   error
}

type fakeReduceStream struct {
	mu         sync.Mutex
	recv       []fakeStreamRecv
	closeErr   error
	recvCalls  int
	closeCalls int
}

func (s *fakeReduceStream) Recv() (*internalpb.SearchResults, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recvCalls++
	if len(s.recv) == 0 {
		return nil, io.EOF
	}
	next := s.recv[0]
	s.recv = s.recv[1:]
	return next.chunk, next.err
}

func (s *fakeReduceStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return s.closeErr
}

func (s *fakeReduceStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, errors.New("not implemented")
}

func (s *fakeReduceStream) calls() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recvCalls, s.closeCalls
}

type blockingReduceStream struct {
	mu         sync.Mutex
	started    chan struct{}
	release    <-chan struct{}
	chunk      *internalpb.SearchResults
	recvCalled bool
	closeCalls int
}

func (s *blockingReduceStream) Recv() (*internalpb.SearchResults, error) {
	s.mu.Lock()
	if s.recvCalled {
		s.mu.Unlock()
		return nil, io.EOF
	}
	s.recvCalled = true
	close(s.started)
	s.mu.Unlock()

	<-s.release
	return s.chunk, nil
}

func (s *blockingReduceStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return nil
}

func (s *blockingReduceStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, errors.New("not implemented")
}

type testHit struct {
	id    int64
	score float32
}

func TestSearchUnitByteSizePayload(t *testing.T) {
	result := newSearchChunk(1, 2, []testHit{{id: 1, score: 0}, {id: 129, score: 0.5}})
	result.ResultData.FieldsData = append(result.ResultData.FieldsData,
		&schemapb.FieldData{Type: schemapb.DataType_VarChar, FieldName: "text", FieldId: 120, IsDynamic: true, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"", "hello"}}}, ValidData: []bool{false, true}}}},
		&schemapb.FieldData{Type: schemapb.DataType_Bool, FieldName: "flag", FieldId: 121, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{false, true}}}}}},
		&schemapb.FieldData{Type: schemapb.DataType_Int32, FieldName: "int", FieldId: 122, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{-1, 128}}}}}},
		&schemapb.FieldData{Type: schemapb.DataType_Float, FieldName: "float", FieldId: 123, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{0, 1}}}}}},
		&schemapb.FieldData{Type: schemapb.DataType_Double, FieldName: "double", FieldId: 124, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{0, 1}}}}}},
	)
	buffer := orderedChildBuffer{}
	_, err := buffer.accept(result, 1, 2)
	require.NoError(t, err)
	for _, stringPK := range []bool{false, true} {
		if stringPK {
			result.ResultData.Ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"", "pk"}}}}
		}
		for row, unit := range buffer.units {
			got, err := buffer.reducibleByteSize(unit)
			require.NoError(t, err)
			idBytes := 8
			if stringPK {
				idBytes = len(result.ResultData.GetIds().GetStrId().GetData()[row])
			}
			require.Equal(t, idBytes+8+4+1+4+4+8+[]int{0, 5}[row], got)
		}
	}
}

func TestSearchUnitByteSizeCompound(t *testing.T) {
	result := newSearchChunk(2, 2, []testHit{{id: 1, score: 1}, {id: 2, score: 0.5}}, []testHit{{id: 3, score: 0.3}})
	data := result.ResultData
	data.FieldsData = append(data.FieldsData,
		&schemapb.FieldData{Type: schemapb.DataType_JSON, FieldName: "json", FieldId: 200, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte("{}"), []byte("[1]"), nil}}}}}},
		&schemapb.FieldData{Type: schemapb.DataType_Array, FieldName: "array", FieldId: 201, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: []*schemapb.ScalarField{
			{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{127, 128, -1}}}},
			{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{}}},
			{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{16384}}}},
		}}}}}},
		&schemapb.FieldData{Type: schemapb.DataType_FloatVector, FieldId: 202, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, ValidData: []bool{true, false, true}, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}}}}},
		&schemapb.FieldData{Type: schemapb.DataType_SparseFloatVector, FieldId: 203, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 1000, ValidData: []bool{true, false, true}, Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Dim: 1000, Contents: [][]byte{make([]byte, 8), make([]byte, 16)}}}}}},
	)
	data.ElementIndices = &schemapb.LongArray{Data: []int64{0, 128, -1}}
	group := &schemapb.FieldData{Type: schemapb.DataType_VarChar, FieldName: "group", FieldId: 204, IsDynamic: true, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"g", "longer"}}}, ValidData: []bool{true, false, true}}}}
	for _, legacy := range []bool{false, true} {
		data.GroupByFieldValues, data.GroupByFieldValue = nil, nil
		if legacy {
			data.GroupByFieldValue = group
		} else {
			data.GroupByFieldValues = []*schemapb.FieldData{group}
		}
		buffer := &orderedChildBuffer{}
		_, err := buffer.accept(result, 2, 2)
		require.NoError(t, err)
		for i, unit := range buffer.units {
			got, err := buffer.reducibleByteSize(unit)
			require.NoError(t, err)
			chunk, err := buildSearchChunk([]searchReduceUnit{unit}, 2, 2, "", false, false, nil)
			require.NoError(t, err)
			row := chunk.GetResultData()
			field := reduce.FindGroupByFieldData(row, group.GetFieldId(), legacy)
			require.Equal(t, []any{"g", nil, "longer"}[i], typeutil.GetDataIterator(field)(0))
			const fixedBytes = 8 + 8 + 4 + 8 // PK, int64 field, score and element index.
			array := data.FieldsData[2].GetScalars().GetArrayData().GetData()[i]
			want := fixedBytes + proto.Size(array) + []int{2 + 8 + 8 + 1, 3, 8 + 16 + 6}[i]
			require.Equal(t, want, got, "legacy=%v row=%d", legacy, i)
			require.Zero(t, testing.AllocsPerRun(100, func() { _, err = buffer.reducibleByteSize(unit) }))
			require.NoError(t, err)
		}
	}
}

func BenchmarkSearchUnitByteSize(b *testing.B) {
	for _, shape := range []string{"scalar", "wide", "dense_vector", "sparse_vector", "grouped", "array"} {
		result := newSearchChunk(1, 1, []testHit{{id: 129, score: 0.5}})
		data := result.ResultData
		switch shape {
		case "wide":
			for i := 0; i < 64; i++ {
				field := proto.Clone(data.FieldsData[0]).(*schemapb.FieldData)
				field.FieldId = int64(200 + i)
				data.FieldsData = append(data.FieldsData, field)
			}
		case "dense_vector":
			data.FieldsData = append(data.FieldsData, &schemapb.FieldData{
				Type: schemapb.DataType_FloatVector, FieldId: 200,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim:  768,
					Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 768)}},
				}},
			})
		case "sparse_vector":
			data.FieldsData = append(data.FieldsData, &schemapb.FieldData{
				Type: schemapb.DataType_SparseFloatVector, FieldId: 200,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Contents: [][]byte{make([]byte, 256)}}},
				}},
			})
		case "grouped":
			data.GroupByFieldValues = data.FieldsData
		case "array":
			data.FieldsData = append(data.FieldsData, &schemapb.FieldData{
				Type: schemapb.DataType_Array, FieldId: 200,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{
					ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: []*schemapb.ScalarField{
						{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: make([]int64, 256)}}},
					}},
				}}},
			})
		}
		buffer := orderedChildBuffer{}
		_, err := buffer.accept(result, 1, 1)
		require.NoError(b, err)
		unit := buffer.front()
		for _, mode := range []string{"direct", "materialized"} {
			b.Run(shape+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if mode == "direct" {
						if _, err := buffer.reducibleByteSize(unit); err != nil {
							b.Fatal(err)
						}
					} else {
						chunk, err := buildSearchChunk([]searchReduceUnit{unit}, 1, 1, "", false, false, nil)
						if err != nil {
							b.Fatal(err)
						}
						row := chunk.GetResultData()
						_ = proto.Size(&schemapb.SearchResultData{FieldsData: row.FieldsData, Scores: row.Scores, Ids: row.Ids, ElementIndices: row.ElementIndices, GroupByFieldValue: row.GroupByFieldValue, GroupByFieldValues: row.GroupByFieldValues})
					}
				}
			})
		}
	}
}

func searchChunkBytes(t *testing.T, hits ...testHit) int {
	t.Helper()
	result := newSearchChunk(1, int64(len(hits)), hits)
	buffer := &orderedChildBuffer{}
	_, err := buffer.accept(result, 1, int64(len(hits)))
	require.NoError(t, err)

	bytes := 0
	for _, unit := range buffer.units {
		unitBytes, err := buffer.reducibleByteSize(unit)
		require.NoError(t, err)
		bytes += unitBytes
	}
	return bytes
}

type retainedInputStats struct {
	chunks        int
	bufferedUnits int
	unreadUnits   int
	protobufBytes int
}

func assertRetainedInputBound(t *testing.T, stream *OrderedReduceStream) retainedInputStats {
	t.Helper()

	stats := retainedInputStats{}
	for i := range stream.childBuffers {
		buffer := &stream.childBuffers[i]
		if !buffer.hasUnit() {
			continue
		}

		chunk := buffer.front().result
		for _, unit := range buffer.units {
			require.Same(t, chunk, unit.result)
		}
		stats.chunks++
		stats.bufferedUnits += len(buffer.units)
		stats.unreadUnits += len(buffer.units) - buffer.cursor
		stats.protobufBytes += proto.Size(chunk)

		bufferedBytes := 0
		lastUnitBytes := 0
		for _, unit := range buffer.units {
			unitBytes, err := buffer.reducibleByteSize(unit)
			require.NoError(t, err)
			bufferedBytes += unitBytes
			lastUnitBytes = unitBytes
		}
		if len(buffer.units) > 1 {
			require.Less(t, bufferedBytes-lastUnitBytes, stream.chunkBytes)
		}
	}

	require.LessOrEqual(t, stats.chunks, len(stream.childBuffers))
	return stats
}

func TestOrderedReduceStreamMergesANNHits(t *testing.T) {
	left := &fakeReduceStream{recv: []fakeStreamRecv{
		{chunk: newSearchChunk(1, 4, []testHit{{id: 1, score: 0.95}, {id: 4, score: 0.70}})},
		{chunk: newSearchChunk(1, 4, []testHit{{id: 7, score: 0.60}})},
	}}
	right := &fakeReduceStream{recv: []fakeStreamRecv{
		{chunk: newSearchChunk(1, 4, []testHit{{id: 2, score: 0.90}, {id: 3, score: 0.80}, {id: 8, score: 0.50}})},
	}}

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 4, MetricType: "IP", IsIterator: true},
		[]ReduceStream{left, right},
		searchChunkBytes(t, testHit{id: 1, score: 0.95}, testHit{id: 2, score: 0.90}),
	)
	require.NoError(t, err)

	assertSearchChunk(t, recvChunk(t, stream), []int64{1, 2}, []float32{0.95, 0.90}, []int64{2})
	assertSearchChunk(t, recvChunk(t, stream), []int64{3, 4}, []float32{0.80, 0.70}, []int64{2})
	require.NoError(t, stream.Close())

	leftRecv, leftClose := left.calls()
	rightRecv, rightClose := right.calls()
	require.Equal(t, 1, leftRecv, "final topK should cancel the unread child tail")
	require.Equal(t, 1, rightRecv)
	require.Equal(t, 1, leftClose)
	require.Equal(t, 1, rightClose)
}

func TestOrderedReduceStreamReturnsPartialFinalChunk(t *testing.T) {
	left := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 3,
		[]testHit{{id: 1, score: 0.9}, {id: 3, score: 0.7}})}}}
	right := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 3,
		[]testHit{{id: 2, score: 0.8}})}}}

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP", IsIterator: true},
		[]ReduceStream{left, right},
		searchChunkBytes(t, testHit{id: 1, score: 0.9}, testHit{id: 2, score: 0.8}),
	)
	require.NoError(t, err)

	assertSearchChunk(t, recvChunk(t, stream), []int64{1, 2}, []float32{0.9, 0.8}, []int64{2})
	assertSearchChunk(t, recvChunk(t, stream), []int64{3}, []float32{0.7}, []int64{1})
}

func TestSearchEmitsOversizedUnitAlone(t *testing.T) {
	result := newSearchChunk(1, 2, []testHit{{1, 0.9}, {2, 0.8}})
	result.ResultData.FieldsData = append(result.ResultData.FieldsData, &schemapb.FieldData{
		Type: schemapb.DataType_VarChar, FieldId: 102,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "a larger payload"}}},
		}},
	})
	const chunkBytes = 22 // First hit is 21 bytes; the second exceeds the budget on its own.
	var chunks []*internalpb.SearchResults
	err := SplitSearchResult(result, chunkBytes, func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	assertSearchChunk(t, chunks[0], []int64{1}, []float32{0.9}, []int64{1})
	assertSearchChunk(t, chunks[1], []int64{2}, []float32{0.8}, []int64{1})

	child := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: result}}}
	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "IP", IsIterator: true},
		[]ReduceStream{child},
		chunkBytes,
	)
	require.NoError(t, err)
	assertSearchChunk(t, recvChunk(t, stream), []int64{1}, []float32{0.9}, []int64{1})
	assertSearchChunk(t, recvChunk(t, stream), []int64{2}, []float32{0.8}, []int64{1})
}

func TestOrderedReduceStreamAllocBufferStartsEmpty(t *testing.T) {
	buffer := (&OrderedReduceStream{}).allocBuffer()
	require.Empty(t, buffer.units)
	require.Zero(t, buffer.byteSize)
}

func TestOrderedReduceStreamMergesMultipleQueries(t *testing.T) {
	left := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(2, 2,
		[]testHit{{id: 1, score: 0.90}},
		[]testHit{{id: 10, score: 0.80}},
	)}}}
	right := &fakeReduceStream{recv: []fakeStreamRecv{
		{chunk: newSearchChunk(2, 2,
			[]testHit{{id: 2, score: 0.85}, {id: 3, score: 0.70}},
			nil,
		)},
		{chunk: newSearchChunk(2, 2,
			nil,
			[]testHit{{id: 11, score: 0.95}, {id: 12, score: 0.60}},
		)},
	}}

	chunkBytes := searchChunkBytes(t,
		testHit{id: 1, score: 0.90},
		testHit{id: 2, score: 0.85},
		testHit{id: 11, score: 0.95},
	)
	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 2, Topk: 2, MetricType: "IP", IsIterator: true},
		[]ReduceStream{left, right},
		chunkBytes,
	)
	require.NoError(t, err)

	assertSearchChunk(t, recvChunk(t, stream), []int64{1, 2, 11}, []float32{0.90, 0.85, 0.95}, []int64{2, 1})
	assertSearchChunk(t, recvChunk(t, stream), []int64{10}, []float32{0.80}, []int64{0, 1})
	// The caller normally closes here. Another pull can still read the last vector's tail.
	assertSearchChunk(t, recvChunk(t, stream), []int64{12}, []float32{0.60}, []int64{0, 1})
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestOrderedReduceStreamBreaksScoreTiesByPK(t *testing.T) {
	left := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 2,
		[]testHit{{id: 5, score: 0.9}})}}}
	right := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 2,
		[]testHit{{id: 2, score: 0.9}})}}}

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "IP", IsIterator: true},
		[]ReduceStream{left, right},
		searchChunkBytes(t, testHit{id: 2, score: 0.9}, testHit{id: 5, score: 0.9}),
	)
	require.NoError(t, err)

	assertSearchChunk(t, recvChunk(t, stream), []int64{2, 5}, []float32{0.9, 0.9}, []int64{2})
}

func TestOrderedReduceStreamBreaksScoreTiesByPKAndElementIndex(t *testing.T) {
	newElemChunk := func(pk int64, elemIdx int64) *internalpb.SearchResults {
		c := newSearchChunk(1, 2, []testHit{{id: pk, score: 0.9}})
		c.ResultData.ElementIndices = &schemapb.LongArray{Data: []int64{elemIdx}}
		return c
	}

	left := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newElemChunk(5, 2)}}}
	right := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newElemChunk(5, 0)}}}

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "IP", IsIterator: true},
		[]ReduceStream{left, right},
		searchChunkBytes(t, testHit{id: 5, score: 0.9}, testHit{id: 5, score: 0.9})+16,
	)
	require.NoError(t, err)

	got := recvChunk(t, stream)
	assertSearchChunk(t, got, []int64{5, 5}, []float32{0.9, 0.9}, []int64{2})
	require.Equal(t, []int64{0, 2}, got.GetResultData().GetElementIndices().GetData())
}

func TestOrderedReduceStreamComposesReducedChildStreams(t *testing.T) {
	request := &internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP", IsIterator: true}
	left, err := NewReduceStream(request, []ReduceStream{
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 3,
			[]testHit{{id: 1, score: 0.95}, {id: 5, score: 0.50}})}}},
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 3,
			[]testHit{{id: 3, score: 0.75}})}}},
	}, searchChunkBytes(t, testHit{id: 1, score: 0.95}, testHit{id: 3, score: 0.75}))
	require.NoError(t, err)

	right, err := NewReduceStream(request, []ReduceStream{
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 3,
			[]testHit{{id: 2, score: 0.90}})}}},
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 3,
			[]testHit{{id: 4, score: 0.70}})}}},
	}, searchChunkBytes(t, testHit{id: 2, score: 0.90}, testHit{id: 4, score: 0.70}))
	require.NoError(t, err)

	stream, err := NewReduceStream(request, []ReduceStream{left, right}, searchChunkBytes(t,
		testHit{id: 1, score: 0.95},
		testHit{id: 2, score: 0.90},
	))
	require.NoError(t, err)

	assertSearchChunk(t, recvChunk(t, stream), []int64{1, 2}, []float32{0.95, 0.90}, []int64{2})
	assertSearchChunk(t, recvChunk(t, stream), []int64{3}, []float32{0.75}, []int64{1})
}

func TestOrderedReduceStreamRetainsOneChunkPerChild(t *testing.T) {
	request := &internalpb.SearchRequest{Nq: 1, Topk: 8, MetricType: "IP", IsIterator: true}
	leftHighFirst := newSearchChunk(1, 8, []testHit{{id: 1, score: 0.99}, {id: 2, score: 0.98}})
	leftHighSecond := newSearchChunk(1, 8, []testHit{{id: 3, score: 0.95}, {id: 4, score: 0.94}})
	leftOtherChunk := newSearchChunk(1, 8, []testHit{{id: 5, score: 0.80}, {id: 6, score: 0.79}})
	rightHighChunk := newSearchChunk(1, 8, []testHit{{id: 7, score: 0.70}, {id: 8, score: 0.69}})
	rightOtherChunk := newSearchChunk(1, 8, []testHit{{id: 9, score: 0.60}, {id: 10, score: 0.59}})

	leftHigh := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: leftHighFirst}, {chunk: leftHighSecond}}}
	leftOther := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: leftOtherChunk}}}
	rightHigh := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: rightHighChunk}}}
	rightOther := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: rightOtherChunk}}}

	chunkBytes := searchChunkBytes(t, testHit{id: 1, score: 0.99}, testHit{id: 2, score: 0.98})
	leftStream, err := NewReduceStream(request, []ReduceStream{leftHigh, leftOther}, chunkBytes)
	require.NoError(t, err)
	left := leftStream.(*OrderedReduceStream)
	rightStream, err := NewReduceStream(request, []ReduceStream{rightHigh, rightOther}, chunkBytes)
	require.NoError(t, err)
	right := rightStream.(*OrderedReduceStream)

	leftReady, err := left.getReadyBuffers()
	require.NoError(t, err)
	require.Len(t, leftReady, 2)
	leftStats := assertRetainedInputBound(t, left)
	require.Equal(t, retainedInputStats{
		chunks:        2,
		bufferedUnits: 4,
		unreadUnits:   4,
		protobufBytes: proto.Size(leftHighFirst) + proto.Size(leftOtherChunk),
	}, leftStats)

	rightReady, err := right.getReadyBuffers()
	require.NoError(t, err)
	require.Len(t, rightReady, 2)
	rightStats := assertRetainedInputBound(t, right)
	require.Equal(t, retainedInputStats{
		chunks:        2,
		bufferedUnits: 4,
		unreadUnits:   4,
		protobufBytes: proto.Size(rightHighChunk) + proto.Size(rightOtherChunk),
	}, rightStats)

	finalStream, err := NewReduceStream(request, []ReduceStream{left, right}, chunkBytes)
	require.NoError(t, err)
	final := finalStream.(*OrderedReduceStream)
	readyBuffers, err := final.getReadyBuffers()
	require.NoError(t, err)
	require.Len(t, readyBuffers, 2)
	require.Equal(t, retainedInputStats{chunks: 1, bufferedUnits: 2, unreadUnits: 2, protobufBytes: proto.Size(leftOtherChunk)}, assertRetainedInputBound(t, left))
	require.Equal(t, retainedInputStats{chunks: 1, bufferedUnits: 2, unreadUnits: 2, protobufBytes: proto.Size(rightOtherChunk)}, assertRetainedInputBound(t, right))
	finalStats := assertRetainedInputBound(t, final)
	require.Equal(t, 2, finalStats.chunks)
	require.Equal(t, 4, finalStats.bufferedUnits)
	require.Equal(t, 4, finalStats.unreadUnits)
	require.Positive(t, finalStats.protobufBytes)

	outputBuffer := final.allocBuffer()
	for range 2 {
		unit, chunkReady, err := final.produceNextUnit(readyBuffers, outputBuffer.byteSize)
		require.NoError(t, err)
		require.False(t, chunkReady)
		require.NotNil(t, unit)
		final.merge(outputBuffer, unit)
	}
	require.True(t, final.isChunkReady(outputBuffer))
	finalStats = assertRetainedInputBound(t, final)
	require.Equal(t, 1, finalStats.chunks)
	require.Equal(t, 2, finalStats.bufferedUnits)
	require.Equal(t, 2, finalStats.unreadUnits)

	readyBuffers, err = final.getReadyBuffers()
	require.NoError(t, err)
	require.Len(t, readyBuffers, 2)
	finalStats = assertRetainedInputBound(t, final)
	require.Equal(t, 2, finalStats.chunks)
	require.Equal(t, 4, finalStats.bufferedUnits)
	require.Equal(t, 4, finalStats.unreadUnits)
	leftHighRecv, _ := leftHigh.calls()
	leftOtherRecv, _ := leftOther.calls()
	rightHighRecv, _ := rightHigh.calls()
	rightOtherRecv, _ := rightOther.calls()
	require.Equal(t, 2, leftHighRecv)
	require.Equal(t, 1, leftOtherRecv)
	require.Equal(t, 1, rightHighRecv)
	require.Equal(t, 1, rightOtherRecv)

	require.NoError(t, final.Close())
	require.Equal(t, retainedInputStats{}, assertRetainedInputBound(t, final))
	require.Equal(t, retainedInputStats{}, assertRetainedInputBound(t, left))
	require.Equal(t, retainedInputStats{}, assertRetainedInputBound(t, right))
	for _, child := range []*fakeReduceStream{leftHigh, leftOther, rightHigh, rightOther} {
		_, closeCalls := child.calls()
		require.Equal(t, 1, closeCalls)
	}
}

func TestOrderedReduceStreamComposesMetadata(t *testing.T) {
	request := &internalpb.SearchRequest{Nq: 1, Topk: 4, MetricType: "IP", IsIterator: true}
	leftFirst := newSearchChunk(1, 4, []testHit{{id: 1, score: 0.95}})
	leftFirst.CostAggregation = &internalpb.CostAggregation{ResponseTime: 10, TotalRelatedDataSize: 10}
	leftFirst.ChannelsMvcc = map[string]uint64{"channel-a": 100}
	leftFirst.ScannedRemoteBytes = 1
	leftFirst.ScannedTotalBytes = 2
	leftFirst.ResultData.AllSearchCount = 3
	leftSecond := newSearchChunk(1, 4, []testHit{{id: 3, score: 0.75}})
	leftSecond.CostAggregation = &internalpb.CostAggregation{ResponseTime: 20, TotalRelatedDataSize: 20}
	leftSecond.ChannelsMvcc = map[string]uint64{"channel-b": 200}
	leftSecond.ScannedRemoteBytes = 4
	leftSecond.ScannedTotalBytes = 5
	leftSecond.ResultData.AllSearchCount = 6
	left, err := NewReduceStream(request, []ReduceStream{
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: leftFirst}}},
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: leftSecond}}},
	}, searchChunkBytes(t, testHit{id: 1, score: 0.95}))
	require.NoError(t, err)

	rightFirst := newSearchChunk(1, 4, []testHit{{id: 2, score: 0.90}})
	rightFirst.CostAggregation = &internalpb.CostAggregation{ResponseTime: 30, TotalRelatedDataSize: 30}
	rightFirst.ChannelsMvcc = map[string]uint64{"channel-c": 300}
	rightFirst.ScannedRemoteBytes = 7
	rightFirst.ScannedTotalBytes = 8
	rightFirst.ResultData.AllSearchCount = 9
	rightSecond := newSearchChunk(1, 4, []testHit{{id: 4, score: 0.70}})
	rightSecond.CostAggregation = &internalpb.CostAggregation{ResponseTime: 40, TotalRelatedDataSize: 40}
	rightSecond.ChannelsMvcc = map[string]uint64{"channel-d": 400}
	rightSecond.ScannedRemoteBytes = 10
	rightSecond.ScannedTotalBytes = 11
	rightSecond.ResultData.AllSearchCount = 12
	right, err := NewReduceStream(request, []ReduceStream{
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: rightFirst}}},
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: rightSecond}}},
	}, searchChunkBytes(t, testHit{id: 2, score: 0.90}))
	require.NoError(t, err)

	stream, err := NewReduceStream(request, []ReduceStream{left, right}, searchChunkBytes(t,
		testHit{id: 1, score: 0.95},
		testHit{id: 2, score: 0.90},
		testHit{id: 3, score: 0.75},
		testHit{id: 4, score: 0.70},
	))
	require.NoError(t, err)
	chunk := recvChunk(t, stream)
	assertSearchChunk(t, chunk, []int64{1, 2, 3, 4}, []float32{0.95, 0.90, 0.75, 0.70}, []int64{4})
	require.Equal(t, int64(40), chunk.GetCostAggregation().GetResponseTime())
	require.Equal(t, int64(100), chunk.GetCostAggregation().GetTotalRelatedDataSize())
	require.Equal(t, map[string]uint64{
		"channel-a": 100,
		"channel-b": 200,
		"channel-c": 300,
		"channel-d": 400,
	}, chunk.GetChannelsMvcc())
	require.Equal(t, int64(22), chunk.GetScannedRemoteBytes())
	require.Equal(t, int64(26), chunk.GetScannedTotalBytes())
	require.Equal(t, int64(30), chunk.GetResultData().GetAllSearchCount())
}

func TestOrderedReduceStreamUsesInternalScoreOrderForL2(t *testing.T) {
	leftChunk := newSearchChunk(1, 2, []testHit{{id: 1, score: -0.10}})
	leftChunk.MetricType = "L2"
	rightChunk := newSearchChunk(1, 2, []testHit{{id: 2, score: -0.20}})
	rightChunk.MetricType = "L2"

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "L2", IsIterator: true},
		[]ReduceStream{
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: leftChunk}}},
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: rightChunk}}},
		},
		searchChunkBytes(t, testHit{id: 1, score: -0.10}, testHit{id: 2, score: -0.20}),
	)
	require.NoError(t, err)

	assertSearchChunk(t, recvChunk(t, stream), []int64{1, 2}, []float32{-0.10, -0.20}, []int64{2})
}

func TestOrderedReduceStreamAcceptsEncodedChunk(t *testing.T) {
	chunk := newSearchChunk(1, 1, []testHit{{id: 1, score: 0.9}})
	blob, err := proto.Marshal(chunk.GetResultData())
	require.NoError(t, err)
	chunk.ResultData = nil
	chunk.SlicedBlob = blob

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 1, MetricType: "IP", IsIterator: true},
		[]ReduceStream{&fakeReduceStream{recv: []fakeStreamRecv{{chunk: chunk}}}},
		1,
	)
	require.NoError(t, err)
	assertSearchChunk(t, recvChunk(t, stream), []int64{1}, []float32{0.9}, []int64{1})
}

func TestOrderedReduceStreamAcceptsLegacyEmptyChunk(t *testing.T) {
	for _, encoded := range []bool{false, true} {
		t.Run(fmt.Sprintf("encoded=%t", encoded), func(t *testing.T) {
			empty := newSearchChunk(2, 1)
			data := empty.GetResultData()
			data.Topks = nil
			if encoded {
				blob, err := proto.Marshal(data)
				require.NoError(t, err)
				empty.ResultData = nil
				empty.SlicedBlob = blob
			}
			hits := newSearchChunk(2, 1, []testHit{{id: 1, score: 0.9}}, []testHit{{id: 2, score: 0.8}})
			stream, err := NewReduceStream(
				&internalpb.SearchRequest{Nq: 2, Topk: 1, MetricType: "IP", IsIterator: true},
				[]ReduceStream{
					&fakeReduceStream{recv: []fakeStreamRecv{{chunk: empty}}},
					&fakeReduceStream{recv: []fakeStreamRecv{{chunk: hits}}},
				},
				1024,
			)
			require.NoError(t, err)
			assertSearchChunk(t, recvChunk(t, stream), []int64{1, 2}, []float32{0.9, 0.8}, []int64{1, 1})
			require.Empty(t, data.GetTopks())
		})
	}
}

func TestDecodeChunkRejectsMalformedTopks(t *testing.T) {
	hits := newSearchChunk(2, 1, []testHit{{id: 1, score: 0.9}})
	hits.ResultData.Topks = nil
	_, err := decodeChunk(hits, 2, 1)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	empty := newSearchChunk(2, 1)
	empty.ResultData.Topks = []int64{0}
	_, err = decodeChunk(empty, 2, 1)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestSplitSearchResultReusesSingleChunk(t *testing.T) {
	for _, shape := range []string{"plain", "nullable", "grouped", "legacy_grouped", "elements", "string_pk"} {
		for _, encoded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/encoded=%v", shape, encoded), func(t *testing.T) {
				result := newSearchChunk(2, 2, []testHit{{1, .9}, {2, .8}}, []testHit{{3, .7}})
				data := result.ResultData
				switch shape {
				case "nullable":
					data.FieldsData = append(data.FieldsData, &schemapb.FieldData{
						Type: schemapb.DataType_FloatVector, FieldId: 200,
						Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
							Dim: 2, ValidData: []bool{true, false, true},
							Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}},
						}},
					})
				case "grouped", "legacy_grouped":
					builder, err := typeutil.NewFieldDataBuilder(schemapb.DataType_Int64, true, 3)
					require.NoError(t, err)
					for _, value := range []any{int64(10), nil, int64(20)} {
						builder.Add(value)
					}
					field := builder.Build()
					field.FieldId = 200
					if shape == "legacy_grouped" {
						data.GroupByFieldValue = field
					} else {
						data.GroupByFieldValues = []*schemapb.FieldData{field, data.FieldsData[0]}
					}
				case "elements":
					data.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1, 2}}
				case "string_pk":
					data.Ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b", "c"}}}}
				}
				result.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 100}
				result.ChannelsMvcc = map[string]uint64{"channel-a": 1000}
				result.FilterValidCounts = []int64{2, 1}
				data.AllSearchCount = 50
				if encoded {
					blob, err := proto.Marshal(data)
					require.NoError(t, err)
					result.ResultData, result.SlicedBlob = nil, blob
					result.SlicedNumCount = 2
				}
				before := proto.Clone(result)
				var chunks []*internalpb.SearchResults
				err := SplitSearchResult(result, 256*1024, func(chunk *internalpb.SearchResults) error {
					chunks = append(chunks, chunk)
					return nil
				})
				require.NoError(t, err)
				require.Len(t, chunks, 1)
				require.Same(t, result, chunks[0])
				wire, err := proto.Marshal(chunks[0])
				require.NoError(t, err)
				received := &internalpb.SearchResults{}
				require.NoError(t, proto.Unmarshal(wire, received))
				buffer := &orderedChildBuffer{}
				decoded, err := buffer.accept(received, 2, 2)
				require.NoError(t, err)
				require.True(t, proto.Equal(data, decoded))
				require.True(t, proto.Equal(before, received))
				require.True(t, proto.Equal(before, result))
			})
		}
	}
}

func TestSplitSearchResultNullableVectorCopyScansLinearly(t *testing.T) {
	for _, rows := range []int{512, 1024} {
		t.Run(fmt.Sprint(rows), func(t *testing.T) {
			hits := make([]testHit, rows)
			valid := make([]bool, rows)
			vectors := make([]float32, 0, rows)
			for i := range hits {
				hits[i] = testHit{id: int64(i + 1), score: 1 / float32(i+1)}
				valid[i] = i%2 == 0
				if valid[i] {
					vectors = append(vectors, float32(i+1), -float32(i+1))
				}
			}
			result := newSearchChunk(1, int64(rows), hits)
			result.ResultData.FieldsData = append(result.ResultData.FieldsData, &schemapb.FieldData{
				Type: schemapb.DataType_FloatVector, FieldId: 200,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim: 2, ValidData: valid,
					Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectors}},
				}},
			})

			lastRows := make(map[*typeutil.FieldDataIdxComputer]int64)
			var visits int64
			var compute func(*typeutil.FieldDataIdxComputer, int64) []int64
			patch := mockey.Mock((*typeutil.FieldDataIdxComputer).Compute).Origin(&compute).To(func(computer *typeutil.FieldDataIdxComputer, row int64) []int64 {
				last := lastRows[computer]
				if row < last {
					last = 0
				}
				visits += row - last
				lastRows[computer] = row
				return compute(computer, row)
			}).Build()
			defer patch.UnPatch()

			var chunks []*internalpb.SearchResults
			err := SplitSearchResult(result, 1, func(chunk *internalpb.SearchResults) error {
				chunks = append(chunks, chunk)
				return nil
			})
			require.NoError(t, err)
			require.Len(t, chunks, rows)
			for i, chunk := range chunks {
				require.Equal(t, []int64{hits[i].id}, chunk.GetResultData().GetIds().GetIntId().GetData())
				vector := chunk.GetResultData().GetFieldsData()[1].GetVectors()
				require.Equal(t, []bool{valid[i]}, vector.GetValidData())
				if valid[i] {
					require.Equal(t, []float32{float32(i + 1), -float32(i + 1)}, vector.GetFloatVector().GetData())
				} else {
					require.Empty(t, vector.GetFloatVector().GetData())
				}
			}
			t.Logf("%d hits: %d validity entries visited by sizing and copying", rows, visits)
			require.EqualValues(t, 2*(rows-1), visits)
		})
	}
}

func TestSplitSearchResultSingleChunkThreshold(t *testing.T) {
	hits := []testHit{{1, .9}, {2, .8}, {3, .7}}
	firstBytes, allBytes := searchChunkBytes(t, hits[0]), searchChunkBytes(t, hits...)
	for _, tc := range []struct {
		name       string
		hits       []testHit
		chunkBytes int
		chunks     int
	}{
		{"below", hits, allBytes + 1, 1},
		{"exact", hits, allBytes, 1},
		{"crossed_by_last_unit", hits, allBytes - 1, 1},
		{"multiple", hits, firstBytes, 3},
		{"oversized_unit", hits[:1], 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := newSearchChunk(1, int64(len(tc.hits)), tc.hits)
			var chunks []*internalpb.SearchResults
			err := SplitSearchResult(result, tc.chunkBytes, func(chunk *internalpb.SearchResults) error {
				chunks = append(chunks, chunk)
				return nil
			})
			require.NoError(t, err)
			require.Len(t, chunks, tc.chunks)
			if tc.chunks == 1 {
				require.Same(t, result, chunks[0])
			} else {
				for i, chunk := range chunks {
					require.NotSame(t, result, chunk)
					assertSearchChunk(t, chunk, []int64{tc.hits[i].id}, []float32{tc.hits[i].score}, []int64{1})
				}
			}
		})
	}
}

func TestSplitSearchResultDoesNotUseBlobLengthForThreshold(t *testing.T) {
	hits := make([]testHit, 100)
	for i := range hits {
		hits[i] = testHit{int64(i + 1), .5}
	}
	result := newSearchChunk(1, 100, hits)
	blob, err := proto.Marshal(result.ResultData)
	require.NoError(t, err)
	require.Greater(t, searchChunkBytes(t, hits[:99]...), len(blob))
	result.ResultData, result.SlicedBlob = nil, blob
	var chunks []*internalpb.SearchResults
	err = SplitSearchResult(result, len(blob), func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, len(chunks), 1)
	var ids []int64
	for _, chunk := range chunks {
		require.NotSame(t, result, chunk)
		ids = append(ids, chunk.GetResultData().GetIds().GetIntId().GetData()...)
	}
	require.Len(t, ids, len(hits))
	for i := range hits {
		require.Equal(t, hits[i].id, ids[i])
	}
}

func TestSplitSearchResultSingleChunkStillValidates(t *testing.T) {
	for _, invalid := range []string{"scores", "topks", "elements", "blob"} {
		t.Run(invalid, func(t *testing.T) {
			result := newSearchChunk(1, 2, []testHit{{1, .9}, {2, .8}})
			switch invalid {
			case "scores":
				result.ResultData.Scores = result.ResultData.Scores[:1]
			case "topks":
				result.ResultData.Topks = []int64{-1}
			case "elements":
				result.ResultData.ElementIndices = &schemapb.LongArray{Data: []int64{0}}
			case "blob":
				result.ResultData, result.SlicedBlob = nil, []byte{0xff}
			}
			var chunks []*internalpb.SearchResults
			err := SplitSearchResult(result, 256*1024, func(chunk *internalpb.SearchResults) error {
				chunks = append(chunks, chunk)
				return nil
			})
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Nil(t, chunks)
		})
	}
}

func TestSplitSearchResultSmallBlobFastPath(t *testing.T) {
	t.Run("valid_small_blob_forwards_unchanged", func(t *testing.T) {
		result := newSearchChunk(1, 2, []testHit{{1, .9}, {2, .8}})
		blob, err := proto.Marshal(result.ResultData)
		require.NoError(t, err)
		require.LessOrEqual(t, len(blob), (256*1024)/8)
		result.ResultData, result.SlicedBlob = nil, blob

		var chunks []*internalpb.SearchResults
		err = SplitSearchResult(result, 256*1024, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 1)
		require.Same(t, result, chunks[0])
		require.Nil(t, chunks[0].ResultData)
		require.Equal(t, blob, chunks[0].SlicedBlob)
	})

	t.Run("mismatched_dimensions_rejected", func(t *testing.T) {
		for _, field := range []string{"nq", "topK"} {
			result := newSearchChunk(1, 2, []testHit{{1, .9}})
			if field == "nq" {
				result.ResultData.NumQueries = 2
			} else {
				result.ResultData.TopK = 3
			}
			blob, err := proto.Marshal(result.ResultData)
			require.NoError(t, err)
			result.ResultData, result.SlicedBlob = nil, blob

			err = SplitSearchResult(result, 256*1024, func(*internalpb.SearchResults) error {
				t.Fatal("invalid blob must not emit")
				return nil
			})
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		}
	})

	t.Run("empty_small_blob_still_normalizes", func(t *testing.T) {
		result := newSearchChunk(1, 2, nil)
		blob, err := proto.Marshal(result.ResultData)
		require.NoError(t, err)
		result.ResultData, result.SlicedBlob = nil, blob

		var chunks []*internalpb.SearchResults
		err = SplitSearchResult(result, 256*1024, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 1)
		require.Nil(t, chunks[0].SlicedBlob)
		require.NotNil(t, chunks[0].ResultData)
		require.Empty(t, chunks[0].ResultData.Scores)
	})

	t.Run("empty_result_data_normalizes_omitted_topks", func(t *testing.T) {
		result := &internalpb.SearchResults{
			Status:     merr.Success(),
			MetricType: "IP",
			NumQueries: 2,
			TopK:       3,
			ResultData: &schemapb.SearchResultData{
				NumQueries: 2,
				TopK:       3,
			},
		}
		var chunks []*internalpb.SearchResults
		err := SplitSearchResult(result, 256*1024, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, chunks, 1)
		require.NotSame(t, result, chunks[0])
		require.Equal(t, []int64{0, 0}, chunks[0].GetResultData().GetTopks())
		require.Empty(t, result.GetResultData().GetTopks(), "must not mutate caller result")
	})

	t.Run("differential_parity_across_small_blob_boundary", func(t *testing.T) {
		// Malformed packed scores (len=5, not a multiple of 4).
		var badPackedScores []byte
		badPackedScores = protowire.AppendTag(badPackedScores, 1, protowire.VarintType)
		badPackedScores = protowire.AppendVarint(badPackedScores, 1)
		badPackedScores = protowire.AppendTag(badPackedScores, 2, protowire.VarintType)
		badPackedScores = protowire.AppendVarint(badPackedScores, 2)
		badPackedScores = protowire.AppendTag(badPackedScores, 4, protowire.BytesType)
		badPackedScores = protowire.AppendBytes(badPackedScores, []byte{1, 2, 3, 4, 5})

		// Empty Topks with non-empty hits.
		missingTopks := newSearchChunk(1, 2, []testHit{{1, .9}})
		missingTopks.ResultData.Topks = nil
		missingTopksBlob, err := proto.Marshal(missingTopks.ResultData)
		require.NoError(t, err)

		// len(Scores) != hitCount (2 scores, 1 ID).
		mismatchedScores := newSearchChunk(1, 2, []testHit{{1, .9}})
		mismatchedScores.ResultData.Scores = []float32{0.9, 0.8}
		mismatchedScoresBlob, err := proto.Marshal(mismatchedScores.ResultData)
		require.NoError(t, err)

		for _, tc := range []struct {
			name string
			blob []byte
		}{
			{name: "malformed_packed_scores", blob: badPackedScores},
			{name: "missing_topks", blob: missingTopksBlob},
			{name: "score_id_count_mismatch", blob: mismatchedScoresBlob},
		} {
			t.Run(tc.name, func(t *testing.T) {
				below := len(tc.blob)*8 - 1 // forces full decode (len(blob) > chunkBytes/8)
				above := len(tc.blob) * 8   // hits small-blob check (len(blob) <= chunkBytes/8)
				for _, chunkBytes := range []int{below, above} {
					res := &internalpb.SearchResults{
						Status:     merr.Success(),
						MetricType: "IP",
						NumQueries: 1,
						TopK:       2,
						SlicedBlob: tc.blob,
					}
					err := SplitSearchResult(res, chunkBytes, func(*internalpb.SearchResults) error {
						t.Fatalf("chunkBytes=%d must not emit invalid blob", chunkBytes)
						return nil
					})
					require.ErrorIs(t, err, merr.ErrServiceInternal, "chunkBytes=%d", chunkBytes)
				}
			})
		}
	})
}

func BenchmarkSplitSearchResultAndMarshal(b *testing.B) {
	for _, tc := range []struct {
		name          string
		nq, topK, dim int
	}{
		{"small_scalar", 10, 100, 0},
		{"small_vector", 1, 8, 1536},
		{"large_scalar", 10, 1000, 0},
		{"large_vector", 10, 100, 1536},
	} {
		for _, encoded := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/encoded=%v", tc.name, encoded), func(b *testing.B) {
				hits := make([][]testHit, tc.nq)
				for q := range hits {
					for i := 0; i < tc.topK; i++ {
						hits[q] = append(hits[q], testHit{int64(i + 1), 1 / float32(i+1)})
					}
				}
				result := newSearchChunk(int64(tc.nq), int64(tc.topK), hits...)
				if tc.dim > 0 {
					result.ResultData.FieldsData = append(result.ResultData.FieldsData, &schemapb.FieldData{
						Type: schemapb.DataType_FloatVector, FieldId: 200,
						Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
							Dim:  int64(tc.dim),
							Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, tc.nq*tc.topK*tc.dim)}},
						}},
					})
				}
				if encoded {
					blob, err := proto.Marshal(result.ResultData)
					require.NoError(b, err)
					result.ResultData, result.SlicedBlob = nil, blob
				}
				chunkCount := 0
				err := SplitSearchResult(result, 256*1024, func(*internalpb.SearchResults) error {
					chunkCount++
					return nil
				})
				require.NoError(b, err)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					err := SplitSearchResult(result, 256*1024, func(chunk *internalpb.SearchResults) error {
						_, marshalErr := proto.Marshal(&viewpb.SearchOnViewStreamResponse{Payload: &viewpb.SearchOnViewStreamResponse_Chunk{Chunk: chunk}})
						return marshalErr
					})
					if err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(chunkCount), "chunks/op")
			})
		}
	}
}

func TestSplitSearchResultPreservesQueryBoundaries(t *testing.T) {
	result := newSearchChunk(2, 3,
		[]testHit{{id: 1, score: 0.9}, {id: 2, score: 0.8}, {id: 3, score: 0.7}},
		[]testHit{{id: 10, score: 0.95}, {id: 11, score: 0.85}},
	)

	var chunks []*internalpb.SearchResults
	err := SplitSearchResult(result, searchChunkBytes(t,
		testHit{id: 1, score: 0.9},
		testHit{id: 2, score: 0.8},
	), func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	assertSearchChunk(t, chunks[0], []int64{1, 2}, []float32{0.9, 0.8}, []int64{2, 0})
	assertSearchChunk(t, chunks[1], []int64{3, 10}, []float32{0.7, 0.95}, []int64{1, 1})
	assertSearchChunk(t, chunks[2], []int64{11}, []float32{0.85}, []int64{0, 1})
}

func TestSplitSearchResultSlicesHitLocations(t *testing.T) {
	result := newSearchChunk(2, 2, []testHit{{id: 3, score: 1}, {id: 5, score: 0}}, []testHit{{id: 7, score: 2}})
	result.HitLocations = &internalpb.SearchHitLocations{
		SegmentIds: []int64{8, 6, 8}, SegmentOffsets: []int64{2, 90, 17},
	}
	var chunks []*internalpb.SearchResults
	err := SplitSearchResult(result, 1, func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	for i, chunk := range chunks {
		require.Equal(t, result.HitLocations.SegmentIds[i:i+1], chunk.HitLocations.SegmentIds)
		require.Equal(t, result.HitLocations.SegmentOffsets[i:i+1], chunk.HitLocations.SegmentOffsets)
	}
	result.HitLocations.SegmentOffsets = nil
	err = SplitSearchResult(result, 1, func(*internalpb.SearchResults) error { return nil })
	require.Error(t, err)

	// Small SlicedBlob carrying HitLocations must still validate HitLocations counts.
	blob, marshalErr := proto.Marshal(result.ResultData)
	require.NoError(t, marshalErr)
	blobResult := proto.Clone(result).(*internalpb.SearchResults)
	blobResult.ResultData = nil
	blobResult.SlicedBlob = blob
	err = SplitSearchResult(blobResult, 1<<20, func(*internalpb.SearchResults) error { return nil })
	require.Error(t, err)
}

func TestSplitSearchResultAcceptsUnitThatCrossesThreshold(t *testing.T) {
	result := newSearchChunk(1, 3, []testHit{
		{id: 1, score: 0.9},
		{id: 2, score: 0.8},
		{id: 3, score: 0.7},
	})
	chunkBytes := searchChunkBytes(t,
		testHit{id: 1, score: 0.9},
		testHit{id: 2, score: 0.8},
	) - 1

	var chunks []*internalpb.SearchResults
	err := SplitSearchResult(result, chunkBytes, func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	assertSearchChunk(t, chunks[0], []int64{1, 2}, []float32{0.9, 0.8}, []int64{2})
	assertSearchChunk(t, chunks[1], []int64{3}, []float32{0.7}, []int64{1})
}

func TestSplitSearchResultEmitsMetadataOnce(t *testing.T) {
	result := newSearchChunk(1, 3,
		[]testHit{{id: 1, score: 0.9}, {id: 2, score: 0.8}, {id: 3, score: 0.7}},
	)
	result.Base = &commonpb.MsgBase{SourceID: 100}
	result.ReqID = 200
	result.SealedSegmentIDsSearched = []int64{11, 12}
	result.ChannelIDsSearched = []string{"channel-a"}
	result.GlobalSealedSegmentIDs = []int64{21}
	result.CostAggregation = &internalpb.CostAggregation{
		ResponseTime:         10,
		ServiceTime:          8,
		TotalNQ:              4,
		TotalRelatedDataSize: 100,
	}
	result.ChannelsMvcc = map[string]uint64{"channel-a": 1000}
	result.ScannedRemoteBytes = 30
	result.ScannedTotalBytes = 40
	result.FilterValidCounts = []int64{5, 6}
	result.ResultData.AllSearchCount = 50

	var chunks []*internalpb.SearchResults
	err := SplitSearchResult(result, searchChunkBytes(t,
		testHit{id: 1, score: 0.9},
		testHit{id: 2, score: 0.8},
	), func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 2)

	require.Equal(t, int64(100), chunks[0].GetBase().GetSourceID())
	require.Equal(t, int64(200), chunks[0].GetReqID())
	require.Equal(t, []int64{11, 12}, chunks[0].GetSealedSegmentIDsSearched())
	require.Equal(t, []string{"channel-a"}, chunks[0].GetChannelIDsSearched())
	require.Equal(t, []int64{21}, chunks[0].GetGlobalSealedSegmentIDs())
	require.True(t, proto.Equal(result.GetCostAggregation(), chunks[0].GetCostAggregation()))
	require.Equal(t, map[string]uint64{"channel-a": 1000}, chunks[0].GetChannelsMvcc())
	require.Equal(t, int64(30), chunks[0].GetScannedRemoteBytes())
	require.Equal(t, int64(40), chunks[0].GetScannedTotalBytes())
	require.Equal(t, []int64{5, 6}, chunks[0].GetFilterValidCounts())
	require.Equal(t, int64(50), chunks[0].GetResultData().GetAllSearchCount())

	for _, chunk := range chunks[1:] {
		require.Empty(t, chunk.GetSealedSegmentIDsSearched())
		require.Empty(t, chunk.GetChannelIDsSearched())
		require.Empty(t, chunk.GetGlobalSealedSegmentIDs())
		require.Nil(t, chunk.GetCostAggregation())
		require.Empty(t, chunk.GetChannelsMvcc())
		require.Zero(t, chunk.GetScannedRemoteBytes())
		require.Zero(t, chunk.GetScannedTotalBytes())
		require.Empty(t, chunk.GetFilterValidCounts())
		require.Zero(t, chunk.GetResultData().GetAllSearchCount())
	}
}

func TestSplitSearchResultEmitsEmptyChunkWithMetadata(t *testing.T) {
	result := newSearchChunk(1, 2)
	result.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 100}
	result.ChannelsMvcc = map[string]uint64{"channel-a": 1000}
	result.ScannedRemoteBytes = 30
	result.ScannedTotalBytes = 40
	result.ResultData.AllSearchCount = 50

	var chunks []*internalpb.SearchResults
	err := SplitSearchResult(result, 2, func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	require.Same(t, result, chunks[0])
	require.Empty(t, chunks[0].GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []int64{0}, chunks[0].GetResultData().GetTopks())
	require.Equal(t, int64(100), chunks[0].GetCostAggregation().GetTotalRelatedDataSize())
	require.Equal(t, map[string]uint64{"channel-a": 1000}, chunks[0].GetChannelsMvcc())
	require.Equal(t, int64(30), chunks[0].GetScannedRemoteBytes())
	require.Equal(t, int64(40), chunks[0].GetScannedTotalBytes())
	require.Equal(t, int64(50), chunks[0].GetResultData().GetAllSearchCount())
}

func TestSplitSearchResultStopsOnSendError(t *testing.T) {
	result := newSearchChunk(1, 3,
		[]testHit{{id: 1, score: 0.9}, {id: 2, score: 0.8}, {id: 3, score: 0.7}},
	)
	sendErr := errors.New("stream canceled")
	emitted := 0
	err := SplitSearchResult(result, 1, func(chunk *internalpb.SearchResults) error {
		emitted++
		if emitted == 1 {
			assertSearchChunk(t, chunk, []int64{1}, []float32{0.9}, []int64{1})
			return sendErr
		}
		return nil
	})
	require.ErrorIs(t, err, sendErr)
	require.Equal(t, 1, emitted)

	err = SplitSearchResult(result, 1, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestOrderedReduceStreamAggregatesMetadataOnce(t *testing.T) {
	leftChunk := newSearchChunk(1, 3,
		[]testHit{{id: 1, score: 0.9}, {id: 3, score: 0.7}},
	)
	leftChunk.SealedSegmentIDsSearched = []int64{11}
	leftChunk.ChannelIDsSearched = []string{"channel-a"}
	leftChunk.GlobalSealedSegmentIDs = []int64{21}
	leftChunk.CostAggregation = &internalpb.CostAggregation{
		ResponseTime:         10,
		ServiceTime:          8,
		TotalNQ:              4,
		TotalRelatedDataSize: 100,
	}
	leftChunk.ChannelsMvcc = map[string]uint64{"channel-a": 1000}
	leftChunk.ScannedRemoteBytes = 30
	leftChunk.ScannedTotalBytes = 40
	leftChunk.FilterValidCounts = []int64{5}
	leftChunk.ResultData.AllSearchCount = 50

	rightChunk := newSearchChunk(1, 3,
		[]testHit{{id: 2, score: 0.8}},
	)
	rightChunk.SealedSegmentIDsSearched = []int64{12}
	rightChunk.ChannelIDsSearched = []string{"channel-b"}
	rightChunk.GlobalSealedSegmentIDs = []int64{22}
	rightChunk.CostAggregation = &internalpb.CostAggregation{
		ResponseTime:         20,
		ServiceTime:          18,
		TotalNQ:              6,
		TotalRelatedDataSize: 200,
	}
	rightChunk.ChannelsMvcc = map[string]uint64{"channel-b": 2000}
	rightChunk.ScannedRemoteBytes = 50
	rightChunk.ScannedTotalBytes = 60
	rightChunk.FilterValidCounts = []int64{6}
	rightChunk.ResultData.AllSearchCount = 70

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP", IsIterator: true},
		[]ReduceStream{
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: leftChunk}}},
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: rightChunk}}},
		},
		searchChunkBytes(t, testHit{id: 1, score: 0.9}, testHit{id: 2, score: 0.8}),
	)
	require.NoError(t, err)

	first := recvChunk(t, stream)
	assertSearchChunk(t, first, []int64{1, 2}, []float32{0.9, 0.8}, []int64{2})
	require.ElementsMatch(t, []int64{11, 12}, first.GetSealedSegmentIDsSearched())
	require.ElementsMatch(t, []string{"channel-a", "channel-b"}, first.GetChannelIDsSearched())
	require.ElementsMatch(t, []int64{21, 22}, first.GetGlobalSealedSegmentIDs())
	require.Equal(t, int64(20), first.GetCostAggregation().GetResponseTime())
	require.Equal(t, int64(18), first.GetCostAggregation().GetServiceTime())
	require.Equal(t, int64(6), first.GetCostAggregation().GetTotalNQ())
	require.Equal(t, int64(300), first.GetCostAggregation().GetTotalRelatedDataSize())
	require.Equal(t, map[string]uint64{"channel-a": 1000, "channel-b": 2000}, first.GetChannelsMvcc())
	require.Equal(t, int64(80), first.GetScannedRemoteBytes())
	require.Equal(t, int64(100), first.GetScannedTotalBytes())
	require.ElementsMatch(t, []int64{5, 6}, first.GetFilterValidCounts())
	require.Equal(t, int64(120), first.GetResultData().GetAllSearchCount())

	second := recvChunk(t, stream)
	assertSearchChunk(t, second, []int64{3}, []float32{0.7}, []int64{1})
	require.Empty(t, second.GetSealedSegmentIDsSearched())
	require.Empty(t, second.GetChannelIDsSearched())
	require.Empty(t, second.GetGlobalSealedSegmentIDs())
	require.Nil(t, second.GetCostAggregation())
	require.Empty(t, second.GetChannelsMvcc())
	require.Zero(t, second.GetScannedRemoteBytes())
	require.Zero(t, second.GetScannedTotalBytes())
	require.Empty(t, second.GetFilterValidCounts())
	require.Zero(t, second.GetResultData().GetAllSearchCount())
}

func TestOrderedReduceStreamEmitsMetadataForEmptyResults(t *testing.T) {
	leftChunk := newSearchChunk(1, 1)
	leftChunk.CostAggregation = &internalpb.CostAggregation{
		ResponseTime:         10,
		TotalRelatedDataSize: 100,
	}
	leftChunk.ChannelsMvcc = map[string]uint64{"channel-a": 1000}
	leftChunk.ScannedRemoteBytes = 30
	leftChunk.ScannedTotalBytes = 40
	leftChunk.ResultData.AllSearchCount = 50

	rightChunk := newSearchChunk(1, 1)
	rightChunk.CostAggregation = &internalpb.CostAggregation{
		ResponseTime:         20,
		TotalRelatedDataSize: 200,
	}
	rightChunk.ChannelsMvcc = map[string]uint64{"channel-b": 2000}
	rightChunk.ScannedRemoteBytes = 50
	rightChunk.ScannedTotalBytes = 60
	rightChunk.ResultData.AllSearchCount = 70

	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 1, MetricType: "IP", IsIterator: true},
		[]ReduceStream{
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: leftChunk}}},
			&fakeReduceStream{recv: []fakeStreamRecv{{chunk: rightChunk}}},
		},
		1,
	)
	require.NoError(t, err)

	chunk := recvChunk(t, stream)
	require.Empty(t, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, []int64{0}, chunk.GetResultData().GetTopks())
	require.Equal(t, int64(20), chunk.GetCostAggregation().GetResponseTime())
	require.Equal(t, int64(300), chunk.GetCostAggregation().GetTotalRelatedDataSize())
	require.Equal(t, map[string]uint64{"channel-a": 1000, "channel-b": 2000}, chunk.GetChannelsMvcc())
	require.Equal(t, int64(80), chunk.GetScannedRemoteBytes())
	require.Equal(t, int64(100), chunk.GetScannedTotalBytes())
	require.Equal(t, int64(120), chunk.GetResultData().GetAllSearchCount())

	chunk, err = stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.EOF)
}

func TestOrderedReduceStreamStartsMissingChildReceivesConcurrently(t *testing.T) {
	release := make(chan struct{})
	left := &blockingReduceStream{
		started: make(chan struct{}),
		release: release,
		chunk:   newSearchChunk(1, 2, []testHit{{id: 1, score: 0.9}}),
	}
	right := &blockingReduceStream{
		started: make(chan struct{}),
		release: release,
		chunk:   newSearchChunk(1, 2, []testHit{{id: 2, score: 0.8}}),
	}
	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "IP", IsIterator: true},
		[]ReduceStream{left, right},
		searchChunkBytes(t, testHit{id: 1, score: 0.9}, testHit{id: 2, score: 0.8}),
	)
	require.NoError(t, err)

	type recvResult struct {
		chunk *internalpb.SearchResults
		err   error
	}
	received := make(chan recvResult, 1)
	go func() {
		chunk, err := stream.Recv()
		received <- recvResult{chunk: chunk, err: err}
	}()

	for _, started := range []chan struct{}{left.started, right.started} {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("child Recv did not start concurrently")
		}
	}
	close(release)

	result := <-received
	require.NoError(t, result.err)
	assertSearchChunk(t, result.chunk, []int64{1, 2}, []float32{0.9, 0.8}, []int64{2})
	require.NoError(t, stream.Close())
}

func TestOrderedReduceStreamClosesChildrenOnRecvError(t *testing.T) {
	recvErr := errors.New("recv failed")
	left := &fakeReduceStream{recv: []fakeStreamRecv{{err: recvErr}}}
	right := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: newSearchChunk(1, 2,
		[]testHit{{id: 2, score: 0.8}})}}}
	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "IP", IsIterator: true},
		[]ReduceStream{left, right},
		searchChunkBytes(t, testHit{id: 1, score: 0.9}, testHit{id: 2, score: 0.8}),
	)
	require.NoError(t, err)

	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, recvErr)
	_, leftClose := left.calls()
	_, rightClose := right.calls()
	require.Equal(t, 1, leftClose)
	require.Equal(t, 1, rightClose)
}

func TestOrderedReduceStreamCloseIsIdempotent(t *testing.T) {
	closeErr := errors.New("close failed")
	child := &fakeReduceStream{closeErr: closeErr}
	stream, err := NewReduceStream(
		&internalpb.SearchRequest{Nq: 1, Topk: 1, IsIterator: true},
		[]ReduceStream{child},
		1,
	)
	require.NoError(t, err)
	buffer := &stream.(*OrderedReduceStream).childBuffers[0]
	_, err = buffer.accept(newSearchChunk(1, 1, []testHit{{id: 1, score: 0.9}}), 1, 1)
	require.NoError(t, err)
	require.NotNil(t, buffer.sizeRow)

	require.ErrorIs(t, stream.Close(), closeErr)
	require.Nil(t, buffer.sizeRow)
	require.ErrorIs(t, stream.Close(), closeErr)
	_, closeCalls := child.calls()
	require.Equal(t, 1, closeCalls)

	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestNewReduceStreamValidatesPlainANNSearch(t *testing.T) {
	child := &fakeReduceStream{}

	_, err := NewReduceStream(nil, []ReduceStream{child}, 1)
	require.ErrorContains(t, err, "requires a Search request")
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	_, err = NewReduceStream(&internalpb.SearchRequest{Topk: 1, IsIterator: true}, []ReduceStream{child}, 1)
	require.ErrorContains(t, err, "positive nq")
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	_, err = NewReduceStream(&internalpb.SearchRequest{Nq: 1, IsIterator: true}, []ReduceStream{child}, 1)
	require.ErrorContains(t, err, "positive topK")
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	_, err = NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, IsIterator: true, IsAdvanced: true}, []ReduceStream{child}, 1)
	require.ErrorContains(t, err, "Plain ANN Search and Search Group By only")
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	grouped, err := NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, GroupByFieldIds: []int64{101}}, []ReduceStream{child}, 1)
	require.NoError(t, err)
	require.NoError(t, grouped.Close())

	stream, err := NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1}, []ReduceStream{child}, 1)
	require.NoError(t, err)
	require.NoError(t, stream.Close())

	_, err = NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, IsIterator: true}, []ReduceStream{child}, 0)
	require.ErrorContains(t, err, "positive Chunk bytes")
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	_, err = NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, IsIterator: true}, []ReduceStream{nil}, 1)
	require.ErrorContains(t, err, "child stream 0 is nil")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestOrderedReduceStreamInterruptIsUnimplemented(t *testing.T) {
	stream, err := NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 1, IsIterator: true}, nil, 1)
	require.NoError(t, err)

	metadata, err := stream.Interrupt()
	require.Nil(t, metadata)
	require.ErrorContains(t, err, "Interrupt is not implemented")
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

func recvChunk(t *testing.T, stream ReduceStream) *internalpb.SearchResults {
	t.Helper()
	chunk, err := stream.Recv()
	require.NoError(t, err)
	return chunk
}

func assertSearchChunk(t *testing.T, chunk *internalpb.SearchResults, ids []int64, scores []float32, topks []int64) {
	t.Helper()
	require.True(t, merr.Ok(chunk.GetStatus()))
	require.Equal(t, ids, chunk.GetResultData().GetIds().GetIntId().GetData())
	require.Equal(t, scores, chunk.GetResultData().GetScores())
	require.Equal(t, topks, chunk.GetResultData().GetTopks())
	values := make([]int64, len(ids))
	for i, id := range ids {
		values[i] = id * 10
	}
	require.Equal(t, values, chunk.GetResultData().GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func newSearchChunk(nq, topK int64, hitsByQuery ...[]testHit) *internalpb.SearchResults {
	topks := make([]int64, nq)
	ids := make([]int64, 0)
	scores := make([]float32, 0)
	values := make([]int64, 0)
	for queryIndex := int64(0); queryIndex < nq; queryIndex++ {
		var hits []testHit
		if int(queryIndex) < len(hitsByQuery) {
			hits = hitsByQuery[queryIndex]
		}
		topks[queryIndex] = int64(len(hits))
		for _, hit := range hits {
			ids = append(ids, hit.id)
			scores = append(scores, hit.score)
			values = append(values, hit.id*10)
		}
	}

	return &internalpb.SearchResults{
		Status:     merr.Success(),
		MetricType: "IP",
		NumQueries: nq,
		TopK:       topK,
		ResultData: &schemapb.SearchResultData{
			NumQueries: nq,
			TopK:       topK,
			Topks:      topks,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: ids},
				},
			},
			Scores: scores,
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "value",
					FieldId:   101,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: values},
							},
						},
					},
				},
			},
		},
	}
}

func TestOrderedReduceKeepsWinningPhysicalRows(t *testing.T) {
	a := newSearchChunk(1, 3, []testHit{{id: 1, score: 1}, {id: 3, score: 0.6}})
	b := newSearchChunk(1, 3, []testHit{{id: 1, score: 0.9}, {id: 2, score: 0.7}})
	a.HitLocations = &internalpb.SearchHitLocations{SourceIndices: []uint32{0, 0}, SegmentIds: []int64{111, 111}, SegmentOffsets: []int64{10, 11}}
	b.HitLocations = &internalpb.SearchHitLocations{SourceIndices: []uint32{1, 1}, SegmentIds: []int64{222, 222}, SegmentOffsets: []int64{20, 21}}
	stream, err := NewShardReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP"}, []ReduceStream{
		&fakeReduceStream{recv: []fakeStreamRecv{{chunk: a}}}, &fakeReduceStream{recv: []fakeStreamRecv{{chunk: b}}},
	}, 1<<20)
	require.NoError(t, err)
	defer stream.Close()
	got := recvChunk(t, stream)
	require.Equal(t, []int64{1, 2, 3}, got.ResultData.Ids.GetIntId().Data)
	loc := got.HitLocations
	require.Equal(t, []int64{10, 21, 11}, loc.SegmentOffsets)
	require.Equal(t, []int64{111, 222, 111}, loc.SegmentIds)

	require.Equal(t, []uint32{0, 1, 0}, loc.SourceIndices)
	var chunks []*internalpb.SearchResults
	err = SplitSearchResult(got, 1, func(chunk *internalpb.SearchResults) error {
		chunks = append(chunks, chunk)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	for i := range chunks {
		require.Equal(t, loc.SegmentIds[i:i+1], chunks[i].HitLocations.SegmentIds)
		require.Equal(t, loc.SegmentOffsets[i:i+1], chunks[i].HitLocations.SegmentOffsets)
		require.Equal(t, loc.SourceIndices[i:i+1], chunks[i].HitLocations.SourceIndices)
	}
}

func TestSearchReduceStreamPropagatesAndMergesExplain(t *testing.T) {
	makeDetailExplain := func(segID int64, growing bool, rows, outRows, ns int64) *explainpb.ExecutionExplain {
		ops := []*explainpb.ExplainOpStats{{
			Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
			Segments: 1,
			RowsIn:   rows,
			RowsOut:  outRows,
			Time:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: ns, MinNs: ns, MaxNs: ns},
		}}
		g := &explainpb.ExplainSegmentGroup{
			Segments:  1,
			RowsTotal: rows,
			Operators: ops,
			SegmentStats: []*explainpb.ExplainSegmentStats{{
				SegmentId: segID,
				RowsTotal: rows,
				IsGrowing: growing,
				Operators: ops,
			}},
		}
		if growing {
			g.GrowingSegments = 1
		} else {
			g.SealedSegments = 1
		}
		return &explainpb.ExecutionExplain{Group: g}
	}
	w1 := newSearchChunk(1, 2, []testHit{{id: 1, score: 0.9}, {id: 2, score: 0.8}})
	w1.Explain = makeDetailExplain(101, false, 50, 2, 1_000_000)
	w2 := newSearchChunk(1, 2)
	w2.Explain = makeDetailExplain(102, true, 70, 0, 3_000_000)
	w3 := newSearchChunk(1, 2, []testHit{{id: 3, score: 0.7}})
	w3.Explain = makeDetailExplain(103, false, 30, 1, 2_000_000)

	splitChunks := func(res *internalpb.SearchResults, chunkBytes int) []*internalpb.SearchResults {
		var chunks []*internalpb.SearchResults
		require.NoError(t, SplitSearchResult(res, chunkBytes, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		}))
		return chunks
	}

	chunks1 := splitChunks(w1, 1)
	require.Len(t, chunks1, 2)
	require.NotNil(t, chunks1[0].GetExplain())
	require.Nil(t, chunks1[1].GetExplain())

	chunks2 := splitChunks(w2, 1)
	require.Len(t, chunks2, 1)
	require.NotNil(t, chunks2[0].GetExplain())

	chunks3 := splitChunks(w3, 1)
	require.Len(t, chunks3, 1)
	require.NotNil(t, chunks3[0].GetExplain())

	s1 := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: chunks1[0]}, {chunk: chunks1[1]}}}
	s2 := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: chunks2[0]}}}
	s3 := &fakeReduceStream{recv: []fakeStreamRecv{{chunk: chunks3[0]}}}
	shardStream, err := NewShardReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 2}, []ReduceStream{s1, s2, s3}, 1)
	require.NoError(t, err)
	// Single-child finalStream exercises the len(explains) == 1 passthrough path.
	finalStream, err := NewReduceStream(&internalpb.SearchRequest{Nq: 1, Topk: 2}, []ReduceStream{shardStream}, 1)
	require.NoError(t, err)
	defer finalStream.Close()

	firstOut, err := finalStream.Recv()
	require.NoError(t, err)
	require.NotNil(t, firstOut.GetExplain())
	summary := explain.Summarize([]*explainpb.ExecutionExplain{firstOut.GetExplain()}, explain.SummarizeOptions{Detail: true})
	require.Equal(t, 3, summary.Segments)
	require.Equal(t, 2, summary.SealedSegments)
	require.Equal(t, 1, summary.GrowingSegments)
	require.Equal(t, int64(150), summary.RowsTotal)
	require.Len(t, summary.SegmentDetails, 3)
	require.Equal(t, int64(102), summary.SegmentDetails[0].SegmentID)
	require.Equal(t, int64(103), summary.SegmentDetails[1].SegmentID)
	require.Equal(t, int64(101), summary.SegmentDetails[2].SegmentID)
}
