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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func BenchmarkShardOrderByBatchAndStream(b *testing.B) {
	const rows = 512
	inputs := make([]*internalpb.RetrieveResults, 2)
	for i := range inputs {
		ids, values := make([]int64, rows), make([]int64, rows)
		for j := range ids {
			ids[j], values[j] = int64(i*rows+j), int64(rows-j)
		}
		inputs[i] = newQueryTestChunk(ids, values)
		inputs[i].FieldsData = append(inputs[i].FieldsData, &schemapb.FieldData{
			Type: schemapb.DataType_FloatVector, FieldId: 102, ValidData: make([]bool, rows),
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, rows*2)}}}},
		})
		for j := range inputs[i].FieldsData[1].ValidData {
			inputs[i].FieldsData[1].ValidData[j] = true
		}
	}
	for _, mode := range []string{"batch", "stream"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if mode == "batch" {
					merged, err := queryutil.NewDeduplicatePKOperator(0, nil).Run(b.Context(), nil, inputs)
					require.NoError(b, err)
					_, err = queryutil.NewOrderByLimitOperator([]*orderby.OrderByField{{FieldID: 101, DataType: schemapb.DataType_Int64, Ascending: true}}, rows).Run(b.Context(), nil, merged[0])
					require.NoError(b, err)
				} else {
					children := []ReduceStream{&queryTestStream{recv: []queryTestRecv{{chunk: inputs[0]}}}, &queryTestStream{recv: []queryTestRecv{{chunk: inputs[1]}}}}
					stream, err := NewShardReduceStream(b.Context(), &internalpb.RetrieveRequest{Limit: rows, OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: true}}}, nil, children, 1<<20)
					require.NoError(b, err)
					for {
						_, err = stream.Recv()
						if err == io.EOF {
							break
						}
						require.NoError(b, err)
					}
					require.NoError(b, stream.Close())
				}
			}
		})
	}
}

func TestShardOrderByStreamMatchesBatch(t *testing.T) {
	for _, chunkBytes := range []int{1, 100, 1 << 20} {
		for _, ascending := range []bool{false, true} {
			for _, nullsFirst := range []bool{false, true} {
				for _, stringPK := range []bool{false, true} {
					t.Run(fmt.Sprintf("bytes_%d/asc_%t/nulls_%t/stringPK_%t", chunkBytes, ascending, nullsFirst, stringPK), func(t *testing.T) {
						inputs := []*internalpb.RetrieveResults{
							newQueryTestChunk([]int64{1, 2, 4}, []int64{10, 20, 30}),
							newQueryTestChunk([]int64{3, 1, 5}, []int64{25, 30, 30}),
						}
						inputs[0].FieldsData = append(inputs[0].FieldsData, makeTimestampField([]int64{100, 100, 100}))
						inputs[1].FieldsData = append(inputs[1].FieldsData, makeTimestampField([]int64{100, 200, 100}))
						inputs[0].FieldsData[0].ValidData = []bool{true, true, false}
						inputs[0].FieldsData[0].GetScalars().GetLongData().Data = []int64{10, 20}
						inputs[1].FieldsData[0].ValidData = []bool{true, true, true}
						for i, input := range inputs {
							input.FieldsData = append(input.FieldsData, &schemapb.FieldData{
								Type: schemapb.DataType_FloatVector, FieldId: 102,
								Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
									Dim: 2, ValidData: []bool{true, false, true},
									Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{
										Data: []float32{float32(i + 1), 1, float32(i + 2), 2},
									}},
								}},
							})
						}
						if stringPK {
							for _, input := range inputs {
								var ids []string
								for _, id := range queryTestIDs(input) {
									ids = append(ids, fmt.Sprint(id))
								}
								input.Ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: ids}}}
							}
						}
						fields := []*planpb.OrderByField{
							{FieldId: 101, Ascending: ascending, NullsFirst: nullsFirst},
							{FieldId: 1, Ascending: false},
						}
						batchFields := []*orderby.OrderByField{
							{FieldID: 101, DataType: schemapb.DataType_Int64, Ascending: ascending, NullsFirst: nullsFirst},
							{FieldID: 1, DataType: schemapb.DataType_Int64, Ascending: false},
						}
						batch, err := queryutil.NewDeduplicatePKOperator(0, nil).Run(t.Context(), nil, inputs)
						require.NoError(t, err)
						batch, err = queryutil.NewOrderByLimitOperator(batchFields, 3).Run(t.Context(), nil, batch[0])
						require.NoError(t, err)
						var children []ReduceStream
						for _, input := range inputs {
							var chunks []*internalpb.RetrieveResults
							err := SplitRetrieveResult(input, chunkBytes, func(chunk *internalpb.RetrieveResults) error {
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
						stream, err := NewShardReduceStream(t.Context(), &internalpb.RetrieveRequest{Limit: 3, OrderByFields: fields}, nil, children, chunkBytes)
						require.NoError(t, err)
						t.Cleanup(func() { require.NoError(t, stream.Close()) })
						var got []queryReduceUnit
						for {
							chunk, err := stream.Recv()
							if err == io.EOF {
								break
							}
							require.NoError(t, err)
							for i := range children {
								require.True(t, stream.(*OrderedReduceStream).childStreams.IsDrained(i))
							}
							for row := 0; row < queryutil.GetRowCount(chunk); row++ {
								got = append(got, queryReduceUnit{result: chunk, rowIndex: int64(row)})
							}
						}
						merged, err := buildRetrieveChunk(got)
						require.NoError(t, err)
						want := batch[0].(*internalpb.RetrieveResults)
						require.True(t, proto.Equal(want.GetIds(), merged.GetIds()), "want %v, got %v", want, merged)
						for i, field := range want.GetFieldsData() {
							require.True(t, proto.Equal(field, merged.GetFieldsData()[i]), "field %d: want %v, got %v", i, field, merged.GetFieldsData()[i])
						}
					})
				}
			}
		}
	}
}

func TestShardOrderByStreamLateVersionChangesTopK(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		first := newQueryTestChunk([]int64{1, 2}, []int64{10, 20})
		first.FieldsData = append(first.FieldsData, makeTimestampField([]int64{100, 100}))
		last := newQueryTestChunk([]int64{3, 1}, []int64{25, 30})
		last.FieldsData = append(last.FieldsData, makeTimestampField([]int64{100, 200}))
		if reverse {
			first, last = last, first
		}
		first.AllRetrieveCount, last.AllRetrieveCount = 2, 3
		last.MvccTimestamp = 200
		last.HasMoreResult = true
		child := &queryTestStream{recv: []queryTestRecv{{chunk: first}, {chunk: last}}}
		stream, err := NewShardReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit: 2, OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: true}},
		}, nil, []ReduceStream{child}, 1)
		require.NoError(t, err)
		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []int64{2}, queryTestIDs(chunk))
		require.EqualValues(t, 5, chunk.GetAllRetrieveCount())
		require.EqualValues(t, 200, chunk.GetMvccTimestamp())
		require.True(t, chunk.GetHasMoreResult())
		chunk, err = stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []int64{3}, queryTestIDs(chunk))
		require.Zero(t, chunk.GetAllRetrieveCount())
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 1, child.closeCount())
	}
}

func TestShardOrderByStreamJSONPathKeys(t *testing.T) {
	// The keys are the ones that segcore encodes for 2^53, 2^53+1, 1.5 and "a".
	// An empty key stands for a row without a value at the path.
	const (
		pow53      = "n2800000109007199254740992"
		pow53Plus1 = "n2800000109007199254740993"
		oneAndHalf = "n28000000115"
		stringA    = "sa"
	)
	child := func(ids []int64, keys []string) ReduceStream {
		result := newQueryTestChunk(ids, ids)
		valid := make([]bool, len(keys))
		for i, key := range keys {
			valid[i] = key != ""
		}
		result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
			Type: schemapb.DataType_VarChar, FieldId: common.OrderByPathFieldIDBase, ValidData: valid,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: keys}},
			}},
		})
		return &queryTestStream{recv: []queryTestRecv{{chunk: result}}}
	}
	for _, tc := range []struct {
		ascending, nullsFirst bool
		want                  []int64
	}{
		{true, false, []int64{3, 5, 1}},
		{true, true, []int64{2, 6, 3}},
		{false, false, []int64{4, 1, 5}},
		{false, true, []int64{2, 6, 4}},
	} {
		stream, err := NewShardReduceStream(t.Context(), &internalpb.RetrieveRequest{
			Limit: 3,
			OrderByFields: []*planpb.OrderByField{{
				FieldId: common.OrderByPathFieldIDBase, Ascending: tc.ascending, NullsFirst: tc.nullsFirst,
				JsonPath: &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_JSON, NestedPath: []string{"price"}},
			}},
		}, nil, []ReduceStream{
			child([]int64{1, 2}, []string{pow53Plus1, ""}),
			child([]int64{3, 4}, []string{oneAndHalf, stringA}),
			child([]int64{5, 6}, []string{pow53, ""}),
		}, 1)
		require.NoError(t, err)
		var got []int64
		for {
			chunk, err := stream.Recv()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			got = append(got, queryTestIDs(chunk)...)
		}
		require.Equal(t, tc.want, got, "asc=%t nullsFirst=%t", tc.ascending, tc.nullsFirst)
		require.NoError(t, stream.Close())
	}
}

func TestOrderByStreamRejectsNonAdjacentCrossVChannelDuplicates(t *testing.T) {
	req := &internalpb.RetrieveRequest{Limit: 3, OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: true}}}
	var shards []ReduceStream
	for _, chunk := range []*internalpb.RetrieveResults{
		newQueryTestChunk([]int64{1, 2}, []int64{10, 20}),
		newQueryTestChunk([]int64{3, 1}, []int64{25, 30}),
	} {
		shard, err := NewShardReduceStream(t.Context(), req, nil, []ReduceStream{&queryTestStream{recv: []queryTestRecv{{chunk: chunk}}}}, 1)
		require.NoError(t, err)
		shards = append(shards, shard)
	}
	stream, err := NewReduceStream(t.Context(), req, nil, shards, 1)
	require.NoError(t, err)
	for _, id := range []int64{1, 2, 3} {
		chunk, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, []int64{id}, queryTestIDs(chunk))
	}
	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, stream.Close())
}

func TestShardOrderByStreamFailureBeforeOutput(t *testing.T) {
	child := &queryTestStream{recv: []queryTestRecv{
		{chunk: newQueryTestChunk([]int64{1}, []int64{10})},
		{err: io.ErrUnexpectedEOF},
	}}
	stream, err := NewShardReduceStream(t.Context(), &internalpb.RetrieveRequest{
		Limit: 1, OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: true}},
	}, nil, []ReduceStream{child}, 1)
	require.NoError(t, err)
	chunk, err := stream.Recv()
	require.Nil(t, chunk)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, 1, child.closeCount())
	require.NoError(t, stream.Close())
}

func TestShardOrderByStreamEmptyMetadata(t *testing.T) {
	stream, err := NewShardReduceStream(t.Context(), &internalpb.RetrieveRequest{
		Limit: 1, OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: true}},
	}, nil, []ReduceStream{&queryTestStream{recv: []queryTestRecv{{chunk: &internalpb.RetrieveResults{
		Status: merr.Success(), AllRetrieveCount: 7, MvccTimestamp: 10,
	}}}}}, 1)
	require.NoError(t, err)
	chunk, err := stream.Recv()
	require.NoError(t, err)
	require.Zero(t, queryutil.GetRowCount(chunk))
	require.EqualValues(t, 7, chunk.GetAllRetrieveCount())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestShardOrderByStreamEnforcesOutputQuotaBeforeTopK(t *testing.T) {
	params := paramtable.Get()
	key, old := params.QuotaConfig.MaxOutputSize.Key, params.QuotaConfig.MaxOutputSize.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(key, old)) })
	result := newQueryTestChunk([]int64{1, 2}, []int64{10, 20})
	result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
		Type: schemapb.DataType_FloatVector, FieldId: 102, ValidData: []bool{true, false},
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2}}},
		}},
	})
	firstCell := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}
	secondCell := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{3}}}}
	result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
		Type: schemapb.DataType_ArrayOfStruct, FieldId: 103,
		Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{Fields: []*schemapb.FieldData{{
			Type: schemapb.DataType_Array, FieldId: 104,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
					ElementType: schemapb.DataType_Int64, Data: []*schemapb.ScalarField{firstCell, secondCell},
				}},
			}},
		}}}},
	})
	total := int64(2*8 + 2*4 + proto.Size(firstCell) + proto.Size(secondCell))
	for _, quota := range []int64{total - 1, total} {
		t.Run(fmt.Sprint(quota), func(t *testing.T) {
			require.NoError(t, params.Save(key, fmt.Sprint(quota)))
			_, batchErr := queryutil.NewDeduplicatePKOperator(quota, nil).Run(t.Context(), nil, []*internalpb.RetrieveResults{result})
			stream, err := NewShardReduceStream(t.Context(), &internalpb.RetrieveRequest{
				Limit: 1, OrderByFields: []*planpb.OrderByField{{FieldId: 101, Ascending: true}},
			}, nil, []ReduceStream{&queryTestStream{recv: []queryTestRecv{{chunk: result}}}}, 1)
			require.NoError(t, err)
			defer func() { require.NoError(t, stream.Close()) }()
			chunk, streamErr := stream.Recv()
			if quota < total {
				require.ErrorContains(t, batchErr, "maxOutputSize")
				require.ErrorContains(t, streamErr, "maxOutputSize")
				require.Nil(t, chunk)
			} else {
				require.NoError(t, batchErr)
				require.NoError(t, streamErr)
				require.Equal(t, []int64{1}, queryTestIDs(chunk))
			}
		})
	}
}
