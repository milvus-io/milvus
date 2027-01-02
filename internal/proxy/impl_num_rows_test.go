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

package proxy

import (
	"context"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func scalarFieldData(sf *schemapb.ScalarField) *schemapb.FieldData {
	return &schemapb.FieldData{Field: &schemapb.FieldData_Scalars{Scalars: sf}}
}

func vectorFieldData(vf *schemapb.VectorField) *schemapb.FieldData {
	return &schemapb.FieldData{Field: &schemapb.FieldData_Vectors{Vectors: vf}}
}

func longFieldData(n int) *schemapb.FieldData {
	return scalarFieldData(&schemapb.ScalarField{
		Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: make([]int64, n)}},
	})
}

func TestMaxRawFieldsDataRows(t *testing.T) {
	compact := longFieldData(1)
	compact.ValidData = []bool{true, false, false}
	compactInScalar := scalarFieldData(&schemapb.ScalarField{
		Data:      &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1}}},
		ValidData: []bool{true, false, false},
	})
	allNullVector := vectorFieldData(&schemapb.VectorField{})
	allNullVector.ValidData = []bool{false, false, false}
	scalar := func(sf *schemapb.ScalarField) []*schemapb.FieldData {
		return []*schemapb.FieldData{scalarFieldData(sf)}
	}
	vector := func(vf *schemapb.VectorField) []*schemapb.FieldData {
		return []*schemapb.FieldData{vectorFieldData(vf)}
	}

	for _, tc := range []struct {
		name string
		data []*schemapb.FieldData
		want uint64
	}{
		{name: "empty", want: 0},
		{name: "nil field", data: []*schemapb.FieldData{nil, {}}, want: 0},
		{name: "max over fields", data: []*schemapb.FieldData{longFieldData(2), longFieldData(3)}, want: 3},
		{name: "compact nullable", data: []*schemapb.FieldData{compact}, want: 3},
		{name: "all null vector without dim", data: []*schemapb.FieldData{allNullVector}, want: 3},
		{name: "compact nullable in scalar", data: []*schemapb.FieldData{compactInScalar}, want: 3},
		{name: "bool", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: make([]bool, 2)}}}), want: 2},
		{name: "int", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: make([]int32, 2)}}}), want: 2},
		{name: "float", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: make([]float32, 2)}}}), want: 2},
		{name: "double", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: make([]float64, 2)}}}), want: 2},
		{name: "timestamptz", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: make([]int64, 2)}}}), want: 2},
		{name: "string", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: make([]string, 2)}}}), want: 2},
		{name: "bytes", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_BytesData{BytesData: &schemapb.BytesArray{Data: make([][]byte, 2)}}}), want: 2},
		{name: "array", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{Data: make([]*schemapb.ScalarField, 2)}}}), want: 2},
		{name: "json", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: make([][]byte, 2)}}}), want: 2},
		{name: "geometry", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_GeometryData{GeometryData: &schemapb.GeometryArray{Data: make([][]byte, 2)}}}), want: 2},
		{name: "geometry wkt", data: scalar(&schemapb.ScalarField{Data: &schemapb.ScalarField_GeometryWktData{GeometryWktData: &schemapb.GeometryWktArray{Data: make([]string, 2)}}}), want: 2},
		{name: "struct array", data: []*schemapb.FieldData{{Field: &schemapb.FieldData_StructArrays{
			StructArrays: &schemapb.StructArrayField{Fields: []*schemapb.FieldData{longFieldData(4)}},
		}}}, want: 4},
		{name: "float vector", data: vector(&schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 6)}}}), want: 3},
		{name: "float vector without dim", data: vector(&schemapb.VectorField{Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 6)}}}), want: 6},
		{name: "float vector with negative dim", data: vector(&schemapb.VectorField{Dim: -2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 6)}}}), want: 6},
		{name: "float vector with max dim", data: vector(&schemapb.VectorField{Dim: math.MaxInt64, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 2)}}}), want: 1},
		{name: "empty float vector with max dim", data: vector(&schemapb.VectorField{Dim: math.MaxInt64, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}}}), want: 0},
		{name: "float16 vector with max dim", data: vector(&schemapb.VectorField{Dim: math.MaxInt64, Data: &schemapb.VectorField_Float16Vector{Float16Vector: make([]byte, 5)}}), want: 1},
		{name: "empty bfloat16 vector with max dim", data: vector(&schemapb.VectorField{Dim: math.MaxInt64, Data: &schemapb.VectorField_Bfloat16Vector{}}), want: 0},
		{name: "binary vector", data: vector(&schemapb.VectorField{Dim: 16, Data: &schemapb.VectorField_BinaryVector{BinaryVector: make([]byte, 6)}}), want: 3},
		{name: "float16 vector", data: vector(&schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_Float16Vector{Float16Vector: make([]byte, 12)}}), want: 3},
		{name: "bfloat16 vector", data: vector(&schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: make([]byte, 12)}}), want: 3},
		{name: "int8 vector", data: vector(&schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_Int8Vector{Int8Vector: make([]byte, 6)}}), want: 3},
		{name: "sparse vector", data: vector(&schemapb.VectorField{Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Contents: make([][]byte, 3)}}}), want: 3},
		{name: "vector array", data: vector(&schemapb.VectorField{Data: &schemapb.VectorField_VectorArray{VectorArray: &schemapb.VectorArray{Data: make([]*schemapb.VectorField, 3)}}}), want: 3},
		{name: "unset data", data: append(scalar(&schemapb.ScalarField{}), vectorFieldData(&schemapb.VectorField{})), want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, maxRawFieldsDataRows(tc.data))
		})
	}
}

func TestProxy_RejectNumRowsAboveFieldsData(t *testing.T) {
	enqueue := mockey.Mock((*scheduler.DmTaskQueue).Enqueue).To(func(_ *scheduler.DmTaskQueue, _ taskmodel.Task) error {
		t.Fatal("request should be rejected before it is enqueued")
		return nil
	}).Build()
	defer enqueue.UnPatch()

	// The mock cache fails the test if the collection is looked up.
	node := &Proxy{
		metaCache: NewMockCache(t),
		sched:     &scheduler.TaskScheduler{DmQueue: &scheduler.DmTaskQueue{}},
	}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	ctx := context.Background()
	fields := []*schemapb.FieldData{longFieldData(3)}

	for _, numRows := range []uint32{4, math.MaxUint32} {
		result, err := node.Insert(ctx, &milvuspb.InsertRequest{CollectionName: "missing", NumRows: numRows, FieldsData: fields})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(result.GetStatus()), merr.ErrParameterInvalid)
		assert.Empty(t, result.GetErrIndex())

		result, err = node.Upsert(ctx, &milvuspb.UpsertRequest{CollectionName: "missing", NumRows: numRows, FieldsData: fields})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(result.GetStatus()), merr.ErrParameterInvalid)
		assert.Empty(t, result.GetErrIndex())
	}
}
