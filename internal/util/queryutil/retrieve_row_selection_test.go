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

package queryutil

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func computedTime(values ...int64) *schemapb.FieldData {
	return &schemapb.FieldData{FieldName: "time", Type: schemapb.DataType_Timestamptz, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: values}}}}}
}

func TestPostProcessRowSelection(t *testing.T) {
	for _, vt := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_SparseFloatVector} {
		t.Run(vt.String(), func(t *testing.T) {
			original, _ := pageFixture([]int64{1, 2, 3}, false, vt, 2, false)
			original.ElementLevel = true
			original.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{11}}, {Indices: []int32{12}}, {Indices: []int32{13}}}
			original.ComputedResults = []*schemapb.FieldData{computedTime(31, 32, 33)}
			original.ChannelIDsRetrieved = []string{"channel"}
			original.SealedSegmentIDsRetrieved = []int64{4}
			original.GlobalSealedSegmentIDs = []int64{5}
			original.FeatureBits = 7
			original.HasMoreResult = true
			original.FieldsData = append(original.FieldsData, makeStructArrayFieldData(200, "items", []*schemapb.FieldData{original.FieldsData[2]}))
			// Generate the expected payload independently in selected PK order. PK 1 has a null vector.
			expected, _ := pageFixture([]int64{3, 1}, false, vt, 2, false)
			extra := computedTime(9, 8)
			extra.FieldName = "new"
			got, err := MergeRetrievePostProcessResults(original, []int{2, 0}, false, []*schemapb.FieldData{extra})
			require.NoError(t, err)
			require.True(t, proto.Equal(expected.Ids, got.Ids))
			for i, field := range expected.FieldsData {
				require.True(t, proto.Equal(field, got.FieldsData[i]), "field %s: got %v", field.FieldName, got.FieldsData[i])
			}
			child := got.FieldsData[len(expected.FieldsData)].GetStructArrays().GetFields()[0]
			require.True(t, proto.Equal(expected.FieldsData[2], child))
			require.True(t, proto.Equal(computedTime(33, 31), got.ComputedResults[0]))
			require.Same(t, extra, got.ComputedResults[1])
			require.Equal(t, []*internalpb.ElementIndices{original.ElementIndices[2], original.ElementIndices[0]}, got.ElementIndices)

			empty, err := SelectRetrieveResultsRows(original, nil)
			require.NoError(t, err)
			want := proto.Clone(original).(*internalpb.RetrieveResults)
			want.Ids = nil
			want.FieldsData = nil
			want.ElementIndices = nil
			want.ComputedResults = []*schemapb.FieldData{computedTime()}
			require.True(t, proto.Equal(want, empty), "empty page: %v", empty)
		})
	}
}

func TestPostProcessMergeIdentity(t *testing.T) {
	original, _ := pageFixture([]int64{1, 2}, false, schemapb.DataType_FloatVector, 2, false)
	spare := []*schemapb.FieldData{computedTime(1, 2), nil}
	original.ComputedResults = spare[:1]
	extra := computedTime(3, 4)
	extra.FieldName = "other"
	got, err := MergeRetrievePostProcessResults(original, []int{0, 1}, true, []*schemapb.FieldData{extra})
	require.NoError(t, err)
	require.NotSame(t, original, got)
	require.Same(t, original.Ids, got.Ids)
	require.Same(t, original.FieldsData[5], got.FieldsData[5])
	require.Same(t, spare[0], got.ComputedResults[0])
	require.Same(t, extra, got.ComputedResults[1])
	require.Nil(t, spare[1])
	for _, idx := range []int{-1, 2} {
		_, err := SelectRetrieveResultsRows(original, []int{idx})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	for _, fd := range []*schemapb.FieldData{nil, computedTime(9)} {
		_, err := MergeRetrievePostProcessResults(original, []int{0, 1}, true, []*schemapb.FieldData{fd})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	original.ElementLevel = true
	_, err = SelectRetrieveResultsRows(original, []int{0})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestPostProcessSelectVectorArray(t *testing.T) {
	vectors := []*schemapb.VectorField{}
	for _, v := range []float32{2, 4, 6} {
		vectors = append(vectors, &schemapb.VectorField{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{v}}}})
	}
	va := &schemapb.VectorArray{Dim: 1, ElementType: schemapb.DataType_FloatVector, Data: vectors}
	field := &schemapb.FieldData{Type: schemapb.DataType_ArrayOfVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 1, Data: &schemapb.VectorField_VectorArray{VectorArray: va}}}}
	got, err := SelectRetrieveResultsRows(&internalpb.RetrieveResults{Ids: intIDs(1, 2, 3), FieldsData: []*schemapb.FieldData{field}}, []int{2, 0})
	require.NoError(t, err)
	selected := got.FieldsData[0].GetVectors().GetVectorArray()
	require.Equal(t, va.ElementType, selected.ElementType)
	require.Equal(t, []*schemapb.VectorField{vectors[2], vectors[0]}, selected.Data)
}
