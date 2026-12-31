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

package deltacodec

import (
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestEncoderBatches(t *testing.T) {
	l := Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 106, Type: schemapb.DataType_Int64, Nullable: true}, {ID: 105, Type: schemapb.DataType_Int64}}}
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	e, err := NewEncoder(l, &md)
	require.NoError(t, err)
	a := &messagespb.UpdateAssignment{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 37}}}}}
	n := &messagespb.UpdateAssignment{FieldId: 106, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}
	row := Row{TimeTick: 100, Operation: Update, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}, Assignments: []*messagespb.UpdateAssignment{a}}
	rows := make([]Row, 256)
	for i := range rows {
		rows[i] = row
	}
	first, err := e.Encode(rows)
	require.NoError(t, err)
	defer first.Release()
	row.TimeTick = 200
	row.Assignments = []*messagespb.UpdateAssignment{a, a}
	_, err = e.Encode([]Row{row})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	row.Assignments = []*messagespb.UpdateAssignment{n}
	last, err := e.Encode([]Row{row})
	require.NoError(t, err)
	defer last.Release()
	require.Same(t, e.Schema(), first.Schema())
	require.Same(t, first.Schema(), last.Schema())
	require.Equal(t, "1", last.Schema().Metadata().ToMap()["delta_format_version"])
	require.Equal(t, "105", last.Schema().Field(3).Metadata.ToMap()["PARQUET:field_id"])
	require.EqualValues(t, 256, first.NumRows())
	require.EqualValues(t, 1, last.NumRows())
	require.True(t, first.Column(2).IsNull(255))
	require.EqualValues(t, 37, first.Column(3).(*array.Struct).Field(0).(*array.Int64).Value(255))
	require.False(t, last.Column(2).IsNull(0))
	require.True(t, last.Column(2).(*array.Struct).Field(0).IsNull(0))
	require.True(t, last.Column(3).IsNull(0))
	l.Fields = append(l.Fields, l.Fields[0])
	_, err = NewEncoder(l, &md)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestDurabilityNumericBounds(t *testing.T) {
	for _, tc := range []struct {
		dt        schemapb.DataType
		low, high int32
	}{{schemapb.DataType_Int8, -128, 127}, {schemapb.DataType_Int16, -32768, 32767}} {
		encoder, err := NewEncoder(Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 105, Type: tc.dt}}}, nil)
		require.NoError(t, err)
		for _, v := range []int32{tc.low - 1, tc.low, tc.high, tc.high + 1} {
			a := &messagespb.UpdateAssignment{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: v}}}}}
			row := Row{TimeTick: 100, Operation: Update, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}, Assignments: []*messagespb.UpdateAssignment{a}}
			rec, err := encoder.Encode([]Row{row})
			if rec != nil {
				defer rec.Release()
			}
			if v < tc.low || v > tc.high {
				require.ErrorIs(t, err, merr.ErrDataIntegrity, "narrow integer silently truncated")
				require.Nil(t, rec)
				continue
			}
			require.NoError(t, err)
			field := rec.Column(2).(*array.Struct).Field(0)
			if tc.dt == schemapb.DataType_Int8 {
				require.EqualValues(t, v, field.(*array.Int8).Value(0))
			} else {
				require.EqualValues(t, v, field.(*array.Int16).Value(0))
			}
		}
	}
}

func TestEncodeDenseArrays(t *testing.T) {
	for _, tc := range []struct {
		element     schemapb.DataType
		data        *schemapb.ScalarField
		first, last string
	}{
		{schemapb.DataType_Bool, &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{true, false, false}}}}, "true", "false"},
		{schemapb.DataType_Int8, &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{-128, 0, 127}}}}, "-128", "127"},
		{schemapb.DataType_Int16, &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{-32768, 0, 32767}}}}, "-32768", "32767"},
		{schemapb.DataType_Int32, &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{1, 2, 3}}}}, "1", "3"},
		{schemapb.DataType_Int64, &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 33}}}}, "1", "33"},
		{schemapb.DataType_Timestamptz, &schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{1, 2, 55}}}}, "1", "55"},
		{schemapb.DataType_Float, &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{1, 2, 3.5}}}}, "1", "3.5"},
		{schemapb.DataType_Double, &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{1, 2, 4.5}}}}, "1", "4.5"},
		{schemapb.DataType_VarChar, &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}}}}, "a", "c"},
	} {
		t.Run(tc.element.String(), func(t *testing.T) {
			tc.data.ValidData = []bool{true, false, true}
			e, err := NewEncoder(Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 105, Type: schemapb.DataType_Array, Element: tc.element}}}, nil)
			require.NoError(t, err)
			literal := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: tc.data}}
			row := Row{TimeTick: 100, Operation: Update, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: literal}}}
			rec, err := e.Encode([]Row{row, row})
			require.NoError(t, err)
			defer rec.Release()
			assigned := rec.Column(2).(*array.Struct)
			require.Zero(t, assigned.NullN())
			lists := assigned.Field(0).(*array.List)
			require.Zero(t, lists.NullN())
			require.Equal(t, []int32{0, 3, 6}, lists.Offsets())
			vals := lists.ListValues()
			require.Equal(t, 6, vals.Len())
			for _, offset := range []int{0, 3} {
				require.True(t, vals.IsValid(offset))
				require.Equal(t, tc.first, vals.ValueStr(offset))
				require.True(t, vals.IsNull(offset+1), "dense array mask lost")
				require.True(t, vals.IsValid(offset+2))
				require.Equal(t, tc.last, vals.ValueStr(offset+2), "dense array value lost")
			}
		})
	}
}

func TestEncodeInvalidLiterals(t *testing.T) {
	intArray := func(values []int32, valid ...bool) *schemapb.UpdateLiteral {
		return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{
			ArrayValue: &schemapb.ScalarField{
				Data:      &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}},
				ValidData: valid,
			},
		}}
	}
	scalar := Field{ID: 105, Type: schemapb.DataType_Int32, Nullable: true}
	int8s := Field{ID: 105, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int8}
	int16s := Field{ID: 105, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int16}
	requiredElements := int8s
	requiredElements.ElementNullable = proto.Bool(false)
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	for _, tc := range []struct {
		name    string
		field   Field
		literal *schemapb.UpdateLiteral
		reason  string
	}{
		{"empty literal", scalar, &schemapb.UpdateLiteral{}, "has no literal"},
		{"null for required field", Field{ID: 105, Type: schemapb.DataType_Int32}, &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}, "NULL assignment to required"},
		{"false null flag", scalar, &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: false}}, "set_null=false"},
		{"array for scalar", scalar, intArray([]int32{1}), "requires a scalar"},
		{"scalar for array", int8s, &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{
			ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 1}},
		}}, "requires an array"},
		{"null in required elements", requiredElements, intArray([]int32{1, 0, 2}, true, false, true), "NULL element"},
		{"too few compact values", int8s, intArray([]int32{1}, true, false, true), "invalid delta array validity"},
		{"too many compact values", int8s, intArray([]int32{1, 2}, true, false, false), "invalid delta array validity"},
		{"int8 underflow", int8s, intArray([]int32{1, -129}), "int8 delta out of range"},
		{"int8 overflow", int8s, intArray([]int32{1, 128}), "int8 delta out of range"},
		{"int16 underflow", int16s, intArray([]int32{1, -32769}), "int16 delta out of range"},
		{"int16 overflow", int16s, intArray([]int32{1, 32768}), "int16 delta out of range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := NewEncoder(Layout{PKType: schemapb.DataType_Int64, Fields: []Field{tc.field}}, nil)
			require.NoError(t, err)
			row := Row{
				TimeTick: 100, Operation: Update, PrimaryKeys: keys,
				Assignments: []*messagespb.UpdateAssignment{{FieldId: tc.field.ID, Literal: tc.literal}},
			}
			rec, err := e.Encode([]Row{row})
			if rec != nil {
				defer rec.Release()
			}
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, tc.reason)
			require.Nil(t, rec)
		})
	}
}
