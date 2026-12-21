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
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func decodeTestRecord(layout Layout, rec arrow.Record) ([]Row, error) {
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	schema := arrow.NewSchema(rec.Schema().Fields(), &md)
	task := &schemapb.CollectionSchema{}
	for _, f := range layout.Fields {
		task.Fields = append(task.Fields, &schemapb.FieldSchema{
			FieldID:         f.ID,
			DataType:        f.Type,
			Nullable:        f.Nullable,
			ElementType:     f.Element,
			ElementNullable: f.ElementNullable != nil && *f.ElementNullable,
		})
	}
	decoder, err := NewDecoder(layout, schema, NewFieldProjection(task))
	if err != nil {
		return nil, err
	}
	return decoder.Decode(rec)
}

func TestDecodeUpdateOwnershipAndStates(t *testing.T) {
	l := Layout{
		PKType: schemapb.DataType_Int64,
		Fields: []Field{
			{ID: 100, Type: schemapb.DataType_VarChar, Nullable: true},
			{
				ID:              101,
				Type:            schemapb.DataType_Array,
				Element:         schemapb.DataType_Int64,
				ElementNullable: proto.Bool(true),
			},
		},
	}
	s, err := l.Schema()
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	for i := 0; i < 3; i++ {
		keys := b.Field(0).(*array.ListBuilder)
		keys.Append(true)
		keys.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{10, 20}, nil)
		b.Field(1).(*array.Int64Builder).Append(-1)
		p := b.Field(2).(*array.StructBuilder)
		switch i {
		case 0:
			p.Append(true)
			p.FieldBuilder(0).(*array.StringBuilder).Append("hello")
		case 1:
			p.Append(true)
			p.FieldBuilder(0).AppendNull()
		case 2:
			p.AppendNull()
		}
		p = b.Field(3).(*array.StructBuilder)
		p.Append(true)
		a := p.FieldBuilder(0).(*array.ListBuilder)
		a.Append(true)
		a.ValueBuilder().(*array.Int64Builder).Append(35)
		a.ValueBuilder().AppendNull()
	}
	rec := b.NewRecord()
	b.Release()
	l.Fields[0].Nullable = false
	_, err = decodeTestRecord(l, rec)
	require.Error(t, err)
	l.Fields[0].Nullable = true
	rows, err := decodeTestRecord(l, rec)
	require.NoError(t, err)
	rec.Release()
	require.Len(t, rows, 3)
	require.EqualValues(t, uint64(math.MaxUint64), rows[0].TimeTick)
	require.Equal(t, []int64{10, 20}, rows[0].PrimaryKeys.GetIntId().GetData())
	require.Equal(t, "hello", rows[0].Assignments[0].GetLiteral().GetScalarValue().GetStringData())
	require.True(t, rows[1].Assignments[0].GetLiteral().GetSetNull())
	require.Len(t, rows[2].Assignments, 1)
	a := rows[0].Assignments[1].GetLiteral().GetArrayValue()
	require.Equal(t, []bool{true, false}, a.GetValidData())
	require.Equal(t, int64(35), a.GetLongData().GetData()[0])
}

func TestReadLayoutSchemaCoverage(t *testing.T) {
	l := Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 103, Type: schemapb.DataType_Int64}}}
	s, err := l.Schema()
	require.NoError(t, err)
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	s = arrow.NewSchema(s.Fields(), &md)
	task := &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: "max_field_id", Value: "102"}}}
	_, err = NewDecoder(l, s, NewFieldProjection(task))
	require.ErrorIs(t, err, merr.ErrCollectionSchemaVersionNotReady)
	task.Properties[0].Value = "9223372036854775808"
	_, err = NewDecoder(l, s, NewFieldProjection(task))
	require.ErrorIs(t, err, merr.ErrCollectionSchemaVersionNotReady)
	task.Properties[0].Value = "103"
	got, err := NewDecoder(l, s, NewFieldProjection(task))
	require.NoError(t, err)
	require.Empty(t, got.Layout().Fields)
	task.Fields = []*schemapb.FieldSchema{{FieldID: 103, DataType: schemapb.DataType_Timestamptz}}
	got, err = NewDecoder(l, s, NewFieldProjection(task))
	require.NoError(t, err)
	require.Equal(t, schemapb.DataType_Timestamptz, got.Layout().Fields[0].Type)
	task.Fields[0].DataType = schemapb.DataType_VarChar
	_, err = NewDecoder(l, s, NewFieldProjection(task))
	require.Error(t, err)
	task.Fields = nil
	task.Properties = nil
	_, err = NewDecoder(l, s, NewFieldProjection(task))
	require.ErrorIs(t, err, merr.ErrCollectionSchemaVersionNotReady)
	_, err = NewDecoder(l, arrow.NewSchema(s.Fields(), nil), NewFieldProjection(task))
	require.Error(t, err)
}

func TestDecodePrimitiveTypes(t *testing.T) {
	cases := []struct {
		typ      schemapb.DataType
		value    *schemapb.ValueField
		physical arrow.DataType
	}{
		{schemapb.DataType_Bool, &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: true}}, arrow.FixedWidthTypes.Boolean},
		{schemapb.DataType_Int8, &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: -128}}, arrow.PrimitiveTypes.Int8},
		{schemapb.DataType_Int16, &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: -32768}}, arrow.PrimitiveTypes.Int16},
		{schemapb.DataType_Int32, &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 12345}}, arrow.PrimitiveTypes.Int32},
		{schemapb.DataType_Int64, &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: math.MinInt64}}, arrow.PrimitiveTypes.Int64},
		{
			schemapb.DataType_Timestamptz,
			&schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: -123456789}},
			arrow.PrimitiveTypes.Int64,
		},
		{schemapb.DataType_Float, &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: 1.5}}, arrow.PrimitiveTypes.Float32},
		{schemapb.DataType_Double, &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: 1.25}}, arrow.PrimitiveTypes.Float64},
		{schemapb.DataType_VarChar, &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "文本"}}, arrow.BinaryTypes.String},
	}
	for _, tc := range cases {
		t.Run(tc.typ.String(), func(t *testing.T) {
			l := Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 100, Type: tc.typ}}}
			literal := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: tc.value}}
			row := Row{
				TimeTick:    100,
				Operation:   Update,
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
				Assignments: []*messagespb.UpdateAssignment{{FieldId: 100, Literal: literal}},
			}
			enc, err := NewEncoder(l, nil)
			require.NoError(t, err)
			rec, err := enc.Encode([]Row{row})
			require.NoError(t, err)
			require.True(t, arrow.TypeEqual(tc.physical, rec.Column(2).(*array.Struct).Field(0).DataType()))
			got, err := decodeTestRecord(l, rec)
			require.NoError(t, err)
			rec.Release()
			require.True(t, proto.Equal(literal, got[0].Assignments[0].GetLiteral()))
		})
	}
}

func TestDecodeRejectsEmptyMutation(t *testing.T) {
	l := Layout{PKType: schemapb.DataType_Int64}
	s, err := l.Schema()
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, s)
	defer b.Release()
	keys := b.Field(0).(*array.ListBuilder)
	keys.Append(true)
	keys.ValueBuilder().(*array.Int64Builder).Append(10)
	b.Field(1).(*array.Int64Builder).Append(100)
	rec := b.NewRecord()
	defer rec.Release()
	_, err = decodeTestRecord(l, rec)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestArrayValidityPerField(t *testing.T) {
	for _, nullable := range []bool{true, false} {
		f := Field{ID: 102, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, ElementNullable: proto.Bool(nullable)}
		b := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int64)
		b.Append(true)
		b.ValueBuilder().(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		a := b.NewListArray()
		col := newProjectedColumn(0, f)
		got, err := col.readLiteral(a, 0, f)
		require.NoError(t, err)
		if nullable {
			require.Equal(t, []bool{true, true}, got.GetArrayValue().GetValidData())
		} else {
			require.Nil(t, got.GetArrayValue().GetValidData())
		}
		a.Release()
		b.Append(true)
		b.ValueBuilder().AppendNull()
		a = b.NewListArray()
		got, err = col.readLiteral(a, 0, f)
		if nullable {
			require.NoError(t, err)
			require.Equal(t, []bool{false}, got.GetArrayValue().GetValidData())
		} else {
			require.Error(t, err)
		}
		a.Release()
		b.Release()
	}
}

func TestDecodeNullArray(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		f := Field{ID: 101, Type: schemapb.DataType_Array, Element: schemapb.DataType_Int64, Nullable: nullable, ElementNullable: proto.Bool(!nullable)}
		b := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int64)
		b.AppendNull()
		a := b.NewListArray()
		col := newProjectedColumn(0, f)
		got, err := col.readLiteral(a, 0, f)
		if nullable {
			require.NoError(t, err)
			require.True(t, got.GetSetNull())
		} else {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		}
		a.Release()
		b.Release()
	}
}

// Test a new batch schema on every read, as on the C data interface.
func TestDecodePerFileProjection(t *testing.T) {
	layout := Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 100, Type: schemapb.DataType_Int64}, {ID: 101, Type: schemapb.DataType_Int64}}}
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	encoder, err := NewEncoder(layout, &md)
	require.NoError(t, err)
	task := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: "max_field_id", Value: "101"}},
		Fields:     []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}},
	}
	d, err := NewDecoder(layout, encoder.Schema(), NewFieldProjection(task))
	require.NoError(t, err)
	require.Len(t, d.Layout().Fields, 1)
	require.EqualValues(t, 101, d.Layout().Fields[0].ID)
	assignment := func(id int64) *messagespb.UpdateAssignment {
		return &messagespb.UpdateAssignment{
			FieldId: id,
			Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: id * 10}}},
			},
		}
	}
	row := Row{
		TimeTick:    100,
		Operation:   Update,
		PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100}}}},
		Assignments: []*messagespb.UpdateAssignment{assignment(100)},
	}
	for i := 0; i < 3; i++ {
		if i == 1 {
			row.Assignments = append(row.Assignments, assignment(101))
		}
		row.TimeTick++
		rec, err := encoder.Encode([]Row{row})
		require.NoError(t, err)
		clone := array.NewRecord(arrow.NewSchema(rec.Schema().Fields(), nil), rec.Columns(), 1)
		out, err := d.Decode(clone)
		clone.Release()
		require.NoError(t, err)
		if i == 0 {
			require.Empty(t, out)
		} else {
			require.Len(t, out, 1)
			require.Equal(t, row.TimeTick, out[0].TimeTick)
			require.Len(t, out[0].Assignments, 1)
			require.EqualValues(t, 1010, out[0].Assignments[0].GetLiteral().GetScalarValue().GetLongData())
		}
		bad := rec.Schema().Fields()
		bad[2].Metadata, bad[3].Metadata = bad[3].Metadata, bad[2].Metadata
		swapped := array.NewRecord(arrow.NewSchema(bad, nil), rec.Columns(), 1)
		_, err = d.Decode(swapped)
		swapped.Release()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		missing := array.NewRecord(arrow.NewSchema(rec.Schema().Fields()[:3], nil), rec.Columns()[:3], 1)
		_, err = d.Decode(missing)
		missing.Release()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		rec.Release()
	}
	bad := encoder.Schema().Fields()
	bad[2].Metadata = bad[3].Metadata
	_, err = NewDecoder(layout, arrow.NewSchema(bad, &md), NewFieldProjection(task))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	layout.Fields[1].Type = schemapb.DataType_VarChar
	wrong, err := layout.Schema()
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, wrong)
	defer b.Release()
	rec := b.NewRecord()
	defer rec.Release()
	_, err = d.Decode(rec)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func newProjectionDecoder(t testing.TB, kind schemapb.DataType, n int, mode string) (*Decoder, arrow.Record) {
	l := Layout{PKType: kind, Fields: []Field{{ID: 101, Type: schemapb.DataType_Int64}, {ID: 102, Type: schemapb.DataType_Int64, Nullable: true}}}
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	enc, err := NewEncoder(l, &md)
	require.NoError(t, err)
	task := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{{Key: "max_field_id", Value: "102"}},
		Fields:     []*schemapb.FieldSchema{{FieldID: 102, DataType: schemapb.DataType_Int64, Nullable: true}},
	}
	d, err := NewDecoder(l, enc.Schema(), NewFieldProjection(task))
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, enc.Schema())
	defer b.Release()
	for _, state := range []string{"nullpk", mode, "setnull"} {
		keys := b.Field(0).(*array.ListBuilder)
		keys.Append(true)
		if state == "nullpk" {
			keys.ValueBuilder().AppendNull()
		} else if state != "empty" {
			for i := 0; i < n; i++ {
				if kind == schemapb.DataType_Int64 {
					keys.ValueBuilder().(*array.Int64Builder).Append(int64(i))
				} else {
					keys.ValueBuilder().(*array.StringBuilder).Append(fmt.Sprintf("tenant-user-%06d", i))
				}
			}
		}
		b.Field(1).(*array.Int64Builder).Append(123)
		old := b.Field(2).(*array.StructBuilder)
		if state == "absent" {
			old.AppendNull()
		} else {
			old.Append(true)
			old.FieldBuilder(0).(*array.Int64Builder).Append(40)
		}
		kept := b.Field(3).(*array.StructBuilder)
		if state == "setnull" {
			kept.Append(true)
			kept.FieldBuilder(0).AppendNull()
		} else {
			kept.AppendNull()
		}
	}
	return d, b.NewRecord()
}

func TestL0Projection(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		for _, mode := range []string{"nullpk", "empty", "absent", "dropped"} {
			t.Run(kind.String()+mode, func(t *testing.T) {
				d, full := newProjectionDecoder(t, kind, 3, mode)
				rec := full.NewSlice(1, 3)
				full.Release()
				rows, err := d.Decode(rec)
				rec.Release()
				if mode != "dropped" {
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
					return
				}
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Len(t, rows[0].Assignments, 1)
				require.True(t, rows[0].Assignments[0].Literal.GetSetNull())
				if kind == schemapb.DataType_Int64 {
					require.Equal(t, []int64{0, 1, 2}, rows[0].PrimaryKeys.GetIntId().Data)
				} else {
					require.Equal(t, "tenant-user-000002", rows[0].PrimaryKeys.GetStrId().Data[2])
				}
			})
		}
	}
}

func TestL0RejectPKAssignment(t *testing.T) {
	task := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, DataType: schemapb.DataType_Int64},
		},
	}
	_, err := NewFieldProjection(task).ProjectFields([]int64{101, 100})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	l := Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 100, Type: schemapb.DataType_Int64}}}
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	enc, err := NewEncoder(l, &md)
	require.NoError(t, err)
	_, err = NewDecoder(l, enc.Schema(), NewFieldProjection(task))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	f, err := NewFieldProjection(task).ProjectFields([]int64{101})
	require.NoError(t, err)
	require.Len(t, f, 1)
}

func TestL0RejectPartitionKey(t *testing.T) {
	task := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: schemapb.DataType_Int64, IsPartitionKey: true},
			{FieldID: 101, DataType: schemapb.DataType_Int64},
		},
	}
	_, err := NewFieldProjection(task).ProjectFields([]int64{101, 100})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	l := Layout{PKType: schemapb.DataType_Int64, Fields: []Field{{ID: 100, Type: schemapb.DataType_Int64}}}
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	enc, err := NewEncoder(l, &md)
	require.NoError(t, err)
	_, err = NewDecoder(l, enc.Schema(), NewFieldProjection(task))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	f, err := NewFieldProjection(task).ProjectFields([]int64{101})
	require.NoError(t, err)
	require.Len(t, f, 1)
}

func TestL0NestedIDs(t *testing.T) {
	p := NewFieldProjection(&schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 101, Fields: []*schemapb.FieldSchema{{FieldID: 102, DataType: schemapb.DataType_Array}}}},
		Properties:        []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "105"}},
	})
	for _, id := range []int64{101, 102} {
		_, err := p.ProjectFields([]int64{id})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
	fs, err := p.ProjectFields([]int64{103})
	require.NoError(t, err)
	require.Empty(t, fs)
	_, err = p.ProjectFields([]int64{106})
	require.ErrorIs(t, err, merr.ErrCollectionSchemaVersionNotReady)
}
