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
	"slices"
	"strconv"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Decoder shares one validated file schema and projection across UPDATE batches.
type Decoder struct {
	layout    Layout
	stored    *arrow.Schema
	projected []projectedColumn
}

type projectedColumn struct {
	index int
	value protoreflect.FieldDescriptor
	data  protoreflect.FieldDescriptor
}

// The layout has already validated the physical type for each column.
func newProjectedColumn(index int, f Field) projectedColumn {
	c := projectedColumn{index: index}
	if f.Type == schemapb.DataType_Array {
		_, name, _ := physical(f.Element)
		c.value = (&schemapb.ScalarField{}).ProtoReflect().Descriptor().Fields().ByName(name)
		c.data = c.value.Message().Fields().ByName("data")
	} else {
		_, name, _ := physical(f.Type)
		c.value = (&schemapb.ValueField{}).ProtoReflect().Descriptor().Fields().ByName(name)
	}
	return c
}

// NewDecoder projects the fields still present in the task schema. A missing
// field is dropped only below its allocation watermark.
func NewDecoder(scope Layout, stored *arrow.Schema, projection *FieldProjection) (*Decoder, error) {
	version, ok := stored.Metadata().GetValue("delta_format_version")
	if !ok || version != "1" {
		return nil, merr.WrapErrDataIntegrityMsg("unsupported UPDATE delta format %q", version)
	}
	ids, columns, err := columnIDs(stored)
	if err != nil {
		return nil, err
	}
	for i := 2; i < stored.NumFields(); i++ {
		st, ok := stored.Field(i).Type.(*arrow.StructType)
		if !ok || st.NumFields() != 1 || st.Field(0).Name != "value" || !stored.Field(i).Nullable || !st.Field(0).Nullable {
			return nil, merr.WrapErrDataIntegrityMsg("invalid UPDATE assignment column %d", ids[i])
		}
	}
	scope.Fields, err = projection.ProjectFields(ids[2:])
	if err != nil {
		return nil, err
	}
	return newDecoder(scope, stored, columns)
}

// FieldProjection indexes the immutable task schema once for all UPDATE files.
type FieldProjection struct {
	fields map[int64]*schemapb.FieldSchema
	maxID  int64
}

func NewFieldProjection(task *schemapb.CollectionSchema) *FieldProjection {
	if task == nil {
		return nil
	}
	p := &FieldProjection{fields: make(map[int64]*schemapb.FieldSchema, len(task.GetFields()))}
	for _, f := range task.GetFields() {
		p.fields[f.GetFieldID()] = f
	}
	// A live struct or child cannot be updated, but its ID is not dropped.
	// Reserve nil entries so the watermark only applies to absent IDs.
	for _, parent := range task.GetStructArrayFields() {
		p.fields[parent.GetFieldID()] = nil
		for _, child := range parent.GetFields() {
			p.fields[child.GetFieldID()] = nil
		}
	}
	for _, prop := range task.GetProperties() {
		if prop.GetKey() == common.MaxFieldIDKey {
			if parsed, err := strconv.ParseInt(prop.GetValue(), 10, 64); err == nil {
				p.maxID = parsed
			}
		}
	}
	return p
}

// ProjectFields applies the same drop watermark to input columns and the
// union of assignment IDs used to plan a streaming output.
func (p *FieldProjection) ProjectFields(ids []int64) ([]Field, error) {
	if p == nil {
		return nil, merr.WrapErrServiceInternalMsg("UPDATE field projection requires a task schema")
	}
	var projected []Field
	for _, id := range ids {
		f, live := p.fields[id]
		if !live {
			if p.maxID < 100 || id > p.maxID {
				return nil, merr.Wrapf(merr.ErrCollectionSchemaVersionNotReady, "task schema cannot classify UPDATE field %d (max_field_id=%d)", id, p.maxID)
			}
			continue
		}
		if f == nil {
			return nil, merr.WrapErrDataIntegrityMsg("UPDATE assignment targets nested field %d", id)
		}
		if f.GetIsPrimaryKey() {
			return nil, merr.WrapErrDataIntegrityMsg("UPDATE assignment targets primary key field %d", id)
		}
		if f.GetIsPartitionKey() {
			return nil, merr.WrapErrDataIntegrityMsg("UPDATE assignment targets partition key field %d", id)
		}
		// Check immutable field roles only. Function inputs can change after admission.
		if f.GetIsClusteringKey() || f.GetIsFunctionOutput() {
			return nil, merr.WrapErrDataIntegrityMsg("UPDATE assignment targets restricted field %d", id)
		}
		projected = append(projected, Field{ID: id, Type: f.GetDataType(), Nullable: f.GetNullable(), Element: f.GetElementType(), ElementNullable: &f.ElementNullable})
	}
	return projected, nil
}

func columnIDs(schema *arrow.Schema) ([]int64, map[int64]int, error) {
	if schema.NumFields() < 2 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("UPDATE delta has no identity columns")
	}
	ids := make([]int64, schema.NumFields())
	columns := make(map[int64]int, len(ids))
	for i, f := range schema.Fields() {
		value, ok := f.Metadata.GetValue("PARQUET:field_id")
		id, err := strconv.ParseInt(value, 10, 64)
		_, seen := columns[id]
		if !ok || err != nil || seen || i < 2 && id != int64(i) || i >= 2 && id < 100 {
			return nil, nil, merr.WrapErrDataIntegrityMsg("invalid UPDATE column field ID %q at %d", value, i)
		}
		ids[i] = id
		columns[id] = i
	}
	return ids, columns, nil
}

func newDecoder(l Layout, stored *arrow.Schema, columns map[int64]int) (*Decoder, error) {
	expected, err := l.Schema()
	if err != nil {
		return nil, err
	}
	for i := 0; i < 2; i++ {
		if !arrow.TypeEqual(stored.Field(i).Type, expected.Field(i).Type) || stored.Field(i).Nullable {
			return nil, merr.WrapErrDataIntegrityMsg("invalid UPDATE identity column %d", i)
		}
	}
	projected := make([]projectedColumn, len(l.Fields))
	for i, f := range l.Fields {
		col, ok := columns[f.ID]
		if !ok || !arrow.TypeEqual(stored.Field(col).Type, expected.Field(i+2).Type) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid UPDATE values for field %d", f.ID)
		}
		projected[i] = newProjectedColumn(col, f)
	}
	return &Decoder{layout: l, stored: stored, projected: projected}, nil
}

func (d *Decoder) Layout() Layout {
	return d.layout
}

// Decode returns owned values. No returned PK, string or array aliases the record.
func (d *Decoder) Decode(record arrow.Record) ([]Row, error) {
	schema := record.Schema()
	if schema.NumFields() != d.stored.NumFields() || record.NumCols() != int64(d.stored.NumFields()) {
		return nil, merr.WrapErrDataIntegrityMsg("UPDATE batch column count differs from file schema")
	}
	for i := 0; i < schema.NumFields(); i++ {
		stored := d.stored.Field(i)
		// The C data interface can return a fresh schema for each batch.
		if schema != d.stored {
			id, _ := stored.Metadata.GetValue("PARQUET:field_id")
			field := schema.Field(i)
			if actual, _ := field.Metadata.GetValue("PARQUET:field_id"); actual != id || field.Nullable != stored.Nullable {
				return nil, merr.WrapErrDataIntegrityMsg("UPDATE batch column %d differs from file schema", i)
			}
		}
		column := record.Column(i)
		if !arrow.TypeEqual(column.DataType(), stored.Type) || i < 2 && column.NullN() != 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid UPDATE values in column %d", i)
		}
	}
	keys := record.Column(0).(*array.List)
	pkValues := keys.ListValues()
	ts := record.Column(1).(*array.Int64)
	rows := make([]Row, 0, record.NumRows())
	for i := 0; i < int(record.NumRows()); i++ {
		begin, end := keys.ValueOffsets(i)
		if begin == end {
			return nil, merr.WrapErrDataIntegrityMsg("UPDATE row has no PKs")
		}
		// Validate PKs even for rows whose assignments have all been dropped.
		if pkValues.NullN() != 0 {
			for j := begin; j < end; j++ {
				if pkValues.IsNull(int(j)) {
					return nil, merr.WrapErrDataIntegrityMsg("NULL UPDATE PK")
				}
			}
		}
		row := Row{TimeTick: uint64(ts.Value(i)), Operation: Update}
		for j, f := range d.layout.Fields {
			col := d.projected[j]
			parent := record.Column(col.index).(*array.Struct)
			if parent.IsNull(i) {
				continue
			}
			literal, err := col.readLiteral(parent.Field(0), i, f)
			if err != nil {
				return nil, err
			}
			row.Assignments = append(row.Assignments, &messagespb.UpdateAssignment{FieldId: f.ID, Literal: literal})
		}
		if len(row.Assignments) == 0 {
			// A dropped-field-only row is valid; an originally empty mutation
			// is not, and must not be silently certified as applied.
			assigned := false
			for col := 2; col < int(record.NumCols()); col++ {
				assigned = assigned || !record.Column(col).IsNull(i)
			}
			if !assigned {
				return nil, merr.WrapErrDataIntegrityMsg("UPDATE row has no assignments")
			}
			continue
		}
		row.PrimaryKeys = &schemapb.IDs{}
		switch data := pkValues.(type) {
		case *array.Int64:
			values := slices.Clone(data.Int64Values()[begin:end])
			row.PrimaryKeys.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: values}}
		case *array.String:
			values := make([]string, end-begin)
			for j := begin; j < end; j++ {
				values[j-begin] = strings.Clone(data.Value(int(j)))
			}
			row.PrimaryKeys.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: values}}
		default:
			return nil, merr.WrapErrDataIntegrityMsg("unsupported UPDATE PK array %T", data)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// The decoder has checked the Arrow type against the field layout. Own the
// numeric values before the caller releases or reuses the input record.
func copyDenseNumericArray(data arrow.Array, start, end int64, scalar *schemapb.ScalarField) bool {
	switch a := data.(type) {
	case *array.Int32:
		scalar.GetIntData().Data = slices.Clone(a.Int32Values()[start:end])
	case *array.Int64:
		// TIMESTAMPTZ also uses Arrow INT64 but has a distinct protobuf oneof.
		if scalar.GetLongData() == nil {
			return false
		}
		scalar.GetLongData().Data = slices.Clone(a.Int64Values()[start:end])
	case *array.Float32:
		scalar.GetFloatData().Data = slices.Clone(a.Float32Values()[start:end])
	case *array.Float64:
		scalar.GetDoubleData().Data = slices.Clone(a.Float64Values()[start:end])
	default:
		return false
	}
	return true
}

func (c projectedColumn) readLiteral(values arrow.Array, i int, f Field) (*schemapb.UpdateLiteral, error) {
	if values.IsNull(i) {
		if !f.Nullable {
			return nil, merr.WrapErrDataIntegrityMsg("NULL assignment to required UPDATE field %d", f.ID)
		}
		return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}, nil
	}
	if f.Type == schemapb.DataType_Array {
		list := values.(*array.List)
		start, end := list.ValueOffsets(i)
		data := list.ListValues()
		scalar := &schemapb.ScalarField{}
		arrayMessage := scalar.ProtoReflect().Mutable(c.value).Message()
		nullable := f.ElementNullable == nil || *f.ElementNullable
		var validData []bool
		if nullable && end > start {
			validData = make([]bool, end-start)
		}
		if end > start && data.NullN() == 0 && copyDenseNumericArray(data, start, end, scalar) {
			for j := range validData {
				validData[j] = true
			}
			typeutil.SetArrayElementValidData(scalar, validData)
			return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: scalar}}, nil
		}
		out := arrayMessage.Mutable(c.data).List()
		for j := start; j < end; j++ {
			if data.IsNull(int(j)) {
				if !nullable {
					return nil, merr.WrapErrDataIntegrityMsg("NULL in required UPDATE array field %d", f.ID)
				}
				out.Append(out.NewElement())
			} else {
				v, err := readPrimitive(data, int(j))
				if err != nil {
					return nil, err
				}
				out.Append(v)
				if nullable {
					validData[j-start] = true
				}
			}
		}
		if validData != nil {
			typeutil.SetArrayElementValidData(scalar, validData)
		}
		return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: scalar}}, nil
	}
	v, err := readPrimitive(values, i)
	if err != nil {
		return nil, err
	}
	scalar := &schemapb.ValueField{}
	scalar.ProtoReflect().Set(c.value, v)
	return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: scalar}}, nil
}

func readPrimitive(values arrow.Array, i int) (protoreflect.Value, error) {
	switch a := values.(type) {
	case *array.Boolean:
		return protoreflect.ValueOfBool(a.Value(i)), nil
	case *array.Int8:
		return protoreflect.ValueOfInt32(int32(a.Value(i))), nil
	case *array.Int16:
		return protoreflect.ValueOfInt32(int32(a.Value(i))), nil
	case *array.Int32:
		return protoreflect.ValueOfInt32(a.Value(i)), nil
	case *array.Int64:
		return protoreflect.ValueOfInt64(a.Value(i)), nil
	case *array.Float32:
		return protoreflect.ValueOfFloat32(a.Value(i)), nil
	case *array.Float64:
		return protoreflect.ValueOfFloat64(a.Value(i)), nil
	case *array.String:
		return protoreflect.ValueOfString(strings.Clone(a.Value(i))), nil
	default:
		return protoreflect.Value{}, merr.WrapErrDataIntegrityMsg("unsupported UPDATE primitive %s", values.DataType())
	}
}
