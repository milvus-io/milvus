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
	"strconv"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Decoder shares one validated file schema and projection across UPDATE batches.
type Decoder struct {
	layout    Layout
	stored    *arrow.Schema
	projected []int
}

// NewDecoder projects the fields still present in the task schema. A missing
// field is dropped only below its allocation watermark.
func NewDecoder(scope Layout, stored *arrow.Schema, task *schemapb.CollectionSchema) (*Decoder, error) {
	version, ok := stored.Metadata().GetValue("delta_format_version")
	if !ok || version != "1" {
		return nil, merr.WrapErrDataIntegrityMsg("unsupported UPDATE delta format %q", version)
	}
	ids, columns, err := columnIDs(stored)
	if err != nil {
		return nil, err
	}
	fields := make(map[int64]*schemapb.FieldSchema)
	for _, f := range task.GetFields() {
		fields[f.GetFieldID()] = f
	}
	var maxID int64
	for _, p := range task.GetProperties() {
		if p.GetKey() == common.MaxFieldIDKey {
			if parsed, err := strconv.ParseInt(p.GetValue(), 10, 64); err == nil {
				maxID = parsed
			}
		}
	}
	scope.Fields = nil
	for i := 2; i < stored.NumFields(); i++ {
		id := ids[i]
		f := fields[id]
		st, ok := stored.Field(i).Type.(*arrow.StructType)
		if !ok || st.NumFields() != 1 || st.Field(0).Name != "value" || !stored.Field(i).Nullable || !st.Field(0).Nullable {
			return nil, merr.WrapErrDataIntegrityMsg("invalid UPDATE assignment column %d", id)
		}
		if f == nil {
			if maxID < 100 || id > maxID {
				return nil, merr.Wrapf(merr.ErrCollectionSchemaVersionNotReady, "task schema cannot classify UPDATE field %d (max_field_id=%d)", id, maxID)
			}
			continue
		}
		scope.Fields = append(scope.Fields, Field{ID: id, Type: f.GetDataType(), Nullable: f.GetNullable(), Element: f.GetElementType(), ElementNullable: &f.ElementNullable})
	}
	return newDecoder(scope, stored, columns)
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
	projected := make([]int, len(l.Fields))
	for i, f := range l.Fields {
		col, ok := columns[f.ID]
		if !ok || !arrow.TypeEqual(stored.Field(col).Type, expected.Field(i+2).Type) {
			return nil, merr.WrapErrDataIntegrityMsg("invalid UPDATE values for field %d", f.ID)
		}
		projected[i] = col
	}
	return &Decoder{layout: l, stored: stored, projected: projected}, nil
}

func (d *Decoder) Layout() Layout {
	return d.layout
}

// ReadLayout supports callers that only need the projected layout.
func ReadLayout(scope Layout, stored *arrow.Schema, task *schemapb.CollectionSchema) (Layout, error) {
	d, err := NewDecoder(scope, stored, task)
	if err != nil {
		return Layout{}, err
	}
	return d.Layout(), nil
}

// Decode handles a standalone record. File readers should reuse NewDecoder.
func Decode(l Layout, record arrow.Record) ([]Row, error) {
	_, columns, err := columnIDs(record.Schema())
	if err != nil {
		return nil, err
	}
	d, err := newDecoder(l, record.Schema(), columns)
	if err != nil {
		return nil, err
	}
	return d.Decode(record)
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
	ts := record.Column(1).(*array.Int64)
	rows := make([]Row, 0, record.NumRows())
	for i := 0; i < int(record.NumRows()); i++ {
		begin, end := keys.ValueOffsets(i)
		if begin == end {
			return nil, merr.WrapErrDataIntegrityMsg("UPDATE row has no PKs")
		}
		pk := &schemapb.IDs{}
		switch data := keys.ListValues().(type) {
		case *array.Int64:
			values := make([]int64, end-begin)
			for j := begin; j < end; j++ {
				if data.IsNull(int(j)) {
					return nil, merr.WrapErrDataIntegrityMsg("NULL UPDATE PK")
				}
				values[j-begin] = data.Value(int(j))
			}
			pk.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: values}}
		case *array.String:
			values := make([]string, end-begin)
			for j := begin; j < end; j++ {
				if data.IsNull(int(j)) {
					return nil, merr.WrapErrDataIntegrityMsg("NULL UPDATE PK")
				}
				values[j-begin] = strings.Clone(data.Value(int(j)))
			}
			pk.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: values}}
		default:
			return nil, merr.WrapErrDataIntegrityMsg("unsupported UPDATE PK array %T", data)
		}
		row := Row{TimeTick: uint64(ts.Value(i)), Operation: Update, PrimaryKeys: pk}
		for j, f := range d.layout.Fields {
			parent := record.Column(d.projected[j]).(*array.Struct)
			if parent.IsNull(i) {
				continue
			}
			literal, err := readLiteral(parent.Field(0), i, f)
			if err != nil {
				return nil, err
			}
			row.Assignments = append(row.Assignments, &messagespb.UpdateAssignment{FieldId: f.ID, Literal: literal})
		}
		if len(row.Assignments) > 0 {
			rows = append(rows, row)
		} else {
			// A dropped-field-only row is valid; an originally empty mutation
			// is not, and must not be silently certified as applied.
			assigned := false
			for col := 2; col < int(record.NumCols()); col++ {
				assigned = assigned || !record.Column(col).IsNull(i)
			}
			if !assigned {
				return nil, merr.WrapErrDataIntegrityMsg("UPDATE row has no assignments")
			}
		}
	}
	return rows, nil
}

func readLiteral(values arrow.Array, i int, f Field) (*schemapb.UpdateLiteral, error) {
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
		m := scalar.ProtoReflect()
		_, name, _ := physical(f.Element)
		field := m.Descriptor().Fields().ByName(name)
		arrayMessage := m.Mutable(field).Message()
		out := arrayMessage.Mutable(arrayMessage.Descriptor().Fields().ByName("data")).List()
		nullable := f.ElementNullable == nil || *f.ElementNullable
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
			}
			if nullable {
				scalar.ValidData = append(scalar.ValidData, !data.IsNull(int(j)))
			}
		}
		return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: scalar}}, nil
	}
	v, err := readPrimitive(values, i)
	if err != nil {
		return nil, err
	}
	scalar := &schemapb.ValueField{}
	m := scalar.ProtoReflect()
	_, name, _ := physical(f.Type)
	m.Set(m.Descriptor().Fields().ByName(name), v)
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
