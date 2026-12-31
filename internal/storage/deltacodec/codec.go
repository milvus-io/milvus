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

// Package deltacodec encodes mutation fragments as typed Arrow batches.
package deltacodec

import (
	"math"
	"slices"
	"strconv"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory/mallocator"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Operation uint8

const (
	Delete Operation = 1
	Update Operation = 2
)

// Row carries shared assignments once, irrespective of the number of keys.
type Row struct {
	TimeTick    uint64
	Operation   Operation
	PrimaryKeys *schemapb.IDs
	Assignments []*messagespb.UpdateAssignment
}

// MemorySize estimates the decoded Go objects, not the protobuf wire size.
// Charge the layout field per assignment so the estimate remains additive
// when a file is split or only a subset of its keys is dispatched.
func (r Row) MemorySize() int64 {
	size, _ := r.MemorySizeWithArrowPadding()
	return size
}

// MemorySizeWithArrowPadding returns decoded bytes and the extra slot bytes needed
// when a compact array omits values for NULL elements.
func (r Row) MemorySizeWithArrowPadding() (size, arrowPadding int64) {
	// Both ID variants use a oneof wrapper and a repeated-value message.
	const base = unsafe.Sizeof(Row{}) + unsafe.Sizeof(schemapb.IDs{}) +
		unsafe.Sizeof(schemapb.IDs_IntId{}) + unsafe.Sizeof(schemapb.LongArray{})
	const assignment = unsafe.Sizeof((*messagespb.UpdateAssignment)(nil)) +
		unsafe.Sizeof(messagespb.UpdateAssignment{}) + unsafe.Sizeof(schemapb.UpdateLiteral{}) +
		unsafe.Sizeof(schemapb.UpdateLiteral_ScalarValue{}) + unsafe.Sizeof(Field{})
	size = int64(base) + int64(len(r.PrimaryKeys.GetIntId().GetData()))*8
	size += stringBytes(r.PrimaryKeys.GetStrId().GetData())
	for _, a := range r.Assignments {
		size += int64(assignment)
		literal := a.GetLiteral()
		if v := literal.GetScalarValue(); v != nil {
			size += int64(unsafe.Sizeof(*v)+unsafe.Sizeof(schemapb.ValueField_StringData{})) + int64(len(v.GetStringData()))
		} else if v := literal.GetArrayValue(); v != nil {
			size += int64(unsafe.Sizeof(*v) + unsafe.Sizeof(schemapb.ScalarField_LongData{}) + unsafe.Sizeof(schemapb.LongArray{}))
			// Decoding uses int32 even for INT8/INT16, and may materialize
			// an all-valid bitmap even when the producer omitted it.
			n := len(v.GetBoolData().GetData())
			n32 := len(v.GetIntData().GetData()) + len(v.GetFloatData().GetData())
			n64 := len(v.GetLongData().GetData()) + len(v.GetDoubleData().GetData()) + len(v.GetTimestamptzData().GetData())
			strs := v.GetStringData().GetData()
			values := n + n32 + n64 + len(strs)
			size += int64(n+4*n32+8*n64) + stringBytes(strs)
			validityLen := len(typeutil.GetArrayElementValidData(v))
			size += int64(max(validityLen, values))
			if missing := validityLen - values; missing > 0 {
				// Bound narrow integers by INT32, booleans by one byte and
				// strings by the INT32 offset of each omitted value.
				switch {
				case v.GetBoolData() != nil:
					arrowPadding += int64(missing)
				case v.GetIntData() != nil || v.GetFloatData() != nil || v.GetStringData() != nil:
					arrowPadding += 4 * int64(missing)
				default:
					arrowPadding += 8 * int64(missing)
				}
			}
		}
	}
	return size, arrowPadding
}

func stringBytes(values []string) int64 {
	size := int64(len(values)) * int64(unsafe.Sizeof(""))
	for _, s := range values {
		size += int64(len(s))
	}
	return size
}

type Field struct {
	ID              int64
	Type            schemapb.DataType
	Nullable        bool
	Element         schemapb.DataType
	ElementNullable *bool
}

type Layout struct {
	CollectionID int64
	VChannel     string
	PartitionID  int64
	PKType       schemapb.DataType
	Fields       []Field
}

// ValidateIdentity checks the scope supplied by the materialization task.
func (l Layout) ValidateIdentity() error {
	if l.CollectionID <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid delta collection ID %d", l.CollectionID)
	}
	if l.VChannel == "" {
		return merr.WrapErrDataIntegrityMsg("empty delta channel")
	}
	if l.PartitionID != common.AllPartitionsID && l.PartitionID <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid delta partition scope %d", l.PartitionID)
	}
	return nil
}

func physical(t schemapb.DataType) (arrow.DataType, protoreflect.Name, error) {
	switch t {
	case schemapb.DataType_Bool:
		return arrow.FixedWidthTypes.Boolean, "bool_data", nil
	case schemapb.DataType_Int8:
		return arrow.PrimitiveTypes.Int8, "int_data", nil
	case schemapb.DataType_Int16:
		return arrow.PrimitiveTypes.Int16, "int_data", nil
	case schemapb.DataType_Int32:
		return arrow.PrimitiveTypes.Int32, "int_data", nil
	case schemapb.DataType_Int64:
		return arrow.PrimitiveTypes.Int64, "long_data", nil
	case schemapb.DataType_Float:
		return arrow.PrimitiveTypes.Float32, "float_data", nil
	case schemapb.DataType_Double:
		return arrow.PrimitiveTypes.Float64, "double_data", nil
	case schemapb.DataType_VarChar:
		return arrow.BinaryTypes.String, "string_data", nil
	case schemapb.DataType_Timestamptz:
		return arrow.PrimitiveTypes.Int64, "timestamptz_data", nil
	default:
		return nil, "", merr.WrapErrDataIntegrityMsg("invalid delta type %s", t)
	}
}

func deltaField(name string, id int64, dataType arrow.DataType, nullable bool) arrow.Field {
	return arrow.Field{Name: name, Type: dataType, Nullable: nullable, Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": strconv.FormatInt(id, 10)})}
}

// Encoder shares the immutable layout and column lookup across batches of one file.
type Encoder struct {
	layout Layout
	schema *arrow.Schema
	index  map[int64]int
}

func NewEncoder(l Layout, metadata *arrow.Metadata) (*Encoder, error) {
	if l.PKType != schemapb.DataType_Int64 && l.PKType != schemapb.DataType_VarChar {
		return nil, merr.WrapErrDataIntegrityMsg("invalid delta PK type %s", l.PKType)
	}
	pk, _, _ := physical(l.PKType)
	fields := []arrow.Field{
		deltaField("primary_keys", 0, arrow.ListOfNonNullable(pk), false),
		deltaField("mutation_ts", common.TimeStampField, arrow.PrimitiveTypes.Int64, false),
	}
	index := make(map[int64]int, len(l.Fields))
	for i, f := range l.Fields {
		if _, exists := index[f.ID]; f.ID < 100 || exists {
			return nil, merr.WrapErrDataIntegrityMsg("invalid or repeated delta field ID %d", f.ID)
		}
		index[f.ID] = i
		t := f.Type
		if t == schemapb.DataType_Array {
			t = f.Element
		}
		dt, _, err := physical(t)
		if err != nil {
			return nil, err
		}
		if f.Type == schemapb.DataType_Array {
			dt = arrow.ListOfField(arrow.Field{Name: "item", Type: dt, Nullable: f.ElementNullable == nil || *f.ElementNullable})
		}
		fields = append(fields, deltaField("field_"+strconv.FormatInt(f.ID, 10), f.ID, arrow.StructOf(arrow.Field{Name: "value", Type: dt, Nullable: true}), true))
	}
	return &Encoder{layout: l, schema: arrow.NewSchema(fields, metadata), index: index}, nil
}

func (e *Encoder) Schema() *arrow.Schema {
	return e.schema
}

func (l Layout) Schema() (*arrow.Schema, error) {
	encoder, err := NewEncoder(l, nil)
	if err != nil {
		return nil, err
	}
	return encoder.Schema(), nil
}

func (e *Encoder) Encode(rows []Row) (arrow.Record, error) {
	l := e.layout
	// The native packed writer may retain exported buffers across calls.
	b := array.NewRecordBuilder(mallocator.NewMallocator(), e.schema)
	defer b.Release()
	b.Reserve(len(rows))
	for _, r := range rows {
		if r.Operation != Update || len(r.Assignments) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid delta operation or assignments at %d", r.TimeTick)
		}
		b.Field(1).(*array.Int64Builder).Append(int64(r.TimeTick))
		keys := b.Field(0).(*array.ListBuilder)
		keys.Append(true)
		if l.PKType == schemapb.DataType_Int64 {
			data := r.PrimaryKeys.GetIntId().GetData()
			if len(data) == 0 {
				return nil, merr.WrapErrDataIntegrityMsg("delta row requires int64 keys")
			}
			keys.ValueBuilder().(*array.Int64Builder).AppendValues(data, nil)
		} else {
			data := r.PrimaryKeys.GetStrId().GetData()
			if len(data) == 0 {
				return nil, merr.WrapErrDataIntegrityMsg("delta row requires varchar keys")
			}
			keys.ValueBuilder().(*array.StringBuilder).AppendValues(data, nil)
		}
		for _, a := range r.Assignments {
			i, ok := e.index[a.GetFieldId()]
			if !ok {
				return nil, merr.WrapErrDataIntegrityMsg("unknown delta field %d", a.GetFieldId())
			}
			parent := b.Field(i + 2).(*array.StructBuilder)
			if parent.Len() == keys.Len() {
				return nil, merr.WrapErrDataIntegrityMsg("repeated delta field %d", a.GetFieldId())
			}
			parent.Append(true)
			if err := AppendLiteral(parent.FieldBuilder(0), l.Fields[i], a.GetLiteral()); err != nil {
				return nil, err
			}
		}
		for i := range l.Fields {
			parent := b.Field(i + 2)
			if parent.Len() < keys.Len() {
				parent.AppendNull()
			}
		}
	}
	return b.NewRecord(), nil
}

// AppendLiteral appends a decoded literal to its typed Arrow value builder.
func AppendLiteral(b array.Builder, f Field, literal *schemapb.UpdateLiteral) error {
	if literal.GetValue() == nil {
		return merr.WrapErrDataIntegrityMsg("delta field %d has no literal", f.ID)
	}
	if n, ok := literal.GetValue().(*schemapb.UpdateLiteral_SetNull); ok {
		if !n.SetNull {
			return merr.WrapErrDataIntegrityMsg("delta field %d has set_null=false", f.ID)
		}
		if !f.Nullable {
			return merr.WrapErrDataIntegrityMsg("NULL assignment to required delta field %d", f.ID)
		}
		b.AppendNull()
		return nil
	}
	if f.Type == schemapb.DataType_Array {
		msg := literal.GetArrayValue().ProtoReflect()
		_, name, _ := physical(f.Element)
		desc := msg.Descriptor().Fields().ByName(name)
		if desc == nil || !msg.Has(desc) {
			return merr.WrapErrDataIntegrityMsg("delta field %d requires an array of %s", f.ID, f.Element)
		}
		elems := msg.Get(desc).Message()
		values := elems.Get(elems.Descriptor().Fields().ByName("data")).List()
		validity := typeutil.GetArrayElementValidData(literal.GetArrayValue())
		if f.ElementNullable != nil && !*f.ElementNullable && slices.Contains(validity, false) {
			return merr.WrapErrDataIntegrityMsg("NULL element in required delta array field %d", f.ID)
		}
		n := values.Len()
		compact := len(validity) > 0 && len(validity) != n
		if compact {
			writes := 0
			for _, v := range validity {
				if v {
					writes++
				}
			}
			if writes != n {
				return merr.WrapErrDataIntegrityMsg("invalid delta array validity for field %d", f.ID)
			}
		}
		if len(validity) > 0 {
			n = len(validity)
		}
		list := b.(*array.ListBuilder)
		valueBuilder := list.ValueBuilder()
		list.Append(true)
		if !compact {
			// Dense values already match Arrow's logical positions. Narrow integers
			// still need the checked conversions in appendPrimitive below.
			data := literal.GetArrayValue()
			switch builder := valueBuilder.(type) {
			case *array.BooleanBuilder:
				builder.AppendValues(data.GetBoolData().GetData(), validity)
				return nil
			case *array.Int32Builder:
				builder.AppendValues(data.GetIntData().GetData(), validity)
				return nil
			case *array.Int64Builder:
				if f.Element == schemapb.DataType_Timestamptz {
					builder.AppendValues(data.GetTimestamptzData().GetData(), validity)
				} else {
					builder.AppendValues(data.GetLongData().GetData(), validity)
				}
				return nil
			case *array.Float32Builder:
				builder.AppendValues(data.GetFloatData().GetData(), validity)
				return nil
			case *array.Float64Builder:
				builder.AppendValues(data.GetDoubleData().GetData(), validity)
				return nil
			case *array.StringBuilder:
				builder.AppendValues(data.GetStringData().GetData(), validity)
				return nil
			}
		}
		valueBuilder.Reserve(n)
		source := 0
		for i := 0; i < n; i++ {
			if len(validity) > 0 && !validity[i] {
				if !compact {
					source++
				}
				valueBuilder.AppendNull()
				continue
			}
			value := values.Get(source)
			source++
			if err := appendPrimitive(valueBuilder, value); err != nil {
				return err
			}
		}
		return nil
	}
	msg := literal.GetScalarValue().ProtoReflect()
	_, name, _ := physical(f.Type)
	desc := msg.Descriptor().Fields().ByName(name)
	if desc == nil || !msg.Has(desc) {
		return merr.WrapErrDataIntegrityMsg("delta field %d requires a scalar of type %s", f.ID, f.Type)
	}
	return appendPrimitive(b, msg.Get(desc))
}

func appendPrimitive(b array.Builder, v protoreflect.Value) error {
	switch b := b.(type) {
	case *array.BooleanBuilder:
		b.Append(v.Bool())
	case *array.Int8Builder:
		if v.Int() < math.MinInt8 || v.Int() > math.MaxInt8 {
			return merr.WrapErrDataIntegrityMsg("int8 delta out of range")
		}
		b.Append(int8(v.Int()))
	case *array.Int16Builder:
		if v.Int() < math.MinInt16 || v.Int() > math.MaxInt16 {
			return merr.WrapErrDataIntegrityMsg("int16 delta out of range")
		}
		b.Append(int16(v.Int()))
	case *array.Int32Builder:
		b.Append(int32(v.Int()))
	case *array.Int64Builder:
		b.Append(v.Int())
	case *array.Float32Builder:
		b.Append(float32(v.Float()))
	case *array.Float64Builder:
		b.Append(v.Float())
	case *array.StringBuilder:
		b.Append(v.String())
	default:
		return merr.WrapErrDataIntegrityMsg("unexpected primitive delta builder %T", b)
	}
	return nil
}
