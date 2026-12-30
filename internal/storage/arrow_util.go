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

package storage

import (
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/bitutil"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/arrow/memory/mallocator"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func isNullableDenseVectorArrowType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_FloatVector,
		schemapb.DataType_BinaryVector,
		schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector,
		schemapb.DataType_Int8Vector:
		return true
	default:
		return false
	}
}

type appendValueDefault struct {
	value                  *schemapb.ValueField
	geometryWKB            []byte
	arrayOfVectorByteWidth int
}

func newAppendValueDefault(field *schemapb.FieldSchema) (appendValueDefault, error) {
	defaultValue := field.GetDefaultValue()
	ret := appendValueDefault{value: defaultValue}
	if defaultValue != nil && field.GetDataType() == schemapb.DataType_Geometry {
		val, err := common.ConvertWKTToWKB(defaultValue.GetStringData())
		if err != nil {
			return ret, merr.WrapErrServiceInternalErr(err, "invalid default value for geometry field %s", field.GetName())
		}
		ret.geometryWKB = val
	}
	if field.GetDataType() == schemapb.DataType_ArrayOfVector && field.GetElementNullable() {
		dim, err := typeutil.GetDim(field)
		if err != nil {
			return ret, merr.WrapErrAsSysError(
				merr.Wrapf(err, "get dimension for ArrayOfVector field %s", field.GetName()),
			)
		}
		byteWidth, err := getArrayOfVectorElementByteWidth(field.GetElementType(), int(dim))
		if err != nil {
			return ret, err
		}
		ret.arrayOfVectorByteWidth = byteWidth
	}
	return ret, nil
}

func appendValueAt(builder array.Builder, a arrow.Array, idx int, field *schemapb.FieldSchema, appendDefault appendValueDefault) (uint64, error) {
	// a could never be nil here
	defaultValue := appendDefault.value
	switch b := builder.(type) {
	case *array.BooleanBuilder:
		ba, ok := a.(*array.Boolean)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if ba.IsNull(idx) {
			if defaultValue != nil {
				b.Append(defaultValue.GetBoolData())
				return 1, nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			b.Append(ba.Value(idx))
			return 1, nil
		}
	case *array.Int8Builder:
		ia, ok := a.(*array.Int8)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if ia.IsNull(idx) {
			if defaultValue != nil {
				b.Append(int8(defaultValue.GetIntData()))
				return 1, nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			b.Append(ia.Value(idx))
			return 1, nil
		}
	case *array.Int16Builder:
		ia, ok := a.(*array.Int16)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if ia.IsNull(idx) {
			if defaultValue != nil {
				b.Append(int16(defaultValue.GetIntData()))
				return 2, nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			b.Append(ia.Value(idx))
			return 2, nil
		}
	case *array.Int32Builder:
		ia, ok := a.(*array.Int32)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if ia.IsNull(idx) {
			if defaultValue != nil {
				b.Append(defaultValue.GetIntData())
				return 4, nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			b.Append(ia.Value(idx))
			return 4, nil
		}
	case *array.Int64Builder:
		ia, ok := a.(*array.Int64)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if ia.IsNull(idx) {
			if defaultValue != nil {
				if field.GetDataType() == schemapb.DataType_Timestamptz {
					b.Append(defaultValue.GetTimestamptzData())
				} else {
					b.Append(defaultValue.GetLongData())
				}
				return 8, nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			b.Append(ia.Value(idx))
			return 8, nil
		}
	case *array.Float32Builder:
		fa, ok := a.(*array.Float32)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if fa.IsNull(idx) {
			if defaultValue != nil {
				b.Append(defaultValue.GetFloatData())
				return 4, nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			b.Append(fa.Value(idx))
			return 4, nil
		}
	case *array.Float64Builder:
		if a == nil {
			if defaultValue != nil {
				b.Append(defaultValue.GetDoubleData())
				return 8, nil
			} else {
				b.AppendNull()
				return 0, nil
			}
		}
		fa, ok := a.(*array.Float64)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if fa.IsNull(idx) {
			if defaultValue != nil {
				b.Append(defaultValue.GetDoubleData())
				return 8, nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			b.Append(fa.Value(idx))
			return 8, nil
		}
	case *array.StringBuilder:
		sa, ok := a.(*array.String)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if sa.IsNull(idx) {
			if defaultValue != nil {
				val := defaultValue.GetStringData()
				b.Append(val)
				return uint64(len(val)), nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			val := sa.Value(idx)
			b.Append(val)
			return uint64(len(val)), nil
		}
	case *array.BinaryBuilder:
		ba, ok := a.(*array.Binary)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if ba.IsNull(idx) {
			// could be internal $meta json
			if defaultValue != nil {
				if field.GetDataType() == schemapb.DataType_Geometry {
					b.Append(appendDefault.geometryWKB)
					return uint64(len(appendDefault.geometryWKB)), nil
				}
				val := defaultValue.GetBytesData()
				b.Append(val)
				return uint64(len(val)), nil
			}
			b.AppendNull()
			return 0, nil
		} else {
			val := ba.Value(idx)
			b.Append(val)
			return uint64(len(val)), nil
		}
	case *array.FixedSizeBinaryBuilder:
		ba, ok := a.(*array.FixedSizeBinary)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if ba.IsNull(idx) {
			b.AppendNull()
			return 0, nil
		} else {
			val := ba.Value(idx)
			b.Append(val)
			return uint64(len(val)), nil
		}
	case *array.ListBuilder:
		la, ok := a.(*array.List)
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("invalid value type %T, expect %T", a.DataType(), builder.Type())
		}
		if la.IsNull(idx) {
			b.AppendNull()
			return 0, nil
		}

		start, end := la.ValueOffsets(idx)
		values := la.ListValues()
		isVectorArray := field != nil && field.GetDataType() == schemapb.DataType_ArrayOfVector
		if isVectorArray {
			if field.GetElementNullable() {
				if _, ok := values.(*array.Binary); !ok {
					return 0, merr.WrapErrDataIntegrityMsg("element-nullable ArrayOfVector requires Binary child, got %T", values)
				}
				if appendDefault.arrayOfVectorByteWidth <= 0 {
					return 0, merr.WrapErrServiceInternalMsg("missing ArrayOfVector child byte width")
				}
			} else if _, ok := values.(*array.FixedSizeBinary); !ok {
				return 0, merr.WrapErrDataIntegrityMsg("non-element-nullable ArrayOfVector requires FixedSizeBinary child, got %T", values)
			}
			for i := start; i < end; i++ {
				if values.IsNull(int(i)) {
					if !field.GetElementNullable() {
						return 0, merr.WrapErrDataIntegrityMsg("non-element-nullable ArrayOfVector contains null child at logical element %d", i-start)
					}
					continue
				}
				if field.GetElementNullable() && len(values.(*array.Binary).Value(int(i))) != appendDefault.arrayOfVectorByteWidth {
					return 0, merr.WrapErrDataIntegrityMsg("ArrayOfVector child at logical element %d has invalid byte width", i-start)
				}
			}
		}
		b.Append(true)
		childBuilder := b.ValueBuilder()
		childBuilder.Reserve(int(end - start))
		size := uint64(arrow.Int32SizeBytes)
		for i := start; i < end; i++ {
			childSize, err := appendValueAt(childBuilder, values, int(i), nil, appendValueDefault{})
			if err != nil {
				return 0, err
			}
			size += childSize
		}
		if isVectorArray {
			size -= uint64(arrow.Int32SizeBytes)
			if field.GetElementNullable() {
				size += uint64(end-start)*uint64(arrow.Int32SizeBytes) + uint64(bitutil.BytesForBits(end-start))
			}
		}
		return size, nil
	default:
		return 0, merr.WrapErrServiceInternalMsg("unsupported builder type: %T", builder)
	}
}

// GenerateEmptyArrayFromSchema generate empty array from schema
// If schema has default value, the array will bef filled with it.
// Otherwise, null will be used instead.
// If input schema is not nullable, an error will be returned.
func GenerateEmptyArrayFromSchema(schema *schemapb.FieldSchema, numRows int) (arrow.Array, error) {
	// if not nullable, return error
	if !schema.GetNullable() {
		return nil, merr.WrapErrServiceInternalMsg("missing field data %s", schema.Name)
	}
	arrowType, err := ArrowTypeForField(schema)
	if err != nil {
		return nil, err
	}
	if schema.GetDataType() == schemapb.DataType_Text {
		arrowType = arrow.BinaryTypes.Binary
	} else if schema.GetNullable() && isNullableDenseVectorArrowType(schema.GetDataType()) {
		arrowType = arrow.BinaryTypes.Binary
	}
	builder := array.NewBuilder(memory.DefaultAllocator, arrowType)
	if schema.GetDefaultValue() != nil {
		switch schema.GetDataType() {
		case schemapb.DataType_Bool:
			bd := builder.(*array.BooleanBuilder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) bool { return schema.GetDefaultValue().GetBoolData() }),
				nil)
		case schemapb.DataType_Int8:
			bd := builder.(*array.Int8Builder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) int8 { return int8(schema.GetDefaultValue().GetIntData()) }),
				nil)
		case schemapb.DataType_Int16:
			bd := builder.(*array.Int16Builder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) int16 { return int16(schema.GetDefaultValue().GetIntData()) }),
				nil)
		case schemapb.DataType_Int32:
			bd := builder.(*array.Int32Builder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) int32 { return schema.GetDefaultValue().GetIntData() }),
				nil)
		case schemapb.DataType_Int64:
			bd := builder.(*array.Int64Builder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) int64 { return schema.GetDefaultValue().GetLongData() }),
				nil)
		case schemapb.DataType_Float:
			bd := builder.(*array.Float32Builder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) float32 { return schema.GetDefaultValue().GetFloatData() }),
				nil)
		case schemapb.DataType_Double:
			bd := builder.(*array.Float64Builder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) float64 { return schema.GetDefaultValue().GetDoubleData() }),
				nil)

		case schemapb.DataType_Timestamptz:
			bd := builder.(*array.Int64Builder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) int64 { return schema.GetDefaultValue().GetTimestamptzData() }),
				nil)

		case schemapb.DataType_VarChar, schemapb.DataType_String:
			bd := builder.(*array.StringBuilder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) string { return schema.GetDefaultValue().GetStringData() }),
				nil)
		case schemapb.DataType_JSON:
			bd := builder.(*array.BinaryBuilder)
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) []byte { return schema.GetDefaultValue().GetBytesData() }),
				nil)
		case schemapb.DataType_Geometry:
			bd := builder.(*array.BinaryBuilder)
			defaultValue, err := common.ConvertWKTToWKB(schema.GetDefaultValue().GetStringData())
			if err != nil {
				return nil, merr.WrapErrServiceInternalErr(err, "invalid default value for geometry field %s", schema.GetName())
			}
			bd.AppendValues(
				lo.RepeatBy(numRows, func(_ int) []byte { return defaultValue }),
				nil)
		default:
			return nil, merr.WrapErrServiceInternalMsg("Unexpected default value type: %s", schema.GetDataType().String())
		}
	} else {
		builder.AppendNulls(numRows)
	}

	return builder.NewArray(), nil
}

// MutationLiteralSize estimates the variable payload in the destination
// column. The caller accounts for the fixed-width slots and offsets.
func MutationLiteralSize(v *schemapb.UpdateLiteral, field *schemapb.FieldSchema) uint64 {
	row := v.GetArrayValue()
	if row == nil {
		return uint64(len(v.GetScalarValue().GetStringData()))
	}
	if !typeutil.IsNativeListArrayField(field) {
		return uint64(proto.Size(row))
	}
	valid := typeutil.GetArrayElementValidData(row)
	if field.GetElementType() == schemapb.DataType_VarChar {
		return uint64(mutationStringArrayOverhead(len(valid)) + mutationStringPayloadBytes(row, valid))
	}
	validity := uint64(bitutil.BytesForBits(int64(len(valid))))
	if field.GetElementType() == schemapb.DataType_Bool {
		// Arrow bit-packs both the values and their validity.
		return 2 * validity
	}
	// NULL elements still occupy fixed-width child slots.
	width := logicalScalarType(field.GetElementType(), true, field).width
	return uint64(len(valid))*width + validity
}

func mutationStringArrayOverhead(elements int) int {
	return elements*arrow.Int32SizeBytes + int(bitutil.BytesForBits(int64(elements)))
}

func mutationStringPayloadBytes(row *schemapb.ScalarField, valid []bool) int {
	var size int
	for i, s := range row.GetStringData().GetData() {
		if i < len(valid) && valid[i] {
			size += len(s)
		}
	}
	return size
}

// copiedPayloadBytes counts only the original values that appendValueAt will copy.
func copiedPayloadBytes(base array.BinaryLike, values []typeutil.Pair[int, *schemapb.UpdateLiteral]) int {
	if len(values) == base.Len() || base.NullN() == base.Len() {
		return 0
	}
	n := int(logicalByteSpan(base, 0, base.Len()))
	for _, change := range values {
		if i := change.A; i >= 0 && i < base.Len() && base.IsValid(i) {
			n -= base.ValueLen(i)
		}
	}
	return n
}

// ListBuilder.Reserve only covers the parent. Count child slots including
// NULLs, but reserve string data only for values that will be appended.
func reserveMutationListChild(child array.Builder, base *array.List, values []typeutil.Pair[int, *schemapb.UpdateLiteral], replacementBytes int) {
	strings, _ := base.ListValues().(*array.String)
	var elements int
	payload := replacementBytes
	for i := range base.Len() {
		if len(values) == 0 || values[0].A != i {
			if base.IsValid(i) {
				start, end := base.ValueOffsets(i)
				elements += int(end - start)
				if strings != nil {
					payload += int(logicalByteSpan(strings, int(start), int(end)))
				}
			}
			continue
		}
		row := values[0].B.GetArrayValue()
		values = values[1:]
		// Native single-level ARRAYs carry one validity bit per element,
		// even for compact all-NULL literals with no typed values.
		n := len(typeutil.GetArrayElementValidData(row))
		elements += n
		if strings != nil {
			// The replay budget includes offsets and validity. ReserveData only needs text.
			payload -= mutationStringArrayOverhead(n)
		}
	}
	// The child is empty and its final length is known. Reserve rounds
	// even an exact power of two up to the next one in Arrow Go v17.
	if elements > 0 {
		child.Resize(elements)
	}
	if b, ok := child.(*array.StringBuilder); ok {
		b.ReserveData(payload)
	}
}

// ApplyMutationLiterals rebuilds one assigned column in its base storage type.
// Each pair holds a slice-relative row index and its literal, in strictly increasing row order.
// replacementBytes includes every occurrence of a shared literal in this slice.
// Copy untouched values as-is, including nulls in fields with defaults.
func ApplyMutationLiterals(base arrow.Array, field *schemapb.FieldSchema, values []typeutil.Pair[int, *schemapb.UpdateLiteral], replacementBytes int) (arrow.Array, error) {
	expected, err := ArrowTypeForField(field)
	if err != nil {
		return nil, err
	}
	if base == nil || !arrow.TypeEqual(base.DataType(), expected) {
		return nil, merr.WrapErrDataIntegrityMsg("invalid base column for UPDATE field %d", field.GetFieldID())
	}
	b := array.NewBuilder(memory.DefaultAllocator, expected)
	defer b.Release()
	slots := base.Len()
	if _, ok := base.(*array.List); ok {
		// Arrow v17 ListBuilder.Resize also sets offset capacity. N rows need N+1 offsets.
		slots++
	}
	b.Resize(slots)
	switch src := base.(type) {
	case array.BinaryLike:
		b.(interface{ ReserveData(int) }).ReserveData(replacementBytes + copiedPayloadBytes(src, values))
	case *array.List:
		reserveMutationListChild(b.(*array.ListBuilder).ValueBuilder(), src, values, replacementBytes)
	}
	f := deltacodec.Field{ID: field.GetFieldID(), Type: field.GetDataType(), Element: field.GetElementType(), ElementNullable: &field.ElementNullable}
	// Reuse the first Arrow value for shared ARRAY literals without retaining a second copy.
	var encodedAt map[*schemapb.ScalarField]int
	for i := range base.Len() {
		if len(values) == 0 || values[0].A != i {
			if _, err := appendValueAt(b, base, i, field, appendValueDefault{}); err != nil {
				return nil, err
			}
			continue
		}
		v := values[0].B
		values = values[1:]
		if v.GetSetNull() && !field.GetNullable() {
			return nil, merr.WrapErrDataIntegrityMsg("NULL assignment for required field %d", f.ID)
		}
		// UPDATE stores every ARRAY as a List. Base binlogs still use
		// protobuf Binary for arrays with non-nullable elements.
		if row := v.GetArrayValue(); row != nil && f.Type == schemapb.DataType_Array {
			if typeutil.IsNativeListArrayField(field) {
				err = SerializeNativeArrayRow(b, row, field)
			} else {
				bd := b.(*array.BinaryBuilder)
				if first, ok := encodedAt[row]; ok {
					// Grow before borrowing bytes that a reallocation could invalidate.
					if n := len(bd.Value(first)); n > bd.DataCap()-bd.DataLen() {
						bd.ReserveData(max(n, bd.DataCap()))
					}
					bd.Append(bd.Value(first))
					continue
				}
				data, err := proto.Marshal(row)
				if err != nil {
					return nil, merr.WrapErrSerializationFailed(err, "failed to marshal ScalarField")
				}
				if encodedAt == nil {
					encodedAt = make(map[*schemapb.ScalarField]int)
				}
				encodedAt[row] = i
				bd.Append(data)
			}
			if err != nil {
				return nil, err
			}
			continue
		}
		if err := deltacodec.AppendLiteral(b, f, v); err != nil {
			return nil, err
		}
	}
	if len(values) != 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid UPDATE row index %d for field %d", values[0].A, f.ID)
	}
	return b.NewArray(), nil
}

// RecordBuilder gathers rows into owned Arrow columns for one output batch.
type RecordBuilder struct {
	fields      []*schemapb.FieldSchema
	arrowFields []arrow.Field
	builders    []array.Builder
	defaults    []appendValueDefault
	allocator   *mallocator.Mallocator
	// Append reuses this slice and clears its borrowed columns before returning.
	columns      []arrow.Array
	binaryValues [][]byte

	nRows int
}

func (b *RecordBuilder) prepareAppendDefaults() error {
	if b.defaults != nil {
		return nil
	}
	defaults := make([]appendValueDefault, len(b.fields))
	for i, field := range b.fields {
		appendDefault, err := newAppendValueDefault(field)
		if err != nil {
			return err
		}
		defaults[i] = appendDefault
	}
	b.defaults = defaults
	return nil
}

func (b *RecordBuilder) Append(rec Record, start, end int) error {
	if start >= end {
		// Empty ranges still validate defaults, but must not read columns or
		// change the row count.
		return b.prepareAppendDefaults()
	}
	if b.columns == nil {
		b.columns = make([]arrow.Array, len(b.fields))
	}
	defer clear(b.columns)
	for i, field := range b.fields {
		b.columns[i] = rec.Column(field.GetFieldID())
	}
	return b.appendColumns(b.columns, start, end)
}

func (b *RecordBuilder) syncTextBuilder(i int, col arrow.Array) (array.Builder, bool) {
	builder := b.builders[i]
	f := b.fields[i]
	if f.GetDataType() == schemapb.DataType_Text &&
		(col.DataType().ID() == arrow.STRING || col.DataType().ID() == arrow.BINARY) &&
		col.DataType().ID() != builder.Type().ID() {
		if builder.NullN() == builder.Len() {
			nulls := builder.Len()
			builder.Release()
			builder = array.NewBuilder(b.allocator, col.DataType())
			builder.AppendNulls(nulls)
			b.builders[i] = builder
			b.arrowFields[i].Type = col.DataType()
			return builder, false
		}
		return builder, true
	}
	return builder, false
}

// appendColumns appends rows from source columns already resolved in builder
// field order. MergeSort keeps these columns with each reader's current record
// so the per-row output loop does not repeat Record.Column lookups.
func (b *RecordBuilder) appendColumns(columns []arrow.Array, start, end int) error {
	if err := b.prepareAppendDefaults(); err != nil {
		return err
	}
	for offset := start; offset < end; offset++ {
		for i := range b.builders {
			f := b.fields[i]
			col := columns[i]
			// TEXT may be decoded UTF8 or a binary LOB reference. Preserve the
			// reader's representation instead of treating decoded text as a ref.
			builder, mismatchNonEmpty := b.syncTextBuilder(i, col)
			if mismatchNonEmpty && col.IsNull(offset) {
				builder.AppendNull()
				continue
			}
			_, err := appendValueAt(builder, col, offset, f, b.defaults[i])
			if err != nil {
				return merr.Wrapf(err, "failed to append value at offset %d for field %s", offset, f.GetName())
			}
		}
	}
	b.nRows += (end - start)
	return nil
}

func appendSelectedPrimitive[T any, B interface {
	Reserve(int)
	UnsafeAppend(T)
}, S interface {
	Value(int) T
}](dst B, src S, rows []int) {
	dst.Reserve(len(rows))
	for _, row := range rows {
		dst.UnsafeAppend(src.Value(row))
	}
}

// SelectedRowsWithin returns the prefix that fits in the remaining output
// budget. Count variable payloads at the selected offsets, including defaults.
// A single oversized row must still make progress in an empty builder.
func (b *RecordBuilder) SelectedRowsWithin(rec Record, rows []int, limit uint64) (int, error) {
	if err := b.prepareAppendDefaults(); err != nil {
		return 0, err
	}
	if b.columns == nil {
		b.columns = make([]arrow.Array, len(b.fields))
	}
	defer clear(b.columns)
	var fixed uint64
	for i, field := range b.fields {
		col, ok := TryRecordColumn(rec, field.GetFieldID())
		if !ok {
			return 0, merr.WrapErrDataIntegrityMsg("missing source column for field %d", field.GetFieldID())
		}
		if dt, ok := col.DataType().(arrow.FixedWidthDataType); ok {
			fixed += uint64(dt.Bytes())
		} else {
			b.columns[i] = col
		}
	}
	for i, row := range rows {
		size := fixed
		for j, col := range b.columns {
			switch a := col.(type) {
			case *array.String:
				size += 4
				if a.IsNull(row) {
					size += uint64(len(b.defaults[j].value.GetStringData()))
				} else {
					size += uint64(a.ValueLen(row))
				}
			case *array.Binary:
				size += 4
				if a.IsNull(row) {
					size += uint64(len(b.defaults[j].value.GetBytesData()) + len(b.defaults[j].geometryWKB))
				} else {
					size += uint64(a.ValueLen(row))
				}
			case *array.List:
				start, end := a.ValueOffsets(row)
				values := array.NewSliceData(a.ListValues().Data(), start, end)
				size += 4 + ActualSizeInBytes(values)
				values.Release()
			}
		}
		if size > limit {
			if i == 0 && b.nRows == 0 {
				return 1, nil
			}
			return i, nil
		}
		limit -= size
	}
	return len(rows), nil
}

// AppendSelected appends selected rows in column order. The caller provides
// valid source row positions and a common physical representation for TEXT.
func (b *RecordBuilder) AppendSelected(rec Record, rows []int) error {
	if err := b.prepareAppendDefaults(); err != nil {
		return err
	}
	for i, field := range b.fields {
		col, ok := TryRecordColumn(rec, field.GetFieldID())
		if !ok {
			return merr.WrapErrDataIntegrityMsg("missing source column for field %d", field.GetFieldID())
		}
		builder, mismatchNonEmpty := b.syncTextBuilder(i, col)
		if col.NullN() == 0 && arrow.TypeEqual(col.DataType(), builder.Type()) {
			switch dst := builder.(type) {
			case *array.Int8Builder:
				appendSelectedPrimitive(dst, col.(*array.Int8), rows)
				continue
			case *array.Int16Builder:
				appendSelectedPrimitive(dst, col.(*array.Int16), rows)
				continue
			case *array.Int32Builder:
				appendSelectedPrimitive(dst, col.(*array.Int32), rows)
				continue
			case *array.Int64Builder:
				appendSelectedPrimitive(dst, col.(*array.Int64), rows)
				continue
			case *array.Uint8Builder:
				appendSelectedPrimitive(dst, col.(*array.Uint8), rows)
				continue
			case *array.Uint16Builder:
				appendSelectedPrimitive(dst, col.(*array.Uint16), rows)
				continue
			case *array.Uint32Builder:
				appendSelectedPrimitive(dst, col.(*array.Uint32), rows)
				continue
			case *array.Uint64Builder:
				appendSelectedPrimitive(dst, col.(*array.Uint64), rows)
				continue
			case *array.Float32Builder:
				appendSelectedPrimitive(dst, col.(*array.Float32), rows)
				continue
			case *array.Float64Builder:
				appendSelectedPrimitive(dst, col.(*array.Float64), rows)
				continue
			case *array.StringBuilder:
				src := col.(*array.String)
				dst.Reserve(len(rows))
				for _, row := range rows {
					dst.Append(src.Value(row))
				}
				continue
			case *array.BinaryBuilder:
				src := col.(*array.Binary)
				dst.Reserve(len(rows))
				for _, row := range rows {
					dst.Append(src.Value(row))
				}
				continue
			case *array.FixedSizeBinaryBuilder:
				src := col.(*array.FixedSizeBinary)
				if cap(b.binaryValues) < len(rows) {
					b.binaryValues = make([][]byte, len(rows))
				}
				values := b.binaryValues[:len(rows)]
				for j, row := range rows {
					values[j] = src.Value(row)
				}
				dst.AppendValues(values, nil)
				clear(values)
				continue
			}
		}
		for _, row := range rows {
			if mismatchNonEmpty && col.IsNull(row) {
				builder.AppendNull()
				continue
			}
			_, err := appendValueAt(builder, col, row, field, b.defaults[i])
			if err != nil {
				return merr.Wrapf(err, "failed to append value for field %s at row %d", field.GetName(), row)
			}
		}
	}
	b.nRows += len(rows)
	return nil
}

func (b *RecordBuilder) GetRowNum() int {
	return b.nRows
}

func (b *RecordBuilder) GetMemorySize() uint64 {
	// Count allocated Arrow buffers, including null slots, validity/offset
	// buffers and spare capacity. Payload bytes alone can severely undercount
	// wide nullable schemas. This excludes batches already handed to writers.
	return uint64(b.allocator.AllocatedBytes())
}

func (b *RecordBuilder) Release() {
	for _, builder := range b.builders {
		builder.Release()
	}
}

// finishColumn releases spare growth capacity before a writer retains the
// batch. Arrow's binary builder finishes with ResizeNoShrink. Only the new
// column owns these buffers. Drop its typed views before Resize can move them.
func finishColumn(builder array.Builder) arrow.Array {
	column := builder.NewArray()
	data := column.Data()
	data.Retain()
	column.Release()
	defer data.Release()
	for _, buf := range data.Buffers() {
		if buf != nil && buf.Mutable() {
			buf.Resize(buf.Len())
		}
	}
	return array.MakeFromData(data)
}

func (b *RecordBuilder) Build() Record {
	arrays := make([]arrow.Array, len(b.builders))
	fields := make([]arrow.Field, len(b.builders))
	field2Col := make(map[FieldID]int, len(b.builders))
	for c, builder := range b.builders {
		arrays[c] = finishColumn(builder)
		f := b.fields[c]
		fid := f.FieldID
		fields[c] = b.arrowFields[c]
		fields[c].Type = arrays[c].DataType()
		field2Col[fid] = c
	}

	rec := NewSimpleArrowRecord(array.NewRecord(arrow.NewSchema(fields, nil), arrays, int64(b.nRows)), field2Col)
	// NewRecord retained every column; drop the builder-side creator refs so the
	// record is the sole owner and columns can actually reach refcount zero.
	for _, arr := range arrays {
		arr.Release()
	}
	b.nRows = 0

	// NewArray transfers the buffers but keeps the allocator on each builder.
	// Start fresh builders/counters so retained output Records cannot affect
	// the next batch's accounting when their buffers are eventually released.
	b.allocator = mallocator.NewMallocator()
	for i, builder := range b.builders {
		dataType := builder.Type()
		builder.Release()
		b.builders[i] = array.NewBuilder(b.allocator, dataType)
	}
	return rec
}

func NewRecordBuilder(schema *schemapb.CollectionSchema) *RecordBuilder {
	return newRecordBuilder(schema, false)
}

// NewRecordBuilderWithFieldID uses the physical field names expected by V3
// writers, including ExternalField overrides, so matching batches can be
// written without rebuilding the Arrow record.
func NewRecordBuilderWithFieldID(schema *schemapb.CollectionSchema) *RecordBuilder {
	return newRecordBuilder(schema, true)
}

func newRecordBuilder(schema *schemapb.CollectionSchema, useFieldID bool) *RecordBuilder {
	// assumes 5 sub fields per StructArrayField
	fields := make([]*schemapb.FieldSchema, 0, len(schema.Fields)+len(schema.StructArrayFields)*5)
	fields = append(fields, schema.Fields...)
	for _, sf := range schema.StructArrayFields {
		fields = append(fields, sf.Fields...)
	}

	builders := make([]array.Builder, len(fields))
	arrowFields := make([]arrow.Field, len(fields))
	// These batches cross the Arrow C Data interface. Native reallocation
	// releases the old buffer as the builder grows. The last Arrow reference
	// frees the output, even when a writer retains it past the next Build.
	allocator := mallocator.NewMallocator()
	for i, field := range fields {
		dim, _ := typeutil.GetDim(field)

		elementType := schemapb.DataType_None
		if field.DataType == schemapb.DataType_ArrayOfVector {
			elementType = field.GetElementType()
		}
		if field.GetNullable() && isNullableDenseVectorArrowType(field.DataType) {
			builders[i] = array.NewBinaryBuilder(allocator, arrow.BinaryTypes.Binary)
		} else if field.DataType == schemapb.DataType_Text {
			// TEXT fields are stored as binary (LOB references) in manifest storage,
			// so the builder must use binary type to match what the reader returns.
			builders[i] = array.NewBinaryBuilder(allocator, arrow.BinaryTypes.Binary)
		} else {
			arrowType, err := ArrowTypeForField(field)
			if err != nil {
				panic(err)
			}
			builders[i] = array.NewBuilder(allocator, arrowType)
		}
		arrowFields[i] = newRecordBuilderArrowField(field, builders[i].Type(), dim, elementType, useFieldID)
	}

	return &RecordBuilder{
		fields:      fields,
		arrowFields: arrowFields,
		builders:    builders,
		allocator:   allocator,
	}
}

func newRecordBuilderArrowField(field *schemapb.FieldSchema, arrowType arrow.DataType, dim int64, elementType schemapb.DataType, useFieldID bool) arrow.Field {
	name := field.GetName()
	if useFieldID {
		name = strconv.FormatInt(field.GetFieldID(), 10)
		if field.GetExternalField() != "" {
			name = field.GetExternalField()
		}
	}
	keys := []string{packed.ArrowFieldIdMetadataKey}
	values := []string{strconv.Itoa(int(field.GetFieldID()))}

	if field.GetNullable() && isNullableDenseVectorArrowType(field.GetDataType()) {
		keys = append(keys, "dim")
		values = append(values, strconv.Itoa(int(dim)))
	}

	if field.GetDataType() == schemapb.DataType_ArrayOfVector {
		keys = append(keys, "elementType", "dim")
		values = append(values, strconv.Itoa(int(elementType)), strconv.Itoa(int(dim)))
	}

	return arrow.Field{
		Name:     name,
		Type:     arrowType,
		Nullable: field.GetNullable(),
		Metadata: arrow.NewMetadata(keys, values),
	}
}
