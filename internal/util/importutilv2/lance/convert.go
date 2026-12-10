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

package lance

import (
	"math"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/bitutil"
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/importutilv2/parquet"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The columns of a Lance dataset are checked and converted by the code of the Parquet
// import, so the same types and values are accepted. That code expects a column as the
// Parquet reader returns it. A Lance record is different: it is a slice of a longer
// batch, its strings and lists can have 64-bit offsets, and its float16 vectors are
// not bytes. This file bridges the differences.

// checkColumns checks the columns read from a dataset against the collection, by the
// rules of a Parquet file.
func checkColumns(schema *schemapb.CollectionSchema, columns *arrow.Schema) error {
	fields := columns.Fields()
	for i := range fields {
		fields[i].Type = plainType(fields[i].Type)
		if isFloat16Vector(typeutil.GetFieldByName(schema, fields[i].Name), fields[i].Type) {
			// Preserve the native vector width for the shared schema check.
			size := fields[i].Type.(*arrow.FixedSizeListType).Len()
			if size > math.MaxInt32/2 {
				return merr.WrapErrImportFailedMsg("float16 vector too wide for Arrow: %d elements", size)
			}
			fields[i].Type = arrow.FixedSizeListOf(2*size, arrow.PrimitiveTypes.Uint8)
		}
	}
	_, err := parquet.ValidateSchema(schema, arrow.NewSchema(fields, nil))
	return err
}

// appendRecord appends every row of rec to insertData. It copies each value, because
// rec is backed by memory that is released after the next read.
func appendRecord(insertData *storage.InsertData, schema *schemapb.CollectionSchema, fields []*schemapb.FieldSchema, rec arrow.Record) error {
	timezone := common.GetSchemaTimezone(schema)
	for _, field := range fields {
		idx, err := columnIndex(rec, field)
		if err != nil {
			return err
		}
		fieldData, ok := insertData.Data[field.GetFieldID()]
		if !ok {
			return merr.WrapErrServiceInternalMsg("field '%s' is missing from the insert data", field.GetName())
		}
		if err := appendColumn(fieldData, field, timezone, rec.Column(idx)); err != nil {
			return merr.Wrapf(err, "lance column '%s'", field.GetName())
		}
	}
	return nil
}

func appendColumn(fieldData storage.FieldData, field *schemapb.FieldSchema, timezone string, col arrow.Array) error {
	data, err := plainData(col.Data(), col.Data().Offset(), col.Len())
	if err != nil {
		return err
	}
	defer data.Release()
	if isFloat16Vector(field, data.DataType()) {
		if data, err = float16Bytes(field, data); err != nil {
			return err
		}
		defer data.Release()
	}
	plain := array.MakeFromData(data)
	defer plain.Release()
	return parquet.AppendArrowColumn(fieldData, field, timezone, plain)
}

// plainType returns the type that plainData gives to an array of type t.
func plainType(t arrow.DataType) arrow.DataType {
	switch t := t.(type) {
	case *arrow.LargeStringType:
		return arrow.BinaryTypes.String
	case *arrow.LargeBinaryType:
		return arrow.BinaryTypes.Binary
	case *arrow.ListType:
		return arrow.ListOf(plainType(t.Elem()))
	case *arrow.LargeListType:
		return arrow.ListOf(plainType(t.Elem()))
	case *arrow.FixedSizeListType:
		return arrow.FixedSizeListOf(t.Len(), plainType(t.Elem()))
	case *arrow.StructType:
		fields := t.Fields()
		for i := range fields {
			fields[i].Type = plainType(fields[i].Type)
		}
		return arrow.StructOf(fields...)
	default:
		return t
	}
}

// plainData returns rows [from, from+rows) of the buffers of data the way the Parquet
// reader returns a column: not as a slice, with 32-bit offsets that start at 0, and with
// lists that hold the values of these rows only. The values are not copied.
//
// It checks the offsets. Lance does not, so those of a damaged file can point anywhere,
// and using them would take the node down. The last offset of a string column cannot be
// checked, because Arrow's C interface takes the length of the values from it.
//
// The caller releases the result.
func plainData(data arrow.ArrayData, from, rows int) (arrow.ArrayData, error) {
	buffers := []*memory.Buffer{plainBits(data, 0, from, rows)}
	first, count := from, rows // the part of each child that belongs to the rows
	switch t := data.DataType().(type) {
	case *arrow.StringType, *arrow.BinaryType, *arrow.LargeStringType, *arrow.LargeBinaryType:
		values := bufferBytes(data, 2)
		offsets, start, end, err := plainOffsets(data, from, rows, len(values))
		if err != nil {
			return nil, err
		}
		buffers = append(buffers, offsets, memory.NewBufferBytes(values[start:end]))
	case *arrow.ListType, *arrow.LargeListType:
		offsets, start, end, err := plainOffsets(data, from, rows, data.Children()[0].Len())
		if err != nil {
			return nil, err
		}
		buffers = append(buffers, offsets)
		first, count = start, end-start
	case *arrow.FixedSizeListType:
		first, count = from*int(t.Len()), rows*int(t.Len())
	case *arrow.StructType:
	case *arrow.BooleanType:
		buffers = append(buffers, plainBits(data, 1, from, rows))
	case *arrow.Int8Type, *arrow.Int16Type, *arrow.Int32Type, *arrow.Int64Type,
		*arrow.Uint8Type, *arrow.Uint16Type, *arrow.Uint32Type, *arrow.Uint64Type,
		*arrow.Float16Type, *arrow.Float32Type, *arrow.Float64Type:
		width := t.(arrow.FixedWidthDataType).Bytes()
		buffers = append(buffers, memory.NewBufferBytes(bufferBytes(data, 1)[from*width:(from+rows)*width]))
	default:
		// Null, which has no buffers, or a type that no field takes.
		data.Retain()
		return data, nil
	}
	children := make([]arrow.ArrayData, 0, len(data.Children()))
	for _, child := range data.Children() {
		if first+count > child.Len() {
			return nil, damagedErr()
		}
		plain, err := plainData(child, child.Offset()+first, count)
		if err != nil {
			return nil, err
		}
		defer plain.Release() // the result keeps its own reference
		children = append(children, plain)
	}
	nulls := 0
	if buffers[0] != nil {
		nulls = array.UnknownNullCount
	}
	return array.NewData(plainType(data.DataType()), rows, buffers, children, nulls, 0), nil
}

// bufferBytes returns buffer i of data. An empty array may lack it.
func bufferBytes(data arrow.ArrayData, i int) []byte {
	if buffers := data.Buffers(); i < len(buffers) && buffers[i] != nil {
		return buffers[i].Bytes()
	}
	return nil
}

// plainBits returns bits [from, from+rows) of buffer i of data, or nil if there is no such
// buffer, which means that all rows are valid.
func plainBits(data arrow.ArrayData, i, from, rows int) *memory.Buffer {
	bits := bufferBytes(data, i)
	if bits == nil {
		return nil
	}
	plain := make([]byte, bitutil.BytesForBits(int64(rows)))
	bitutil.CopyBitmap(bits, from, rows, plain, 0)
	return memory.NewBufferBytes(plain)
}

// plainOffsets returns the offsets of rows [from, from+rows) of data, moved to start at 0,
// and the range of the values that they cover. There are limit values.
func plainOffsets(data arrow.ArrayData, from, rows, limit int) (offsets *memory.Buffer, start, end int, err error) {
	plain := make([]int32, rows+1)
	if rows > 0 {
		switch bytes := bufferBytes(data, 1); data.DataType().ID() {
		case arrow.LARGE_STRING, arrow.LARGE_BINARY, arrow.LARGE_LIST:
			start, end, err = moveOffsets(plain, arrow.Int64Traits.CastFromBytes(bytes)[from:], limit)
		default:
			start, end, err = moveOffsets(plain, arrow.Int32Traits.CastFromBytes(bytes)[from:], limit)
		}
	}
	return memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(plain)), start, end, err
}

func moveOffsets[T int32 | int64](dst []int32, src []T, limit int) (start, end int, err error) {
	first, last := src[0], src[len(dst)-1]
	if first < 0 || int64(last) > int64(limit) {
		return 0, 0, damagedErr()
	}
	if int64(last)-int64(first) > math.MaxInt32 {
		return 0, 0, merr.WrapErrImportFailedMsg("%d rows have too many values: more than %d bytes or list elements", len(dst)-1, math.MaxInt32)
	}
	for i := range dst {
		if i > 0 && src[i] < src[i-1] {
			return 0, 0, damagedErr()
		}
		dst[i] = int32(src[i] - first)
	}
	return int(first), int(last), nil
}

func damagedErr() error {
	return merr.WrapErrImportFailedMsg("the dataset is damaged: offsets are out of range")
}

// isFloat16Vector tells whether t is Lance's own type for the vectors of field, a Float16Vector.
func isFloat16Vector(field *schemapb.FieldSchema, t arrow.DataType) bool {
	list, ok := t.(*arrow.FixedSizeListType)
	return ok && list.Elem().ID() == arrow.FLOAT16 && field.GetDataType() == schemapb.DataType_Float16Vector
}

// float16Bytes returns float16 vectors as lists of bytes, which a Parquet file has for them.
// Check native values before they become opaque bytes. Null rows carry no vector.
func float16Bytes(field *schemapb.FieldSchema, data arrow.ArrayData) (arrow.ArrayData, error) {
	vectors := array.NewFixedSizeListData(data.(*array.Data))
	defer vectors.Release()
	values := vectors.ListValues()
	bytes := bufferBytes(values.Data(), 1)
	for i := range vectors.Len() {
		if vectors.IsNull(i) {
			continue
		}
		start, end := vectors.ValueOffsets(i)
		if values.NullN() > 0 {
			for j := start; j < end; j++ {
				if values.IsNull(int(j)) {
					return nil, parquet.WrapNullElementErr(field)
				}
			}
		}
		if err := typeutil.VerifyFloats16(bytes[2*start : 2*end]); err != nil {
			return nil, err
		}
	}
	elements := array.NewData(arrow.PrimitiveTypes.Uint8, len(bytes), []*memory.Buffer{nil, memory.NewBufferBytes(bytes)}, nil, 0, 0)
	defer elements.Release()
	size := data.DataType().(*arrow.FixedSizeListType).Len()
	return array.NewData(arrow.FixedSizeListOf(2*size, arrow.PrimitiveTypes.Uint8), data.Len(), data.Buffers(),
		[]arrow.ArrayData{elements}, vectors.NullN(), 0), nil
}
