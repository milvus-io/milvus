/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package chain

import (
	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/bitutil"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Vector columns are an internal, input-only representation used by
// operators that need stored vectors (currently MMR). Every vector type is
// held as an Arrow Binary array with one opaque value per row:
//
//   - fixed-width vectors (float, float16, bfloat16, int8, binary): the row's
//     raw bytes in the Milvus wire layout (float32 is little-endian)
//   - SparseFloatVector: the row's sparse content bytes
//   - ArrayOfVector: the raw bytes of the row's element vectors, concatenated
//
// The Milvus data type, dim, and element type live in the column's field
// schema metadata. Row selection copies the bytes without interpreting them.
// The proxy runs rerank chains with column pruning, so the column is dropped
// after its last reader and never exported.

// ValidateMMRInputField rejects fields that MMR cannot read: non-vector
// fields, and fields whose raw data cannot be retrieved (BM25 function
// outputs), since MMR fetches the stored vectors of its candidates.
func ValidateMMRInputField(schemaHelper *typeutil.SchemaHelper, field *schemapb.FieldSchema) error {
	if !typeutil.IsVectorType(field.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg("mmr: input field %q is not a vector field", field.GetName())
	}
	if !schemaHelper.CanRetrieveRawFieldData(field) {
		return merr.WrapErrParameterInvalidMsg(
			"mmr: the vectors of input field %q cannot be retrieved (BM25 function output); use a dense vector field", field.GetName())
	}
	return nil
}

// vectorByteWidth is the byte size of one fixed-width vector, or 0 for types
// without a fixed width.
func vectorByteWidth(dataType schemapb.DataType, dim int64) int64 {
	switch dataType {
	case schemapb.DataType_FloatVector:
		return dim * 4
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return dim * 2
	case schemapb.DataType_Int8Vector:
		return dim
	case schemapb.DataType_BinaryVector:
		return dim / 8
	default:
		return 0
	}
}

// fixedVectorBytes returns the raw payload of a fixed-width VectorField
// without copying.
func fixedVectorBytes(dataType schemapb.DataType, vf *schemapb.VectorField) []byte {
	switch dataType {
	case schemapb.DataType_FloatVector:
		return arrow.Float32Traits.CastToBytes(vf.GetFloatVector().GetData())
	case schemapb.DataType_Float16Vector:
		return vf.GetFloat16Vector()
	case schemapb.DataType_BFloat16Vector:
		return vf.GetBfloat16Vector()
	case schemapb.DataType_Int8Vector:
		return vf.GetInt8Vector()
	case schemapb.DataType_BinaryVector:
		return vf.GetBinaryVector()
	default:
		return nil
	}
}

// Fixed-width payloads already have Arrow's binary layout. Borrow the
// contiguous bytes and build only per-query offsets and validity bits.
func fixedVectorChunks(data []byte, width int64, offsets []int64, valid []bool, compacted bool) []arrow.Array {
	chunks := make([]arrow.Array, len(offsets)-1)
	var start int64
	for i := range chunks {
		n := int(offsets[i+1] - offsets[i])
		ends := make([]int32, n+1)
		var bitmap []byte
		if len(valid) > 0 {
			bitmap = make([]byte, bitutil.BytesForBits(int64(n)))
		}
		nulls := 0
		for row := range n {
			length := int32(width)
			if bitmap != nil {
				if valid[int(offsets[i])+row] {
					bitutil.SetBit(bitmap, row)
				} else {
					nulls++
					if compacted {
						length = 0
					}
				}
			}
			ends[row+1] = ends[row] + length
		}
		end := start + int64(ends[n])
		chunk := array.NewData(arrow.BinaryTypes.Binary, n, []*memory.Buffer{
			memory.NewBufferBytes(bitmap),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(ends)),
			memory.NewBufferBytes(data[start:end]),
		}, nil, nulls, 0)
		chunks[i] = array.NewBinaryData(chunk)
		chunk.Release()
		start = end
	}
	return chunks
}

// importVectorFieldData converts a vector FieldData into per-chunk opaque
// Binary arrays. Nullable vector fields may carry their payload either densely
// (one entry per logical row) or compacted (one entry per valid row).
func importVectorFieldData(
	fieldData *schemapb.FieldData,
	field *schemapb.FieldSchema,
	offsets []int64,
	alloc memory.Allocator,
) ([]arrow.Array, error) {
	fieldName := field.GetName()
	validData := typeutil.GetFieldDataValidData(fieldData)
	vectors := fieldData.GetVectors()
	if vectors == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: vectors is nil", fieldName)
	}
	totalRows := offsets[len(offsets)-1]
	if len(validData) > 0 && int64(len(validData)) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg("field %s: validity count (%d) is smaller than row count (%d)", fieldName, len(validData), totalRows)
	}
	var rows [][]byte
	var raw []byte
	var width, physicalRows int64
	switch fieldData.GetType() {
	case schemapb.DataType_SparseFloatVector:
		rows = vectors.GetSparseFloatVector().GetContents()
		physicalRows = int64(len(rows))
	case schemapb.DataType_ArrayOfVector:
		va := vectors.GetVectorArray()
		elementType := field.GetElementType()
		rows = make([][]byte, len(va.GetData()))
		for i, vf := range va.GetData() {
			rows[i] = fixedVectorBytes(elementType, vf)
		}
		physicalRows = int64(len(rows))
	default:
		raw = fixedVectorBytes(fieldData.GetType(), vectors)
		width = vectorByteWidth(fieldData.GetType(), vectors.GetDim())
		// All-null fields can omit both the payload and the dimension.
		if len(raw) > 0 {
			if width <= 0 || int64(len(raw))%width != 0 {
				return nil, merr.WrapErrServiceInternalMsg(
					"field %s: %s payload of %d bytes does not match dim %d", fieldName, fieldData.GetType(), len(raw), vectors.GetDim())
			}
			physicalRows = int64(len(raw)) / width
		}
	}
	compacted := physicalRows != totalRows
	if compacted {
		validCount := totalRows
		if len(validData) > 0 {
			validCount = int64(lo.Count(validData[:totalRows], true))
		}
		if physicalRows != validCount {
			return nil, merr.WrapErrServiceInternalMsg(
				"field %s: vector row count (%d) matches neither totalRows (%d) nor valid rows (%d)",
				fieldName, physicalRows, totalRows, validCount)
		}
	}

	if typeutil.IsFixDimVectorType(fieldData.GetType()) {
		return fixedVectorChunks(raw, width, offsets, validData, compacted), nil
	}

	chunks := make([]arrow.Array, len(offsets)-1)
	physical := 0
	for i := range chunks {
		builder := array.NewBinaryBuilder(alloc, arrow.BinaryTypes.Binary)
		builder.Reserve(int(offsets[i+1] - offsets[i]))
		for row := offsets[i]; row < offsets[i+1]; row++ {
			if len(validData) > 0 && !validData[row] {
				builder.AppendNull()
				if compacted {
					continue
				}
			} else {
				builder.Append(rows[physical])
			}
			physical++
		}
		chunks[i] = builder.NewArray()
		builder.Release()
	}
	return chunks, nil
}
