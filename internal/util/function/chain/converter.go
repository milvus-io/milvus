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
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/arrowconv"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// =============================================================================
// Type Conversion
// =============================================================================

// ToArrowType converts Milvus DataType to Arrow DataType.
func ToArrowType(t schemapb.DataType) (arrow.DataType, error) {
	switch t {
	case schemapb.DataType_Bool:
		return arrow.FixedWidthTypes.Boolean, nil
	case schemapb.DataType_Int8:
		return arrow.PrimitiveTypes.Int8, nil
	case schemapb.DataType_Int16:
		return arrow.PrimitiveTypes.Int16, nil
	case schemapb.DataType_Int32:
		return arrow.PrimitiveTypes.Int32, nil
	case schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
		return arrow.PrimitiveTypes.Int64, nil
	case schemapb.DataType_Float:
		return arrow.PrimitiveTypes.Float32, nil
	case schemapb.DataType_Double:
		return arrow.PrimitiveTypes.Float64, nil
	case schemapb.DataType_String, schemapb.DataType_VarChar, schemapb.DataType_Text:
		return arrow.BinaryTypes.String, nil
	case schemapb.DataType_JSON:
		return arrow.BinaryTypes.Binary, nil
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported data type: %s", t.String())
	}
}

// ToMilvusType converts Arrow DataType to Milvus DataType.
func ToMilvusType(t arrow.DataType) (schemapb.DataType, error) {
	switch t.ID() {
	case arrow.BOOL:
		return schemapb.DataType_Bool, nil
	case arrow.INT8:
		return schemapb.DataType_Int8, nil
	case arrow.INT16:
		return schemapb.DataType_Int16, nil
	case arrow.INT32:
		return schemapb.DataType_Int32, nil
	case arrow.INT64:
		return schemapb.DataType_Int64, nil
	case arrow.FLOAT32:
		return schemapb.DataType_Float, nil
	case arrow.FLOAT64:
		return schemapb.DataType_Double, nil
	case arrow.STRING:
		return schemapb.DataType_VarChar, nil
	default:
		return schemapb.DataType_None, merr.WrapErrServiceInternalMsg("unsupported arrow type: %s", t.Name())
	}
}

// =============================================================================
// Generic Import Helpers
// =============================================================================

// batchBuilder is an Arrow builder that supports batch append.
type batchBuilder[T any] interface {
	AppendValues([]T, []bool)
	NewArray() arrow.Array
	Release()
}

// singleBuilder is an Arrow builder that supports single value append.
type singleBuilder[T any] interface {
	Append(T)
	AppendNull()
	NewArray() arrow.Array
	Release()
}

// importChunkedBatch imports data using batch AppendValues.
// Used for types that support AppendValues: Bool, Int32, Int64, Float32, Float64, String.
func importChunkedBatch[T any, B batchBuilder[T]](
	data []T,
	offsets []int64,
	getValidSlice func(int) []bool,
	newBuilder func(memory.Allocator) B,
	alloc memory.Allocator,
) []arrow.Array {
	numChunks := len(offsets) - 1
	chunks := make([]arrow.Array, numChunks)

	for i := range numChunks {
		b := newBuilder(alloc)
		if offsets[i+1] > offsets[i] {
			b.AppendValues(data[offsets[i]:offsets[i+1]], getValidSlice(i))
		}
		chunks[i] = b.NewArray()
		b.Release()
	}
	return chunks
}

// importChunkedConvert imports data with type conversion.
// Used for types that need conversion: Int8, Int16 (from int32 source).
func importChunkedConvert[S, T any, B singleBuilder[T]](
	data []S,
	offsets []int64,
	getValidSlice func(int) []bool,
	newBuilder func(memory.Allocator) B,
	convert func(S) T,
	alloc memory.Allocator,
) []arrow.Array {
	numChunks := len(offsets) - 1
	chunks := make([]arrow.Array, numChunks)

	for i := range numChunks {
		b := newBuilder(alloc)
		valid := getValidSlice(i)
		for j := offsets[i]; j < offsets[i+1]; j++ {
			localIdx := int(j - offsets[i])
			if valid != nil && !valid[localIdx] {
				b.AppendNull()
			} else {
				b.Append(convert(data[j]))
			}
		}
		chunks[i] = b.NewArray()
		b.Release()
	}
	return chunks
}

// =============================================================================
// Generic Export Helpers
// =============================================================================

// valueAccessor is an Arrow array that provides typed value access for export.
type valueAccessor[T any] interface {
	arrow.Array
	Value(int) T
}

// exportChunkedValues extracts all values from a ChunkedArray.
func exportChunkedValues[T any, A valueAccessor[T]](col *arrow.Chunked, colName string) ([]T, error) {
	data := make([]T, 0, col.Len())
	for i := 0; i < len(col.Chunks()); i++ {
		chunk, ok := col.Chunk(i).(A)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("column %s chunk %d type mismatch", colName, i)
		}
		for j := 0; j < chunk.Len(); j++ {
			data = append(data, chunk.Value(j))
		}
	}
	return data, nil
}

// =============================================================================
// Import: Milvus -> DataFrame
// =============================================================================

// ExportPhysicalRows returns the physical locations in final rank order.
func ExportPhysicalRows(df *DataFrame) (PhysicalRows, error) {
	var rows PhysicalRows
	for _, col := range []struct {
		name string
		dest *[]int64
	}{{segmentColumn, &rows.Segments}, {offsetColumn, &rows.Offsets}} {
		column := df.Column(col.name)
		if column == nil {
			return rows, merr.WrapErrServiceInternalMsg("ranked Search is missing column %s", col.name)
		}
		values, err := exportChunkedValues[int64, *array.Int64](column, col.name)
		if err != nil {
			return rows, err
		}
		*col.dest = values
	}
	return rows, nil
}

// FromSearchResultData creates a DataFrame from SearchResultData using
// schema-resolved chain inputs. Each query's results become a separate chunk.
// Ordinary fields are imported directly, while JSON paths are materialized as
// Arrow columns named by their logical inputs. A nil or empty
// plan imports only system and group-by columns.
func FromSearchResultData(
	resultData *schemapb.SearchResultData,
	alloc memory.Allocator,
	plan *DataFrameInputPlan,
) (*DataFrame, error) {
	return FromSearchResultDataWithRows(resultData, alloc, plan, nil)
}

// PhysicalRows contains the per-hit row identity used by Search offset projection.
// These private columns follow row gathers and are excluded from public fields.
type PhysicalRows struct{ Segments, Offsets []int64 }

const (
	segmentColumn = "$search_hit_segment"
	offsetColumn  = "$search_hit_offset"
)

func FromSearchResultDataWithRows(resultData *schemapb.SearchResultData, alloc memory.Allocator, plan *DataFrameInputPlan, rows *PhysicalRows) (*DataFrame, error) {
	if alloc == nil {
		return nil, merr.WrapErrServiceInternal("alloc is nil")
	}

	if resultData == nil {
		return nil, merr.WrapErrServiceInternal("resultData is nil")
	}

	builder := NewDataFrameBuilder()
	defer builder.Release()

	topks := resultData.GetTopks()
	if len(topks) == 0 {
		return builder.Build(), nil
	}

	builder.SetChunkSizes(topks)

	// Calculate offsets for data splitting
	offsets := make([]int64, len(topks)+1)
	totalRows := int64(0)
	for i, topk := range topks {
		offsets[i+1] = offsets[i] + topk
		totalRows += topk
	}

	// Validate data lengths against totalRows to prevent out-of-bounds panics from malformed input.
	if ids := resultData.GetIds(); ids != nil && totalRows > 0 {
		if intIds := ids.GetIntId(); intIds != nil && int64(len(intIds.GetData())) < totalRows {
			return nil, merr.WrapErrServiceInternalMsg("ID data length (%d) is less than totalRows (%d)", len(intIds.GetData()), totalRows)
		}
		if strIds := ids.GetStrId(); strIds != nil && int64(len(strIds.GetData())) < totalRows {
			return nil, merr.WrapErrServiceInternalMsg("ID data length (%d) is less than totalRows (%d)", len(strIds.GetData()), totalRows)
		}
	}
	if scores := resultData.GetScores(); len(scores) > 0 && int64(len(scores)) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg("scores length (%d) is less than totalRows (%d)", len(scores), totalRows)
	}
	if elementIndices := resultData.GetElementIndices(); elementIndices != nil && int64(len(elementIndices.GetData())) < totalRows {
		return nil, merr.WrapErrServiceInternalMsg(
			"element_indices length (%d) is less than totalRows (%d)", len(elementIndices.GetData()), totalRows)
	}

	if rows != nil {
		if int64(len(rows.Segments)) != totalRows || len(rows.Offsets) != len(rows.Segments) {
			return nil, merr.WrapErrServiceInternalMsg("physical row columns do not match Search hits")
		}
		for _, col := range []struct {
			name   string
			values []int64
		}{{segmentColumn, rows.Segments}, {offsetColumn, rows.Offsets}} {
			if err := builder.SetFieldType(col.name, schemapb.DataType_Int64); err != nil {
				return nil, err
			}
			builder.SetFieldNullable(col.name, false)
			chunks := importChunkedBatch(col.values, offsets, func(int) []bool { return nil }, array.NewInt64Builder, alloc)
			if err := builder.AddColumnFromChunks(col.name, chunks); err != nil {
				return nil, err
			}
		}
	}

	// Import ID column ($id)
	// Zero-hit results may carry Ids as a non-nil shell whose IdField oneof is
	// unset (e.g. querynode emptySearchResultData forwarded verbatim by the
	// single-channel reduce fast path); it holds no IDs, so treat it exactly
	// like Ids == nil.
	if ids := resultData.GetIds(); ids.GetIdField() != nil {
		if err := importIDs(builder, ids, offsets, alloc); err != nil {
			return nil, err
		}
	} else if totalRows == 0 {
		// Empty result: create an empty $id column so Merge can process nil IDs
		// and the unset ID oneof emitted by emptySearchResultData.
		if err := importEmptyIDs(builder, offsets, alloc); err != nil {
			return nil, err
		}
	} else if ids != nil {
		// IdField unset but rows present: malformed input.
		return nil, importIDs(builder, ids, offsets, alloc)
	}

	// Import Score column ($score)
	if scores := resultData.GetScores(); len(scores) > 0 {
		if err := importScores(builder, scores, offsets, alloc); err != nil {
			return nil, err
		}
	} else if totalRows == 0 {
		// Empty result: create empty $score column so Merge can process it
		if err := importScores(builder, []float32{}, offsets, alloc); err != nil {
			return nil, err
		}
	}

	// Import element indices as the fixed Int32 system column used by Merge.
	// SearchResultData uses int64 on the wire, while QueryNode element indices
	// originate as int32, so reject malformed out-of-range values explicitly.
	if elementIndices := resultData.GetElementIndices(); elementIndices != nil {
		if err := importElementIndices(builder, elementIndices.GetData(), offsets, alloc); err != nil {
			return nil, err
		}
	}

	// Import planned fields only for non-empty results. Empty-result stubs may
	// carry no FieldData even when the plan has inputs.
	if totalRows > 0 {
		seenFieldIDs := make(map[int64]bool)
		seenFieldNames := make(map[string]bool)
		if plan != nil && len(plan.Inputs) > 0 {
			if err := importPlannedFieldData(
				builder, resultData.GetFieldsData(), plan, offsets, alloc, seenFieldIDs, seenFieldNames,
			); err != nil {
				return nil, err
			}
		}

		// Import plural GroupByFieldValues (unified reducer output).
		for _, gbv := range resultData.GetGroupByFieldValues() {
			if gbv == nil || !shouldImportGroupByField(gbv, seenFieldIDs, seenFieldNames) {
				continue
			}
			if err := importGroupByFieldData(builder, gbv, offsets, alloc); err != nil {
				return nil, err
			}
			markGroupByFieldSeen(gbv, seenFieldIDs, seenFieldNames)
		}

		// Singular fallback for legacy-wire inputs that still carry the
		// group-by column on the deprecated GroupByFieldValue channel.
		if gbv := resultData.GetGroupByFieldValue(); gbv != nil && shouldImportGroupByField(gbv, seenFieldIDs, seenFieldNames) {
			if err := importGroupByFieldData(builder, gbv, offsets, alloc); err != nil {
				return nil, err
			}
		}
	} else if plan != nil && len(plan.Inputs) > 0 {
		if err := materializeEmptyPlannedColumns(builder, plan, len(topks), alloc); err != nil {
			return nil, err
		}
	}

	df := builder.Build()
	if plan != nil {
		for _, input := range plan.Inputs {
			if err := ValidateMaterializedInput(df, input); err != nil {
				df.Release()
				return nil, err
			}
		}
	}
	return df, nil
}

// importEmptyIDs creates empty $id columns (Int64 type) for empty results.
func importEmptyIDs(builder *DataFrameBuilder, offsets []int64, alloc memory.Allocator) error {
	if err := builder.SetFieldType(types.IDFieldName, schemapb.DataType_Int64); err != nil {
		return err
	}
	noValidSlice := func(int) []bool { return nil }
	chunks := importChunkedBatch([]int64{}, offsets, noValidSlice, array.NewInt64Builder, alloc)
	builder.SetFieldNullable(types.IDFieldName, false)
	return builder.AddColumnFromChunks(types.IDFieldName, chunks)
}

// importIDs imports IDs into the DataFrame via builder.
func importIDs(builder *DataFrameBuilder, ids *schemapb.IDs, offsets []int64, alloc memory.Allocator) error {
	noValidSlice := func(int) []bool { return nil }

	var chunks []arrow.Array
	switch ids.IdField.(type) {
	case *schemapb.IDs_IntId:
		if err := builder.SetFieldType(types.IDFieldName, schemapb.DataType_Int64); err != nil {
			return err
		}
		data := ids.GetIntId().GetData()
		chunks = importChunkedBatch(data, offsets, noValidSlice, array.NewInt64Builder, alloc)

	case *schemapb.IDs_StrId:
		if err := builder.SetFieldType(types.IDFieldName, schemapb.DataType_VarChar); err != nil {
			return err
		}
		data := ids.GetStrId().GetData()
		chunks = importChunkedBatch(data, offsets, noValidSlice, array.NewStringBuilder, alloc)

	default:
		return merr.WrapErrServiceInternal("unsupported ID type")
	}

	builder.SetFieldNullable(types.IDFieldName, false)
	return builder.AddColumnFromChunks(types.IDFieldName, chunks)
}

// importScores imports scores into the DataFrame via builder.
func importScores(builder *DataFrameBuilder, scores []float32, offsets []int64, alloc memory.Allocator) error {
	if err := builder.SetFieldType(types.ScoreFieldName, schemapb.DataType_Float); err != nil {
		return err
	}
	noValidSlice := func(int) []bool { return nil }
	chunks := importChunkedBatch(scores, offsets, noValidSlice, array.NewFloat32Builder, alloc)

	builder.SetFieldNullable(types.ScoreFieldName, false)
	return builder.AddColumnFromChunks(types.ScoreFieldName, chunks)
}

func importElementIndices(builder *DataFrameBuilder, values []int64, offsets []int64, alloc memory.Allocator) error {
	if err := builder.SetFieldType(types.ElementIndicesFieldName, schemapb.DataType_Int32); err != nil {
		return err
	}
	indices := make([]int32, len(values))
	for i, value := range values {
		if value < math.MinInt32 || value > math.MaxInt32 {
			return merr.WrapErrServiceInternalMsg("element_indices[%d] value %d is out of Int32 range", i, value)
		}
		indices[i] = int32(value)
	}

	noValidSlice := func(int) []bool { return nil }
	chunks := importChunkedBatch(indices, offsets, noValidSlice, array.NewInt32Builder, alloc)
	builder.SetFieldNullable(types.ElementIndicesFieldName, false)
	return builder.AddColumnFromChunks(types.ElementIndicesFieldName, chunks)
}

func shouldImportGroupByField(fieldData *schemapb.FieldData, seenFieldIDs map[int64]bool, seenFieldNames map[string]bool) bool {
	fieldID := fieldData.GetFieldId()
	fieldName := groupByFieldColumnName(fieldData)
	if fieldID <= 0 && fieldName == "" {
		return false
	}
	if fieldID > 0 && seenFieldIDs[fieldID] {
		return false
	}
	if fieldName != "" && seenFieldNames[fieldName] {
		return false
	}
	return true
}

func markGroupByFieldSeen(fieldData *schemapb.FieldData, seenFieldIDs map[int64]bool, seenFieldNames map[string]bool) {
	if fieldID := fieldData.GetFieldId(); fieldID > 0 {
		seenFieldIDs[fieldID] = true
	}
	if fieldName := groupByFieldColumnName(fieldData); fieldName != "" {
		seenFieldNames[fieldName] = true
	}
}

func groupByFieldColumnName(fieldData *schemapb.FieldData) string {
	if fieldName := fieldData.GetFieldName(); fieldName != "" {
		return fieldName
	}
	if fieldID := fieldData.GetFieldId(); fieldID > 0 {
		return "$group_by_" + strconv.FormatInt(fieldID, 10)
	}
	return ""
}

func importGroupByFieldData(builder *DataFrameBuilder, fieldData *schemapb.FieldData, offsets []int64, alloc memory.Allocator) error {
	return importFieldDataWithName(builder, fieldData, groupByFieldColumnName(fieldData), offsets, alloc)
}

// importFieldData imports a FieldData into the DataFrame via builder.
func importFieldData(builder *DataFrameBuilder, fieldData *schemapb.FieldData, offsets []int64, alloc memory.Allocator) error {
	return importFieldDataWithName(builder, fieldData, fieldData.GetFieldName(), offsets, alloc)
}

func importFieldDataWithName(builder *DataFrameBuilder, fieldData *schemapb.FieldData, fieldName string, offsets []int64, alloc memory.Allocator) error {
	if fieldName == "" {
		return merr.WrapErrServiceInternalMsg("importFieldData: field_name is empty for field_id %d", fieldData.GetFieldId())
	}

	totalRows := offsets[len(offsets)-1]

	validData := typeutil.GetFieldDataValidData(fieldData)
	nullable := len(validData) > 0
	if nullable && int64(len(validData)) < totalRows {
		return merr.WrapErrServiceInternalMsg("field %s: validData length (%d) is less than totalRows (%d)", fieldName, len(validData), totalRows)
	}

	getValidSlice := func(chunkIdx int) []bool {
		if !nullable {
			return nil
		}
		return validData[offsets[chunkIdx]:offsets[chunkIdx+1]]
	}

	// validateLen checks that the extracted data slice has enough elements for totalRows.
	validateLen := func(dataLen int) error {
		if int64(dataLen) < totalRows {
			return merr.WrapErrServiceInternalMsg("field %s: data length (%d) is less than totalRows (%d)", fieldName, dataLen, totalRows)
		}
		return nil
	}

	var chunks []arrow.Array

	switch fieldData.GetType() {
	case schemapb.DataType_Bool:
		data, err := getScalarBoolData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, array.NewBooleanBuilder, alloc)

	case schemapb.DataType_Int8:
		data, err := getScalarIntData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedConvert(data, offsets, getValidSlice, array.NewInt8Builder,
			func(v int32) int8 { return int8(v) }, alloc)

	case schemapb.DataType_Int16:
		data, err := getScalarIntData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedConvert(data, offsets, getValidSlice, array.NewInt16Builder,
			func(v int32) int16 { return int16(v) }, alloc)

	case schemapb.DataType_Int32:
		data, err := getScalarIntData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, array.NewInt32Builder, alloc)

	case schemapb.DataType_Int64:
		data, err := getScalarLongData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, array.NewInt64Builder, alloc)

	case schemapb.DataType_Timestamptz:
		data, err := getScalarTimestamptzData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, array.NewInt64Builder, alloc)

	case schemapb.DataType_Float:
		data, err := getScalarFloatData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, array.NewFloat32Builder, alloc)

	case schemapb.DataType_Double:
		data, err := getScalarDoubleData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, array.NewFloat64Builder, alloc)

	case schemapb.DataType_String, schemapb.DataType_VarChar, schemapb.DataType_Text:
		data, err := getScalarStringData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, array.NewStringBuilder, alloc)

	case schemapb.DataType_JSON:
		data, err := getScalarJSONData(fieldData, fieldName)
		if err != nil {
			return err
		}
		if err := validateLen(len(data)); err != nil {
			return err
		}
		chunks = importChunkedBatch(data, offsets, getValidSlice, func(alloc memory.Allocator) *array.BinaryBuilder {
			return array.NewBinaryBuilder(alloc, arrow.BinaryTypes.Binary)
		}, alloc)

	default:
		return merr.WrapErrServiceInternalMsg("unsupported field type: %s", fieldData.GetType().String())
	}

	builder.SetFieldSchema(fieldName, &schemapb.FieldSchema{
		Name: fieldName, FieldID: fieldData.GetFieldId(), DataType: fieldData.GetType(), Nullable: nullable,
	})
	return builder.AddColumnFromChunks(fieldName, chunks)
}

// =============================================================================
// Scalar Data Accessors (nil-safe)
// =============================================================================

func getScalarBoolData(fieldData *schemapb.FieldData, fieldName string) ([]bool, error) {
	scalars := fieldData.GetScalars()
	if scalars == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: scalars is nil", fieldName)
	}
	boolData := scalars.GetBoolData()
	if boolData == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: bool data is nil", fieldName)
	}
	return boolData.GetData(), nil
}

func getScalarIntData(fieldData *schemapb.FieldData, fieldName string) ([]int32, error) {
	scalars := fieldData.GetScalars()
	if scalars == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: scalars is nil", fieldName)
	}
	intData := scalars.GetIntData()
	if intData == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: int data is nil", fieldName)
	}
	return intData.GetData(), nil
}

func getScalarLongData(fieldData *schemapb.FieldData, fieldName string) ([]int64, error) {
	scalars := fieldData.GetScalars()
	if scalars == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: scalars is nil", fieldName)
	}
	longData := scalars.GetLongData()
	if longData == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: long data is nil", fieldName)
	}
	return longData.GetData(), nil
}

func getScalarTimestamptzData(fieldData *schemapb.FieldData, fieldName string) ([]int64, error) {
	scalars := fieldData.GetScalars()
	if scalars == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: scalars is nil", fieldName)
	}
	timestamptzData := scalars.GetTimestamptzData()
	if timestamptzData == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: timestamptz data is nil", fieldName)
	}
	return timestamptzData.GetData(), nil
}

func getScalarFloatData(fieldData *schemapb.FieldData, fieldName string) ([]float32, error) {
	scalars := fieldData.GetScalars()
	if scalars == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: scalars is nil", fieldName)
	}
	floatData := scalars.GetFloatData()
	if floatData == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: float data is nil", fieldName)
	}
	return floatData.GetData(), nil
}

func getScalarDoubleData(fieldData *schemapb.FieldData, fieldName string) ([]float64, error) {
	scalars := fieldData.GetScalars()
	if scalars == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: scalars is nil", fieldName)
	}
	doubleData := scalars.GetDoubleData()
	if doubleData == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: double data is nil", fieldName)
	}
	return doubleData.GetData(), nil
}

func getScalarStringData(fieldData *schemapb.FieldData, fieldName string) ([]string, error) {
	scalars := fieldData.GetScalars()
	if scalars == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: scalars is nil", fieldName)
	}
	stringData := scalars.GetStringData()
	if stringData == nil {
		return nil, merr.WrapErrServiceInternalMsg("field %s: string data is nil", fieldName)
	}
	return stringData.GetData(), nil
}

// =============================================================================
// Export: DataFrame -> Milvus
// =============================================================================

// ExportOptions configures how DataFrame is exported to SearchResultData.
type ExportOptions struct {
	// GroupByField specifies which column should be exported as GroupByFieldValue
	// instead of being included in FieldsData. Empty means no group-by column.
	GroupByField string
	// GroupByFields specifies columns to export as GroupByFieldValues instead
	// of FieldsData. It supersedes GroupByField when non-empty.
	GroupByFields []string
	// SkipColumns lists additional column names to omit from FieldsData.
	SkipColumns []string
}

// ToSearchResultData exports the DataFrame to SearchResultData.
func ToSearchResultData(df *DataFrame) (*schemapb.SearchResultData, error) {
	return ToSearchResultDataWithOptions(df, nil)
}

// ToSearchResultDataWithOptions exports the DataFrame to SearchResultData with options.
// String IDs borrow the Arrow buffers; callers must keep native buffers alive
// until consumption completes, or use Go-backed buffers whose lifetime is kept
// by the returned strings. Exported field payloads are independently owned.
func ToSearchResultDataWithOptions(df *DataFrame, opts *ExportOptions) (*schemapb.SearchResultData, error) {
	result := &schemapb.SearchResultData{
		NumQueries: int64(df.NumChunks()),
		TopK:       maxChunkSize(df),
		Topks:      df.ChunkSizes(),
		FieldsData: make([]*schemapb.FieldData, 0),
		Scores:     []float32{},
		Ids:        &schemapb.IDs{},
	}

	// Export ID
	if df.HasColumn(types.IDFieldName) {
		ids, err := exportIDs(df, false)
		if err != nil {
			return nil, err
		}
		result.Ids = ids
	}

	// Export Score
	if df.HasColumn(types.ScoreFieldName) {
		scores, err := exportScores(df)
		if err != nil {
			return nil, err
		}
		result.Scores = scores
	}

	// Export the fixed element-index system column through its dedicated wire
	// field instead of leaking it into schema FieldsData.
	if df.HasColumn(types.ElementIndicesFieldName) {
		elementIndices, err := exportElementIndices(df)
		if err != nil {
			return nil, err
		}
		result.ElementIndices = elementIndices
	}

	// Determine which columns to skip or export specially
	groupBySet := map[string]struct{}{}
	var skipSet map[string]struct{}
	if opts != nil {
		if len(opts.GroupByFields) > 0 {
			for _, name := range opts.GroupByFields {
				groupBySet[name] = struct{}{}
			}
		} else if opts.GroupByField != "" {
			groupBySet[opts.GroupByField] = struct{}{}
		}
		if len(opts.SkipColumns) > 0 {
			skipSet = make(map[string]struct{}, len(opts.SkipColumns))
			for _, name := range opts.SkipColumns {
				skipSet[name] = struct{}{}
			}
		}
	}

	// Export other fields
	for _, name := range df.ColumnNames() {
		if name == types.IDFieldName || name == types.ScoreFieldName ||
			name == types.ElementIndicesFieldName || name == GroupScoreFieldName || name == segmentColumn || name == offsetColumn {
			continue
		}
		if _, ok := skipSet[name]; ok {
			continue
		}

		fieldData, err := exportFieldData(df, name)
		if err != nil {
			return nil, err
		}
		omitAllValidScalarMask(fieldData)
		if _, ok := groupBySet[name]; ok {
			result.GroupByFieldValues = append(result.GroupByFieldValues, fieldData)
		} else {
			result.FieldsData = append(result.FieldsData, fieldData)
		}
	}

	return result, nil
}

// exportIDs exports IDs from the DataFrame.
// When copyStrings is false, string IDs borrow their backing buffers. Callers
// must ensure those buffers remain valid until the exported IDs are consumed.
func exportIDs(df *DataFrame, copyStrings bool) (*schemapb.IDs, error) {
	col := df.Column(types.IDFieldName)
	if col == nil {
		return nil, merr.WrapErrServiceInternalMsg("exportIDs: column %s not found", types.IDFieldName)
	}
	dataType, _ := df.FieldType(types.IDFieldName)

	switch dataType {
	case schemapb.DataType_Int64:
		data, err := exportChunkedValues[int64, *array.Int64](col, types.IDFieldName)
		if err != nil {
			return nil, merr.WrapErrServiceInternalMsg("exportIDs: %v", err)
		}
		return &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: data},
			},
		}, nil

	case schemapb.DataType_VarChar, schemapb.DataType_String:
		data, err := exportChunkedValues[string, *array.String](col, types.IDFieldName)
		if err != nil {
			return nil, merr.WrapErrServiceInternalMsg("exportIDs: %v", err)
		}
		if copyStrings {
			for i := range data {
				data[i] = strings.Clone(data[i])
			}
		}
		return &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{Data: data},
			},
		}, nil

	default:
		return nil, merr.WrapErrServiceInternalMsg("exportIDs: unsupported ID type: %s", dataType.String())
	}
}

// exportScores exports scores from the DataFrame.
func exportScores(df *DataFrame) ([]float32, error) {
	col := df.Column(types.ScoreFieldName)
	if col == nil {
		return nil, merr.WrapErrServiceInternalMsg("exportScores: column %s not found", types.ScoreFieldName)
	}

	if col.DataType().ID() != arrow.FLOAT32 {
		return nil, merr.WrapErrFunctionFailedMsg("exportScores: $score type mismatch: expected Float32, got %s", col.DataType())
	}
	data := make([]float32, 0, col.Len())
	for chunkIdx, chunk := range col.Chunks() {
		if err := ValidateScoreChunk(chunk, chunkIdx); err != nil {
			return nil, merr.Wrap(err, "exportScores")
		}
		data = append(data, chunk.(*array.Float32).Float32Values()...)
	}
	return data, nil
}

// ValidateScoreChunk requires Float32, non-null, finite scores at a stage
// boundary. chunkIdx identifies the original query chunk for error reporting.
// Intermediate function-chain columns may still contain invalid scores.
func ValidateScoreChunk(chunk arrow.Array, chunkIdx int) error {
	scores, ok := chunk.(*array.Float32)
	if !ok {
		return merr.WrapErrFunctionFailedMsg("$score type mismatch: expected Float32, got %s", chunk.DataType())
	}
	for rowIdx, score := range scores.Float32Values() {
		if scores.IsNull(rowIdx) {
			return merr.WrapErrFunctionFailedMsg("$score contains null in chunk %d at row %d", chunkIdx, rowIdx)
		}
		if math.IsNaN(float64(score)) || math.IsInf(float64(score), 0) {
			return merr.WrapErrFunctionFailedMsg("$score contains non-finite value %v in chunk %d at row %d", score, chunkIdx, rowIdx)
		}
	}
	return nil
}

func exportElementIndices(df *DataFrame) (*schemapb.LongArray, error) {
	col := df.Column(types.ElementIndicesFieldName)
	if col == nil {
		return nil, merr.WrapErrServiceInternalMsg("exportElementIndices: column %s not found", types.ElementIndicesFieldName)
	}

	data, err := exportChunkedValues[int32, *array.Int32](col, types.ElementIndicesFieldName)
	if err != nil {
		return nil, merr.Wrap(err, "exportElementIndices")
	}
	values := make([]int64, len(data))
	for i, value := range data {
		values[i] = int64(value)
	}
	return &schemapb.LongArray{Data: values}, nil
}

// exportFieldData is the common Search/Query column exporter. All type and
// collection-origin information comes from the DataFrame, populated when its
// columns are imported/materialized and preserved by selection and merging.
func exportFieldData(df *DataFrame, name string) (*schemapb.FieldData, error) {
	col := df.Column(name)
	if col == nil {
		return nil, merr.WrapErrServiceInternalMsg("exportFieldData: column %s not found", name)
	}
	meta, exists := df.fieldMetadata[name]
	if !exists {
		return nil, merr.WrapErrServiceInternalMsg("missing column metadata for %s", name)
	}
	switch meta.origin {
	case columnDeclared:
		return arrowconv.ArrowChunkedColumnToFieldData(col, meta.field)
	case columnComputed:
		return exportComputedFieldData(df, name, col)
	default:
		return nil, merr.WrapErrServiceInternalMsg("invalid column origin for %s", name)
	}
}

// exportComputedFieldData exports a computed column without a collection ID.
// Outputs retain their declared/inferred Milvus type and nullability, including nullable
// Search expression outputs.
func exportComputedFieldData(df *DataFrame, name string, col *arrow.Chunked) (*schemapb.FieldData, error) {
	dataType, ok := df.FieldType(name)
	if !ok || dataType == schemapb.DataType_None {
		var err error
		dataType, err = ToMilvusType(col.DataType())
		if err != nil {
			return nil, err
		}
	}
	nullable := df.FieldNullable(name)
	if !nullable && col.NullN() != 0 {
		return nil, merr.WrapErrServiceInternalMsg("null non-nullable computed column %s", name)
	}
	return arrowconv.ArrowChunkedColumnToFieldData(col, &schemapb.FieldSchema{
		Name: name, DataType: dataType, Nullable: nullable,
	})
}

// omitAllValidScalarMask preserves Search's response convention. Conversion
// itself always emits the same payload/validity for Search and Query.
func omitAllValidScalarMask(field *schemapb.FieldData) {
	switch field.Type {
	case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32,
		schemapb.DataType_Int64, schemapb.DataType_Timestamptz, schemapb.DataType_Float, schemapb.DataType_Double,
		schemapb.DataType_String, schemapb.DataType_VarChar, schemapb.DataType_Text, schemapb.DataType_Geometry:
		for _, valid := range typeutil.GetFieldDataValidData(field) {
			if !valid {
				return
			}
		}
		typeutil.SetFieldDataValidData(field, nil)
	}
}

// maxChunkSize returns the maximum chunk size in the DataFrame.
func maxChunkSize(df *DataFrame) int64 {
	var maxSize int64
	for _, size := range df.ChunkSizes() {
		if size > maxSize {
			maxSize = size
		}
	}
	return maxSize
}

// =============================================================================
// Retrieve Export
// =============================================================================

// ToRetrieveResults exports every column of the final materialized DataFrame.
// Collection fields are identified by their saved DataFrame definitions; other
// non-system columns are computed results. System identities and query element indices use their dedicated wire representation.
// Callers must prune intermediate columns and reject
// computed names that collide with collection fields before export. Zero-row
// frames must retain typed $id, $timestamp and all projected output columns.
// All payloads are Go-owned and remain valid after the DataFrame is released.
// Scanning statistics belong to the caller, not to the DataFrame converter.
func ToRetrieveResults(df *DataFrame) (*segcorepb.RetrieveResults, error) {
	if df == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing retrieve DataFrame")
	}
	result := &segcorepb.RetrieveResults{}
	ids, err := exportIDs(df, true)
	if err != nil {
		return nil, err
	}
	result.Ids = ids
	if col := df.Column(types.QueryElementIndicesFieldName); col != nil {
		if !arrow.TypeEqual(col.DataType(), arrow.ListOf(arrow.PrimitiveTypes.Int32)) || int64(col.Len()) != df.NumRows() {
			return nil, merr.WrapErrServiceInternalMsg("invalid query element indices column")
		}
		result.ElementLevel = true
		for _, chunk := range col.Chunks() {
			lists := chunk.(*array.List)
			values := lists.ListValues().(*array.Int32)
			for i := 0; i < lists.Len(); i++ {
				start, end := lists.ValueOffsets(i)
				result.ElementIndices = append(result.ElementIndices, &segcorepb.ElementIndices{
					Indices: append([]int32(nil), values.Int32Values()[start:end]...),
				})
			}
		}
	}
	for _, name := range df.ColumnNames() {
		if IsFunctionChainSystemName(name) {
			continue
		}
		field, err := exportFieldData(df, name)
		if err != nil {
			return nil, err
		}
		if !df.IsComputedColumn(name) {
			result.FieldsData = append(result.FieldsData, field)
		} else {
			result.ComputedResults = append(result.ComputedResults, field)
		}
	}
	// The Query wire contract carries row timestamps in FieldsData, not in a
	// dedicated field. Only the chain system name is meaningful inside the DF.
	col := df.Column(types.TimestampFieldName)
	if col == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing retrieve timestamp column")
	}
	for _, chunk := range col.Chunks() {
		if chunk.NullN() != 0 {
			return nil, merr.WrapErrServiceInternalMsg("null retrieve timestamp")
		}
	}
	timestamps, err := exportChunkedValues[int64, *array.Int64](col, types.TimestampFieldName)
	if err != nil {
		return nil, err
	}
	result.FieldsData = append(result.FieldsData, &schemapb.FieldData{
		FieldId: common.TimeStampField,
		Type:    schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: timestamps}},
		}},
	})
	return result, nil
}

// FromRetrieveResults imports the resolved inputs and row identities for one
// final Query page. The caller must complete field metadata before conversion.
func FromRetrieveResults(result *internalpb.RetrieveResults, alloc memory.Allocator, repr *ChainRepr, proj RetrieveProjection) (*DataFrame, error) {
	if alloc == nil || result == nil {
		return nil, merr.WrapErrServiceInternalMsg("retrieve conversion requires result and allocator")
	}
	ids := result.GetIds()
	if ids.GetIdField() == nil && len(result.GetFieldsData()) > 0 {
		return nil, merr.WrapErrServiceInternalMsg("retrieve result has fields but no IDs")
	}
	byName, err := indexRetrieveColumns(result)
	if err != nil {
		return nil, err
	}

	rows := typeutil.GetSizeOfIDs(ids)
	builder := NewDataFrameBuilder().SetChunkSizes([]int64{int64(rows)})
	defer builder.Release()
	offsets := []int64{0, int64(rows)}
	if err := importRetrieveRowIdentity(builder, ids, offsets, alloc); err != nil {
		return nil, err
	}
	if repr == nil {
		return builder.Build(), nil
	}

	metaField := byName[common.MetaFieldName].field
	hasMeta := proj.HasDynamic && metaField.GetType() == schemapb.DataType_JSON
	fullMeta := hasMeta && len(proj.DynamicFields) == 0 && rows > 0
	var outputCollisionKeys []string
	if rows > 0 {
		for _, name := range repr.OutputColumns {
			if src, found := byName[name]; found {
				if src.computed {
					return nil, merr.WrapErrParameterInvalidMsg("PostProcess output %q conflicts with a returned computed column", name)
				}
				return nil, merr.WrapErrParameterInvalidMsg("PostProcess output %q conflicts with a returned field", name)
			}
			if slices.Contains(proj.DynamicFields, name) {
				return nil, merr.WrapErrParameterInvalidMsg("PostProcess output %q conflicts with a projected dynamic key", name)
			}
		}
		if fullMeta {
			outputCollisionKeys = repr.OutputColumns
		}
	}
	bindings, bindingErr := bindRetrieveInputs(repr.Info, proj, byName, rows, hasMeta, fullMeta)
	// A full-$meta output collision takes precedence over an input binding error.
	if err := bindings.projectRetrieveMeta(builder, metaField, outputCollisionKeys, bindingErr, offsets, alloc); err != nil {
		return nil, err
	}
	for _, name := range bindings.directInputs {
		if err := importRetrieveInput(builder, byName[name], repr.Info.InputHints[name], offsets, alloc); err != nil {
			return nil, err
		}
	}
	for _, field := range bindings.jsonRoots {
		if field == metaField {
			continue
		}
		if err := projectJSONFieldData(builder, field, bindings.paths[field], offsets, alloc, nil); err != nil {
			return nil, err
		}
	}
	return builder.Build(), nil
}

func importRetrieveRowIdentity(builder *DataFrameBuilder, ids *schemapb.IDs, offsets []int64, alloc memory.Allocator) error {
	rows := typeutil.GetSizeOfIDs(ids)
	if rows == 0 {
		return nil
	}
	if err := importIDs(builder, ids, offsets, alloc); err != nil {
		return err
	}
	if err := builder.SetFieldType(types.SourceRowFieldName, schemapb.DataType_Int64); err != nil {
		return err
	}
	builder.SetFieldNullable(types.SourceRowFieldName, false)
	rowBuilder := array.NewInt64Builder(alloc)
	defer rowBuilder.Release()
	rowBuilder.Reserve(rows)
	for i := range rows {
		rowBuilder.Append(int64(i))
	}
	return builder.AddColumnFromChunks(types.SourceRowFieldName, []arrow.Array{rowBuilder.NewArray()})
}

type retrieveInputBindings struct {
	directInputs []string
	jsonRoots    []*schemapb.FieldData
	paths        map[*schemapb.FieldData][]ResolvedChainInput
}

func bindRetrieveInputs(
	info ChainReprInfo,
	proj RetrieveProjection,
	byName map[string]retrieveColumn,
	rows int,
	hasMeta, fullMeta bool,
) (*retrieveInputBindings, error) {
	metaField := byName[common.MetaFieldName].field
	bindings := &retrieveInputBindings{
		paths: make(map[*schemapb.FieldData][]ResolvedChainInput),
	}
	addPath := func(field *schemapb.FieldData, input ResolvedChainInput) {
		if _, exists := bindings.paths[field]; !exists {
			bindings.jsonRoots = append(bindings.jsonRoots, field)
		}
		bindings.paths[field] = append(bindings.paths[field], input)
	}
	for _, name := range info.RequiredInputs {
		if name == types.IDFieldName {
			continue
		}
		root, _, nested := strings.Cut(name, "[")
		if nested {
			root = strings.TrimSpace(root)
		}
		hint := info.InputHints[name]
		src, found := byName[root]
		if src.ambiguous {
			return bindings, merr.WrapErrParameterInvalidMsg("input %q is ambiguous in query results", name)
		}
		if nested {
			if !found {
				if rows == 0 {
					continue
				}
				return bindings, merr.WrapErrParameterInvalidMsg("input %q is absent from query results", name)
			}
			if src.field.GetType() != schemapb.DataType_JSON {
				return bindings, merr.WrapErrParameterInvalidMsg("input %q requires a JSON source", name)
			}
			nestedPath, cached := info.ParsedJSONPaths[name]
			if !cached {
				input, err := retrieveJSONPath(name, hint)
				if err != nil {
					return bindings, err
				}
				nestedPath = input.NestedPath
			}
			if root == common.MetaFieldName && !proj.allowsDynamicKey(nestedPath[0]) {
				return bindings, merr.WrapErrParameterInvalidMsg("input %q is outside the dynamic field projection", name)
			}
			addPath(src.field, ResolvedChainInput{
				LogicalName: name, SourceFieldID: src.field.GetFieldId(), FieldName: root,
				DataType: schemapb.DataType_JSON, NestedPath: nestedPath, DataTypeHint: hint,
			})
			continue
		}
		if name == common.MetaFieldName {
			return bindings, merr.WrapErrParameterInvalidMsg("complete JSON root input %q is not supported; specify a JSON path", name)
		}
		explicitAlias := hasMeta && slices.Contains(proj.DynamicFields, name)
		if found && explicitAlias {
			return bindings, merr.WrapErrParameterInvalidMsg("input %q is ambiguous in query results", name)
		}
		// With full $meta, returned columns take precedence over dynamic keys.
		// Resolve aliases from the projection even if every row lacks the key.
		switch {
		case found:
			bindings.directInputs = append(bindings.directInputs, name)
		case explicitAlias || fullMeta:
			path := []string{name}
			if err := validateResolvedInputHint(schemapb.DataType_JSON, path, hint); err != nil {
				return bindings, merr.Wrapf(err, "input %q", name)
			}
			addPath(metaField, ResolvedChainInput{
				LogicalName: name, SourceFieldID: metaField.GetFieldId(), FieldName: common.MetaFieldName,
				DataType: schemapb.DataType_JSON, NestedPath: path, DataTypeHint: hint,
			})
		case rows > 0:
			return bindings, merr.WrapErrParameterInvalidMsg("input %q is absent from query results", name)
		}
	}
	return bindings, nil
}

func (bindings *retrieveInputBindings) projectRetrieveMeta(
	builder *DataFrameBuilder,
	metaField *schemapb.FieldData,
	outputCollisionKeys []string,
	bindingErr error,
	offsets []int64,
	alloc memory.Allocator,
) error {
	if bindingErr != nil && len(outputCollisionKeys) == 0 {
		return bindingErr
	}

	if len(outputCollisionKeys) > 0 || len(bindings.paths[metaField]) > 0 {
		metaPaths := bindings.paths[metaField]
		if bindingErr != nil {
			metaPaths = nil
		}
		inspect := func(document any) error {
			object, ok := document.(map[string]any)
			if !ok {
				return nil
			}
			for _, name := range outputCollisionKeys {
				if _, exists := object[name]; exists {
					return merr.WrapErrParameterInvalidMsg("PostProcess output %q conflicts with a returned dynamic key", name)
				}
			}
			return nil
		}
		if err := projectJSONFieldData(builder, metaField, metaPaths, offsets, alloc, inspect); err != nil {
			return err
		}
	}
	return bindingErr
}

type retrieveColumn struct {
	field     *schemapb.FieldData
	computed  bool
	ambiguous bool
}

func indexRetrieveColumns(result *internalpb.RetrieveResults) (map[string]retrieveColumn, error) {
	byName := make(map[string]retrieveColumn)
	for _, computed := range []bool{false, true} {
		fields := result.GetFieldsData()
		if computed {
			fields = result.GetComputedResults()
		}
		for _, fd := range fields {
			name := fd.GetFieldName()
			if computed && (name == "" || IsFunctionChainSystemName(name) || name == common.MetaFieldName) {
				return nil, merr.WrapErrServiceInternalMsg("invalid computed column name %q", name)
			}
			previous, duplicate := byName[name]
			if duplicate && previous.computed == computed {
				return nil, merr.WrapErrServiceInternalMsg("duplicate returned column %q", name)
			}
			byName[name] = retrieveColumn{field: fd, computed: computed, ambiguous: duplicate}
		}
	}
	return byName, nil
}

func importRetrieveInput(builder *DataFrameBuilder, src retrieveColumn, hint schemapb.DataType, offsets []int64, alloc memory.Allocator) error {
	field := src.field
	name, fieldType := field.GetFieldName(), field.GetType()
	arrowType, err := ToArrowType(fieldType)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("input %q has unsupported field type %s", name, fieldType.String())
	}
	if fieldType == schemapb.DataType_JSON && src.computed {
		if hint != schemapb.DataType_None && hint != schemapb.DataType_JSON {
			return merr.WrapErrParameterInvalidMsg("input %q has incompatible data type hint %s for JSON", name, hint.String())
		}
	} else if err := validateResolvedInputHint(fieldType, nil, hint); err != nil {
		return merr.Wrapf(err, "input %q", name)
	}
	if err := importFieldData(builder, field, offsets, alloc); err != nil {
		return merr.Wrap(err, "import retrieve input")
	}
	if !src.computed {
		return nil
	}
	return builder.SetComputedField(arrow.Field{
		Name: name, Type: arrowType,
		Nullable: len(typeutil.GetFieldDataValidData(field)) > 0,
		Metadata: arrow.NewMetadata([]string{ArrowDataTypeMetadataKey}, []string{strconv.Itoa(int(fieldType))}),
	})
}

// ExtractSourceRowIndices maps a post-processed page back to its original rows.
func ExtractSourceRowIndices(df *DataFrame, originalRows int) ([]int, bool, error) {
	if err := validateFrameLayout(df); err != nil {
		return nil, false, err
	}
	if df.NumChunks() != 1 {
		return nil, false, merr.WrapErrServiceInternalMsg("post-processed page must have one chunk")
	}
	col := df.Column(types.SourceRowFieldName)
	if col == nil {
		return nil, false, merr.WrapErrServiceInternalMsg("post-processed page is missing source row indices")
	}
	rows, ok := col.Chunk(0).(*array.Int64)
	if !ok || rows.NullN() != 0 {
		return nil, false, merr.WrapErrServiceInternalMsg("source row indices must be non-null Int64")
	}
	indices := make([]int, rows.Len())
	isIdentity := len(indices) == originalRows
	for i, row := range rows.Int64Values() {
		if row < 0 || row >= int64(originalRows) {
			return nil, false, merr.WrapErrServiceInternalMsg("source row index %d out of bounds for %d rows", row, originalRows)
		}
		indices[i] = int(row)
		isIdentity = isIdentity && indices[i] == i
	}
	return indices, isIdentity, nil
}

// ExportComputedColumns exports only the requested computed columns, in order.
// All returned payloads are Go-owned and survive DataFrame.Release.
func ExportComputedColumns(df *DataFrame, outputColumns []string) ([]*schemapb.FieldData, error) {
	if err := validateFrameLayout(df); err != nil {
		return nil, err
	}
	fields := make([]*schemapb.FieldData, 0, len(outputColumns))
	for _, name := range outputColumns {
		col := df.Column(name)
		if col == nil || IsFunctionChainSystemName(name) || !df.IsComputedColumn(name) {
			return nil, merr.WrapErrServiceInternalMsg("missing or non-computed export column %q", name)
		}
		fd, err := exportComputedFieldData(df, name, col)
		if err != nil {
			return nil, merr.Wrapf(err, "export computed column %q", name)
		}
		fields = append(fields, fd)
	}
	return fields, nil
}
