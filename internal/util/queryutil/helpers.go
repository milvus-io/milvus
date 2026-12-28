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

// The merge/slice helpers in this file consume RetrieveResults produced by
// segcore (and merged across query nodes), never raw user input, so every
// data-shape assertion below classifies as ServiceInternal: a violation means
// a segcore/Milvus bug, and must not be attributed to the user (cause="user")
// or suppress cross-replica failover the way an InputError would.

package queryutil

import (
	"math"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// rowRef names one row of one per-segment result: an index into the result
// slice, and a row index inside that result.
type rowRef struct {
	resultIdx int
	rowIdx    int64
}

// comparePK compares two primary keys.
// Returns -1 if a < b, 0 if a == b, 1 if a > b.
func comparePK(a, b any) int {
	switch va := a.(type) {
	case int64:
		vb := b.(int64)
		if va < vb {
			return -1
		} else if va > vb {
			return 1
		}
		return 0
	case string:
		vb := b.(string)
		if va < vb {
			return -1
		} else if va > vb {
			return 1
		}
		return 0
	}
	return 0
}

// buildMergedRetrieveResults builds merged result from selected rows.
// schema provides field metadata (DataType, dim, nullable) used to drive
// the merge logic. Pass nil to fall back to template-based inference
// (backward compatible for tests and callers without schema).
func buildMergedRetrieveResults(results []*internalpb.RetrieveResults, selectedRows []rowRef, schema *schemapb.CollectionSchema) (*internalpb.RetrieveResults, error) {
	return buildMergedRetrieveResultsRange(results, selectedRows, 0, len(selectedRows), schema)
}

// buildMergedRetrieveResultsRange validates the complete selection, but only
// materializes selectedRows[start:end]. In particular, discarded vector rows
// still participate in type inference, nullable checks, and bounds validation.
func buildMergedRetrieveResultsRange(results []*internalpb.RetrieveResults, selectedRows []rowRef, start, end int, schema *schemapb.CollectionSchema) (*internalpb.RetrieveResults, error) {
	pageRows := selectedRows[start:end]
	computed, err := selectComputedResults(results, pageRows)
	if err != nil {
		return nil, err
	}
	if len(selectedRows) == 0 || len(results) == 0 {
		return &internalpb.RetrieveResults{ComputedResults: computed}, nil
	}

	// Use first result as template for field count / metadata
	template := results[selectedRows[0].resultIdx]
	numFields := len(template.GetFieldsData())

	// Validate all referenced results have the same number of fields, AND that
	// they agree on which field id sits at each position.
	//
	// The merge below is purely positional: it takes fieldID from the template's
	// column fieldIdx and then copies values from every other result's column
	// fieldIdx. Matching counts but differing ORDER therefore writes one
	// column's values under another column's field id -- silent corruption with
	// no error, which downstream AppendFieldData cannot detect either because by
	// then the ids look self-consistent.
	//
	// Nothing in-tree produces mismatched order today; segcore builds every
	// segment's columns from the same plan->field_ids_. The check is here
	// because this file now has TWO producers of its input (the protobuf reduce
	// and the Arrow materializer), and byte-identity between them is asserted by
	// tests rather than enforced by construction. An error is recoverable; a
	// misattributed column is not.
	// Once per referenced RESULT, not once per selected row: selectedRows is the
	// output row count (tens of thousands) while the distinct results are the
	// segment count (single digits), and the check is per column.
	tmplFields := template.GetFieldsData()
	checked := make(map[int]struct{}, len(results))
	for _, ref := range selectedRows {
		if _, done := checked[ref.resultIdx]; done {
			continue
		}
		checked[ref.resultIdx] = struct{}{}

		refFields := results[ref.resultIdx].GetFieldsData()
		if len(refFields) != numFields {
			return nil, merr.WrapErrServiceInternalMsg(
				"FieldsData count mismatch: result[%d] has %d fields, expected %d",
				ref.resultIdx, len(refFields), numFields)
		}
		for i, fd := range refFields {
			if want := tmplFields[i].GetFieldId(); fd.GetFieldId() != want {
				return nil, merr.WrapErrServiceInternalMsg(
					"FieldsData order mismatch: result[%d] column %d is field %d, "+
						"expected %d; a positional merge would misattribute it",
					ref.resultIdx, i, fd.GetFieldId(), want)
			}
		}
	}

	// Validate element-level consistency across all results referenced by selectedRows.
	if err := validateElementLevelConsistency(results, selectedRows); err != nil {
		return nil, err
	}

	// Build field schema lookup map (fieldID → *FieldSchema).
	var fieldSchemaMap map[int64]*schemapb.FieldSchema
	if schema != nil {
		allFields := typeutil.GetAllFieldSchemas(schema)
		fieldSchemaMap = make(map[int64]*schemapb.FieldSchema, len(allFields))
		for _, f := range allFields {
			fieldSchemaMap[f.GetFieldID()] = f
		}
	}

	merged := &internalpb.RetrieveResults{
		ComputedResults: computed,
		FieldsData:      make([]*schemapb.FieldData, numFields),
	}

	// Build merged IDs only for the output page.
	merged.Ids = buildMergedIDs(results, pageRows)

	// Build merged field data
	for fieldIdx := 0; fieldIdx < numFields; fieldIdx++ {
		fieldID := template.GetFieldsData()[fieldIdx].GetFieldId()
		var fs *schemapb.FieldSchema
		if fieldSchemaMap != nil {
			fs = fieldSchemaMap[fieldID] // nil for system fields (RowID=0, Timestamp=1)
		}
		fd, err := buildMergedFieldDataRange(results, selectedRows, start, end, fieldIdx, fs)
		if err != nil {
			return nil, err
		}
		merged.FieldsData[fieldIdx] = fd
	}

	// Propagate element-level metadata
	merged.ElementLevel = template.GetElementLevel()
	if merged.ElementLevel {
		merged.ElementIndices = buildMergedElementIndices(results, pageRows)
	}

	return merged, nil
}

// buildMergedElementIndices extracts ElementIndices for selectedRows.
func buildMergedElementIndices(results []*internalpb.RetrieveResults, selectedRows []rowRef) []*internalpb.ElementIndices {
	indices := make([]*internalpb.ElementIndices, len(selectedRows))
	for i, ref := range selectedRows {
		elemIndices := results[ref.resultIdx].GetElementIndices()
		if int(ref.rowIdx) < len(elemIndices) {
			indices[i] = elemIndices[ref.rowIdx]
		}
	}
	return indices
}

// validateElementLevelConsistency checks that all results referenced by
// selectedRows have a consistent ElementLevel flag, and that element-level
// results have ElementIndices length matching their IDs length.
func validateElementLevelConsistency(results []*internalpb.RetrieveResults, _ []rowRef) error {
	if len(results) == 0 {
		return nil
	}
	isElementLevel := results[0].GetElementLevel()

	for i, r := range results {
		if r.GetElementLevel() != isElementLevel {
			return merr.WrapErrServiceInternalMsg(
				"inconsistent element-level flag: result[%d] has ElementLevel=%v, expected %v",
				i, r.GetElementLevel(), isElementLevel)
		}
		if isElementLevel {
			idsLen := typeutil.GetSizeOfIDs(r.GetIds())
			indicesLen := len(r.GetElementIndices())
			if indicesLen != idsLen {
				return merr.WrapErrServiceInternalMsg(
					"element_indices length (%d) does not match ids length (%d) in result[%d]",
					indicesLen, idsLen, i)
			}
		}
	}
	return nil
}

// buildMergedIDs builds merged IDs from selected rows.
func buildMergedIDs(results []*internalpb.RetrieveResults, selectedRows []rowRef) *schemapb.IDs {
	if len(selectedRows) == 0 {
		return nil
	}

	firstIDs := results[selectedRows[0].resultIdx].GetIds()
	if firstIDs == nil {
		return nil
	}

	switch firstIDs.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		ids := make([]int64, len(selectedRows))
		for i, ref := range selectedRows {
			ids[i] = results[ref.resultIdx].GetIds().GetIntId().GetData()[ref.rowIdx]
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}

	case *schemapb.IDs_StrId:
		ids := make([]string, len(selectedRows))
		for i, ref := range selectedRows {
			ids[i] = results[ref.resultIdx].GetIds().GetStrId().GetData()[ref.rowIdx]
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: ids}}}
	}

	return nil
}

// buildMergedFieldDataRange builds merged field data for the selected page.
// fieldSchema provides DataType, dim, and nullable from the collection schema.
// It may be nil for system fields (RowID, Timestamp) or in tests; in that case
// the function falls back to template-based inference for backward compatibility.
func buildMergedFieldDataRange(results []*internalpb.RetrieveResults, selectedRows []rowRef, start, end, fieldIdx int, fieldSchema *schemapb.FieldSchema) (*schemapb.FieldData, error) {
	template := results[selectedRows[0].resultIdx].GetFieldsData()[fieldIdx]
	// A field keeps nullness across the merge either when the schema marks it
	// nullable, or — for synthetic columns outside the schema such as the
	// calc_distance distance column (common.CalcDistanceFieldID) — when the
	// template itself carries a ValidData bitmap.
	isNullable := (fieldSchema != nil && fieldSchema.GetNullable()) ||
		(fieldSchema == nil && len(typeutil.GetFieldDataValidData(template)) > 0)

	newFd := &schemapb.FieldData{
		Type:      template.GetType(),
		FieldName: template.GetFieldName(),
		FieldId:   template.GetFieldId(),
		IsDynamic: template.GetIsDynamic(),
	}

	// Determine whether this field is a vector using schema (preferred) or template (fallback).
	isVector := false
	if fieldSchema != nil {
		isVector = typeutil.IsVectorType(fieldSchema.GetDataType())
	} else {
		_, isVector = template.GetField().(*schemapb.FieldData_Vectors)
	}

	if isVector {
		vecField, err := buildMergedVectorFieldRange(results, selectedRows, start, end, fieldIdx, fieldSchema)
		if err != nil {
			return nil, err
		}
		newFd.Field = &schemapb.FieldData_Vectors{
			Vectors: vecField,
		}
	} else {
		newFd.Field = &schemapb.FieldData_Scalars{
			Scalars: buildMergedScalarFieldFromTemplate(results, selectedRows[start:end], fieldIdx, template.GetScalars()),
		}
	}

	// Preserve ValidData (nullable bitmap) for the output page.
	if isNullable {
		validData := make([]bool, end-start)
		for i, ref := range selectedRows[start:end] {
			vd := typeutil.GetFieldDataValidData(results[ref.resultIdx].GetFieldsData()[fieldIdx])
			if len(vd) > 0 && int(ref.rowIdx) < len(vd) {
				validData[i] = vd[ref.rowIdx]
			}
			// ValidData absent or rowIdx out of bounds: keep false (null semantics)
		}
		typeutil.SetFieldDataValidData(newFd, validData)
	}

	return newFd, nil
}

// buildMergedScalarFieldFromTemplate builds scalar fields for the selected page,
// preserving the template chosen before pagination.
// Bounds-checks each row access: nullable fields with all-null results may have an empty
// Data array (segcore omits the storage); out-of-bounds rows keep the Go zero value.
// The corresponding ValidData entry will be false, so users never see zero-filled nulls.
func buildMergedScalarFieldFromTemplate(results []*internalpb.RetrieveResults, selectedRows []rowRef, fieldIdx int, template *schemapb.ScalarField) *schemapb.ScalarField {
	newSf := &schemapb.ScalarField{}

	switch template.GetData().(type) {
	case *schemapb.ScalarField_BoolData:
		data := make([]bool, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetBoolData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: data}}

	case *schemapb.ScalarField_IntData:
		data := make([]int32, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetIntData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: data}}

	case *schemapb.ScalarField_LongData:
		data := make([]int64, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetLongData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: data}}

	case *schemapb.ScalarField_FloatData:
		data := make([]float32, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetFloatData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: data}}

	case *schemapb.ScalarField_DoubleData:
		data := make([]float64, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetDoubleData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: data}}

	case *schemapb.ScalarField_StringData:
		data := make([]string, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetStringData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: data}}

	case *schemapb.ScalarField_BytesData:
		data := make([][]byte, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetBytesData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_BytesData{BytesData: &schemapb.BytesArray{Data: data}}

	case *schemapb.ScalarField_JsonData:
		data := make([][]byte, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetJsonData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: data}}

	case *schemapb.ScalarField_ArrayData:
		data := make([]*schemapb.ScalarField, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetArrayData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
			Data:        data,
			ElementType: template.GetArrayData().GetElementType(),
		}}

	case *schemapb.ScalarField_GeometryData:
		data := make([][]byte, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetGeometryData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_GeometryData{GeometryData: &schemapb.GeometryArray{Data: data}}

	case *schemapb.ScalarField_GeometryWktData:
		data := make([]string, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetGeometryWktData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_GeometryWktData{GeometryWktData: &schemapb.GeometryWktArray{Data: data}}

	case *schemapb.ScalarField_TimestamptzData:
		data := make([]int64, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetTimestamptzData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: data}}

	case *schemapb.ScalarField_MolData:
		data := make([][]byte, len(selectedRows))
		for i, ref := range selectedRows {
			if src := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetScalars().GetMolData().GetData(); int(ref.rowIdx) < len(src) {
				data[i] = src[ref.rowIdx]
			}
		}
		newSf.Data = &schemapb.ScalarField_MolData{MolData: &schemapb.MolArray{Data: data}}
	}

	return newSf
}

// buildCompactIndices pre-computes the compact data index for each result's vector field.
// In compact mode (nullable vectors), the data array only contains entries for valid rows.
// compactIdx[resultIdx][logicalRowIdx] = data array index, or -1 if null.
// Returns (nil, nil) for non-nullable fields (data index = row index).
//
// Returns error when the segcore contract is violated:
//   - nullable field with numRows > 0 but empty ValidData
//   - len(ValidData) != numRows
//
// These conditions indicate a segcore bug and must fail the request loudly
// rather than silently treating rows as null (which corrupts the downstream
// Contents/ValidData contract and causes index-out-of-range panics).
//
// Why hard-error instead of graceful fallback:
// All segcore paths that produce vector FieldData for nullable fields
// (SegmentGrowingImpl::bulk_subscript, ChunkedSegmentSealedImpl::get_raw_data,
// ChunkedSegmentSealedImpl::get_vector) call FilterVectorValidOffsets and write
// a full-length ValidData bitmap. The only path that omits ValidData is
// fill_with_empty(field_id, count) (2-arg overload, used when index is not ready),
// but that early-returns with numRows=count and no selected rows can reference it.
// Therefore, "empty ValidData + numRows > 0" in a merge input is never a legitimate
// state — it always indicates a segcore bug that must be surfaced, not masked.
func buildCompactIndices(results []*internalpb.RetrieveResults, fieldIdx int, isNullable bool) ([][]int, error) {
	if !isNullable {
		return nil, nil
	}

	indices := make([][]int, len(results))
	for ri, r := range results {
		numRows := typeutil.GetSizeOfIDs(r.GetIds())
		fd := r.GetFieldsData()[fieldIdx]
		vd := typeutil.GetFieldDataValidData(fd)

		if numRows == 0 {
			indices[ri] = nil
			continue
		}

		// Hard-error, not graceful fallback. All segcore vector output paths for
		// nullable fields populate ValidData:
		//   - get_raw_data:  FilterVectorValidOffsets → fill_with_empty(4-arg) → ValidData set
		//   - get_vector:    FilterVectorValidOffsets → CreateVectorDataArrayFrom → ValidData set
		//   - bulk_subscript (growing): FilterVectorValidOffsets → CreateEmptyVectorDataArray(4-arg) → ValidData set
		//   - bulk_subscript_not_exist_field: CreateEmptyVectorDataArray(0) + manual Add(false) × count → ValidData set
		// The only path that omits ValidData is fill_with_empty(2-arg) when index is not ready,
		// but that path is unreachable for merge inputs (HasRawData gate + empty IDs filtering).
		// Therefore empty ValidData here is always a segcore bug, not a legitimate state.
		if len(vd) == 0 {
			return nil, merr.WrapErrServiceInternalMsg(
				"buildCompactIndices: nullable vector field fid=%d name=%q has empty ValidData but numRows=%d in result[%d]; "+
					"segcore must always provide ValidData for nullable fields with rows",
				fd.GetFieldId(), fd.GetFieldName(), numRows, ri)
		}

		if len(vd) != numRows {
			return nil, merr.WrapErrServiceInternalMsg(
				"buildCompactIndices: nullable vector field fid=%d name=%q has len(ValidData)=%d but numRows=%d in result[%d]; "+
					"segcore violated the nullable contract (len(ValidData) must equal numRows)",
				fd.GetFieldId(), fd.GetFieldName(), len(vd), numRows, ri)
		}

		idx, _ := typeutil.BuildNullableVectorDataIndices(vd)
		indices[ri] = idx
	}
	return indices, nil
}

func arrayOfVectorRowValid(fd *schemapb.FieldData, rowIdx int64, isNullable bool, numRows int, resultIdx int) (bool, error) {
	if rowIdx < 0 {
		return false, merr.WrapErrServiceInternalMsg(
			"arrayOfVectorRowValid: field fid=%d name=%q in result[%d] has invalid rowIdx=%d",
			fd.GetFieldId(), fd.GetFieldName(), resultIdx, rowIdx)
	}

	validData := typeutil.GetFieldDataValidData(fd)
	if len(validData) == 0 {
		if isNullable {
			return false, merr.WrapErrServiceInternalMsg(
				"arrayOfVectorRowValid: nullable ArrayOfVector field fid=%d name=%q has empty ValidData but numRows=%d in result[%d]; "+
					"segcore must always provide ValidData for nullable fields with rows",
				fd.GetFieldId(), fd.GetFieldName(), numRows, resultIdx)
		}
		return true, nil
	}

	if int(rowIdx) >= len(validData) {
		return false, merr.WrapErrServiceInternalMsg(
			"arrayOfVectorRowValid: ArrayOfVector field fid=%d name=%q in result[%d] has rowIdx=%d outside ValidData bounds len(ValidData)=%d",
			fd.GetFieldId(), fd.GetFieldName(), resultIdx, rowIdx, len(validData))
	}
	if isNullable && numRows > 0 && len(validData) != numRows {
		return false, merr.WrapErrServiceInternalMsg(
			"arrayOfVectorRowValid: nullable ArrayOfVector field fid=%d name=%q has len(ValidData)=%d but numRows=%d in result[%d]; "+
				"segcore violated the nullable contract (len(ValidData) must equal numRows)",
			fd.GetFieldId(), fd.GetFieldName(), len(validData), numRows, resultIdx)
	}

	return validData[rowIdx], nil
}

// getVecDataIdx returns the compact data index for a vector row.
// Returns -1 if the row is null. If compactIndices is nil, returns rowIdx directly.
// Callers must call buildCompactIndices first, which validates len(vd) == numRows;
// after that validation passes, out-of-range access here is impossible for correctly
// constructed selectedRows. If it somehow happens, the Go runtime panics with a
// clear stack trace — no silent fallback.
func getVecDataIdx(compactIndices [][]int, ref rowRef) int {
	if compactIndices == nil {
		return int(ref.rowIdx)
	}
	ci := compactIndices[ref.resultIdx]
	if ci == nil {
		return int(ref.rowIdx)
	}
	return ci[ref.rowIdx]
}

// buildMergedVectorFieldRange validates all selected vector rows and builds
// payloads only for the page range.
// For nullable primitive vector fields, segcore uses compact mode: the data
// array only contains entries for valid (non-null) rows, and ValidData bitmap
// marks which logical rows are null. Null rows don't occupy space in the data
// array. buildCompactIndices/getVecDataIdx handle the logical→data index
// mapping. ArrayOfVector is row-dense in merged output: null rows are represented
// by empty per-row placeholders, so it keeps logical row indexes.
//
// Keep the ArrayOfVector row-dense contract aligned with the rest of the stack:
// internal/proxy/validate_util.go:408 validates that ArrayOfVector Data length
// equals numRows after null filling, and pkg/util/typeutil/schema.go:894 makes
// FieldDataIdxComputer index ArrayOfVector by logical row instead of compact
// vector data index.
//
// fieldSchema drives the type switch (DataType) and dim, avoiding the previous
// bug where template.GetData().(type) was used: when the template result had
// nil Data oneof (e.g., sparse field not yet in a segment via AlterCollection),
// the type switch missed all cases, producing nil Data in the merged output.
//
// fieldSchema may be nil for system fields or tests; in that case we fall back
// to scanning results for the first non-nil Data to infer the type.
func buildMergedVectorFieldRange(results []*internalpb.RetrieveResults, selectedRows []rowRef, startRow, endRow, fieldIdx int, fieldSchema *schemapb.FieldSchema) (*schemapb.VectorField, error) {
	isNullable := (fieldSchema != nil && fieldSchema.GetNullable()) ||
		(fieldSchema == nil && len(typeutil.GetFieldDataValidData(results[selectedRows[0].resultIdx].GetFieldsData()[fieldIdx])) > 0)

	// Determine DataType and dim from schema (preferred) or from result data (fallback).
	dataType := schemapb.DataType_None
	var dim int64
	if fieldSchema != nil {
		dataType = fieldSchema.GetDataType()
		if !typeutil.IsSparseFloatVectorType(dataType) {
			h := typeutil.CreateFieldSchemaHelper(fieldSchema)
			dim, _ = h.GetDim()
		}
	}

	// Fallback: if no schema, scan results for the first non-nil VectorField.Data
	// to infer type and dim. This keeps backward compatibility with tests that pass
	// nil schema.
	if dataType == schemapb.DataType_None {
		for _, ref := range selectedRows {
			vec := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors()
			if vec != nil && vec.GetData() != nil {
				dim = vec.GetDim()
				switch vec.GetData().(type) {
				case *schemapb.VectorField_FloatVector:
					dataType = schemapb.DataType_FloatVector
				case *schemapb.VectorField_BinaryVector:
					dataType = schemapb.DataType_BinaryVector
				case *schemapb.VectorField_Float16Vector:
					dataType = schemapb.DataType_Float16Vector
				case *schemapb.VectorField_Bfloat16Vector:
					dataType = schemapb.DataType_BFloat16Vector
				case *schemapb.VectorField_Int8Vector:
					dataType = schemapb.DataType_Int8Vector
				case *schemapb.VectorField_SparseFloatVector:
					dataType = schemapb.DataType_SparseFloatVector
				case *schemapb.VectorField_VectorArray:
					dataType = schemapb.DataType_ArrayOfVector
				}
				break
			}
		}
	}

	newVf := &schemapb.VectorField{Dim: dim}
	useCompactVectorIndex := isNullable && dataType != schemapb.DataType_ArrayOfVector
	var compactIdx [][]int
	if dataType != schemapb.DataType_ArrayOfVector {
		var err error
		compactIdx, err = buildCompactIndices(results, fieldIdx, useCompactVectorIndex)
		if err != nil {
			return nil, err
		}
	}

	// vecDataOOB builds a descriptive error for vector data out-of-bounds access.
	// This indicates segcore returned truncated/malformed vector data.
	vecDataOOB := func(ref rowRef, di int, dataLen int) error {
		fd := results[ref.resultIdx].GetFieldsData()[fieldIdx]
		return merr.WrapErrServiceInternalMsg(
			"buildMergedVectorField: vector data too short for %s field fid=%d name=%q in result[%d]: "+
				"dataIdx=%d requires offset beyond data length %d (dim=%d, numRows=%d); segcore returned truncated data",
			dataType, fd.GetFieldId(), fd.GetFieldName(), ref.resultIdx,
			di, dataLen, dim, typeutil.GetSizeOfIDs(results[ref.resultIdx].GetIds()))
	}

	switch dataType {
	case schemapb.DataType_FloatVector:
		data := make([]float32, 0, (endRow-startRow)*int(dim))
		for row, ref := range selectedRows {
			di := getVecDataIdx(compactIdx, ref)
			if di < 0 {
				continue
			}
			vec := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors().GetFloatVector().GetData()
			start := di * int(dim)
			if start+int(dim) > len(vec) {
				return nil, vecDataOOB(ref, di, len(vec))
			}
			if row >= startRow && row < endRow {
				data = append(data, vec[start:start+int(dim)]...)
			}
		}
		newVf.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: data}}

	case schemapb.DataType_BinaryVector:
		bytesPerRow := int(dim) / 8
		data := make([]byte, 0, (endRow-startRow)*bytesPerRow)
		for row, ref := range selectedRows {
			di := getVecDataIdx(compactIdx, ref)
			if di < 0 {
				continue
			}
			vec := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors().GetBinaryVector()
			start := di * bytesPerRow
			if start+bytesPerRow > len(vec) {
				return nil, vecDataOOB(ref, di, len(vec))
			}
			if row >= startRow && row < endRow {
				data = append(data, vec[start:start+bytesPerRow]...)
			}
		}
		newVf.Data = &schemapb.VectorField_BinaryVector{BinaryVector: data}

	case schemapb.DataType_Float16Vector:
		bytesPerRow := int(dim) * 2
		data := make([]byte, 0, (endRow-startRow)*bytesPerRow)
		for row, ref := range selectedRows {
			di := getVecDataIdx(compactIdx, ref)
			if di < 0 {
				continue
			}
			vec := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors().GetFloat16Vector()
			start := di * bytesPerRow
			if start+bytesPerRow > len(vec) {
				return nil, vecDataOOB(ref, di, len(vec))
			}
			if row >= startRow && row < endRow {
				data = append(data, vec[start:start+bytesPerRow]...)
			}
		}
		newVf.Data = &schemapb.VectorField_Float16Vector{Float16Vector: data}

	case schemapb.DataType_BFloat16Vector:
		bytesPerRow := int(dim) * 2
		data := make([]byte, 0, (endRow-startRow)*bytesPerRow)
		for row, ref := range selectedRows {
			di := getVecDataIdx(compactIdx, ref)
			if di < 0 {
				continue
			}
			vec := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors().GetBfloat16Vector()
			start := di * bytesPerRow
			if start+bytesPerRow > len(vec) {
				return nil, vecDataOOB(ref, di, len(vec))
			}
			if row >= startRow && row < endRow {
				data = append(data, vec[start:start+bytesPerRow]...)
			}
		}
		newVf.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: data}

	case schemapb.DataType_Int8Vector:
		bytesPerRow := int(dim)
		data := make([]byte, 0, (endRow-startRow)*bytesPerRow)
		for row, ref := range selectedRows {
			di := getVecDataIdx(compactIdx, ref)
			if di < 0 {
				continue
			}
			vec := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors().GetInt8Vector()
			start := di * bytesPerRow
			if start+bytesPerRow > len(vec) {
				return nil, vecDataOOB(ref, di, len(vec))
			}
			if row >= startRow && row < endRow {
				data = append(data, vec[start:start+bytesPerRow]...)
			}
		}
		newVf.Data = &schemapb.VectorField_Int8Vector{Int8Vector: data}

	case schemapb.DataType_SparseFloatVector:
		contents := make([][]byte, 0, endRow-startRow)
		var maxDim int64
		for row, ref := range selectedRows {
			di := getVecDataIdx(compactIdx, ref)
			if di < 0 {
				continue
			}
			sparse := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors().GetSparseFloatVector()
			if sparse == nil || di >= len(sparse.GetContents()) {
				fd := results[ref.resultIdx].GetFieldsData()[fieldIdx]
				return nil, merr.WrapErrServiceInternalMsg(
					"buildMergedVectorField: sparse vector data missing for field fid=%d name=%q in result[%d]: "+
						"dataIdx=%d but SparseFloatArray is nil or has only %d contents (numRows=%d); segcore returned truncated data",
					fd.GetFieldId(), fd.GetFieldName(), ref.resultIdx,
					di, len(sparse.GetContents()), typeutil.GetSizeOfIDs(results[ref.resultIdx].GetIds()))
			}
			if row >= startRow && row < endRow {
				contents = append(contents, sparse.GetContents()[di])
			}
			if sparse.GetDim() > maxDim {
				maxDim = sparse.GetDim()
			}
		}
		newVf.Data = &schemapb.VectorField_SparseFloatVector{
			SparseFloatVector: &schemapb.SparseFloatArray{
				Contents: contents,
				Dim:      maxDim,
			},
		}
		newVf.Dim = maxDim

	case schemapb.DataType_ArrayOfVector:
		elementType := schemapb.DataType_None
		if fieldSchema != nil {
			elementType = fieldSchema.GetElementType()
		}
		for _, ref := range selectedRows {
			va := results[ref.resultIdx].GetFieldsData()[fieldIdx].GetVectors().GetVectorArray()
			if va != nil {
				if dim == 0 && va.GetDim() != 0 {
					dim = va.GetDim()
				}
				if elementType == schemapb.DataType_None && va.GetElementType() != schemapb.DataType_None {
					elementType = va.GetElementType()
				}
				if dim != 0 && elementType != schemapb.DataType_None {
					break
				}
			}
		}
		// ArrayOfVector must stay row-dense even for nullable all-null output.
		// Do not use len(Data)==0 as an all-null signal: ValidData carries nullness,
		// while Data keeps one placeholder per logical row.
		data := make([]*schemapb.VectorField, 0, endRow-startRow)
		var emptyRowTemplate *schemapb.VectorField
		for row, ref := range selectedRows {
			fd := results[ref.resultIdx].GetFieldsData()[fieldIdx]
			numRows := typeutil.GetSizeOfIDs(results[ref.resultIdx].GetIds())
			rowValid, err := arrayOfVectorRowValid(fd, ref.rowIdx, isNullable, numRows, ref.resultIdx)
			if err != nil {
				return nil, err
			}

			di := getVecDataIdx(compactIdx, ref)
			if di < 0 || !rowValid {
				// Validate the placeholder type even for rows outside the page.
				if emptyRowTemplate == nil {
					var err error
					emptyRowTemplate, err = typeutil.NewEmptyArrayOfVectorRow(dim, elementType)
					if err != nil {
						return nil, err
					}
				}
				if row >= startRow && row < endRow {
					emptyRow, err := typeutil.NewEmptyArrayOfVectorRow(dim, elementType)
					if err != nil {
						return nil, err
					}
					data = append(data, emptyRow)
				}
				continue
			}
			va := fd.GetVectors().GetVectorArray()
			if va == nil || len(va.GetData()) == 0 {
				return nil, merr.WrapErrServiceInternalMsg(
					"buildMergedVectorField: VectorArray data missing for field fid=%d name=%q in result[%d]: "+
						"dataIdx=%d but VectorArray is nil or has no entries (numRows=%d); segcore returned truncated data",
					fd.GetFieldId(), fd.GetFieldName(), ref.resultIdx,
					di, typeutil.GetSizeOfIDs(results[ref.resultIdx].GetIds()))
			}
			if di >= len(va.GetData()) {
				return nil, merr.WrapErrServiceInternalMsg(
					"buildMergedVectorField: VectorArray data missing for field fid=%d name=%q in result[%d]: "+
						"dataIdx=%d but VectorArray is nil or has only %d entries (numRows=%d); segcore returned truncated data",
					fd.GetFieldId(), fd.GetFieldName(), ref.resultIdx,
					di, len(va.GetData()), typeutil.GetSizeOfIDs(results[ref.resultIdx].GetIds()))
			}
			if row >= startRow && row < endRow {
				data = append(data, va.GetData()[di])
			}
		}
		newVf.Data = &schemapb.VectorField_VectorArray{
			VectorArray: &schemapb.VectorArray{
				Dim:         dim,
				Data:        data,
				ElementType: elementType,
			},
		}
	}

	return newVf, nil
}

// rangeSliceRetrieveResults extracts a contiguous range [start, end) from a RetrieveResult.
// This is more efficient than sliceRetrieveResults for contiguous ranges since it uses
// direct sub-slicing instead of element-by-element copying.
func rangeSliceRetrieveResults(result *internalpb.RetrieveResults, start, end int) (*internalpb.RetrieveResults, error) {
	return rangeSliceRetrieveResultsWithOffsets(result, start, end, nil)
}

func validateRetrieveResultBounds(result *internalpb.RetrieveResults, rowCount int) ([]int, error) {
	if rowCount < 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid row count %d", rowCount)
	}
	if rowCount == 0 {
		return nil, nil
	}
	if err := validateIDsBounds(result.GetIds(), rowCount); err != nil {
		return nil, err
	}
	if result.GetElementLevel() && len(result.GetElementIndices()) > 0 && len(result.GetElementIndices()) < rowCount {
		return nil, merr.WrapErrServiceInternalMsg(
			"element_indices length %d is shorter than row count %d",
			len(result.GetElementIndices()), rowCount)
	}
	vectorCount := 0
	for _, fd := range result.GetFieldsData() {
		if err := validateFieldDataBounds(fd, rowCount, &vectorCount); err != nil {
			return nil, err
		}
	}
	if vectorCount == 0 {
		return nil, nil
	}
	return make([]int, vectorCount), nil
}

func validateIDsBounds(ids *schemapb.IDs, end int) error {
	if ids == nil {
		return nil
	}
	switch ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		if n := len(ids.GetIntId().GetData()); n < end {
			return merr.WrapErrServiceInternalMsg("IDs IntId length %d is shorter than required end %d", n, end)
		}
	case *schemapb.IDs_StrId:
		if n := len(ids.GetStrId().GetData()); n < end {
			return merr.WrapErrServiceInternalMsg("IDs StrId length %d is shorter than required end %d", n, end)
		}
	}
	return nil
}

func validateFieldDataBounds(fd *schemapb.FieldData, end int, vectorCount *int) error {
	if fd == nil {
		return nil
	}
	validData := typeutil.GetFieldDataValidData(fd)
	if len(validData) > 0 && len(validData) < end {
		return merr.WrapErrServiceInternalMsg(
			"field fid=%d name=%q ValidData length %d is shorter than required end %d",
			fd.GetFieldId(), fd.GetFieldName(), len(validData), end)
	}
	switch fd.GetField().(type) {
	case *schemapb.FieldData_Vectors:
		if vectorCount != nil {
			*vectorCount++
		}
		vf := fd.GetVectors()
		dataEnd := end
		if usesCompactNullableVectorData(vf, validData) {
			dataEnd = 0
			for i := 0; i < end; i++ {
				if validData[i] {
					dataEnd++
				}
			}
		}
		return validateVectorFieldBounds(fd, 0, end, validData, dataEnd)
	case *schemapb.FieldData_StructArrays:
		for _, subFd := range fd.GetStructArrays().GetFields() {
			if err := validateFieldDataBounds(subFd, end, vectorCount); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateVectorFieldBounds(fd *schemapb.FieldData, start, end int, validData []bool, dataEnd int) error {
	vf := fd.GetVectors()
	if vf == nil {
		return nil
	}
	dim := int(vf.GetDim())
	vecOOB := func(kind string, dataLen int) error {
		return merr.WrapErrServiceInternalMsg(
			"rangeSliceVectorField: vector data too short for %s field fid=%d name=%q: requires %d rows (dim=%d) beyond data length %d; segcore returned truncated data",
			kind, fd.GetFieldId(), fd.GetFieldName(), dataEnd, dim, dataLen)
	}

	switch vf.GetData().(type) {
	case *schemapb.VectorField_FloatVector:
		data := vf.GetFloatVector().GetData()
		if dataEnd > 0 && (dim <= 0 || dataEnd > len(data)/dim) {
			return vecOOB("FloatVector", len(data))
		}
	case *schemapb.VectorField_BinaryVector:
		data := vf.GetBinaryVector()
		bytesPerRow := dim / 8
		if dataEnd > 0 && (bytesPerRow <= 0 || dataEnd > len(data)/bytesPerRow) {
			return vecOOB("BinaryVector", len(data))
		}
	case *schemapb.VectorField_Float16Vector:
		data := vf.GetFloat16Vector()
		bytesPerRow := dim * 2
		if dataEnd > 0 && (bytesPerRow <= 0 || dataEnd > len(data)/bytesPerRow) {
			return vecOOB("Float16Vector", len(data))
		}
	case *schemapb.VectorField_Bfloat16Vector:
		data := vf.GetBfloat16Vector()
		bytesPerRow := dim * 2
		if dataEnd > 0 && (bytesPerRow <= 0 || dataEnd > len(data)/bytesPerRow) {
			return vecOOB("BFloat16Vector", len(data))
		}
	case *schemapb.VectorField_Int8Vector:
		data := vf.GetInt8Vector()
		bytesPerRow := dim
		if dataEnd > 0 && (bytesPerRow <= 0 || dataEnd > len(data)/bytesPerRow) {
			return vecOOB("Int8Vector", len(data))
		}
	case *schemapb.VectorField_SparseFloatVector:
		contents := vf.GetSparseFloatVector().GetContents()
		if dataEnd > 0 && dataEnd > len(contents) {
			return vecOOB("SparseFloatVector", len(contents))
		}
	case *schemapb.VectorField_VectorArray:
		va := vf.GetVectorArray()
		data := va.GetData()
		if len(validData) > 0 {
			checkedEmptyRow := false
			for i := start; i < end; i++ {
				if !validData[i] {
					if !checkedEmptyRow {
						if _, err := typeutil.NewEmptyArrayOfVectorRow(va.GetDim(), va.GetElementType()); err != nil {
							return err
						}
						checkedEmptyRow = true
					}
					continue
				}
				if i >= len(data) {
					return merr.WrapErrServiceInternalMsg(
						"rangeSliceVectorField: VectorArray data too short for field fid=%d name=%q: row %d beyond length %d; segcore returned truncated data",
						fd.GetFieldId(), fd.GetFieldName(), i, len(data))
				}
			}
		} else if dataEnd > 0 && dataEnd > len(data) {
			return merr.WrapErrServiceInternalMsg(
				"rangeSliceVectorField: VectorArray data too short for field fid=%d name=%q: requires %d rows beyond length %d; segcore returned truncated data",
				fd.GetFieldId(), fd.GetFieldName(), dataEnd, len(data))
		}
	}
	return nil
}

func rangeSliceRetrieveResultsWithOffsets(result *internalpb.RetrieveResults, start, end int, compactOffsets []int) (*internalpb.RetrieveResults, error) {
	if start < 0 || end < 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid slice range [%d, %d)", start, end)
	}
	var computed []*schemapb.FieldData
	if result.GetComputedResults() != nil {
		refs := make([]rowRef, 0, max(0, end-start))
		for i := start; i < end; i++ {
			refs = append(refs, rowRef{rowIdx: int64(i)})
		}
		var err error
		computed, err = selectComputedResults([]*internalpb.RetrieveResults{result}, refs)
		if err != nil {
			return nil, err
		}
	}

	if start >= end {
		return &internalpb.RetrieveResults{ComputedResults: computed}, nil
	}

	ids, err := rangeSliceIDs(result.GetIds(), start, end)
	if err != nil {
		return nil, err
	}
	newResult := &internalpb.RetrieveResults{
		ComputedResults: computed,
		Ids:             ids,
		FieldsData:      make([]*schemapb.FieldData, len(result.GetFieldsData())),
	}

	offsetIdx := 0
	for i, fd := range result.GetFieldsData() {
		sliced, err := rangeSliceFieldDataWithOffsets(fd, start, end, compactOffsets, &offsetIdx)
		if err != nil {
			return nil, err
		}
		newResult.FieldsData[i] = sliced
	}

	// Propagate element-level metadata
	newResult.ElementLevel = result.GetElementLevel()
	if result.GetElementLevel() && len(result.GetElementIndices()) > 0 {
		if len(result.GetElementIndices()) < end {
			return nil, merr.WrapErrServiceInternalMsg(
				"element_indices length %d is shorter than required end %d",
				len(result.GetElementIndices()), end)
		}
		newResult.ElementIndices = result.GetElementIndices()[start:end:end]
	}

	return newResult, nil
}

// rangeSlice returns a zero-copy bounded sub-slice when data covers [start, end),
// or a zero-filled slice when nullable all-null storage omitted backing data.
func rangeSlice[T any](data []T, start, end int) []T {
	if len(data) >= end {
		return data[start:end:end]
	}
	out := make([]T, end-start)
	if start < len(data) {
		copy(out, data[start:])
	}
	return out
}

// rangeSliceIDs extracts a contiguous range [start, end) from IDs.
func rangeSliceIDs(ids *schemapb.IDs, start, end int) (*schemapb.IDs, error) {
	if start < 0 || end < start {
		return nil, merr.WrapErrServiceInternalMsg("invalid slice range [%d, %d)", start, end)
	}
	if err := validateIDsBounds(ids, end); err != nil {
		return nil, err
	}
	if ids == nil {
		return nil, nil
	}

	switch ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		data := ids.GetIntId().GetData()
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: data[start:end:end]}}}, nil
	case *schemapb.IDs_StrId:
		data := ids.GetStrId().GetData()
		return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: data[start:end:end]}}}, nil
	}

	return nil, nil
}

// rangeSliceFieldData extracts a contiguous range [start, end) from field data.
func rangeSliceFieldData(fd *schemapb.FieldData, start, end int) (*schemapb.FieldData, error) {
	return rangeSliceFieldDataWithOffsets(fd, start, end, nil, nil)
}

func rangeSliceFieldDataWithOffsets(fd *schemapb.FieldData, start, end int, compactOffsets []int, offsetIdx *int) (*schemapb.FieldData, error) {
	if fd == nil {
		return nil, nil
	}

	validData := typeutil.GetFieldDataValidData(fd)
	if len(validData) > 0 && len(validData) < end {
		return nil, merr.WrapErrServiceInternalMsg(
			"field fid=%d name=%q ValidData length %d is shorter than required end %d",
			fd.GetFieldId(), fd.GetFieldName(), len(validData), end)
	}

	newFd := &schemapb.FieldData{
		Type:      fd.GetType(),
		FieldName: fd.GetFieldName(),
		FieldId:   fd.GetFieldId(),
		IsDynamic: fd.GetIsDynamic(),
	}

	switch fd.GetField().(type) {
	case *schemapb.FieldData_Scalars:
		newFd.Field = &schemapb.FieldData_Scalars{
			Scalars: rangeSliceScalarField(fd.GetScalars(), start, end),
		}
	case *schemapb.FieldData_Vectors:
		var compactOffset *int
		if offsetIdx != nil && *offsetIdx < len(compactOffsets) {
			compactOffset = &compactOffsets[*offsetIdx]
			*offsetIdx++
		}
		vectors, err := rangeSliceVectorFieldWithOffset(fd, start, end, validData, compactOffset)
		if err != nil {
			return nil, err
		}
		newFd.Field = &schemapb.FieldData_Vectors{
			Vectors: vectors,
		}
	case *schemapb.FieldData_StructArrays:
		sa, err := rangeSliceStructArrayFieldWithOffsets(fd.GetStructArrays(), start, end, compactOffsets, offsetIdx)
		if err != nil {
			return nil, err
		}
		newFd.Field = &schemapb.FieldData_StructArrays{
			StructArrays: sa,
		}
	}

	if len(validData) > 0 {
		typeutil.SetFieldDataValidData(newFd, validData[start:end:end])
	}

	return newFd, nil
}

// rangeSliceStructArrayField extracts a contiguous range [start, end) from each sub-field.
func rangeSliceStructArrayField(sa *schemapb.StructArrayField, start, end int) (*schemapb.StructArrayField, error) {
	return rangeSliceStructArrayFieldWithOffsets(sa, start, end, nil, nil)
}

func rangeSliceStructArrayFieldWithOffsets(sa *schemapb.StructArrayField, start, end int, compactOffsets []int, offsetIdx *int) (*schemapb.StructArrayField, error) {
	if sa == nil {
		return nil, nil
	}
	newFields := make([]*schemapb.FieldData, len(sa.GetFields()))
	for i, subFd := range sa.GetFields() {
		sliced, err := rangeSliceFieldDataWithOffsets(subFd, start, end, compactOffsets, offsetIdx)
		if err != nil {
			return nil, err
		}
		newFields[i] = sliced
	}
	return &schemapb.StructArrayField{Fields: newFields}, nil
}

// rangeSliceScalarField extracts a contiguous range [start, end) from scalar data.
func rangeSliceScalarField(sf *schemapb.ScalarField, start, end int) *schemapb.ScalarField {
	newSf := &schemapb.ScalarField{}

	switch sf.GetData().(type) {
	case *schemapb.ScalarField_BoolData:
		newSf.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: rangeSlice(sf.GetBoolData().GetData(), start, end)}}
	case *schemapb.ScalarField_IntData:
		newSf.Data = &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: rangeSlice(sf.GetIntData().GetData(), start, end)}}
	case *schemapb.ScalarField_LongData:
		newSf.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: rangeSlice(sf.GetLongData().GetData(), start, end)}}
	case *schemapb.ScalarField_FloatData:
		newSf.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: rangeSlice(sf.GetFloatData().GetData(), start, end)}}
	case *schemapb.ScalarField_DoubleData:
		newSf.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: rangeSlice(sf.GetDoubleData().GetData(), start, end)}}
	case *schemapb.ScalarField_StringData:
		newSf.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: rangeSlice(sf.GetStringData().GetData(), start, end)}}
	case *schemapb.ScalarField_BytesData:
		newSf.Data = &schemapb.ScalarField_BytesData{BytesData: &schemapb.BytesArray{Data: rangeSlice(sf.GetBytesData().GetData(), start, end)}}
	case *schemapb.ScalarField_JsonData:
		newSf.Data = &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: rangeSlice(sf.GetJsonData().GetData(), start, end)}}
	case *schemapb.ScalarField_ArrayData:
		newSf.Data = &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
			Data:        rangeSlice(sf.GetArrayData().GetData(), start, end),
			ElementType: sf.GetArrayData().GetElementType(),
		}}
	case *schemapb.ScalarField_GeometryData:
		newSf.Data = &schemapb.ScalarField_GeometryData{GeometryData: &schemapb.GeometryArray{Data: rangeSlice(sf.GetGeometryData().GetData(), start, end)}}
	case *schemapb.ScalarField_GeometryWktData:
		newSf.Data = &schemapb.ScalarField_GeometryWktData{GeometryWktData: &schemapb.GeometryWktArray{Data: rangeSlice(sf.GetGeometryWktData().GetData(), start, end)}}
	case *schemapb.ScalarField_TimestamptzData:
		newSf.Data = &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: rangeSlice(sf.GetTimestamptzData().GetData(), start, end)}}
	case *schemapb.ScalarField_MolData:
		newSf.Data = &schemapb.ScalarField_MolData{MolData: &schemapb.MolArray{Data: rangeSlice(sf.GetMolData().GetData(), start, end)}}
	}

	return newSf
}

// rangeSliceVectorField extracts a contiguous range [start, end) from vector data.
// Supported nullable vectors use compact payload data, so logical rows must be
// mapped to physical vector rows through ValidData.
func rangeSliceVectorField(vf *schemapb.VectorField, start, end int, validData []bool) (*schemapb.VectorField, error) {
	if vf == nil {
		return nil, nil
	}
	return rangeSliceVectorFieldWithOffset(&schemapb.FieldData{
		Field: &schemapb.FieldData_Vectors{Vectors: vf},
	}, start, end, validData, nil)
}

// rangeSliceVectorFieldWithOffset slices vector data for [start, end). When
// compactOffset is non-nil (sequential chunk splitting), it holds the physical
// row index at start and is advanced to dataEnd in O(end - start) without
// rescanning validData[0:start].
func rangeSliceVectorFieldWithOffset(fd *schemapb.FieldData, start, end int, validData []bool, compactOffset *int) (*schemapb.VectorField, error) {
	if start < 0 || end < start {
		return nil, merr.WrapErrServiceInternalMsg("invalid slice range [%d, %d)", start, end)
	}
	if len(validData) > 0 && len(validData) < end {
		return nil, merr.WrapErrServiceInternalMsg(
			"field fid=%d name=%q ValidData length %d is shorter than required end %d",
			fd.GetFieldId(), fd.GetFieldName(), len(validData), end)
	}
	vf := fd.GetVectors()
	if vf == nil {
		return nil, nil
	}
	dim := int(vf.GetDim())
	newVf := &schemapb.VectorField{Dim: vf.GetDim()}

	dataStart, dataEnd := start, end
	isCompactNullable := usesCompactNullableVectorData(vf, validData)
	if isCompactNullable {
		if compactOffset != nil {
			dataStart = *compactOffset
		} else {
			dataStart = 0
			for i := 0; i < start; i++ {
				if validData[i] {
					dataStart++
				}
			}
		}
		dataEnd = dataStart
		for i := start; i < end; i++ {
			if validData[i] {
				dataEnd++
			}
		}
	}
	if err := validateVectorFieldBounds(fd, start, end, validData, dataEnd); err != nil {
		return nil, err
	}
	if isCompactNullable && compactOffset != nil {
		*compactOffset = dataEnd
	}

	switch vf.GetData().(type) {
	case *schemapb.VectorField_FloatVector:
		data := vf.GetFloatVector().GetData()
		newVf.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: data[dataStart*dim : dataEnd*dim : dataEnd*dim]}}
	case *schemapb.VectorField_BinaryVector:
		bytesPerRow := dim / 8
		data := vf.GetBinaryVector()
		newVf.Data = &schemapb.VectorField_BinaryVector{BinaryVector: data[dataStart*bytesPerRow : dataEnd*bytesPerRow : dataEnd*bytesPerRow]}
	case *schemapb.VectorField_Float16Vector:
		bytesPerRow := dim * 2
		data := vf.GetFloat16Vector()
		newVf.Data = &schemapb.VectorField_Float16Vector{Float16Vector: data[dataStart*bytesPerRow : dataEnd*bytesPerRow : dataEnd*bytesPerRow]}
	case *schemapb.VectorField_Bfloat16Vector:
		bytesPerRow := dim * 2
		data := vf.GetBfloat16Vector()
		newVf.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: data[dataStart*bytesPerRow : dataEnd*bytesPerRow : dataEnd*bytesPerRow]}
	case *schemapb.VectorField_Int8Vector:
		bytesPerRow := dim // 1 byte per element
		data := vf.GetInt8Vector()
		newVf.Data = &schemapb.VectorField_Int8Vector{Int8Vector: data[dataStart*bytesPerRow : dataEnd*bytesPerRow : dataEnd*bytesPerRow]}
	case *schemapb.VectorField_SparseFloatVector:
		contents := vf.GetSparseFloatVector().GetContents()
		newVf.Data = &schemapb.VectorField_SparseFloatVector{
			SparseFloatVector: &schemapb.SparseFloatArray{
				Contents: contents[dataStart:dataEnd:dataEnd],
				Dim:      vf.GetSparseFloatVector().GetDim(),
			},
		}
	case *schemapb.VectorField_VectorArray:
		data := vf.GetVectorArray().GetData()
		var newData []*schemapb.VectorField
		if len(validData) > 0 {
			newData = make([]*schemapb.VectorField, 0, end-start)
			for i := start; i < end; i++ {
				if !validData[i] {
					emptyRow, err := typeutil.NewEmptyArrayOfVectorRow(vf.GetVectorArray().GetDim(), vf.GetVectorArray().GetElementType())
					if err != nil {
						return nil, err
					}
					newData = append(newData, emptyRow)
					continue
				}
				newData = append(newData, data[i])
			}
		} else {
			newData = data[dataStart:dataEnd:dataEnd]
		}
		newVf.Data = &schemapb.VectorField_VectorArray{
			VectorArray: &schemapb.VectorArray{
				Dim:         vf.GetVectorArray().GetDim(),
				Data:        newData,
				ElementType: vf.GetVectorArray().GetElementType(),
			},
		}
	}

	return newVf, nil
}

// sliceIDs extracts IDs at the given indices.
func sliceIDs(ids *schemapb.IDs, indices []int) *schemapb.IDs {
	if ids == nil || len(indices) == 0 {
		return nil
	}

	switch ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		data := ids.GetIntId().GetData()
		newData := make([]int64, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: newData}}}

	case *schemapb.IDs_StrId:
		data := ids.GetStrId().GetData()
		newData := make([]string, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: newData}}}
	}

	return nil
}

// sliceFieldData extracts field data at the given indices.
func sliceFieldData(fd *schemapb.FieldData, indices []int) (*schemapb.FieldData, error) {
	if fd == nil || len(indices) == 0 {
		return nil, nil
	}

	newFd := &schemapb.FieldData{
		Type:      fd.GetType(),
		FieldName: fd.GetFieldName(),
		FieldId:   fd.GetFieldId(),
		IsDynamic: fd.GetIsDynamic(),
	}

	switch fd.GetField().(type) {
	case *schemapb.FieldData_Scalars:
		newFd.Field = &schemapb.FieldData_Scalars{
			Scalars: sliceScalarField(fd.GetScalars(), indices),
		}
	case *schemapb.FieldData_Vectors:
		vectors, err := sliceVectorField(fd.GetVectors(), indices, typeutil.GetFieldDataValidData(fd))
		if err != nil {
			return nil, err
		}
		newFd.Field = &schemapb.FieldData_Vectors{
			Vectors: vectors,
		}
	case *schemapb.FieldData_StructArrays:
		fields, err := sliceStructArrayField(fd.GetStructArrays(), indices)
		if err != nil {
			return nil, err
		}
		newFd.Field = &schemapb.FieldData_StructArrays{StructArrays: fields}
	}

	// Preserve ValidData (nullable bitmap) for nullable fields.
	if validData := typeutil.GetFieldDataValidData(fd); len(validData) > 0 {
		newValidData := make([]bool, len(indices))
		for i, idx := range indices {
			newValidData[i] = validData[idx]
		}
		typeutil.SetFieldDataValidData(newFd, newValidData)
	}

	return newFd, nil
}

// sliceStructArrayField extracts struct array sub-fields at the given indices.
func sliceStructArrayField(sa *schemapb.StructArrayField, indices []int) (*schemapb.StructArrayField, error) {
	if sa == nil {
		return nil, nil
	}
	newFields := make([]*schemapb.FieldData, len(sa.GetFields()))
	for i, subFd := range sa.GetFields() {
		sliced, err := sliceFieldData(subFd, indices)
		if err != nil {
			return nil, err
		}
		newFields[i] = sliced
	}
	return &schemapb.StructArrayField{Fields: newFields}, nil
}

// sliceScalarField extracts scalar data at the given indices.
func sliceScalarField(sf *schemapb.ScalarField, indices []int) *schemapb.ScalarField {
	newSf := &schemapb.ScalarField{}

	switch sf.GetData().(type) {
	case *schemapb.ScalarField_BoolData:
		data := sf.GetBoolData().GetData()
		newData := make([]bool, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: newData}}

	case *schemapb.ScalarField_IntData:
		data := sf.GetIntData().GetData()
		newData := make([]int32, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: newData}}

	case *schemapb.ScalarField_LongData:
		data := sf.GetLongData().GetData()
		newData := make([]int64, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: newData}}

	case *schemapb.ScalarField_FloatData:
		data := sf.GetFloatData().GetData()
		newData := make([]float32, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: newData}}

	case *schemapb.ScalarField_DoubleData:
		data := sf.GetDoubleData().GetData()
		newData := make([]float64, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: newData}}

	case *schemapb.ScalarField_StringData:
		data := sf.GetStringData().GetData()
		newData := make([]string, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: newData}}

	case *schemapb.ScalarField_BytesData:
		data := sf.GetBytesData().GetData()
		newData := make([][]byte, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_BytesData{BytesData: &schemapb.BytesArray{Data: newData}}

	case *schemapb.ScalarField_JsonData:
		data := sf.GetJsonData().GetData()
		newData := make([][]byte, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: newData}}

	case *schemapb.ScalarField_ArrayData:
		data := sf.GetArrayData().GetData()
		newData := make([]*schemapb.ScalarField, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
			Data:        newData,
			ElementType: sf.GetArrayData().GetElementType(),
		}}

	case *schemapb.ScalarField_GeometryData:
		data := sf.GetGeometryData().GetData()
		newData := make([][]byte, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_GeometryData{GeometryData: &schemapb.GeometryArray{Data: newData}}

	case *schemapb.ScalarField_GeometryWktData:
		data := sf.GetGeometryWktData().GetData()
		newData := make([]string, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_GeometryWktData{GeometryWktData: &schemapb.GeometryWktArray{Data: newData}}

	case *schemapb.ScalarField_TimestamptzData:
		data := sf.GetTimestamptzData().GetData()
		newData := make([]int64, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: newData}}

	case *schemapb.ScalarField_MolData:
		data := sf.GetMolData().GetData()
		newData := make([][]byte, len(indices))
		for i, idx := range indices {
			newData[i] = data[idx]
		}
		newSf.Data = &schemapb.ScalarField_MolData{MolData: &schemapb.MolArray{Data: newData}}
	}

	return newSf
}

// sliceVectorField extracts vector data at the given logical indices.
// Supported nullable vectors use compact payload data, so logical rows must be
// mapped to physical vector rows through ValidData.
func sliceVectorField(vf *schemapb.VectorField, indices []int, validData []bool) (*schemapb.VectorField, error) {
	dim := int(vf.GetDim())
	newVf := &schemapb.VectorField{Dim: vf.GetDim()}

	var compactIdx []int
	if usesCompactNullableVectorData(vf, validData) {
		compactIdx, _ = typeutil.BuildNullableVectorDataIndices(validData)
	}
	toDataIdx := func(logicalIdx int) int {
		if compactIdx == nil {
			return logicalIdx
		}
		return compactIdx[logicalIdx]
	}

	// Count valid rows in indices for output capacity.
	validCount := 0
	for _, idx := range indices {
		di := toDataIdx(idx)
		if di >= 0 {
			validCount++
		}
	}

	switch vf.GetData().(type) {
	case *schemapb.VectorField_FloatVector:
		data := vf.GetFloatVector().GetData()
		newData := make([]float32, 0, validCount*dim)
		for _, idx := range indices {
			di := toDataIdx(idx)
			if di < 0 {
				continue
			}
			newData = append(newData, data[di*dim:(di+1)*dim]...)
		}
		newVf.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: newData}}

	case *schemapb.VectorField_BinaryVector:
		bytesPerRow := dim / 8
		data := vf.GetBinaryVector()
		newData := make([]byte, 0, validCount*bytesPerRow)
		for _, idx := range indices {
			di := toDataIdx(idx)
			if di < 0 {
				continue
			}
			newData = append(newData, data[di*bytesPerRow:(di+1)*bytesPerRow]...)
		}
		newVf.Data = &schemapb.VectorField_BinaryVector{BinaryVector: newData}

	case *schemapb.VectorField_Float16Vector:
		bytesPerRow := dim * 2
		data := vf.GetFloat16Vector()
		newData := make([]byte, 0, validCount*bytesPerRow)
		for _, idx := range indices {
			di := toDataIdx(idx)
			if di < 0 {
				continue
			}
			newData = append(newData, data[di*bytesPerRow:(di+1)*bytesPerRow]...)
		}
		newVf.Data = &schemapb.VectorField_Float16Vector{Float16Vector: newData}

	case *schemapb.VectorField_Bfloat16Vector:
		bytesPerRow := dim * 2
		data := vf.GetBfloat16Vector()
		newData := make([]byte, 0, validCount*bytesPerRow)
		for _, idx := range indices {
			di := toDataIdx(idx)
			if di < 0 {
				continue
			}
			newData = append(newData, data[di*bytesPerRow:(di+1)*bytesPerRow]...)
		}
		newVf.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: newData}

	case *schemapb.VectorField_Int8Vector:
		bytesPerRow := dim // 1 byte per element
		data := vf.GetInt8Vector()
		newData := make([]byte, 0, validCount*bytesPerRow)
		for _, idx := range indices {
			di := toDataIdx(idx)
			if di < 0 {
				continue
			}
			newData = append(newData, data[di*bytesPerRow:(di+1)*bytesPerRow]...)
		}
		newVf.Data = &schemapb.VectorField_Int8Vector{Int8Vector: newData}

	case *schemapb.VectorField_SparseFloatVector:
		contents := vf.GetSparseFloatVector().GetContents()
		newContents := make([][]byte, 0, validCount)
		for _, idx := range indices {
			di := toDataIdx(idx)
			if di < 0 {
				continue
			}
			newContents = append(newContents, contents[di])
		}
		newVf.Data = &schemapb.VectorField_SparseFloatVector{
			SparseFloatVector: &schemapb.SparseFloatArray{
				Contents: newContents,
				Dim:      vf.GetSparseFloatVector().GetDim(),
			},
		}

	case *schemapb.VectorField_VectorArray:
		srcData := vf.GetVectorArray().GetData()
		newData := make([]*schemapb.VectorField, 0, len(indices))
		for _, idx := range indices {
			di := toDataIdx(idx)
			if di < 0 {
				continue
			}
			if len(validData) > 0 && !validData[idx] {
				emptyRow, err := typeutil.NewEmptyArrayOfVectorRow(vf.GetVectorArray().GetDim(), vf.GetVectorArray().GetElementType())
				if err != nil {
					return nil, err
				}
				newData = append(newData, emptyRow)
				continue
			}
			newData = append(newData, srcData[di])
		}
		newVf.Data = &schemapb.VectorField_VectorArray{
			VectorArray: &schemapb.VectorArray{
				Dim:         vf.GetVectorArray().GetDim(),
				Data:        newData,
				ElementType: vf.GetVectorArray().GetElementType(),
			},
		}
	}

	return newVf, nil
}

func usesCompactNullableVectorData(vf *schemapb.VectorField, validData []bool) bool {
	if len(validData) == 0 {
		return false
	}
	switch vf.GetData().(type) {
	case *schemapb.VectorField_FloatVector,
		*schemapb.VectorField_BinaryVector,
		*schemapb.VectorField_Float16Vector,
		*schemapb.VectorField_Bfloat16Vector,
		*schemapb.VectorField_Int8Vector,
		*schemapb.VectorField_SparseFloatVector:
		return true
	default:
		return false
	}
}

// rowSizeCalculator estimates a row's column bytes before the reducer copies
// the row. Batch uses the estimate for its output quota; ReduceStream uses it
// to decide when to emit a Chunk.
type rowSizeCalculator struct {
	fields         []*schemapb.FieldData
	computedFields []*schemapb.FieldData
	compactIndices [][]int
	// The cursor computes compact slots as rows advance; Batch's compactIndices stores a slot per row.
	compactIndexCursor *typeutil.FieldDataIdxComputer
	groupFields        []*schemapb.FieldData
	groupIndices       [][]int

	// arrowFixed is the summed per-row size of the Arrow columns whose width is
	// constant, and arrowVarLen holds the ones whose is not. Both are zero on
	// the protobuf path.
	//
	// Without these the maxOutputSize guard is blind on the Arrow path: the
	// user columns are not in FieldsData there -- the export leaves only the
	// system columns behind -- so rowSize would return the size of a Timestamp
	// and nothing else. For a 128-dim float vector schema that is 8 bytes
	// against a real 536, a 67x undercount, and it grows with the vector width.
	// The guard's whole job is to refuse before materializing, so a silent
	// undercount turns it into "materialize twice, then refuse one hop later".
	arrowFixed  int64
	arrowVarLen []varLenArrowCol
	// arrowNullable are the nullable VECTOR columns, and ONLY those. The
	// protobuf side charges 0 for a null row of a compact-nullable vector
	// (a -1 entry in compactIndices), so charging the full width here would
	// trip the guard earlier on the Arrow path than on the protobuf one.
	//
	// Nullable SCALARS must NOT be in here. compactIndices is only populated
	// for IsCompactNullableVectorFieldData, and the scalar branch of
	// fieldElementSize returns the fixed width
	// unconditionally -- it never looks at validity. So a nullable scalar is
	// charged its full width on the protobuf path, and anything else here
	// undercounts, which is the exact failure class this calculator exists to
	// close. See TestRowSizeChargesNullableScalarLikeProtobuf.
	arrowNullable []nullableArrowCol
}

// newRowSizeCalculator prepares compact vector indexes for sizing Query rows
// in any order without rescanning validity flags.
func newRowSizeCalculator(result *internalpb.RetrieveResults) *rowSizeCalculator {
	fieldsData := result.GetFieldsData()
	c := &rowSizeCalculator{
		fields:         fieldsData,
		computedFields: result.GetComputedResults(),
		compactIndices: make([][]int, len(fieldsData)),
	}
	for fieldIdx, fd := range fieldsData {
		if typeutil.IsCompactNullableVectorFieldData(fd) {
			indices, _ := typeutil.BuildNullableVectorDataIndices(typeutil.GetFieldDataValidData(fd))
			c.compactIndices[fieldIdx] = indices
		}
	}
	return c
}

// withArrowRecord adds the user output columns a result carries as Arrow rather
// than as FieldsData. A nil record leaves the calculator unchanged.
//
// The widths mirror calcFieldElementSizeWithCompactIndex exactly, which is what
// makes the guard trip at the same row count on both transports: the export
// maps every dense vector to fixed_size_binary(dim*elemSize), so its ByteWidth
// IS the protobuf per-row size, and INT8/INT16 arrive widened to int32, which
// is also what protobuf counts.
func (c *rowSizeCalculator) withArrowRecord(rec arrow.Record) *rowSizeCalculator {
	if rec == nil {
		return c
	}
	for i := 0; i < int(rec.NumCols()); i++ {
		col := rec.Column(i)
		// fixedByteWidth is the gather path's own classifier. Sharing it is the
		// point: this calculator's widths have to agree with what the gather
		// produces, and two copies of the rule is exactly how that stops being
		// true.
		if w, ok := fixedByteWidth(col.DataType()); ok {
			// Only a VECTOR column skips its width on a null row, matching the
			// protobuf side's compactIdx test. Every dense vector arrives as
			// fixed_size_binary; a nullable fixed-width SCALAR is charged
			// unconditionally there, so it must be charged unconditionally
			// here too or the guard trips at different row counts on the two
			// transports.
			if col.DataType().ID() == arrow.FIXED_SIZE_BINARY && col.NullN() != 0 {
				c.arrowNullable = append(c.arrowNullable,
					nullableArrowCol{col: col, width: int64(w)})
			} else {
				c.arrowFixed += int64(w)
			}
			continue
		}
		if col.DataType().ID() == arrow.BOOL {
			// Rejected by fixedByteWidth because Arrow bit-packs it, but
			// protobuf counts a byte per bool.
			c.arrowFixed++
			continue
		}
		// VARCHAR, JSON and geometry: per-row length, read from the offsets.
		// Sparse vectors never reach an Arrow column (see varLenOffsets).
		c.arrowVarLen = append(c.arrowVarLen, varLenArrowCol{
			offsets: varLenOffsets(col),
			col:     col,
			rows:    col.Len(),
		})
	}
	return c
}

// rowSize sums the column bytes at logical rowIdx, including computed columns
// and any group or Arrow columns supplied to this calculator.
func (c *rowSizeCalculator) rowSize(rowIdx int64) int64 {
	var size int64
	if c.compactIndexCursor != nil {
		dataRows := c.compactIndexCursor.Compute(rowIdx)
		for i, field := range c.fields {
			size += calcFieldElementSizeWithDataRow(field, int(rowIdx), int(dataRows[i]))
		}
		for _, field := range c.computedFields {
			size += calcFieldElementSizeWithDataRow(field, int(rowIdx), int(rowIdx))
		}
		for i, field := range c.groupFields {
			dataRow := int(rowIdx)
			if slots := c.groupIndices[i]; slots != nil && dataRow < len(slots) {
				dataRow = slots[dataRow]
			} else if valid := typeutil.GetFieldDataValidData(field); dataRow < len(valid) && !valid[dataRow] {
				dataRow = -1 // The group writer zero-fills null keys.
			}
			size += fieldElementSize(field, dataRow)
		}
		return size
	}
	for fieldIdx, fd := range c.fields {
		size += calcFieldElementSizeWithCompactIndex(fd, int(rowIdx), c.compactIndices[fieldIdx])
	}
	for _, fd := range c.computedFields {
		size += calcFieldElementSize(fd, int(rowIdx))
	}
	size += c.arrowFixed
	for _, nc := range c.arrowNullable {
		if int(rowIdx) < nc.col.Len() && !nc.col.IsNull(int(rowIdx)) {
			size += nc.width
		}
	}
	for _, vc := range c.arrowVarLen {
		size += vc.valueLen(int(rowIdx))
	}
	return size
}

// nullableArrowCol is a fixed-width Arrow column that has nulls, so its
// contribution has to be decided per row rather than summed once.
type nullableArrowCol struct {
	col   arrow.Array
	width int64
}

// varLenArrowCol is a variable-length Arrow column with its offset buffer
// already resolved.
//
// rowSize runs once per INPUT row -- more rows than the output on a
// multi-segment requery -- so the per-row body has to be arithmetic, not
// interface dispatch. Reading Len/IsNull/ValueLen through arrow.Array measured
// ~6.7x slower over 10k rows than indexing the offsets directly, in a
// standalone harness during this change -- no in-tree benchmark, so the ratio
// is indicative rather than reproducible. This is the
// same hoisting gatherFixedWidth does with its `source` struct, for the same
// reason; rowSize just did not have it.
//
// offsets is nil for a type with no offset buffer, in which case the column
// contributes 0 and the fallback path is never taken.
type varLenArrowCol struct {
	offsets []int32
	col     arrow.Array
	rows    int
}

// valueLen is the byte length of row's value, or 0 if the row is absent or null.
func (v varLenArrowCol) valueLen(row int) int64 {
	if v.offsets == nil || row < 0 || row >= v.rows {
		return 0
	}
	if v.col.IsNull(row) {
		return 0
	}
	return int64(v.offsets[row+1] - v.offsets[row])
}

// varLenOffsets returns the offset buffer of the variable-length types the
// retrieve export emits: utf8 for VARCHAR, binary for JSON/geometry.
//
// The vector-of-vector and sparse types never reach an Arrow column --
// WorthCarryingAsArrow leaves them in fields_data, where the protobuf
// accounting measures them -- so there is no list case, and adding one would
// need to match proto.Size rather than the payload length. Anything else
// returns nil and contributes 0, matching
// calcFieldElementSizeWithCompactIndex's behavior for payloads it cannot
// measure.
func varLenOffsets(col arrow.Array) []int32 {
	var offs []int32
	switch v := col.(type) {
	case *array.String:
		offs = v.ValueOffsets()
	case *array.Binary:
		offs = v.ValueOffsets()
	default:
		return nil
	}
	// valueLen reads offs[row+1], so a buffer with no final offset is unusable.
	// Both builders always append it, even for zero rows, so this is belt and
	// braces rather than a reachable case.
	if len(offs) == 0 {
		return nil
	}
	return offs
}

// calcRowSize is a convenience wrapper for one-off checks. Hot merge loops
// should create one rowSizeCalculator per result and reuse it.
func calcRowSize(result *internalpb.RetrieveResults, rowIdx int64) int64 {
	return newRowSizeCalculator(result).rowSize(rowIdx)
}

// calcFieldElementSize sizes one value at logical rowIdx, building a compact
// vector index if needed. Use a prepared calculator for repeated calls.
func calcFieldElementSize(fd *schemapb.FieldData, rowIdx int) int64 {
	var compactIdx []int
	if typeutil.IsCompactNullableVectorFieldData(fd) {
		compactIdx, _ = typeutil.BuildNullableVectorDataIndices(typeutil.GetFieldDataValidData(fd))
	}
	return calcFieldElementSizeWithCompactIndex(fd, rowIdx, compactIdx)
}

// calcFieldElementSizeWithCompactIndex uses a prepared lookup to map a logical
// row to its payload slot. A nil lookup means the two indexes are the same.
func calcFieldElementSizeWithCompactIndex(fd *schemapb.FieldData, rowIdx int, compactIdx []int) int64 {
	if compactIdx != nil {
		if rowIdx < 0 || rowIdx >= len(compactIdx) || compactIdx[rowIdx] < 0 {
			return 0
		}
		rowIdx = compactIdx[rowIdx]
	}
	return fieldElementSize(fd, rowIdx)
}

// calcFieldElementSizeWithDataRow checks vector validity at the logical row,
// then sizes the value at the already resolved payload slot dataRow.
func calcFieldElementSizeWithDataRow(field *schemapb.FieldData, row, dataRow int) int64 {
	if field.GetVectors() != nil {
		if valid := typeutil.GetFieldDataValidData(field); row < len(valid) && !valid[row] {
			return 0
		}
	}
	return fieldElementSize(field, dataRow)
}

// fieldElementSize applies the byte-counting rule for one field at a resolved
// payload slot. It does not map logical rows to compact slots.
func fieldElementSize(fd *schemapb.FieldData, rowIdx int) int64 {
	if scalars := fd.GetScalars(); scalars != nil {
		switch data := scalars.GetData().(type) {
		case *schemapb.ScalarField_BoolData:
			return 1
		case *schemapb.ScalarField_IntData:
			return 4
		case *schemapb.ScalarField_LongData:
			return 8
		case *schemapb.ScalarField_FloatData:
			return 4
		case *schemapb.ScalarField_DoubleData:
			return 8
		case *schemapb.ScalarField_StringData:
			d := data.StringData.GetData()
			if rowIdx >= 0 && rowIdx < len(d) {
				return int64(len(d[rowIdx]))
			}
			return 0
		case *schemapb.ScalarField_BytesData:
			d := data.BytesData.GetData()
			if rowIdx >= 0 && rowIdx < len(d) {
				return int64(len(d[rowIdx]))
			}
			return 0
		case *schemapb.ScalarField_JsonData:
			d := data.JsonData.GetData()
			if rowIdx >= 0 && rowIdx < len(d) {
				return int64(len(d[rowIdx]))
			}
			return 0
		case *schemapb.ScalarField_ArrayData:
			d := data.ArrayData.GetData()
			if rowIdx >= 0 && rowIdx < len(d) {
				return int64(proto.Size(d[rowIdx]))
			}
			return 0
		case *schemapb.ScalarField_GeometryData:
			d := data.GeometryData.GetData()
			if rowIdx >= 0 && rowIdx < len(d) {
				return int64(len(d[rowIdx]))
			}
			return 0
		case *schemapb.ScalarField_GeometryWktData:
			d := data.GeometryWktData.GetData()
			if rowIdx >= 0 && rowIdx < len(d) {
				return int64(len(d[rowIdx]))
			}
			return 0
		case *schemapb.ScalarField_TimestamptzData:
			return 8
		case *schemapb.ScalarField_MolData:
			d := data.MolData.GetData()
			if rowIdx >= 0 && rowIdx < len(d) {
				return int64(len(d[rowIdx]))
			}
			return 0
		}
	}
	if vectors := fd.GetVectors(); vectors != nil {
		if rowIdx < 0 {
			return 0
		}
		dim := int(vectors.GetDim())
		switch vectors.GetData().(type) {
		case *schemapb.VectorField_FloatVector:
			return int64(dim * 4)
		case *schemapb.VectorField_BinaryVector:
			return int64(dim / 8)
		case *schemapb.VectorField_Float16Vector:
			return int64(dim * 2)
		case *schemapb.VectorField_Bfloat16Vector:
			return int64(dim * 2)
		case *schemapb.VectorField_Int8Vector:
			return int64(dim)
		case *schemapb.VectorField_SparseFloatVector:
			contents := vectors.GetSparseFloatVector().GetContents()
			if rowIdx < len(contents) {
				return int64(len(contents[rowIdx]))
			}
			return 0
		case *schemapb.VectorField_VectorArray:
			d := vectors.GetVectorArray().GetData()
			if rowIdx < len(d) {
				return int64(proto.Size(d[rowIdx]))
			}
			return 0
		}
	}
	if children := fd.GetStructArrays().GetFields(); len(children) > 0 {
		var size int64
		for _, child := range children {
			size += calcFieldElementSizeWithDataRow(child, rowIdx, rowIdx)
		}
		return size
	}
	return 0
}

// getFieldValue extracts the value at rowIdx from field data
// Returns (value, isNull)
func getFieldValue(fd *schemapb.FieldData, rowIdx int) (any, bool) {
	// Check valid_data for nullable fields
	validData := typeutil.GetFieldDataValidData(fd)
	if len(validData) > rowIdx && !validData[rowIdx] {
		return nil, true
	}

	scalars := fd.GetScalars()
	if scalars == nil {
		return nil, true
	}

	switch scalars.GetData().(type) {
	case *schemapb.ScalarField_BoolData:
		data := scalars.GetBoolData().GetData()
		if rowIdx >= len(data) {
			return nil, true
		}
		return data[rowIdx], false

	case *schemapb.ScalarField_IntData:
		data := scalars.GetIntData().GetData()
		if rowIdx >= len(data) {
			return nil, true
		}
		return data[rowIdx], false

	case *schemapb.ScalarField_LongData:
		data := scalars.GetLongData().GetData()
		if rowIdx >= len(data) {
			return nil, true
		}
		return data[rowIdx], false

	case *schemapb.ScalarField_TimestamptzData:
		data := scalars.GetTimestamptzData().GetData()
		if rowIdx >= len(data) {
			return nil, true
		}
		return data[rowIdx], false

	case *schemapb.ScalarField_FloatData:
		data := scalars.GetFloatData().GetData()
		if rowIdx >= len(data) {
			return nil, true
		}
		return data[rowIdx], false

	case *schemapb.ScalarField_DoubleData:
		data := scalars.GetDoubleData().GetData()
		if rowIdx >= len(data) {
			return nil, true
		}
		return data[rowIdx], false

	case *schemapb.ScalarField_StringData:
		data := scalars.GetStringData().GetData()
		if rowIdx >= len(data) {
			return nil, true
		}
		return data[rowIdx], false
	}

	return nil, true
}

// getRowCount returns the number of rows in the result.
func getRowCount(result *internalpb.RetrieveResults) int {
	// Try to get count from IDs first (most reliable)
	if idCount := typeutil.GetSizeOfIDs(result.GetIds()); idCount > 0 {
		return idCount
	}

	// Fall back to field data
	if len(result.GetFieldsData()) == 0 {
		return 0
	}

	fd := result.GetFieldsData()[0]
	if validData := typeutil.GetFieldDataValidData(fd); len(validData) > 0 {
		return len(validData)
	}
	if fd.GetScalars() != nil {
		switch data := fd.GetScalars().GetData().(type) {
		case *schemapb.ScalarField_BoolData:
			return len(data.BoolData.GetData())
		case *schemapb.ScalarField_IntData:
			return len(data.IntData.GetData())
		case *schemapb.ScalarField_LongData:
			return len(data.LongData.GetData())
		case *schemapb.ScalarField_FloatData:
			return len(data.FloatData.GetData())
		case *schemapb.ScalarField_DoubleData:
			return len(data.DoubleData.GetData())
		case *schemapb.ScalarField_StringData:
			return len(data.StringData.GetData())
		case *schemapb.ScalarField_JsonData:
			return len(data.JsonData.GetData())
		case *schemapb.ScalarField_ArrayData:
			return len(data.ArrayData.GetData())
		case *schemapb.ScalarField_GeometryData:
			return len(data.GeometryData.GetData())
		case *schemapb.ScalarField_GeometryWktData:
			return len(data.GeometryWktData.GetData())
		case *schemapb.ScalarField_TimestamptzData:
			return len(data.TimestamptzData.GetData())
		case *schemapb.ScalarField_MolData:
			return len(data.MolData.GetData())
		}
	}
	if fd.GetVectors() != nil {
		dim := int(fd.GetVectors().GetDim())
		if dim == 0 {
			return 0
		}
		switch data := fd.GetVectors().GetData().(type) {
		case *schemapb.VectorField_FloatVector:
			return len(data.FloatVector.GetData()) / dim
		case *schemapb.VectorField_BinaryVector:
			return len(data.BinaryVector) / (dim / 8)
		case *schemapb.VectorField_Float16Vector:
			return len(data.Float16Vector) / (dim * 2)
		case *schemapb.VectorField_Bfloat16Vector:
			return len(data.Bfloat16Vector) / (dim * 2)
		case *schemapb.VectorField_Int8Vector:
			return len(data.Int8Vector) / dim
		case *schemapb.VectorField_SparseFloatVector:
			return len(data.SparseFloatVector.GetContents())
		case *schemapb.VectorField_VectorArray:
			return len(data.VectorArray.GetData())
		}
	}
	if fd.GetStructArrays() != nil && len(fd.GetStructArrays().GetFields()) > 0 {
		// Use the first sub-field's row count
		return getRowCount(&internalpb.RetrieveResults{
			FieldsData: []*schemapb.FieldData{fd.GetStructArrays().GetFields()[0]},
		})
	}
	return 0
}

// compareFloats orders NaN after every other value and equal to itself, so the
// comparison is a total order. It matches comparePrimitiveAsc in segcore.
func compareFloats[T float32 | float64](a, b T) int {
	aNaN, bNaN := math.IsNaN(float64(a)), math.IsNaN(float64(b))
	switch {
	case aNaN && bNaN:
		return 0
	case aNaN:
		return 1
	case bNaN:
		return -1
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// compareValues compares two non-null values of the given data type
// Returns -1 if a < b, 0 if equal, 1 if a > b.
// For Float and Double, NaN is greater than every other value.
func compareValues(a, b any, dataType schemapb.DataType) int {
	switch dataType {
	case schemapb.DataType_Bool:
		va := a.(bool)
		vb := b.(bool)
		if !va && vb {
			return -1
		}
		if va && !vb {
			return 1
		}
		return 0

	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		va := a.(int32)
		vb := b.(int32)
		if va < vb {
			return -1
		}
		if va > vb {
			return 1
		}
		return 0

	case schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
		va := a.(int64)
		vb := b.(int64)
		if va < vb {
			return -1
		}
		if va > vb {
			return 1
		}
		return 0

	case schemapb.DataType_Float:
		return compareFloats(a.(float32), b.(float32))

	case schemapb.DataType_Double:
		return compareFloats(a.(float64), b.(float64))

	case schemapb.DataType_String, schemapb.DataType_VarChar:
		va := a.(string)
		vb := b.(string)
		if va < vb {
			return -1
		}
		if va > vb {
			return 1
		}
		return 0
	}

	return 0
}
