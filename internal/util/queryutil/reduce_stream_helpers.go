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

package queryutil

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GetRowCount returns the number of rows using the shared Query helper.
func GetRowCount(result *internalpb.RetrieveResults) int {
	return getRowCount(result)
}

// RowRef lets ReduceStream reuse the existing row selection without conversion.
type RowRef = rowRef

// NewRowRef identifies one row in the input result slice.
func NewRowRef(resultIdx int, rowIdx int64) RowRef {
	return rowRef{resultIdx: resultIdx, rowIdx: rowIdx}
}

// BuildMergedRetrieveResults copies selected rows using the shared Query helpers.
func BuildMergedRetrieveResults(results []*internalpb.RetrieveResults, rows []RowRef, schema *schemapb.CollectionSchema) (*internalpb.RetrieveResults, error) {
	return buildMergedRetrieveResults(results, rows, schema)
}

// ValidateRetrieveResultBounds validates IDs, ValidData, ElementIndices, and
// vector column lengths for [0, rowCount) and returns a per-vector-field physical
// cursor slice for sequential RangeSliceRetrieveResults calls.
func ValidateRetrieveResultBounds(result *internalpb.RetrieveResults, rowCount int) ([]int, error) {
	return validateRetrieveResultBounds(result, rowCount)
}

// RangeSliceRetrieveResults extracts a contiguous row range [start, end) using zero-copy sub-slicing.
// Passing compactOffsets from ValidateRetrieveResultBounds avoids rescanning compact nullable ValidData.
func RangeSliceRetrieveResults(result *internalpb.RetrieveResults, start, end int, compactOffsets []int) (*internalpb.RetrieveResults, error) {
	return rangeSliceRetrieveResultsWithOffsets(result, start, end, compactOffsets)
}

// PrepareComputedResults validates incoming computed columns and returns empty typed columns.
func PrepareComputedResults(results []*internalpb.RetrieveResults) ([]*schemapb.FieldData, error) {
	return prepareComputedResults(results)
}

// IndexComputedResults aligns computed columns by name without rescanning payloads.
func IndexComputedResults(results []*internalpb.RetrieveResults) ([]*schemapb.FieldData, []map[string]*schemapb.FieldData, error) {
	return indexComputedResults(results)
}

// AppendComputedField copies a selected value with the shared computed-column validity rules.
func AppendComputedField(dst, src *schemapb.FieldData, row int64, previous int) {
	appendComputedField(dst, src, []int64{row}, previous)
}

// ComparePK uses the existing Query primary-key ordering.
func ComparePK(a, b any) int {
	return comparePK(a, b)
}

// CompareFieldDataRows uses the existing Query scalar and NULL ordering.
func CompareFieldDataRows(left *schemapb.FieldData, leftIndex int, right *schemapb.FieldData, rightIndex int, dataType schemapb.DataType, ascending, nullsFirst bool) int {
	return compareFieldDataRows(left, leftIndex, right, rightIndex, dataType, ascending, nullsFirst)
}

// ExtractTimestamps returns the existing Query timestamp column, if present.
func ExtractTimestamps(result *internalpb.RetrieveResults) []int64 {
	return extractTimestamps(result)
}

// ValidateElementLevelConsistency applies the shared Query element checks.
func ValidateElementLevelConsistency(results []*internalpb.RetrieveResults, rows []RowRef) error {
	return validateElementLevelConsistency(results, rows)
}

// NewRowSizeCalculator prepares Query quota accounting for arbitrary row order.
func NewRowSizeCalculator(result *internalpb.RetrieveResults) *rowSizeCalculator {
	return newRowSizeCalculator(result)
}

// NewOrderedRowSizeCalculator prepares Chunk sizing with a vector cursor and
// compact group-key lookups for rows consumed in source order.
func NewOrderedRowSizeCalculator(fields, computed, groups []*schemapb.FieldData) *rowSizeCalculator {
	c := &rowSizeCalculator{
		fields:             fields,
		computedFields:     computed,
		compactIndexCursor: typeutil.NewFieldDataIdxComputer(fields),
		groupFields:        groups,
		groupIndices:       make([][]int, len(groups)),
	}
	for i, field := range groups {
		c.groupIndices[i] = typeutil.CompactScalarDataIndices(field)
	}
	return c
}

// RowSize returns the estimated column bytes at the given logical row.
func (c *rowSizeCalculator) RowSize(rowIdx int64) int64 {
	return c.rowSize(rowIdx)
}

// IDsRowSize counts the bytes of one primary key, if this result carries IDs.
func IDsRowSize(ids *schemapb.IDs, row int64) (int, error) {
	if ids.GetIdField() == nil {
		return 0, nil
	}
	if row < 0 || row >= int64(typeutil.GetSizeOfIDs(ids)) {
		return 0, merr.WrapErrServiceInternalMsg("Unit ID row %d is out of range", row)
	}
	if strings := ids.GetStrId(); strings != nil {
		return len(strings.GetData()[row]), nil
	}
	return 8, nil
}
