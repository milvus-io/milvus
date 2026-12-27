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
	"fmt"
	"sort"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"

	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func init() {
	MustRegisterOperator(
		types.OpTypeSort,
		statelessOperatorFactory(NewSortOpFromRepr),
	)
}

// SortOp sorts the DataFrame by a column.
// Note: Uses BaseOp.inputs[0] as the sort column name.
// Each chunk is sorted independently (per-query sorting for search results).
// When tieBreakCol is set, ties on the primary sort column are broken by that
// column in ascending order (e.g., sort by $score DESC, then $id ASC).
type SortOp struct {
	BaseOp
	desc        bool
	tieBreakCol string // optional: column name for tie-breaking (ascending)
}

func newSortOp(column string, desc bool, tieBreakCol string) *SortOp {
	inputs := []string{column}
	if tieBreakCol != "" && tieBreakCol != column {
		inputs = append(inputs, tieBreakCol)
	}
	return &SortOp{
		BaseOp: BaseOp{
			inputs:  inputs,
			outputs: []string{}, // Sort doesn't produce new columns
		},
		desc:        desc,
		tieBreakCol: tieBreakCol,
	}
}

// Column returns the sort column name.
func (o *SortOp) Column() string {
	if len(o.inputs) > 0 {
		return o.inputs[0]
	}
	return ""
}

func (o *SortOp) Name() string { return "Sort" }

// Inputs and Outputs are inherited from BaseOp

func (o *SortOp) Execute(ctx *types.FuncContext, input *DataFrame) (*OperatorResult, error) {
	column := o.Column()
	sortCol := input.Column(column)
	if sortCol == nil {
		return nil, merr.WrapErrServiceInternalMsg("sort_op: column %q not found", column)
	}

	// Validate sort column type is comparable
	if !isComparableType(sortCol.DataType()) {
		return nil, merr.WrapErrParameterInvalidMsg("sort_op: column %s has non-comparable type %s", column, sortCol.DataType().Name())
	}

	// Resolve optional tie-break column
	var tieBreakCol *arrow.Chunked
	if o.tieBreakCol != "" {
		tieBreakCol = input.Column(o.tieBreakCol)
		if tieBreakCol != nil && !isComparableType(tieBreakCol.DataType()) {
			tieBreakCol = nil // ignore non-comparable tie-break column
		}
	}

	selection := &RowSelection{Chunks: make([]ChunkSelection, input.NumChunks())}

	// Process each chunk independently
	for chunkIdx := range input.NumChunks() {
		sortChunk := sortCol.Chunk(chunkIdx)
		chunkLen := sortChunk.Len()

		// Resolve tie-break chunk for this chunk index
		var tbChunk arrow.Array
		if tieBreakCol != nil {
			tbChunk = tieBreakCol.Chunk(chunkIdx)
		}

		// Build sort indices
		indices := make([]int, chunkLen)
		for i := range chunkLen {
			indices[i] = i
		}

		sortRowIndices(indices, sortChunk, tbChunk, o.desc)
		selection.Chunks[chunkIdx] = RowIndices(indices)
	}
	return &OperatorResult{Selection: selection}, nil
}

// sortRowIndices compares rows in the original Arrow arrays. Both Sort and
// GroupBy put nulls last in either direction and break ties in ascending order.
func sortRowIndices(indices []int, values, ties arrow.Array, desc bool) {
	if len(indices) < 2 {
		return
	}
	less, fast := makeArrayRowLess(values, ties, desc)
	if !fast {
		less = func(i, j int) bool {
			iNull, jNull := values.IsNull(i), values.IsNull(j)
			if iNull != jNull {
				return !iNull
			}
			if !iNull {
				if cmp := compareArrayValues(values, i, j); cmp != 0 {
					if desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return ties != nil && compareArrayValues(ties, i, j) < 0
		}
	}
	sort.SliceStable(indices, func(i, j int) bool {
		return less(indices[i], indices[j])
	})
}

type rowLessFunc func(i, j int) bool

func makeArrayRowLess(sortArr arrow.Array, tieArr arrow.Array, desc bool) (rowLessFunc, bool) {
	if !desc {
		return nil, false
	}
	if scoreArr, ok := sortArr.(*array.Float32); ok && scoreArr.NullN() == 0 {
		if idArr, ok := tieArr.(*array.Int64); ok && idArr.NullN() == 0 {
			return func(i, j int) bool {
				if cmp := typeutil.ScalarCompare(scoreArr.Value(i), scoreArr.Value(j)); cmp != 0 {
					return cmp > 0
				}
				return idArr.Value(i) < idArr.Value(j)
			}, true
		}
	}
	return nil, false
}

// isComparableType checks if an Arrow data type is comparable for sorting.
func isComparableType(dt arrow.DataType) bool {
	switch dt.ID() {
	// Note: LARGE_STRING is declared here for completeness but compareArrayValues
	// does not handle *array.LargeString yet. In practice Milvus VARCHAR fields
	// map to arrow.STRING, so LARGE_STRING columns are not expected.
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64,
		arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64,
		arrow.FLOAT32, arrow.FLOAT64,
		arrow.STRING, arrow.LARGE_STRING:
		return true
	default:
		return false
	}
}

func (o *SortOp) String() string {
	order := "ASC"
	if o.desc {
		order = "DESC"
	}
	if o.tieBreakCol != "" {
		return fmt.Sprintf("Sort(%s %s, %s ASC)", o.Column(), order, o.tieBreakCol)
	}
	return fmt.Sprintf("Sort(%s %s)", o.Column(), order)
}

// compareArrayValues compares values in ascending order with nulls last.
func compareArrayValues(arr arrow.Array, i, j int) int {
	if arr.IsNull(i) && arr.IsNull(j) {
		return 0
	}
	if arr.IsNull(i) {
		return 1
	}
	if arr.IsNull(j) {
		return -1
	}

	switch a := arr.(type) {
	case *array.Int8:
		return compareTyped(a, i, j)
	case *array.Int16:
		return compareTyped(a, i, j)
	case *array.Int32:
		return compareTyped(a, i, j)
	case *array.Int64:
		return compareTyped(a, i, j)
	case *array.Uint8:
		return compareTyped(a, i, j)
	case *array.Uint16:
		return compareTyped(a, i, j)
	case *array.Uint32:
		return compareTyped(a, i, j)
	case *array.Uint64:
		return compareTyped(a, i, j)
	case *array.Float32:
		return compareTyped(a, i, j)
	case *array.Float64:
		return compareTyped(a, i, j)
	case *array.String:
		return compareTyped(a, i, j)
	default:
		return 0
	}
}

// NewSortOpFromRepr creates a SortOp from an OperatorRepr.
func NewSortOpFromRepr(repr *OperatorRepr) (Operator, error) {
	if len(repr.Inputs) == 0 {
		return nil, merr.WrapErrParameterMissingMsg("sort_op: column is required")
	}
	if len(repr.Inputs) > 2 {
		return nil, merr.WrapErrParameterInvalidMsg("sort_op: expects at most 2 input columns, got %d", len(repr.Inputs))
	}

	reader := types.NewParamReader("sort_op", repr.Params)
	desc, err := reader.Bool("desc", false, false)
	if err != nil {
		return nil, err
	}

	column := repr.Inputs[0]
	tieBreakCol := types.IDFieldName
	if len(repr.Inputs) > 1 {
		tieBreakCol = repr.Inputs[1]
	}
	return newSortOp(column, desc, tieBreakCol), nil
}
