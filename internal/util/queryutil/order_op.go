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
	"container/heap"
	"context"
	"sort"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// OrderByLimitOperator sorts a single RetrieveResult by ORDER BY fields
// and truncates to topK results using heap-based partial sort O(N log K).
//
// Field position modes:
//   - Auto-resolve (fieldPositions == nil at construction): positions are resolved
//     at Run time by matching FieldID in FieldsData. Used for plain PK-sort
//     where field layout is not predictable.
//   - Explicit (fieldPositions != nil): ORDER BY field i is at
//     FieldsData[fieldPositions[i]]. Used for GROUP BY + ORDER BY where
//     the layout is [group_cols, agg_cols].
type OrderByLimitOperator struct {
	orderByFields  []*orderby.OrderByField
	fieldPositions []int // nil = resolve by FieldID
	topK           int64 // max results to keep (offset+limit); <= 0 = unlimited
}

// NewOrderByLimitOperator creates an operator that auto-resolves field positions
// at Run time by matching FieldID in FieldsData.
func NewOrderByLimitOperator(orderByFields []*orderby.OrderByField, topK int64) *OrderByLimitOperator {
	return &OrderByLimitOperator{
		orderByFields: orderByFields,
		topK:          topK,
	}
}

// NewOrderByLimitOperatorWithPositions creates an operator with explicit field positions.
// fieldPositions[i] specifies the FieldsData index for ORDER BY field i.
func NewOrderByLimitOperatorWithPositions(orderByFields []*orderby.OrderByField, fieldPositions []int, topK int64) *OrderByLimitOperator {
	return &OrderByLimitOperator{
		orderByFields:  orderByFields,
		fieldPositions: fieldPositions,
		topK:           topK,
	}
}

func (op *OrderByLimitOperator) Name() string {
	return OpOrderByLimit
}

// Run sorts a single RetrieveResult by ORDER BY fields and truncates to topK.
// Input[0]: *internalpb.RetrieveResults (single unsorted result)
// Output[0]: *internalpb.RetrieveResults (sorted + truncated result)
func (op *OrderByLimitOperator) Run(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
	_, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "OrderByLimitOperator")
	defer sp.End()

	result := inputs[0].(*internalpb.RetrieveResults)

	if result == nil || len(result.GetFieldsData()) == 0 {
		return []any{result}, nil
	}

	indices, err := SelectTopKRowIndices(result, op.orderByFields, op.fieldPositions, op.topK)
	if err != nil {
		return nil, err
	}
	if len(indices) <= 1 && len(indices) == getRowCount(result) {
		return []any{result}, nil
	}

	sorted, err := op.reorderResult(result, indices)
	if err != nil {
		return nil, err
	}
	return []any{sorted}, nil
}

// SelectTopKRowIndices returns input-relative row indices in ORDER BY order.
// A positive topK returns at most the first topK rows. A non-positive topK
// returns every row in sorted order. Callers can use the returned indices to
// select ordinary result columns and transient per-row finalize references in
// lockstep without first materializing all aggregate payloads.
func SelectTopKRowIndices(
	result *internalpb.RetrieveResults,
	orderByFields []*orderby.OrderByField,
	fieldPositions []int,
	topK int64,
) ([]int, error) {
	if result == nil {
		return nil, nil
	}

	if fieldPositions == nil {
		fieldPositions = make([]int, len(orderByFields))
		for i, field := range orderByFields {
			fieldPositions[i] = -1
			for j, fd := range result.GetFieldsData() {
				if fd.GetFieldId() == field.FieldID {
					fieldPositions[i] = j
					break
				}
			}
			if fieldPositions[i] < 0 {
				return nil, merr.WrapErrParameterInvalidMsg("ORDER BY field '%s' (ID=%d) not found in result FieldsData", field.FieldName, field.FieldID)
			}
		}
	}

	rowCount := getRowCount(result)
	if rowCount == 0 {
		return []int{}, nil
	}
	selector := &OrderByLimitOperator{
		orderByFields:  orderByFields,
		fieldPositions: fieldPositions,
	}
	if topK > 0 && topK < int64(rowCount) {
		// The conversion is safe because topK is positive and smaller than an int row count.
		return selector.partialSort(result, rowCount, int(topK)), nil
	}

	indices := make([]int, rowCount)
	for i := range indices {
		indices[i] = i
	}
	sort.SliceStable(indices, func(i, j int) bool {
		return selector.compareRowsAt(result, indices[i], indices[j]) < 0
	})
	return indices, nil
}

// partialSort selects the top-K smallest row indices using a max-heap,
// then sorts them. Returns a sorted slice of K indices.
//
// Algorithm:
//  1. Build a max-heap of size K (worst-on-top).
//  2. Scan remaining rows: if a row is better than the heap top, replace it.
//  3. Extract all K indices from the heap and sort them.
//
// Complexity: O(N log K) for selection + O(K log K) for final sort.
func (op *OrderByLimitOperator) partialSort(result *internalpb.RetrieveResults, rowCount, k int) []int {
	h := &maxIndexHeap{
		indices: make([]int, 0, k),
		less: func(a, b int) bool {
			return op.compareRowsAt(result, a, b) < 0
		},
	}

	for i := 0; i < rowCount; i++ {
		if h.Len() < k {
			heap.Push(h, i)
		} else if op.compareRowsAt(result, i, h.indices[0]) < 0 {
			// Current row is better (smaller) than the worst in heap; replace.
			h.indices[0] = i
			heap.Fix(h, 0)
		}
	}

	indices := h.indices
	sort.SliceStable(indices, func(i, j int) bool {
		return op.compareRowsAt(result, indices[i], indices[j]) < 0
	})

	return indices
}

// maxIndexHeap is a max-heap of row indices. The "worst" element (largest
// in sort order) sits at the top, so it can be efficiently evicted when
// a better candidate is found during the scan.
type maxIndexHeap struct {
	indices []int
	less    func(a, b int) bool // returns true if row a < row b in sort order
}

func (h *maxIndexHeap) Len() int { return len(h.indices) }

// Less is inverted: heap top should be the max (worst) element.
func (h *maxIndexHeap) Less(i, j int) bool {
	return h.less(h.indices[j], h.indices[i])
}

func (h *maxIndexHeap) Swap(i, j int) {
	h.indices[i], h.indices[j] = h.indices[j], h.indices[i]
}

func (h *maxIndexHeap) Push(x any) {
	h.indices = append(h.indices, x.(int))
}

func (h *maxIndexHeap) Pop() any {
	old := h.indices
	n := len(old)
	x := old[n-1]
	h.indices = old[:n-1]
	return x
}

// compareRowsAt compares two rows at given indices.
// Uses fieldPositions if set, otherwise defaults to positional layout i+1.
func (op *OrderByLimitOperator) compareRowsAt(result *internalpb.RetrieveResults, idx1, idx2 int) int {
	fieldsData := result.GetFieldsData()
	for i, field := range op.orderByFields {
		fd := fieldsData[op.fieldPositions[i]]
		cmp := op.compareFieldValuesAt(fd, idx1, idx2, field)
		if cmp != 0 {
			return cmp
		}
	}

	// Tie-breaker: use PK to guarantee deterministic order across requests.
	// Without this, paginated queries (offset/limit) on fields with duplicate
	// values would produce inconsistent pages because segment merge order
	// varies between requests.
	if ids := result.GetIds(); ids != nil {
		pk1 := typeutil.GetPK(ids, int64(idx1))
		pk2 := typeutil.GetPK(ids, int64(idx2))
		return comparePK(pk1, pk2)
	}

	return 0
}

// compareFieldValuesAt compares two values in the same field at different indices.
func (op *OrderByLimitOperator) compareFieldValuesAt(fd *schemapb.FieldData, idx1, idx2 int, field *orderby.OrderByField) int {
	return compareFieldDataRows(fd, idx1, fd, idx2, field.DataType, field.Ascending, field.NullsFirst)
}

func compareFieldDataRows(left *schemapb.FieldData, leftIndex int, right *schemapb.FieldData, rightIndex int, dataType schemapb.DataType, ascending, nullsFirst bool) int {
	leftValue, leftNull := getFieldValue(left, leftIndex)
	rightValue, rightNull := getFieldValue(right, rightIndex)

	// Handle nulls
	if leftNull && rightNull {
		return 0
	}
	if leftNull {
		if nullsFirst {
			return -1
		}
		return 1
	}
	if rightNull {
		if nullsFirst {
			return 1
		}
		return -1
	}

	// Compare actual values
	cmp := compareValues(leftValue, rightValue, dataType)

	// Apply ascending/descending
	if !ascending {
		cmp = -cmp
	}

	return cmp
}

// reorderResult reorders result rows by given indices.
func (op *OrderByLimitOperator) reorderResult(result *internalpb.RetrieveResults, indices []int) (*internalpb.RetrieveResults, error) {
	var computed []*schemapb.FieldData
	if result.GetComputedResults() != nil {
		refs := make([]rowRef, len(indices))
		for i, index := range indices {
			refs[i] = rowRef{rowIdx: int64(index)}
		}
		var err error
		computed, err = selectComputedResults([]*internalpb.RetrieveResults{result}, refs)
		if err != nil {
			return nil, err
		}
	}

	newResult := &internalpb.RetrieveResults{
		ComputedResults: computed,
		FieldsData:      make([]*schemapb.FieldData, len(result.GetFieldsData())),
	}

	if result.GetIds() != nil {
		newResult.Ids = sliceIDs(result.GetIds(), indices)
	}

	for i, fd := range result.GetFieldsData() {
		sliced, err := sliceFieldData(fd, indices)
		if err != nil {
			return nil, err
		}
		newResult.FieldsData[i] = sliced
	}

	// Propagate element-level metadata (defensive: ORDER BY and element-level
	// are currently mutually exclusive, but this prevents silent data loss
	// if the two features overlap in the future).
	newResult.ElementLevel = result.GetElementLevel()
	if len(result.GetElementIndices()) > 0 {
		newElemIndices := make([]*internalpb.ElementIndices, len(indices))
		for i, idx := range indices {
			newElemIndices[i] = result.GetElementIndices()[idx]
		}
		newResult.ElementIndices = newElemIndices
	}

	return newResult, nil
}
