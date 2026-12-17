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

package nodes

import (
	"bytes"
	"context"
	"sort"
	"strings"

	"github.com/tidwall/gjson"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchOrderByNode owns the only pagination step on the order_by path.
// Its input contains the whole reduced window, including skipped rows.
func SearchOrderByNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], spec frame.OrderBySpec) dag.Node[*frame.SearchFrame] {
	return searchNode(id, frame.KindCompute, input, func(ctx context.Context, f *frame.SearchFrame) (*frame.SearchFrame, error) {
		_, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "orderByOperator")
		defer sp.End()
		if f.IsAdvanced {
			return nil, merr.WrapErrParameterInvalidMsg("order_by is not supported for hybrid search")
		}
		op := searchOrder(spec)
		data, err := op.order(f.Results[0])
		if err != nil {
			return nil, err
		}
		return withResults(f, data), nil
	})
}

type searchOrder frame.OrderBySpec

func (op *searchOrder) order(result *schemapb.SearchResultData) (*schemapb.SearchResultData, error) {
	resultData := frame.CopySearchData(result)

	if len(op.Fields) == 0 {
		return resultData, nil
	}

	numResults := len(resultData.GetScores())
	if numResults == 0 {
		return resultData, nil
	}

	// Validate that all order_by fields exist in the result
	if err := op.validateOrderByFields(result); err != nil {
		return nil, err
	}

	// Get per-query result counts from Topks
	// Topks[i] contains the number of results for the i-th query
	topks := resultData.GetTopks()

	// Validate that sum(Topks) matches numResults to prevent slice bounds panic
	var sumTopks int64
	for _, topk := range topks {
		if topk < 0 {
			return nil, merr.WrapErrServiceInternalMsg("order_by: invalid negative topk %d", topk)
		}
		sumTopks += topk
	}
	if int(sumTopks) != numResults {
		return nil, merr.WrapErrServiceInternalMsg("order_by: Topks sum (%d) does not match numResults (%d)", sumTopks, numResults)
	}

	// Build indices array for sorting
	indices := make([]int, numResults)
	for i := range indices {
		indices[i] = i
	}

	selectedIndices := make([]int, 0, numResults)
	newTopks := make([]int64, 0, len(topks))
	queryOffset := 0
	for _, topk := range topks {
		queryIndices := indices[queryOffset : queryOffset+int(topk)]
		if topk > 0 {
			var err error
			queryIndices, err = op.sortQueryResults(result, queryIndices)
			if err != nil {
				return nil, err
			}
		}
		selectedIndices = append(selectedIndices, queryIndices...)
		newTopks = append(newTopks, int64(len(queryIndices)))
		queryOffset += int(topk)
	}

	if err := reorderResults(resultData, selectedIndices); err != nil {
		return nil, err
	}

	var maxTopK int64
	for _, topk := range newTopks {
		if topk > maxTopK {
			maxTopK = topk
		}
	}
	resultData.Topks = newTopks
	resultData.TopK = maxTopK

	return resultData, nil
}

func getOrderByGroupByFieldValue(resultData *schemapb.SearchResultData) *schemapb.FieldData {
	if resultData == nil {
		return nil
	}
	if gbvs := resultData.GetGroupByFieldValues(); len(gbvs) > 0 {
		return gbvs[0]
	}
	return resultData.GetGroupByFieldValue()
}

func paginateSortedRows(indices []int, offset, limit int64) []int {
	start := int(offset)
	if start > len(indices) {
		start = len(indices)
	}
	end := len(indices)
	if limit > 0 && start+int(limit) < end {
		end = start + int(limit)
	}
	return indices[start:end]
}

// sortQueryResults sorts the given indices slice based on order_by fields.
// This handles both regular and group-by cases for a single query's results.
// Returns the sorted and paginated indices, or an error if comparison fails.
func (op *searchOrder) sortQueryResults(result *schemapb.SearchResultData, indices []int) ([]int, error) {
	if len(indices) == 0 {
		return indices, nil
	}

	if op.GroupByFieldID >= 0 && op.GroupSize > 0 {
		return op.sortGroupsByOrderByFields(result, indices)
	}
	if err := op.sortResultsByOrderByFields(result, indices); err != nil {
		return nil, err
	}
	return paginateSortedRows(indices, op.Offset, op.Limit), nil
}

// validateOrderByFields checks that all order_by fields exist in the result
// Note: For dynamic fields, FieldName is "$meta" (set by proxy's default_limit_reducer from schema),
// not the user-requested subfield name like "age". See frame.OrderByField struct comment for details.
func (op *searchOrder) validateOrderByFields(result *schemapb.SearchResultData) error {
	fieldNames := make(map[string]bool)
	for _, field := range result.GetFieldsData() {
		fieldNames[field.GetFieldName()] = true
	}

	for _, orderBy := range op.Fields {
		if !fieldNames[orderBy.FieldName] {
			return merr.WrapErrServiceInternalMsg("order_by field '%s' not found in search results", orderBy.FieldName)
		}
	}
	return nil
}

// buildFieldDataMap builds a map from field name to field data for O(1) lookup
func buildFieldDataMap(result *schemapb.SearchResultData) map[string]*schemapb.FieldData {
	fieldMap := make(map[string]*schemapb.FieldData)
	for _, field := range result.GetFieldsData() {
		fieldMap[field.GetFieldName()] = field
	}
	return fieldMap
}

// jsonValueCache caches pre-extracted JSON values to avoid repeated extraction during sorting.
// Key format: "fieldName\x00jsonPath" (using null byte as separator to avoid collisions)
// Value is a map from data index to extracted JSON value (sparse storage for nq>1 efficiency)
type jsonValueCache map[string]map[int]gjson.Result

// buildJSONValueCache pre-extracts JSON values for the specified indices only.
// This converts O(n log n) extractions during sorting to O(n) extractions upfront.
// Note: For dynamic fields, FieldName is "$meta" and JSONPath extracts the subfield (e.g., "/age").
//
// The indices parameter specifies which data indices to extract (e.g., [20,21,22] for q3 when nq>1).
// Only values at these indices are cached, avoiding unnecessary extraction for other queries' data.
func buildJSONValueCache(fieldMap map[string]*schemapb.FieldData, orderByFields []frame.OrderByField, indices []int) jsonValueCache {
	cache := make(jsonValueCache)
	for _, orderBy := range orderByFields {
		if orderBy.JSONPath == "" {
			continue
		}
		field := fieldMap[orderBy.FieldName]
		if field == nil || field.GetType() != schemapb.DataType_JSON {
			continue
		}
		cacheKey := orderBy.FieldName + "\x00" + orderBy.JSONPath
		jsonData := field.GetScalars().GetJsonData().GetData()
		validData := typeutil.GetFieldDataValidData(field)
		// Use a map for sparse storage - only cache values for indices we need
		values := make(map[int]gjson.Result, len(indices))
		for _, idx := range indices {
			// A NULL document has a NULL sort key for every path.
			if idx < len(validData) && !validData[idx] {
				continue
			}
			if idx < len(jsonData) {
				values[idx] = extractJSONValue(jsonData[idx], orderBy.JSONPath)
			}
			// else values[idx] not set, getCachedJSONValue returns empty result
		}
		cache[cacheKey] = values
	}
	return cache
}

// getCachedJSONValue retrieves a cached JSON value, returning empty result if not found
func (c jsonValueCache) getCachedJSONValue(fieldName, jsonPath string, idx int) gjson.Result {
	cacheKey := fieldName + "\x00" + jsonPath
	if values, ok := c[cacheKey]; ok {
		if val, exists := values[idx]; exists {
			return val
		}
	}
	return gjson.Result{}
}

// extractJSONValue extracts a value from JSON bytes at the given JSON Pointer path
// Returns the gjson.Result for comparison
//
// JSON Pointer (RFC 6901) uses "/" as separator and escape sequences:
//   - ~0 represents literal "~"
//   - ~1 represents literal "/"
//
// gjson uses "." as separator and "\." for literal dots in keys.
func extractJSONValue(jsonData []byte, jsonPath string) gjson.Result {
	if jsonPath == "" || len(jsonData) == 0 {
		return gjson.Result{}
	}

	// Convert JSON Pointer format to gjson path
	// Example: "/user/name" -> "user.name"
	// Example: "/key~1with~1slash" -> "key/with/slash" (single key with slashes)
	gjsonPath := jsonPointerToGjsonPath(jsonPath)
	return gjson.GetBytes(jsonData, gjsonPath)
}

// jsonPointerToGjsonPath converts a JSON Pointer path to gjson path format
// Properly handles:
//   - Path separators: "/" in JSON Pointer -> "." in gjson
//   - Escaped slashes: "~1" -> literal "/" in key name
//   - Escaped tildes: "~0" -> literal "~" in key name
//   - Dots in keys: "." -> "\." in gjson (escaped)
func jsonPointerToGjsonPath(jsonPointer string) string {
	if jsonPointer == "" {
		return ""
	}

	// Remove leading "/" if present
	jsonPointer = strings.TrimPrefix(jsonPointer, "/")

	if jsonPointer == "" {
		return ""
	}

	// Split by "/" (the JSON Pointer separator)
	segments := strings.Split(jsonPointer, "/")

	// Process each segment: unescape and convert to gjson format
	gjsonSegments := make([]string, 0, len(segments))
	for _, segment := range segments {
		if segment == "" {
			continue
		}
		// Unescape JSON Pointer sequences (order matters: ~1 before ~0)
		segment = strings.ReplaceAll(segment, "~1", "/")
		segment = strings.ReplaceAll(segment, "~0", "~")

		// Escape special characters for gjson
		// gjson uses "." as path separator, so escape literal dots in keys
		segment = strings.ReplaceAll(segment, ".", "\\.")

		gjsonSegments = append(gjsonSegments, segment)
	}

	return strings.Join(gjsonSegments, ".")
}

// compareJSONValues compares two gjson.Result values.
// Non-existent paths and explicit JSON null are treated as null.
func isJSONNull(v gjson.Result) bool {
	return !v.Exists() || v.Type == gjson.Null
}

func compareJSONValues(a, b gjson.Result, nullsFirst bool) int {
	aIsNull := isJSONNull(a)
	bIsNull := isJSONNull(b)

	if aIsNull && bIsNull {
		return 0
	}
	if aIsNull {
		if nullsFirst {
			return -1
		}
		return 1
	}
	if bIsNull {
		if nullsFirst {
			return 1
		}
		return -1
	}

	// Compare based on type
	switch {
	case a.Type == gjson.Number && b.Type == gjson.Number:
		af, bf := a.Float(), b.Float()
		if af < bf {
			return -1
		} else if af > bf {
			return 1
		}
		return 0
	case a.Type == gjson.String && b.Type == gjson.String:
		return strings.Compare(a.String(), b.String())
	case (a.Type == gjson.True || a.Type == gjson.False) && (b.Type == gjson.True || b.Type == gjson.False):
		// bool comparison: false < true
		aBool, bBool := a.Bool(), b.Bool()
		if !aBool && bBool {
			return -1
		} else if aBool && !bBool {
			return 1
		}
		return 0
	default:
		// Mixed types or unsupported types: fallback to raw JSON string comparison.
		// This means strings (with quotes) sort before numbers due to quote character ASCII value.
		// Users should ensure consistent types within the same JSON field for predictable ordering.
		return strings.Compare(a.Raw, b.Raw)
	}
}

// compareNulls compares two indices for null values using ValidData.
// Returns (0, false) if neither value is null, indicating caller should proceed with value comparison.
func compareNulls(validData []bool, i, j int, nullsFirst bool) (int, bool) {
	if len(validData) == 0 {
		return 0, false
	}
	iNull := i < len(validData) && !validData[i]
	jNull := j < len(validData) && !validData[j]
	if iNull && jNull {
		return 0, true
	}
	if iNull {
		if nullsFirst {
			return -1, true
		}
		return 1, true
	}
	if jNull {
		if nullsFirst {
			return 1, true
		}
		return -1, true
	}
	return 0, false
}

// compareOrderByField compares two values for an order_by field at given indices.
// It returns the final order comparison after applying ASC/DESC to non-null values.
func compareOrderByField(field *schemapb.FieldData, orderBy frame.OrderByField, idxI, idxJ int, cache jsonValueCache) (int, error) {
	if orderBy.JSONPath != "" && field.GetType() == schemapb.DataType_JSON {
		valI := cache.getCachedJSONValue(orderBy.FieldName, orderBy.JSONPath, idxI)
		valJ := cache.getCachedJSONValue(orderBy.FieldName, orderBy.JSONPath, idxJ)
		cmp := compareJSONValues(valI, valJ, orderBy.NullsFirst)
		if cmp != 0 && !orderBy.Ascending && !isJSONNull(valI) && !isJSONNull(valJ) {
			cmp = -cmp
		}
		return cmp, nil
	}

	if cmp, handled := compareNulls(typeutil.GetFieldDataValidData(field), idxI, idxJ, orderBy.NullsFirst); handled {
		return cmp, nil
	}
	cmp, err := compareFieldDataAt(field, idxI, idxJ, orderBy.NullsFirst)
	if err != nil {
		return 0, err
	}
	if cmp != 0 && !orderBy.Ascending {
		cmp = -cmp
	}
	return cmp, nil
}

// sortResultsByOrderByFields sorts indices based on order_by fields for regular search results.
// The indices slice contains actual data indices (e.g., [3,4,5] for the second query when nq>1).
// Returns an error if comparison fails (e.g., index out of bounds).
func (op *searchOrder) sortResultsByOrderByFields(result *schemapb.SearchResultData, indices []int) error {
	if len(indices) == 0 {
		return nil
	}
	fieldMap := buildFieldDataMap(result)
	// Pre-extract JSON values only for the indices we need (efficient for nq>1)
	cache := buildJSONValueCache(fieldMap, op.Fields, indices)

	// Capture any error that occurs during sorting
	var sortErr error
	sort.SliceStable(indices, func(i, j int) bool {
		if sortErr != nil {
			return false // Stop comparing if error occurred
		}
		idxI, idxJ := indices[i], indices[j]
		for _, orderBy := range op.Fields {
			// Use FieldName for lookup (e.g., "$meta" for dynamic fields, set by proxy reducer from schema)
			field := fieldMap[orderBy.FieldName]
			cmp, err := compareOrderByField(field, orderBy, idxI, idxJ, cache)
			if err != nil {
				sortErr = err
				return false
			}
			if cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	return sortErr
}

// sortGroupsByOrderByFields sorts groups by the first row's value in each group.
// Groups are identified by GroupByFieldValue - consecutive results with the same value form a group.
//
// The indices slice contains actual data indices (e.g., [3,4,5] for the second query when nq>1).
// This function sorts the indices in-place based on group ordering.
// Returns an error if comparison fails (e.g., index out of bounds).
//
// IMPORTANT: This function assumes that results with the same GroupByFieldValue are already
// contiguous in the input (i.e., all rows of group A appear together, then all rows of group B, etc.).
// This invariant is guaranteed by the upstream search/reduce pipeline which groups results before
// returning them. If this invariant is violated (e.g., [A, B, A] instead of [A, A, B]), the function
// will treat non-contiguous occurrences as separate groups and produce incorrect ordering.
func (op *searchOrder) sortGroupsByOrderByFields(result *schemapb.SearchResultData, indices []int) ([]int, error) {
	numResults := len(indices)
	if numResults == 0 {
		return indices, nil
	}

	groupByValue := getOrderByGroupByFieldValue(result)
	if groupByValue == nil {
		if err := op.sortResultsByOrderByFields(result, indices); err != nil {
			return nil, err
		}
		return paginateSortedRows(indices, op.Offset, op.Limit), nil
	}

	// Find group boundaries by detecting when GroupByFieldValue changes
	// Each group is represented as [startLocalIdx, endLocalIdx) - indices into the 'indices' slice
	// We use actual data indices (indices[i]) to check group boundaries
	type group struct {
		start int // local index into 'indices' slice
		end   int // local index into 'indices' slice
	}
	var groups []group
	groupStart := 0
	for i := 1; i < numResults; i++ {
		// Use actual data indices to check if group changed
		if !isSameGroupByValue(groupByValue, indices[i-1], indices[i]) {
			groups = append(groups, group{start: groupStart, end: i})
			groupStart = i
		}
	}
	// Add the last group
	groups = append(groups, group{start: groupStart, end: numResults})

	// Sort groups based on the first row's value in each group
	fieldMap := buildFieldDataMap(result)
	// Pre-extract JSON values only for the indices we need (efficient for nq>1)
	cache := buildJSONValueCache(fieldMap, op.Fields, indices)

	// Capture any error that occurs during sorting
	var sortErr error
	sort.SliceStable(groups, func(i, j int) bool {
		if sortErr != nil {
			return false // Stop comparing if error occurred
		}
		// Use actual data indices for comparison
		dataIdxI, dataIdxJ := indices[groups[i].start], indices[groups[j].start]
		for _, orderBy := range op.Fields {
			// Use FieldName for lookup (e.g., "$meta" for dynamic fields, set by proxy reducer from schema)
			field := fieldMap[orderBy.FieldName]
			cmp, err := compareOrderByField(field, orderBy, dataIdxI, dataIdxJ, cache)
			if err != nil {
				sortErr = err
				return false
			}
			if cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	if sortErr != nil {
		return nil, sortErr
	}

	selected := make([]int, 0, numResults)
	for groupIdx, g := range groups {
		if int64(groupIdx) < op.Offset {
			continue
		}
		if op.Limit > 0 && int64(groupIdx) >= op.Offset+op.Limit {
			break
		}
		selected = append(selected, indices[g.start:g.end]...)
	}
	return selected, nil
}

// isSameGroupByValue checks if two indices have the same group by value.
// Note: Float/Double types are not supported for group_by due to floating-point
// precision issues that make equality comparison unreliable.
func isSameGroupByValue(field *schemapb.FieldData, i, j int) bool {
	// Group discovery must distinguish NULLs from their zero-value placeholders.
	if cmp, handled := compareNulls(typeutil.GetFieldDataValidData(field), i, j, false); handled {
		return cmp == 0
	}

	switch field.GetType() {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		data := field.GetScalars().GetIntData().GetData()
		if i >= len(data) || j >= len(data) {
			return false
		}
		return data[i] == data[j]
	case schemapb.DataType_Int64:
		data := field.GetScalars().GetLongData().GetData()
		if i >= len(data) || j >= len(data) {
			return false
		}
		return data[i] == data[j]
	case schemapb.DataType_Timestamptz:
		data := field.GetScalars().GetTimestamptzData().GetData()
		if i >= len(data) || j >= len(data) {
			return false
		}
		return data[i] == data[j]
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		data := field.GetScalars().GetStringData().GetData()
		if i >= len(data) || j >= len(data) {
			return false
		}
		return data[i] == data[j]
	case schemapb.DataType_Bool:
		data := field.GetScalars().GetBoolData().GetData()
		if i >= len(data) || j >= len(data) {
			return false
		}
		return data[i] == data[j]
	}
	return false
}

// compareFieldDataAt compares two values in field data at indices i and j.
// Returns -1 if value[i] < value[j], 0 if equal, 1 if value[i] > value[j].
// Returns an error if indices are out of bounds (indicates a bug in the pipeline).
//
// Note on Float/Double NaN handling: This function does not explicitly handle NaN values
// because Milvus rejects NaN and Infinity at insert time via proxy validation
// (see internal/proxy/fieldvalidator WithNANCheck -> Validate -> typeutil.VerifyFloat).
// Therefore, NaN values cannot exist in stored data and will never reach this comparison.
func compareFieldDataAt(field *schemapb.FieldData, i, j int, nullsFirst bool) (int, error) {
	if cmp, handled := compareNulls(typeutil.GetFieldDataValidData(field), i, j, nullsFirst); handled {
		return cmp, nil
	}

	switch field.GetType() {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		data := field.GetScalars().GetIntData().GetData()
		if i >= len(data) || j >= len(data) {
			return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: index out of bounds for Int field %s (i=%d, j=%d, len=%d)", field.GetFieldName(), i, j, len(data))
		}
		if data[i] < data[j] {
			return -1, nil
		} else if data[i] > data[j] {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_Int64:
		data := field.GetScalars().GetLongData().GetData()
		if i >= len(data) || j >= len(data) {
			return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: index out of bounds for Int64 field %s (i=%d, j=%d, len=%d)", field.GetFieldName(), i, j, len(data))
		}
		if data[i] < data[j] {
			return -1, nil
		} else if data[i] > data[j] {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_Float:
		data := field.GetScalars().GetFloatData().GetData()
		if i >= len(data) || j >= len(data) {
			return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: index out of bounds for Float field %s (i=%d, j=%d, len=%d)", field.GetFieldName(), i, j, len(data))
		}
		if data[i] < data[j] {
			return -1, nil
		} else if data[i] > data[j] {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_Double:
		data := field.GetScalars().GetDoubleData().GetData()
		if i >= len(data) || j >= len(data) {
			return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: index out of bounds for Double field %s (i=%d, j=%d, len=%d)", field.GetFieldName(), i, j, len(data))
		}
		if data[i] < data[j] {
			return -1, nil
		} else if data[i] > data[j] {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		data := field.GetScalars().GetStringData().GetData()
		if i >= len(data) || j >= len(data) {
			return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: index out of bounds for String field %s (i=%d, j=%d, len=%d)", field.GetFieldName(), i, j, len(data))
		}
		if data[i] < data[j] {
			return -1, nil
		} else if data[i] > data[j] {
			return 1, nil
		}
		return 0, nil
	case schemapb.DataType_JSON:
		// JSON fields are sorted by their raw string value (lexicographic byte comparison),
		// not by semantic JSON value. For example, "2" > "10" because '2' > '1' in bytes.
		data := field.GetScalars().GetJsonData().GetData()
		if i >= len(data) || j >= len(data) {
			return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: index out of bounds for JSON field %s (i=%d, j=%d, len=%d)", field.GetFieldName(), i, j, len(data))
		}
		return bytes.Compare(data[i], data[j]), nil
	case schemapb.DataType_Bool:
		data := field.GetScalars().GetBoolData().GetData()
		if i >= len(data) || j >= len(data) {
			return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: index out of bounds for Bool field %s (i=%d, j=%d, len=%d)", field.GetFieldName(), i, j, len(data))
		}
		// false < true
		if !data[i] && data[j] {
			return -1, nil
		} else if data[i] && !data[j] {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, merr.WrapErrServiceInternalMsg("compareFieldDataAt: unsupported field type %s for field %s", field.GetType().String(), field.GetFieldName())
	}
}

// reorderResults reorders all result arrays based on the sorted indices
func reorderResults(results *schemapb.SearchResultData, indices []int) error {
	n := len(indices)

	var intIDs *schemapb.LongArray
	var strIDs *schemapb.StringArray
	var newIntIDs []int64
	var newStrIDs []string
	if ids := results.GetIds(); ids != nil {
		if intIDData := ids.GetIntId(); intIDData != nil {
			intIDs = intIDData
			newIntIDs = make([]int64, n)
		} else if strIDData := ids.GetStrId(); strIDData != nil {
			strIDs = strIDData
			newStrIDs = make([]string, n)
		}
	}

	var newScores []float32
	if len(results.Scores) > 0 {
		newScores = make([]float32, n)
	}
	var newDistances []float32
	if len(results.Distances) > 0 {
		newDistances = make([]float32, n)
	}
	var newRecalls []float32
	if len(results.Recalls) > 0 {
		newRecalls = make([]float32, n)
	}
	var elemIndices *schemapb.LongArray
	var newElementIndices []int64
	if data := results.GetElementIndices(); data != nil && len(data.GetData()) > 0 {
		elemIndices = data
		newElementIndices = make([]int64, n)
	}

	for newIdx, oldIdx := range indices {
		if intIDs != nil {
			if oldIdx < 0 || oldIdx >= len(intIDs.Data) {
				return merr.WrapErrServiceInternalMsg("reorderResults: index %d out of bounds for int IDs (len=%d)", oldIdx, len(intIDs.Data))
			}
			newIntIDs[newIdx] = intIDs.Data[oldIdx]
		}
		if strIDs != nil {
			if oldIdx < 0 || oldIdx >= len(strIDs.Data) {
				return merr.WrapErrServiceInternalMsg("reorderResults: index %d out of bounds for string IDs (len=%d)", oldIdx, len(strIDs.Data))
			}
			newStrIDs[newIdx] = strIDs.Data[oldIdx]
		}
		if newScores != nil {
			if oldIdx < 0 || oldIdx >= len(results.Scores) {
				return merr.WrapErrServiceInternalMsg("reorderResults: index %d out of bounds for scores (len=%d)", oldIdx, len(results.Scores))
			}
			newScores[newIdx] = results.Scores[oldIdx]
		}
		if newDistances != nil {
			if oldIdx < 0 || oldIdx >= len(results.Distances) {
				return merr.WrapErrServiceInternalMsg("reorderResults: index %d out of bounds for distances (len=%d)", oldIdx, len(results.Distances))
			}
			newDistances[newIdx] = results.Distances[oldIdx]
		}
		if newRecalls != nil {
			if oldIdx < 0 || oldIdx >= len(results.Recalls) {
				return merr.WrapErrServiceInternalMsg("reorderResults: index %d out of bounds for recalls (len=%d)", oldIdx, len(results.Recalls))
			}
			newRecalls[newIdx] = results.Recalls[oldIdx]
		}
		if newElementIndices != nil {
			if oldIdx < 0 || oldIdx >= len(elemIndices.GetData()) {
				return merr.WrapErrServiceInternalMsg("reorderResults: index %d out of bounds for element indices (len=%d)", oldIdx, len(elemIndices.GetData()))
			}
			newElementIndices[newIdx] = elemIndices.GetData()[oldIdx]
		}
	}

	if intIDs != nil {
		results.Ids = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: newIntIDs}}}
	}
	if strIDs != nil {
		results.Ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: newStrIDs}}}
	}
	if newScores != nil {
		results.Scores = newScores
	}
	if newDistances != nil {
		results.Distances = newDistances
	}
	if newRecalls != nil {
		results.Recalls = newRecalls
	}
	if newElementIndices != nil {
		results.ElementIndices = &schemapb.LongArray{Data: newElementIndices}
	}
	// Detach the column envelopes first. Reordering replaces the oneof payloads
	// instead of editing the underlying scalar arrays or vectors in place.
	results.FieldsData = typeutil.CopyFieldDataMetadata(results.FieldsData)
	results.GroupByFieldValues = typeutil.CopyFieldDataMetadata(results.GroupByFieldValues)
	if results.GroupByFieldValue != nil {
		results.GroupByFieldValue = typeutil.CopyFieldDataMetadata([]*schemapb.FieldData{results.GroupByFieldValue})[0]
		if err := reorderFieldData(results.GroupByFieldValue, indices); err != nil {
			return err
		}
	}
	for _, fields := range [][]*schemapb.FieldData{results.FieldsData, results.GroupByFieldValues} {
		for _, field := range fields {
			if err := reorderFieldData(field, indices); err != nil {
				return err
			}
		}
	}
	return nil
}

func prepareNullableFieldDataReorder(field *schemapb.FieldData, indices []int) ([]bool, []int, int, error) {
	validData := typeutil.GetFieldDataValidData(field)
	if len(validData) == 0 {
		return nil, nil, 0, nil
	}

	logicalToPhysical, validCount := typeutil.BuildNullableVectorDataIndices(validData)

	newValidData := make([]bool, len(indices))
	for newIdx, oldIdx := range indices {
		if oldIdx < 0 || oldIdx >= len(validData) {
			return nil, nil, 0, merr.WrapErrServiceInternalMsg("reorderFieldData: index %d out of bounds for ValidData of field %s (len=%d)", oldIdx, field.GetFieldName(), len(validData))
		}
		newValidData[newIdx] = validData[oldIdx]
	}
	return newValidData, logicalToPhysical, validCount, nil
}

func countValidRows(validData []bool) int {
	validCount := 0
	for _, valid := range validData {
		if valid {
			validCount++
		}
	}
	return validCount
}

func validateReorderIndex(oldIdx, originalRows int, field *schemapb.FieldData) error {
	if oldIdx < 0 || oldIdx >= originalRows {
		return merr.WrapErrServiceInternalMsg("reorderFieldData: index %d out of bounds for %s field %s (rows=%d)", oldIdx, field.GetType().String(), field.GetFieldName(), originalRows)
	}
	return nil
}

func gatherScalar[T any](field *schemapb.FieldData, values []T, indices []int) ([]T, error) {
	out := make([]T, len(indices))
	for i, row := range indices {
		if err := validateReorderIndex(row, len(values), field); err != nil {
			return nil, err
		}
		out[i] = values[row]
	}
	return out, nil
}

func gatherVectors[T any](field *schemapb.FieldData, data []T, width int, indices []int, valid []bool, physical []int, count int) ([]T, error) {
	if width <= 0 || len(data)%width != 0 {
		return nil, merr.WrapErrServiceInternalMsg("reorderFieldData: invalid width %d for %s field %s with %d elements", width, field.GetType(), field.GetFieldName(), len(data))
	}
	size := len(indices)
	if valid != nil {
		if len(data)/width != count {
			return nil, merr.WrapErrServiceInternalMsg("reorderFieldData: nullable %s field %s has %d rows, expected compact %d", field.GetType(), field.GetFieldName(), len(data)/width, count)
		}
		size = countValidRows(valid)
	}
	out := make([]T, 0, size*width)
	for i, row := range indices {
		if valid != nil {
			if !valid[i] {
				continue
			}
			row = physical[row]
		}
		if err := validateReorderIndex(row, len(data)/width, field); err != nil {
			return nil, err
		}
		out = append(out, data[row*width:(row+1)*width]...)
	}
	return out, nil
}

func reorderFieldData(field *schemapb.FieldData, indices []int) error {
	valid, physical, count, err := prepareNullableFieldDataReorder(field, indices)
	if err != nil {
		return err
	}
	scalar, vectors := field.GetScalars(), field.GetVectors()
	dim := int(vectors.GetDim())
	switch field.GetType() {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		if data := scalar.GetIntData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}}
		}
	case schemapb.DataType_Int64:
		if data := scalar.GetLongData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}
		}
	case schemapb.DataType_Float:
		if data := scalar.GetFloatData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: values}}
		}
	case schemapb.DataType_Double:
		if data := scalar.GetDoubleData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: values}}
		}
	case schemapb.DataType_Timestamptz:
		if data := scalar.GetTimestamptzData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: values}}
		}
	case schemapb.DataType_Geometry:
		if data := scalar.GetGeometryData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_GeometryData{GeometryData: &schemapb.GeometryArray{Data: values}}
		} else if data := scalar.GetGeometryWktData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_GeometryWktData{GeometryWktData: &schemapb.GeometryWktArray{Data: values}}
		}
	case schemapb.DataType_VarChar, schemapb.DataType_String, schemapb.DataType_Text:
		if data := scalar.GetStringData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values}}
		}
	case schemapb.DataType_Bool:
		if data := scalar.GetBoolData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: values}}
		}
	case schemapb.DataType_JSON:
		if data := scalar.GetJsonData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: values}}
		}
	case schemapb.DataType_Array:
		if data := scalar.GetArrayData(); len(data.GetData()) > 0 {
			values, err := gatherScalar(field, data.GetData(), indices)
			if err != nil {
				return err
			}
			scalar.Data = &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{Data: values, ElementType: data.GetElementType()}}
		}
	case schemapb.DataType_FloatVector:
		if vectors != nil && (valid != nil || vectors.GetFloatVector() != nil) {
			values, err := gatherVectors(field, vectors.GetFloatVector().GetData(), dim, indices, valid, physical, count)
			if err != nil {
				return err
			}
			vectors.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: values}}
		}
	case schemapb.DataType_BinaryVector:
		if vectors != nil && (valid != nil || len(vectors.GetBinaryVector()) > 0) {
			values, err := gatherVectors(field, vectors.GetBinaryVector(), dim/8, indices, valid, physical, count)
			if err != nil {
				return err
			}
			vectors.Data = &schemapb.VectorField_BinaryVector{BinaryVector: values}
		}
	case schemapb.DataType_Float16Vector:
		if vectors != nil && (valid != nil || len(vectors.GetFloat16Vector()) > 0) {
			values, err := gatherVectors(field, vectors.GetFloat16Vector(), dim*2, indices, valid, physical, count)
			if err != nil {
				return err
			}
			vectors.Data = &schemapb.VectorField_Float16Vector{Float16Vector: values}
		}
	case schemapb.DataType_BFloat16Vector:
		if vectors != nil && (valid != nil || len(vectors.GetBfloat16Vector()) > 0) {
			values, err := gatherVectors(field, vectors.GetBfloat16Vector(), dim*2, indices, valid, physical, count)
			if err != nil {
				return err
			}
			vectors.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: values}
		}
	case schemapb.DataType_Int8Vector:
		if vectors != nil && (valid != nil || len(vectors.GetInt8Vector()) > 0) {
			values, err := gatherVectors(field, vectors.GetInt8Vector(), dim, indices, valid, physical, count)
			if err != nil {
				return err
			}
			vectors.Data = &schemapb.VectorField_Int8Vector{Int8Vector: values}
		}
	case schemapb.DataType_SparseFloatVector:
		if vectors != nil && (valid != nil || vectors.GetSparseFloatVector() != nil) {
			values, err := gatherVectors(field, vectors.GetSparseFloatVector().GetContents(), 1, indices, valid, physical, count)
			if err != nil {
				return err
			}
			if sparse := vectors.GetSparseFloatVector(); sparse != nil {
				dim = int(sparse.GetDim())
			}
			vectors.Data = &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Dim: int64(dim), Contents: values}}
		}
	default:
		return merr.WrapErrServiceInternalMsg("reorderFieldData: unhandled data type %s", field.GetType())
	}
	if valid != nil {
		typeutil.SetFieldDataValidData(field, valid)
	}
	return nil
}
