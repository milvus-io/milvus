package agg

import (
	"context"
	"math"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type GroupAggReducer struct {
	groupByFieldIds []int64
	aggregates      []*planpb.Aggregate
	groupLimit      int64
	schema          *schemapb.CollectionSchema
	layout          func() (*aggregationLayout, error)
}

// aggregationLayout is immutable and scoped to one reducer's read schema.
// Payload validation and empty materialization share this schema-derived layout.
type aggregationLayout struct {
	core        *Core
	retainAll   bool
	filters     []func([]*schemapb.FieldData, int) bool
	groupFields []*schemapb.FieldSchema
	columnTypes []schemapb.DataType
}

func NewGroupAggReducer(groupByFieldIds []int64, aggregates []*planpb.Aggregate, groupLimit int64, schema *schemapb.CollectionSchema) *GroupAggReducer {
	reducer := &GroupAggReducer{
		groupByFieldIds: groupByFieldIds,
		aggregates:      aggregates,
		groupLimit:      groupLimit,
		schema:          schema,
	}
	reducer.layout = sync.OnceValues(reducer.prepareLayout)
	return reducer
}

// PartialAggregationResult is a mergeable aggregate contribution. No columns
// represents Empty, the merge identity; otherwise columns contain aggregate rows.
// Its zero value is Empty. Construct Values through DecodePartial.
// AllRetrieveCount is accounting metadata, never an emptiness discriminator.
type PartialAggregationResult struct {
	fieldDatas       []*schemapb.FieldData
	allRetrieveCount int64
}

func newPartialAggregationResult(fieldDatas []*schemapb.FieldData, allRetrieveCount int64) *PartialAggregationResult {
	if fieldDatas == nil {
		fieldDatas = make([]*schemapb.FieldData, 0)
	}
	return &PartialAggregationResult{
		fieldDatas:       fieldDatas,
		allRetrieveCount: allRetrieveCount,
	}
}

// GetFieldDatas returns the fieldDatas slice
func (ar *PartialAggregationResult) GetFieldDatas() []*schemapb.FieldData {
	return ar.fieldDatas
}

func (ar *PartialAggregationResult) GetAllRetrieveCount() int64 {
	return ar.allRetrieveCount
}

// emptyFields describes the aggregate layout without inventing a contribution.
func (reducer *GroupAggReducer) emptyFields() ([]*schemapb.FieldData, error) {
	layout, err := reducer.layout()
	if err != nil {
		return nil, err
	}
	fields := make([]*schemapb.FieldData, 0, len(layout.columnTypes))
	for _, field := range layout.groupFields {
		column, err := typeutil.GenEmptyFieldData(field)
		if err != nil {
			return nil, err
		}
		if field.GetDataType() == schemapb.DataType_Timestamptz {
			column.GetScalars().Data = &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{}}
		}
		fields = append(fields, column)
	}
	// Operators own the element type of variable-width partials, even at zero rows.
	e, err := layout.core.executor(layout.columnTypes[len(layout.groupFields):], false)
	if err != nil {
		return nil, err
	}
	columns, err := e.writePartial(nil)
	if err != nil {
		return nil, err
	}
	return append(fields, columns...), nil
}

func genEmptyLongFieldData(dataType schemapb.DataType, data []int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		Type: dataType,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: data}},
			},
		},
	}
}

// genEmptyFieldDataByType generates empty field data based on the data type
func genEmptyFieldDataByType(dataType schemapb.DataType) (*schemapb.FieldData, error) {
	switch dataType {
	case schemapb.DataType_Array:
		return newArrayFieldData(), nil
	case schemapb.DataType_Int64:
		return genEmptyLongFieldData(dataType, nil), nil
	case schemapb.DataType_Double:
		return &schemapb.FieldData{
			Type: dataType,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: nil}},
				},
			},
		}, nil
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		return &schemapb.FieldData{
			Type: dataType,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: nil}},
				},
			},
		}, nil
	case schemapb.DataType_Float:
		return &schemapb.FieldData{
			Type: dataType,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: nil}},
				},
			},
		}, nil
	case schemapb.DataType_VarChar, schemapb.DataType_String, schemapb.DataType_Text:
		return &schemapb.FieldData{
			Type: dataType,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{}}},
				},
			},
		}, nil
	case schemapb.DataType_Timestamptz:
		return &schemapb.FieldData{Type: dataType, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{}}}}}, nil
	default:
		// For other types, try to use the original field's GenEmptyFieldData
		return nil, merr.WrapErrParameterInvalidMsg("unsupported data type for aggregate result: %s", dataType.String())
	}
}

// prepareLayout resolves the fixed grouping and aggregate types once, rather
// than rebuilding the full schema index for every segment or worker response.
func (reducer *GroupAggReducer) prepareLayout() (*aggregationLayout, error) {
	if reducer.schema == nil {
		return nil, merr.WrapErrParameterInvalidMsg("schema is nil, cannot validate field types")
	}

	helper, err := typeutil.CreateSchemaHelper(reducer.schema)
	if err != nil {
		return nil, merr.Wrap(err, "failed to create schema helper")
	}

	numGroupingKeys := len(reducer.groupByFieldIds)
	numAggs := len(reducer.aggregates)
	expectedColumnCount := numGroupingKeys + numAggs

	layout := &aggregationLayout{
		groupFields: make([]*schemapb.FieldSchema, 0, numGroupingKeys),
		columnTypes: make([]schemapb.DataType, 0, expectedColumnCount),
	}

	// Add types for grouping keys
	for _, fieldID := range reducer.groupByFieldIds {
		field, err := helper.GetFieldFromID(fieldID)
		if err != nil {
			return nil, merr.Wrapf(err, "failed to get field schema for groupBy fieldID %d", fieldID)
		}
		if field.GetDataType() == schemapb.DataType_Array {
			return nil, merr.WrapErrParameterInvalidMsg("unsupported grouping field type Array")
		}
		layout.groupFields = append(layout.groupFields, field)
		layout.columnTypes = append(layout.columnTypes, field.GetDataType())
	}

	layout.core, err = bindPhysicalAggregates(reducer.aggregates)
	if err != nil {
		return nil, err
	}
	allRows := numGroupingKeys == 0
	for i, plan := range layout.core.plans {
		op := plan.operator
		var t schemapb.DataType
		if !op.validityOnly {
			field, err := helper.GetFieldFromID(reducer.aggregates[i].FieldId)
			if err != nil {
				return nil, merr.Wrap(err, "failed to resolve aggregate input field")
			}
			t = field.DataType
		}
		typ, err := op.resultType(t)
		if err != nil {
			return nil, err
		}
		layout.columnTypes = append(layout.columnTypes, typ)
		if op.retain == nil {
			continue
		}
		layout.retainAll = true
		if op.contributes == nil {
			allRows = true
		}
		if !allRows {
			layout.filters = append(layout.filters, func(cols []*schemapb.FieldData, row int) bool { return op.contributes(cols[numGroupingKeys+i], row) })
		}
	}
	if allRows {
		layout.filters = nil
	}
	return layout, nil
}

// validatePartialAggregationResults checks layout on every merge. DecodePartial
// validates operator payloads once before publishing the borrowed columns.
func (layout *aggregationLayout) validatePartialAggregationResults(results []*PartialAggregationResult, validatePayload bool) error {
	expectedTypes := layout.columnTypes
	expectedColumnCount := len(expectedTypes)
	numGroupingKeys := len(layout.groupFields)
	numAggs := expectedColumnCount - numGroupingKeys

	// Validate each result
	for resultIdx, result := range results {
		if result == nil {
			return merr.WrapErrServiceInternalMsg("result at index %d is nil", resultIdx)
		}

		fieldDatas := result.GetFieldDatas()

		// Check 1: fieldDatas length
		if len(fieldDatas) != expectedColumnCount {
			return merr.WrapErrServiceInternalMsg("result at index %d has fieldDatas length %d, expected %d (numGroupingKeys=%d, numAggs=%d)",
				resultIdx, len(fieldDatas), expectedColumnCount, numGroupingKeys, numAggs)
		}

		// Check 2: no nil fieldData and Check 3: type matching
		for colIdx, fieldData := range fieldDatas {
			if fieldData == nil {
				return merr.WrapErrServiceInternalMsg("result at index %d has nil fieldData at column %d", resultIdx, colIdx)
			}

			expectedType := expectedTypes[colIdx]
			actualType := fieldData.GetType()
			if actualType != expectedType {
				return merr.WrapErrServiceInternalMsg("result at index %d, column %d has type %s, expected %s",
					resultIdx, colIdx, schemapb.DataType_name[int32(actualType)], schemapb.DataType_name[int32(expectedType)])
			}
		}
		if !validatePayload {
			continue
		}
		for _, plan := range layout.core.plans {
			if validate := plan.operator.validate; validate != nil {
				if err := validate(fieldDatas[numGroupingKeys+plan.start : numGroupingKeys+plan.end]); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

type aggregateFieldMetadata struct {
	fieldID int64
	name    string
	dynamic bool
}

const mergeBatchSize = 4096

// GroupAggBuffer retains one grouped accumulation independently of the reducer.
type GroupAggBuffer struct {
	reducer          *GroupAggReducer // Aggregation definitions and group limit for this buffer.
	hashValsMap      map[uint64]int   // First group ID plus one.
	next             []int            // Collision chain, zero terminates.
	keys             []*schemapb.FieldData
	metadata         []aggregateFieldMetadata
	exec             *executor
	totalGroupCount  int64
	allRetrieveCount int64
	groups, rows     []int
	limitReached     bool // Whether the configured group limit has been reached.
}

// NewBuffer creates a grouped output Buffer for one merge or ReduceStream.
func (reducer *GroupAggReducer) NewBuffer() *GroupAggBuffer {
	return &GroupAggBuffer{reducer: reducer, hashValsMap: make(map[uint64]int)}
}

// Merge accumulates grouped partial results without assembling the output.
func (buffer *GroupAggBuffer) Merge(ctx context.Context, results []*PartialAggregationResult) error {
	layout, err := buffer.reducer.layout()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return merr.Wrap(err, "aggregate reduce canceled")
	}
	keyCount := len(buffer.reducer.groupByFieldIds)
	if buffer.exec == nil {
		buffer.exec, err = layout.core.executor(layout.columnTypes[keyCount:], false)
		if err != nil {
			return err
		}
		buffer.keys = make([]*schemapb.FieldData, keyCount)
	}
	accessors := make([]FieldAccessor, keyCount)
	for i := range accessors {
		accessors[i], err = NewFieldAccessor(layout.columnTypes[i])
		if err != nil {
			return err
		}
	}
	maxGroups := paramtable.Get().CommonCfg.GroupByMaxGroups.GetAsInt64()
	for _, result := range results {
		if result == nil {
			return merr.WrapErrServiceInternalMsg("nil aggregate partial")
		}
		if layout.retainAll && (result.allRetrieveCount < 0 || result.allRetrieveCount > math.MaxInt64-buffer.allRetrieveCount) {
			return merr.WrapErrDataIntegrityMsg("retrieve count overflow")
		}
		buffer.allRetrieveCount += result.allRetrieveCount
		if result.IsEmpty() {
			continue
		}
		if err := layout.validatePartialAggregationResults([]*PartialAggregationResult{result}, false); err != nil {
			return err
		}
		if buffer.metadata == nil {
			copy(buffer.keys, typeutil.PrepareResultFieldData(result.fieldDatas[:keyCount], 0))
			buffer.metadata = make([]aggregateFieldMetadata, len(result.fieldDatas)-keyCount)
			for i, col := range result.fieldDatas[keyCount:] {
				buffer.metadata[i] = aggregateFieldMetadata{col.FieldId, col.FieldName, col.IsDynamic}
			}
		}
		keys := make([]keyBinding, keyCount)
		rowCount := -1
		for column, field := range result.fieldDatas {
			var n int
			if column < keyCount {
				a := accessors[column]
				a.SetVals(field)
				n = a.RowCount()
				keys[column] = bindKey(a, buffer.keys[column])
				if keys[column].equal == nil {
					return merr.WrapErrServiceInternalMsg("unsupported group key accessor")
				}
			} else {
				n, err = fieldDataRowCount(field)
				if err != nil {
					return err
				}
			}
			valid := typeutil.GetFieldDataValidData(field)
			if (rowCount >= 0 && rowCount != n) || (len(valid) > 0 && len(valid) != n) {
				return merr.WrapErrServiceInternalMsg("aggregate columns have different row count")
			}
			rowCount = n
		}
		// Bound both selection scratch and the amount of work between cancellation checks.
		if size := min(rowCount, mergeBatchSize); cap(buffer.rows) < size {
			buffer.rows, buffer.groups = make([]int, 0, size), make([]int, 0, size)
		}
		initialGroups := buffer.totalGroupCount
		for start := 0; start < rowCount; start += mergeBatchSize {
			if err := ctx.Err(); err != nil {
				return merr.Wrap(err, "aggregate reduce canceled")
			}
			buffer.rows, buffer.groups = buffer.rows[:0], buffer.groups[:0]
			end := min(start+mergeBatchSize, rowCount)
			for rowIndex := start; rowIndex < end; rowIndex++ {
				if len(layout.filters) > 0 {
					contributes := false
					for _, filter := range layout.filters {
						if filter(result.fieldDatas, rowIndex) {
							contributes = true
							break
						}
					}
					if !contributes {
						continue
					}
				}
				var hash uint64
				for key := 0; key < keyCount; key++ {
					if key == 0 {
						hash = accessors[key].Hash(rowIndex)
					} else {
						hash = typeutil2.HashMix(hash, accessors[key].Hash(rowIndex))
					}
				}
				id := buffer.hashValsMap[hash]
				for id != 0 {
					equal := true
					for _, k := range keys {
						if !k.equal(rowIndex, id-1) {
							equal = false
							break
						}
					}
					if equal {
						break
					}
					id = buffer.next[id-1]
				}
				if id == 0 {
					if keyCount > 0 && !layout.retainAll && buffer.limitReached {
						continue
					}
					if keyCount > 0 && layout.retainAll && buffer.totalGroupCount >= maxGroups {
						return merr.WrapErrServiceQuotaExceededMsg("GROUP BY produced too many groups; common.groupBy.maxGroups is %d", maxGroups)
					}
					for _, k := range keys {
						k.append(rowIndex)
					}
					buffer.next = append(buffer.next, buffer.hashValsMap[hash])
					id = len(buffer.next)
					buffer.hashValsMap[hash] = id
					buffer.totalGroupCount++
					buffer.limitReached = buffer.reducer.groupLimit != -1 && buffer.totalGroupCount >= buffer.reducer.groupLimit
				}
				buffer.groups = append(buffer.groups, id-1)
				buffer.rows = append(buffer.rows, rowIndex)
				if keyCount > 0 && !layout.retainAll && buffer.totalGroupCount > maxGroups {
					return merr.WrapErrParameterInvalidMsg("GROUP BY produced too many groups (%d). Add filters or increase common.groupBy.maxGroups (current: %d)", buffer.totalGroupCount, maxGroups)
				}
			}
			if err := ctx.Err(); err != nil {
				return merr.Wrap(err, "aggregate reduce canceled")
			}
			if len(buffer.groups) > 0 {
				v := BatchView{columns: result.fieldDatas[keyCount:], rows: buffer.rows, groups: buffer.groups}
				// A full batch of new keys predicts a disjoint partial. Reserve
				// column capacity once, but initialize only the groups found so far.
				capacity := buffer.totalGroupCount
				if start == 0 && end < rowCount && capacity-initialGroups == int64(end) {
					capacity = min(initialGroups+int64(rowCount), maxGroups)
					if !layout.retainAll && buffer.reducer.groupLimit >= 0 {
						capacity = min(capacity, buffer.reducer.groupLimit)
					}
				}
				if err := buffer.exec.merge(v, int(buffer.totalGroupCount), int(capacity)); err != nil {
					return err
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return merr.Wrap(err, "aggregate reduce canceled")
	}
	return nil
}

// Drain transfers the accumulated columns to the caller and resets the buffer.
// A later Merge starts a new accumulation without touching the drained columns.
func (buffer *GroupAggBuffer) Drain() (*PartialAggregationResult, error) {
	result, err := buffer.result(nil)
	if err != nil {
		return nil, err
	}
	*buffer = *buffer.reducer.NewBuffer()
	return result, nil
}

// Result returns an independent snapshot for callers that will continue merging.
func (buffer *GroupAggBuffer) Result() (*PartialAggregationResult, error) {
	result, err := buffer.result(nil)
	if err != nil {
		return nil, err
	}
	for i, col := range result.fieldDatas {
		result.fieldDatas[i] = proto.Clone(col).(*schemapb.FieldData)
	}
	return result, nil
}

func (buffer *GroupAggBuffer) result(retain map[int]retainedColumn) (*PartialAggregationResult, error) {
	if buffer.totalGroupCount == 0 && retain == nil {
		return newPartialAggregationResult(nil, buffer.allRetrieveCount), nil
	}
	if retain != nil && buffer.metadata == nil && len(buffer.keys) > 0 {
		empty, err := buffer.reducer.emptyFields()
		if err != nil {
			return nil, err
		}
		copy(buffer.keys, empty)
	}
	if buffer.totalGroupCount == 0 && len(buffer.keys) == 0 {
		buffer.exec.grow(1, 1)
	}
	cols, err := buffer.exec.writePartial(retain)
	if err != nil {
		return nil, err
	}
	fields := make([]*schemapb.FieldData, 0, len(cols)+len(buffer.keys))
	fields = append(fields, buffer.keys...)
	if retain == nil && buffer.metadata != nil {
		for i, col := range cols {
			t := buffer.metadata[i]
			col.FieldId, col.FieldName, col.IsDynamic = t.fieldID, t.name, t.dynamic
		}
	}
	fields = append(fields, cols...)
	return newPartialAggregationResult(fields, buffer.allRetrieveCount), nil
}

// FinalAggregationResult is presentation data and cannot be passed to Merge.
// Only the final consumer (Proxy) may finalize an aggregate contribution.
type FinalAggregationResult struct {
	// Physical columns: [group keys, scalar states].
	fieldDatas       []*schemapb.FieldData
	allRetrieveCount int64
	// Batch states, by position in the physical plan. fieldDatas omits them.
	stateInputs map[int]retainedColumn
}

func (r *FinalAggregationResult) GetAllRetrieveCount() int64 { return r.allRetrieveCount }
func (r *PartialAggregationResult) IsEmpty() bool            { return len(r.fieldDatas) == 0 }

// A global row is neutral only if every operator says so. Group keys and
// retained states must survive even when their payloads are empty.
func (layout *aggregationLayout) isGlobalIdentity(fields []*schemapb.FieldData) bool {
	if len(layout.groupFields) != 0 || layout.retainAll {
		return false
	}
	for _, plan := range layout.core.plans {
		contributes := plan.operator.contributes
		if contributes == nil || contributes(fields[plan.start], 0) {
			return false
		}
	}
	return true
}

// DecodePartial validates the wire columns before canonicalizing zero rows
// and global merge identities to Empty. Both retain the retrieve count.
func (reducer *GroupAggReducer) DecodePartial(fields []*schemapb.FieldData, count int64) (*PartialAggregationResult, error) {
	result := newPartialAggregationResult(fields, count)
	if result.IsEmpty() {
		return result, nil
	}
	layout, err := reducer.layout()
	if err != nil {
		return nil, err
	}
	if err := layout.validatePartialAggregationResults([]*PartialAggregationResult{result}, true); err != nil {
		return nil, err
	}
	rows := -1
	for i, field := range fields {
		n, err := fieldDataRowCount(field)
		if err != nil {
			// Older workers encoded empty timestamp keys as LongData.
			// Still check the other columns and the validity mask below.
			legacy := field.GetScalars().GetLongData()
			if i >= len(reducer.groupByFieldIds) || field.Type != schemapb.DataType_Timestamptz ||
				legacy == nil || len(legacy.Data) != 0 {
				return nil, err
			}
			n = 0
		}
		if rows == -1 {
			rows = n
		}
		validity := typeutil.GetFieldDataValidData(field)
		if n != rows || (len(validity) != 0 && len(validity) != n) {
			return nil, merr.WrapErrServiceInternalMsg("inconsistent aggregate column cardinality at column %d", i)
		}
	}
	if len(reducer.groupByFieldIds) == 0 && rows > 1 {
		return nil, merr.WrapErrServiceInternalMsg("global aggregate partial has %d rows, expected at most one", rows)
	}
	if rows == 0 || layout.isGlobalIdentity(fields) {
		return newPartialAggregationResult(nil, count), nil
	}
	return result, nil
}

func (reducer *GroupAggReducer) DecodeInternalResults(results []*internalpb.RetrieveResults) ([]*PartialAggregationResult, error) {
	partials := make([]*PartialAggregationResult, 0, len(results))
	for _, result := range results {
		if result == nil {
			return nil, merr.WrapErrServiceInternalMsg("nil aggregate response")
		}
		partial, err := reducer.DecodePartial(result.GetFieldsData(), result.GetAllRetrieveCount())
		if err != nil {
			return nil, err
		}
		partials = append(partials, partial)
	}
	return partials, nil
}

// Merge preserves Empty as an identity at every level of distributed reduction.
func (reducer *GroupAggReducer) Merge(ctx context.Context, results []*PartialAggregationResult) (*PartialAggregationResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, merr.Wrap(err, "aggregate reduce canceled")
	}
	// Track the single-contribution shortcut without copying the input slice.
	var single *PartialAggregationResult
	var nonEmpty int
	var count int64
	for _, result := range results {
		if result == nil {
			return nil, merr.WrapErrServiceInternalMsg("nil aggregate partial")
		}
		count += result.allRetrieveCount
		if !result.IsEmpty() {
			single = result
			nonEmpty++
			if nonEmpty == 2 {
				break
			}
		}
	}
	if nonEmpty == 0 {
		return newPartialAggregationResult(nil, count), nil
	}
	if nonEmpty == 1 {
		layout, err := reducer.layout()
		if err != nil {
			return nil, err
		}
		if !layout.retainAll {
			return newPartialAggregationResult(single.fieldDatas, count), nil
		}
	}
	// The buffer skips empty contributions and accounts for their retrieve counts.
	buffer := reducer.NewBuffer()
	if err := buffer.Merge(ctx, results); err != nil {
		return nil, err
	}
	return buffer.result(nil)
}

// EncodePartial materializes mergeable columns for the reduction pipeline.
// Global Empty has one identity row (count=0, other states=NULL); GROUP BY
// Empty has zero groups. A global zero-row payload would break older reducers
// that read row zero. The shared validity setter keeps both wire locations in
// sync, including when later sorting and slicing materialize new columns.
func (reducer *GroupAggReducer) EncodePartial(result *PartialAggregationResult) (*internalpb.RetrieveResults, error) {
	fields := result.fieldDatas
	if result.IsEmpty() {
		var err error
		if len(reducer.groupByFieldIds) > 0 {
			fields, err = reducer.emptyFields()
			if err != nil {
				return nil, err
			}
		} else {
			layout, err := reducer.layout()
			if err != nil {
				return nil, err
			}
			e, err := layout.core.executor(layout.columnTypes, false)
			if err != nil {
				return nil, err
			}
			e.grow(1, 1)
			fields, err = e.writePartial(nil)
			if err != nil {
				return nil, err
			}
		}
	}
	// Each consumer owns its field envelopes (names, IDs and validity reference).
	// Scalar payloads and validity bitmaps remain read-only; sorting/slicing
	// materializes new columns. Even the single-input fast path can therefore
	// share data without letting output remapping modify a retained partial.
	wireFields := make([]*schemapb.FieldData, len(fields))
	for i, field := range fields {
		wireFields[i] = fieldEnvelope(field, field.GetFieldName())
	}
	return &internalpb.RetrieveResults{FieldsData: wireFields, AllRetrieveCount: result.allRetrieveCount}, nil
}

func fieldEnvelope(field *schemapb.FieldData, name string) *schemapb.FieldData {
	out := &schemapb.FieldData{
		Type: field.GetType(), FieldName: name, FieldId: field.GetFieldId(),
		IsDynamic: field.GetIsDynamic(),
		Field:     &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: field.GetScalars().GetData()}},
	}
	typeutil.SetFieldDataValidData(out, typeutil.GetFieldDataValidData(field))
	return out
}
