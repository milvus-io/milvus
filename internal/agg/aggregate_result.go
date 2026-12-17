package agg

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AggregateRescan runs operator-provided follow-up physical plans on retained views.
type AggregateRescan func(context.Context, []*planpb.Aggregate) (*FinalAggregationResult, error)

type retainedColumn interface {
	size() int
	selectRows([]int) retainedColumn
}

type deferredAggregate interface {
	resultKey() any
	bindDeferred([]aggregateOutputBinding) (batchFinalizer, error)
}

func bindBatchFinalizer(b []aggregateOutputBinding) (batchFinalizer, error) {
	if len(b) == 0 {
		return nil, nil
	}
	return b[0].operator.(deferredAggregate).bindDeferred(b)
}

type batchFinalizer interface {
	FinalizeBatch(context.Context, *FinalAggregationResult, int, int, AggregateRescan, []int) ([]*schemapb.FieldData, error)
}

// Reject definite overflows before expansion. Proxy checks the exact response
// size after remapping, including variable-length values and metadata.
func (m *AggregationFieldMap) checkOutputSize(rows int) error {
	if m.maxOutputSize > 0 && m.minRowBytes > 0 && int64(rows) > m.maxOutputSize/m.minRowBytes {
		return merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", m.maxOutputSize)
	}
	return nil
}

func (m *AggregationFieldMap) FinalizeBatch(ctx context.Context, result *FinalAggregationResult, rescan AggregateRescan) ([]*schemapb.FieldData, error) {
	if m.batchFinalizer == nil {
		return result.fieldDatas, nil
	}
	rows, err := result.rowCount()
	if err != nil {
		return nil, err
	}
	if err = m.checkOutputSize(rows); err != nil {
		return nil, err
	}
	if err := checkPercentileCells(rows, m.batchWidth, 0, 0); err != nil {
		return nil, err
	}
	return m.batchFinalizer.FinalizeBatch(ctx, result, m.keyCount, rows, rescan, nil)
}

// FinalizeOrdered ranks merged groups by logical values. Only the ordering
// step depends on the Proxy comparator. Physical state references stay here.
func (m *AggregationFieldMap) FinalizeOrdered(ctx context.Context, r *FinalAggregationResult, order []int,
	limit, offset int64, rescan AggregateRescan, selectRows func([]*schemapb.FieldData, int64) ([]int, error),
) ([]*schemapb.FieldData, error) {
	rows, err := r.rowCount()
	if err != nil {
		return nil, err
	}
	if offset >= int64(rows) {
		page, err := r.SelectRows(nil)
		if err != nil {
			return nil, err
		}
		cols, err := m.FinalizeBatch(ctx, page, rescan)
		if err != nil {
			return nil, err
		}
		return m.Finalize(cols)
	}
	end := int64(rows)
	if limit > 0 {
		end = min(end, offset+limit)
	}
	pageRows := int(end - offset)
	if err := m.checkOutputSize(pageRows); err != nil {
		return nil, err
	}

	// Logical layout is [group keys, scalar results, batch results].
	batchStart := m.keyCount + len(m.core.outputs)
	sortKey := make([]bool, batchStart+m.batchWidth)
	for _, pos := range order {
		sortKey[pos] = true
	}
	var early, deferred []int
	for i := range m.batchWidth {
		if sortKey[batchStart+i] || pageRows == rows {
			early = append(early, i)
		} else {
			deferred = append(deferred, i)
		}
	}
	if err := checkPercentileCells(rows, len(early), pageRows, len(deferred)); err != nil {
		return nil, err
	}
	values := make([]*schemapb.FieldData, len(sortKey))
	copy(values, r.fieldDatas[:m.keyCount])
	if len(early) > 0 {
		cols, err := m.batchFinalizer.FinalizeBatch(ctx, r, m.keyCount, rows, rescan, early)
		if err != nil {
			return nil, err
		}
		copy(values[batchStart:], cols[len(r.fieldDatas):])
	}
	full := BatchView{columns: r.fieldDatas[m.keyCount:]}
	keys := make([]*schemapb.FieldData, len(order))
	for i, pos := range order {
		if values[pos] == nil {
			b := m.core.outputs[pos-m.keyCount]
			values[pos], err = b.operator.Finalize(full.project(b.columns))
			if err != nil {
				return nil, err
			}
		}
		keys[i] = values[pos]
	}
	indices, err := selectRows(keys, end)
	if err != nil {
		return nil, err
	}
	indices = indices[offset:]
	page, err := r.SelectRows(indices)
	if err != nil {
		return nil, err
	}

	// Gather visible keys once. Defer the other results to the returned rows.
	selected := make([]*schemapb.FieldData, len(values))
	copy(selected, page.fieldDatas[:m.keyCount])
	if len(deferred) > 0 {
		cols, err := m.batchFinalizer.FinalizeBatch(ctx, page, m.keyCount, len(indices), rescan, deferred)
		if err != nil {
			return nil, err
		}
		copy(selected[batchStart:], cols[len(page.fieldDatas):])
	}
	rowIDs := make([]int64, len(indices))
	for i, row := range indices {
		rowIDs[i] = int64(row)
	}
	view := BatchView{columns: page.fieldDatas[m.keyCount:]}
	for _, pos := range m.resultPositions {
		if selected[pos] != nil {
			continue
		}
		if src := values[pos]; src != nil {
			selected[pos] = typeutil.PrepareFieldData(src, int64(len(indices)), -1)
			typeutil.AppendFieldDataByColumn(selected[pos], src, rowIDs)
		} else {
			b := m.core.outputs[pos-m.keyCount]
			selected[pos], err = b.operator.Finalize(view.project(b.columns))
			if err != nil {
				return nil, err
			}
		}
	}
	return m.remap(selected)
}

// ReduceForFinal retains opaque batch states alongside ordinary state columns.
// The same grouping and merge loop is used at intermediate and final stages.
func (reducer *GroupAggReducer) ReduceForFinal(ctx context.Context, results []*PartialAggregationResult) (*FinalAggregationResult, error) {
	buffer := reducer.NewBuffer()
	layout, err := reducer.layout()
	if err != nil {
		return nil, err
	}
	if err := buffer.merge(ctx, results, layout.core); err != nil {
		return nil, err
	}
	states := make(map[int]retainedColumn)
	result, err := buffer.result(states)
	if err != nil {
		return nil, err
	}
	return &FinalAggregationResult{fieldDatas: result.fieldDatas, allRetrieveCount: result.allRetrieveCount, stateInputs: states}, nil
}

func fieldDataRowCount(field *schemapb.FieldData) (int, error) {
	if field == nil || field.GetScalars() == nil {
		return 0, merr.WrapErrDataIntegrityMsg("aggregation result has invalid field data")
	}
	// Validate the oneof as well as the type tag before typed operators borrow it.
	s := field.GetScalars()
	switch field.Type {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		if data := s.GetIntData(); data != nil {
			return len(data.Data), nil
		}
	case schemapb.DataType_Int64:
		if data := s.GetLongData(); data != nil {
			return len(data.Data), nil
		}
	case schemapb.DataType_Float:
		if data := s.GetFloatData(); data != nil {
			return len(data.Data), nil
		}
	case schemapb.DataType_Double:
		if data := s.GetDoubleData(); data != nil {
			return len(data.Data), nil
		}
	case schemapb.DataType_Bool:
		if data := s.GetBoolData(); data != nil {
			return len(data.Data), nil
		}
	case schemapb.DataType_String, schemapb.DataType_VarChar, schemapb.DataType_Text:
		if data := s.GetStringData(); data != nil {
			return len(data.Data), nil
		}
	case schemapb.DataType_Timestamptz:
		if data := s.GetTimestamptzData(); data != nil {
			return len(data.Data), nil
		}
	case schemapb.DataType_Array:
		if data := s.GetArrayData(); data != nil {
			return len(data.Data), nil
		}
	}
	return 0, merr.WrapErrDataIntegrityMsg("missing aggregate payload for type %v", field.Type)
}

func (result *FinalAggregationResult) rowCount() (int, error) {
	if result == nil {
		return 0, merr.WrapErrDataIntegrityMsg("aggregation result is nil")
	}
	rowCount := -1
	for _, field := range result.fieldDatas {
		count, err := fieldDataRowCount(field)
		if err != nil {
			return 0, err
		}
		if rowCount < 0 {
			rowCount = count
		} else if rowCount != count {
			return 0, merr.WrapErrDataIntegrityMsg("aggregation columns have different row counts")
		}
	}
	for _, rows := range result.stateInputs {
		if rowCount < 0 {
			rowCount = rows.size()
		} else if rowCount != rows.size() {
			return 0, merr.WrapErrDataIntegrityMsg("aggregate state rows are not aligned")
		}
	}
	if rowCount < 0 {
		rowCount = 0
	}
	return rowCount, nil
}

func (result *FinalAggregationResult) GetRowCount() (int, error) {
	return result.rowCount()
}

func (result *FinalAggregationResult) SelectRows(indices []int) (*FinalAggregationResult, error) {
	rowCount, err := result.rowCount()
	if err != nil {
		return nil, err
	}
	selected := &FinalAggregationResult{
		fieldDatas:       typeutil.PrepareResultFieldData(result.fieldDatas, int64(len(indices))),
		allRetrieveCount: result.allRetrieveCount,
	}
	dataIndices := make([]int64, len(indices))
	for index, row := range indices {
		if row < 0 || row >= rowCount {
			return nil, merr.WrapErrDataIntegrityMsg("aggregation row selection index is out of range")
		}
		dataIndices[index] = int64(row)
	}
	for column := range result.fieldDatas {
		typeutil.AppendFieldDataByColumn(selected.fieldDatas[column], result.fieldDatas[column], dataIndices)
	}
	if result.stateInputs != nil {
		selected.stateInputs = make(map[int]retainedColumn, len(result.stateInputs))
		for slot, rows := range result.stateInputs {
			selected.stateInputs[slot] = rows.selectRows(indices)
		}
	}
	return selected, nil
}

// ValidateLayout runs before sorting or deferred selection changes column positions.
func (m *AggregationFieldMap) ValidateLayout(keys int, physical []*planpb.Aggregate) error {
	if m == nil || m.core == nil || m.keyCount != keys || len(m.physical) != len(physical) {
		return merr.WrapErrServiceInternalMsg("aggregate output plan does not match reducer")
	}
	legacy := true
	for _, col := range physical {
		if col.GetMergeRule() != nil {
			legacy = false
			break
		}
	}
	for i, want := range m.physical {
		got := physical[i]
		if got == nil || got.Op != want.Op || got.FieldId != want.FieldId || got.InputType != want.InputType {
			return merr.WrapErrServiceInternalMsg("unexpected aggregate partial at column %d", i)
		}
		// Legacy requests omit the rules. Their slot order and parameters
		// still have to agree with the output contract.
		if legacy && want.MergeRule != nil {
			want = proto.Clone(want).(*planpb.Aggregate)
			want.MergeRule = nil
		}
		if !proto.Equal(want, got) {
			return merr.WrapErrServiceInternalMsg("unexpected aggregate partial at column %d", i)
		}
	}
	return nil
}

func (reducer *GroupAggReducer) ReduceAndFinalize(ctx context.Context, results []*PartialAggregationResult, m *AggregationFieldMap) ([]*schemapb.FieldData, error) {
	if err := m.ValidateLayout(len(reducer.groupByFieldIds), reducer.aggregates); err != nil {
		return nil, err
	}
	if m.batchFinalizer != nil {
		return nil, merr.WrapErrServiceInternalMsg("deferred outputs require selection")
	}
	if _, err := reducer.layout(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, merr.Wrap(err, "aggregate reduce canceled")
	}
	// Empty shards do not turn a single grouped contribution into a merge.
	var single *PartialAggregationResult
	for _, result := range results {
		if result == nil {
			return nil, merr.WrapErrServiceInternalMsg("nil aggregate partial")
		}
		if result.IsEmpty() {
			continue
		}
		if single != nil {
			single = nil
			break
		}
		single = result
	}
	if single != nil {
		return m.Finalize(single.fieldDatas)
	}
	buffer := reducer.NewBuffer()
	if err := buffer.merge(ctx, results, m.core); err != nil {
		return nil, err
	}
	result, err := buffer.result(nil)
	if err != nil {
		return nil, err
	}
	if result.IsEmpty() {
		empty, err := reducer.EncodePartial(result)
		if err != nil {
			return nil, err
		}
		return m.Finalize(empty.GetFieldsData())
	}
	return m.Finalize(result.fieldDatas)
}

// Finalize consumes already grouped columns after sorting, slicing or batch
// finalization. Only scalar partials are projected into the logical Core.
func (m *AggregationFieldMap) Finalize(cols []*schemapb.FieldData) ([]*schemapb.FieldData, error) {
	if m == nil || m.core == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing aggregate output plan")
	}
	end := m.keyCount + m.core.width
	if end+m.batchWidth != len(cols) {
		return nil, merr.WrapErrServiceInternalMsg("unexpected aggregate state column count %d, expected %d", len(cols), end+m.batchWidth)
	}
	if m.core.width == 0 {
		return m.remap(cols)
	}
	rows := -1
	for i, field := range cols[m.keyCount:end] {
		n, err := fieldDataRowCount(field)
		if err != nil {
			return nil, err
		}
		valid := typeutil.GetFieldDataValidData(field)
		if (rows >= 0 && n != rows) || (len(valid) != 0 && len(valid) != n) {
			return nil, merr.WrapErrServiceInternalMsg("inconsistent aggregate state column %d", i)
		}
		rows = n
	}
	if err := m.checkOutputSize(rows); err != nil {
		return nil, err
	}
	results, err := m.core.finalize(cols[m.keyCount:end])
	if err != nil {
		return nil, err
	}
	fields := make([]*schemapb.FieldData, 0, m.keyCount+len(results)+m.batchWidth)
	fields = append(fields, cols[:m.keyCount]...)
	fields = append(fields, results...)
	fields = append(fields, cols[end:]...)
	return m.remap(fields)
}

func (m *AggregationFieldMap) remap(fields []*schemapb.FieldData) ([]*schemapb.FieldData, error) {
	out := make([]*schemapb.FieldData, m.Count())
	for i, idx := range m.resultPositions {
		if idx < 0 || idx >= len(fields) || fields[idx] == nil {
			return nil, merr.WrapErrServiceInternalMsg("output field %s has invalid state column %d", m.NameAt(i), idx)
		}
		out[i] = fieldEnvelope(fields[idx], m.NameAt(i))
	}
	return out, nil
}
