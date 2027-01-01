package agg

import (
	"context"
	"slices"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AggregateRescan runs operator-provided follow-up physical plans on retained views.
type AggregateRescan struct {
	// CheckSize sees each encoded aggregate's size before large keys are copied.
	CheckSize func([]int) error
	Run       func(context.Context, []*planpb.Aggregate) (*FinalAggregationResult, error)
}

// RowSelector ranks rows by their sort keys and returns the indices of the first
// topK rows in rank order. Without keys, it keeps the order of the rows.
type RowSelector func(ctx context.Context, keys []*schemapb.FieldData, topK int64) ([]int, error)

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
	FinalizeBatch(ctx context.Context, r *FinalAggregationResult, keyCount, rows int, rescan *AggregateRescan, requested []int) ([]*schemapb.FieldData, error)
}

// Reject definite overflows before expansion. Proxy checks the exact response
// size after remapping, including variable-length values and metadata.
func (m *AggregationFieldMap) checkOutputSize(rows int) error {
	if m.maxOutputSize > 0 && m.minRowBytes > 0 && int64(rows) > m.maxOutputSize/m.minRowBytes {
		return merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", m.maxOutputSize)
	}
	return nil
}

// FinalizeOrdered ranks the merged groups of r and returns the output columns of
// one page, in three stages: evaluateSortKeys, selectPage and finalizeOutputs.
// order lists the positions of the sort keys.
//
// r has the physical layout: [group keys, scalar states], with the batch states
// kept apart. Between the stages, columns have the logical layout: [group keys,
// scalar results, batch results]. Batch results are the percentiles. Columns that
// are not computed yet are nil. Row i of these columns is row i of r.
//
// Every column position here is logical. Only logicalColumns uses physical ones.
func (m *AggregationFieldMap) FinalizeOrdered(ctx context.Context, r *FinalAggregationResult, order []int,
	limit, offset int64, rescan *AggregateRescan, selectRows RowSelector,
) ([]*schemapb.FieldData, error) {
	rows, err := r.rowCount()
	if err != nil {
		return nil, err
	}
	if offset >= int64(rows) {
		// No group is on the page. An empty result still has typed columns.
		if r, err = r.SelectRows(nil); err != nil {
			return nil, err
		}
		rows, offset = 0, 0
	}
	end := int64(rows)
	if limit > 0 {
		end = min(end, offset+limit)
	}
	pageRows := int(end - offset)
	if err := m.checkOutputSize(pageRows); err != nil {
		return nil, err
	}

	evaluated, err := m.evaluateSortKeys(ctx, r, order, rows, pageRows, rescan)
	if err != nil {
		return nil, err
	}
	indices, err := selectPage(ctx, evaluated, order, offset, end, selectRows)
	if err != nil {
		return nil, err
	}
	return m.finalizeOutputs(ctx, r, evaluated, indices, rescan)
}

// evaluateSortKeys returns the logical columns that rank the groups, with one row
// per group of r. Other batch results wait for the page. If the page returns every
// group, they are computed here too, so that one candidate scan serves them all.
// The percentile limit is checked here once for all percentiles, before any scan.
func (m *AggregationFieldMap) evaluateSortKeys(ctx context.Context, r *FinalAggregationResult, order []int,
	rows, pageRows int, rescan *AggregateRescan,
) ([]*schemapb.FieldData, error) {
	var batch []int
	for i := range m.batchWidth {
		pos := m.batchStart() + i
		if pageRows == rows || slices.Contains(order, pos) {
			batch = append(batch, pos)
		}
	}
	if err := checkPercentileCells(rows, len(batch), pageRows, m.batchWidth-len(batch)); err != nil {
		return nil, err
	}
	return m.logicalColumns(ctx, r, order, batch, rescan)
}

// selectPage ranks the groups by the sort keys among their logical columns. It
// returns the row indices of the page [offset, end) in rank order.
func selectPage(ctx context.Context, evaluated []*schemapb.FieldData, order []int, offset, end int64, selectRows RowSelector) ([]int, error) {
	keys := make([]*schemapb.FieldData, len(order))
	for i, pos := range order {
		keys[i] = evaluated[pos]
	}
	indices, err := selectRows(ctx, keys, end)
	if err != nil {
		return nil, err
	}
	return indices[offset:], nil
}

// finalizeOutputs returns the output columns for the given rows of r. It computes
// them from the keys and states of these rows. Batch results that are already
// evaluated are copied instead, because computing them again could need another
// candidate scan.
func (m *AggregationFieldMap) finalizeOutputs(ctx context.Context, r *FinalAggregationResult, evaluated []*schemapb.FieldData,
	indices []int, rescan *AggregateRescan,
) ([]*schemapb.FieldData, error) {
	page, err := r.SelectRows(indices)
	if err != nil {
		return nil, err
	}
	var batch []int
	for i := range m.batchWidth {
		pos := m.batchStart() + i
		if evaluated[pos] == nil {
			batch = append(batch, pos)
		}
	}
	columns, err := m.logicalColumns(ctx, page, m.resultPositions, batch, rescan)
	if err != nil {
		return nil, err
	}
	rowIDs := make([]int64, len(indices))
	for i, row := range indices {
		rowIDs[i] = int64(row)
	}
	for _, pos := range m.resultPositions {
		if columns[pos] == nil {
			columns[pos] = typeutil.PrepareFieldData(evaluated[pos], int64(len(indices)), -1)
			typeutil.AppendFieldDataByColumn(columns[pos], evaluated[pos], rowIDs)
		}
	}
	return m.remap(columns)
}

// batchStart is the logical position of the first batch result.
func (m *AggregationFieldMap) batchStart() int { return m.keyCount + len(m.core.outputs) }

// logicalColumns maps the physical columns of r to the logical layout. It returns
// the group keys, the scalar results listed in positions and the batch results
// listed in batch. Both lists hold logical positions. The other columns are nil.
func (m *AggregationFieldMap) logicalColumns(ctx context.Context, r *FinalAggregationResult, positions, batch []int, rescan *AggregateRescan) ([]*schemapb.FieldData, error) {
	batchStart := m.batchStart()
	columns := make([]*schemapb.FieldData, batchStart+m.batchWidth)
	copy(columns, r.fieldDatas[:m.keyCount])
	if len(batch) > 0 {
		rows, err := r.rowCount()
		if err != nil {
			return nil, err
		}
		requested := lo.Map(batch, func(pos, _ int) int { return pos - batchStart })
		results, err := m.batchFinalizer.FinalizeBatch(ctx, r, m.keyCount, rows, rescan, requested)
		if err != nil {
			return nil, err
		}
		copy(columns[batchStart:], results)
	}
	states := BatchView{columns: r.fieldDatas[m.keyCount:]}
	for _, pos := range positions {
		if columns[pos] != nil || pos >= batchStart {
			continue
		}
		b := m.core.outputs[pos-m.keyCount]
		result, err := b.operator.Finalize(states.project(b.columns))
		if err != nil {
			return nil, err
		}
		columns[pos] = result
	}
	return columns, nil
}

// ReduceForFinal retains opaque batch states alongside ordinary state columns.
// The same grouping and merge loop is used at intermediate and final stages.
func (reducer *GroupAggReducer) ReduceForFinal(ctx context.Context, results []*PartialAggregationResult) (*FinalAggregationResult, error) {
	layout, err := reducer.layout()
	if err != nil {
		return nil, err
	}
	if !layout.retainAll {
		// Merge returns a single partial as it is instead of grouping it again.
		// An empty result continues below, which builds the typed columns.
		merged, err := reducer.Merge(ctx, results)
		if err != nil {
			return nil, err
		}
		if !merged.IsEmpty() {
			return &FinalAggregationResult{fieldDatas: merged.fieldDatas, allRetrieveCount: merged.allRetrieveCount}, nil
		}
	}
	buffer := reducer.NewBuffer()
	if err := buffer.Merge(ctx, results); err != nil {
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
	result, err := reducer.Merge(ctx, results)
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

// Finalize maps the physical columns of grouped rows, after any sorting or
// slicing, to the visible outputs. Batch results need FinalizeOrdered.
func (m *AggregationFieldMap) Finalize(cols []*schemapb.FieldData) ([]*schemapb.FieldData, error) {
	if m == nil || m.core == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing aggregate output plan")
	}
	if want := m.keyCount + m.core.width; want != len(cols) {
		return nil, merr.WrapErrServiceInternalMsg("unexpected aggregate state column count %d, expected %d", len(cols), want)
	}
	if m.core.width == 0 {
		return m.remap(cols)
	}
	rows := -1
	for i, field := range cols[m.keyCount:] {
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
	results, err := m.core.finalize(cols[m.keyCount:])
	if err != nil {
		return nil, err
	}
	fields := make([]*schemapb.FieldData, 0, m.keyCount+len(results))
	fields = append(fields, cols[:m.keyCount]...)
	return m.remap(append(fields, results...))
}

// remap picks the visible outputs from the logical columns and names them.
func (m *AggregationFieldMap) remap(fields []*schemapb.FieldData) ([]*schemapb.FieldData, error) {
	out := make([]*schemapb.FieldData, m.Count())
	for i, idx := range m.resultPositions {
		if idx < 0 || idx >= len(fields) || fields[idx] == nil {
			return nil, merr.WrapErrServiceInternalMsg("output field %s has no result at logical position %d", m.NameAt(i), idx)
		}
		out[i] = fieldEnvelope(fields[idx], m.NameAt(i))
	}
	return out, nil
}
