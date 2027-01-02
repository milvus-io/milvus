package agg

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AggregateRescan runs operator-provided follow-up physical plans on retained views.
type AggregateRescan func(context.Context, []*planpb.Aggregate) (*FinalAggregationResult, error)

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
	FinalizeBatch(ctx context.Context, r *FinalAggregationResult, keyCount, rows int, rescan AggregateRescan, requested []int) ([]*schemapb.FieldData, error)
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
// Sort and output positions are logical. Scalar bindings refer to physical states.
func (m *AggregationFieldMap) FinalizeOrdered(ctx context.Context, r *FinalAggregationResult, order []int,
	limit, offset int64, rescan AggregateRescan, selectRows RowSelector,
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
	rows, pageRows int, rescan AggregateRescan,
) ([]*schemapb.FieldData, error) {
	var batch []int
	for i := range m.batchWidth {
		if pageRows == rows || slices.Contains(order, m.batchStart()+i) {
			batch = append(batch, i)
		}
	}
	if err := checkPercentileCells(rows, len(batch), pageRows, m.batchWidth-len(batch)); err != nil {
		return nil, err
	}
	columns := make([]*schemapb.FieldData, m.batchStart()+m.batchWidth)
	copy(columns, r.fieldDatas[:m.keyCount])
	if err := m.finalizeBatch(ctx, r, rows, batch, columns, rescan); err != nil {
		return nil, err
	}
	if err := m.finalizeScalars(columns, order, r.fieldDatas[m.keyCount:]); err != nil {
		return nil, err
	}
	return columns, nil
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

// finalizeOutputs gathers the visible sort keys and the physical inputs of
// expressions that still need to be evaluated. Each source column is gathered
// once, including when an identity result also serves as a physical input.
func (m *AggregationFieldMap) finalizeOutputs(ctx context.Context, r *FinalAggregationResult, evaluated []*schemapb.FieldData,
	indices []int, rescan AggregateRescan,
) ([]*schemapb.FieldData, error) {
	rowIDs, err := r.selectionIndices(indices)
	if err != nil {
		return nil, err
	}
	selected := make(map[*schemapb.FieldData]*schemapb.FieldData)
	gather := func(src *schemapb.FieldData) *schemapb.FieldData {
		if dst := selected[src]; dst != nil {
			return dst
		}
		dst := typeutil.PrepareFieldData(src, int64(len(rowIDs)), -1)
		typeutil.AppendFieldDataByColumn(dst, src, rowIDs)
		selected[src] = dst
		return dst
	}

	columns := make([]*schemapb.FieldData, len(evaluated))
	var batch []int
	for i := range m.batchWidth {
		if evaluated[m.batchStart()+i] == nil {
			batch = append(batch, i)
		}
	}
	if len(batch) > 0 {
		// An exact percentile may need the complete group key for its rescan.
		for i := range m.keyCount {
			columns[i] = gather(evaluated[i])
		}
		page := &FinalAggregationResult{
			fieldDatas:       columns[:m.keyCount],
			stateInputs:      r.selectStates(indices),
			allRetrieveCount: r.allRetrieveCount,
		}
		if err := m.finalizeBatch(ctx, page, len(indices), batch, columns, rescan); err != nil {
			return nil, err
		}
	}

	var states []*schemapb.FieldData
	for _, pos := range m.resultPositions {
		if columns[pos] != nil {
			continue
		}
		if evaluated[pos] != nil {
			columns[pos] = gather(evaluated[pos])
			continue
		}
		if pos >= m.batchStart() {
			continue // remap reports a missing batch result.
		}
		if states == nil {
			states = make([]*schemapb.FieldData, m.core.width)
		}
		for _, ref := range m.core.outputs[pos-m.keyCount].columns {
			states[ref] = gather(r.fieldDatas[m.keyCount+int(ref)])
		}
	}
	if states != nil {
		if err := m.finalizeScalars(columns, m.resultPositions, states); err != nil {
			return nil, err
		}
	}
	return m.remap(columns)
}

// batchStart is the logical position of the first batch result.
func (m *AggregationFieldMap) batchStart() int { return m.keyCount + len(m.core.outputs) }

// Batch indices are relative to the start of the batch results.
func (m *AggregationFieldMap) finalizeBatch(ctx context.Context, r *FinalAggregationResult, rows int,
	batch []int, columns []*schemapb.FieldData, rescan AggregateRescan,
) error {
	if len(batch) == 0 {
		return nil
	}
	results, err := m.batchFinalizer.FinalizeBatch(ctx, r, m.keyCount, rows, rescan, batch)
	if err != nil {
		return err
	}
	copy(columns[m.batchStart():], results)
	return nil
}

// Only unresolved scalar positions need inputs. Their physical references
// keep the original layout even when the page omits unused state columns.
func (m *AggregationFieldMap) finalizeScalars(columns []*schemapb.FieldData, positions []int, inputs []*schemapb.FieldData) error {
	states := BatchView{columns: inputs}
	for _, pos := range positions {
		if columns[pos] != nil || pos >= m.batchStart() {
			continue
		}
		b := m.core.outputs[pos-m.keyCount]
		result, err := b.operator.Finalize(states.project(b.columns))
		if err != nil {
			return err
		}
		columns[pos] = result
	}
	return nil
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

func (result *FinalAggregationResult) selectionIndices(indices []int) ([]int64, error) {
	rowCount, err := result.rowCount()
	if err != nil {
		return nil, err
	}
	dataIndices := make([]int64, len(indices))
	for index, row := range indices {
		if row < 0 || row >= rowCount {
			return nil, merr.WrapErrDataIntegrityMsg("aggregation row selection index is out of range")
		}
		dataIndices[index] = int64(row)
	}
	return dataIndices, nil
}

func (result *FinalAggregationResult) selectStates(indices []int) map[int]retainedColumn {
	if result.stateInputs == nil {
		return nil
	}
	states := make(map[int]retainedColumn, len(result.stateInputs))
	for slot, rows := range result.stateInputs {
		states[slot] = rows.selectRows(indices)
	}
	return states
}

func (result *FinalAggregationResult) SelectRows(indices []int) (*FinalAggregationResult, error) {
	dataIndices, err := result.selectionIndices(indices)
	if err != nil {
		return nil, err
	}
	selected := &FinalAggregationResult{
		fieldDatas:       typeutil.PrepareResultFieldData(result.fieldDatas, int64(len(indices))),
		allRetrieveCount: result.allRetrieveCount,
		stateInputs:      result.selectStates(indices),
	}
	for column := range result.fieldDatas {
		typeutil.AppendFieldDataByColumn(selected.fieldDatas[column], result.fieldDatas[column], dataIndices)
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
