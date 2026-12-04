package agg

import (
	"context"
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A cell contains consecutive self-delimiting records, one per source segment.
type percentileSources [][]int64

func newPercentileArrayField() *schemapb.FieldData {
	return &schemapb.FieldData{
		Type: schemapb.DataType_Array,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64}},
		}},
	}
}

func (reducer *GroupAggReducer) percentileTemplates(includePercentile bool) ([]*schemapb.FieldData, error) {
	helper, err := typeutil.CreateSchemaHelper(reducer.schema)
	if err != nil {
		return nil, err
	}
	fields := make([]*schemapb.FieldData, 0, len(reducer.groupByFieldIds)+len(reducer.aggregates))
	for _, fieldID := range reducer.groupByFieldIds {
		field, err := helper.GetFieldFromID(fieldID)
		if err != nil {
			return nil, err
		}
		template, err := typeutil.GenEmptyFieldData(field)
		if err != nil {
			return nil, err
		}
		fields = append(fields, template)
	}
	for _, aggregate := range reducer.aggregates {
		if aggregate == nil {
			return nil, merr.WrapErrDataIntegrityMsg("percentile aggregation plan contains a nil aggregate")
		}
		if aggregate.GetOp() == planpb.AggregateOp_exact_percentile {
			field, err := helper.GetFieldFromID(aggregate.GetFieldId())
			if err != nil {
				return nil, err
			}
			if field.GetDataType() != aggregate.GetInputType() {
				return nil, merr.WrapErrDataIntegrityMsg("percentile plan input type does not match field schema")
			}
			if !includePercentile {
				continue
			}
			fields = append(fields, newPercentileArrayField())
			continue
		}
		inputType := schemapb.DataType_None
		if aggregate.GetFieldId() != 0 {
			field, err := helper.GetFieldFromID(aggregate.GetFieldId())
			if err != nil {
				return nil, err
			}
			inputType = field.GetDataType()
		}
		resultType, err := getAggregateResultType(aggregate.GetOp(), inputType)
		if err != nil {
			return nil, err
		}
		template, err := typeutil.GenEmptyFieldData(&schemapb.FieldSchema{DataType: resultType})
		if err != nil {
			return nil, err
		}
		fields = append(fields, template)
	}
	return fields, nil
}

func emptyPercentileScalar() *schemapb.ScalarField {
	return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{}}}
}

func (reducer *GroupAggReducer) emptyPercentileResult() (*PartialAggregationResult, error) {
	fields, err := reducer.percentileTemplates(true)
	if err != nil {
		return nil, err
	}
	result := newPartialAggregationResult(fields, 0)
	if len(reducer.groupByFieldIds) > 0 {
		return result, nil
	}
	for index, aggregate := range reducer.aggregates {
		// A global aggregate has no group-key prefix. Keep the physical-layout
		// expression explicit so this remains correct if global/grouped empty
		// assembly is unified later.
		field := fields[len(reducer.groupByFieldIds)+index]
		var value *FieldValue
		switch aggregate.GetOp() {
		case planpb.AggregateOp_exact_percentile:
			value = NewFieldValue(emptyPercentileScalar())
		case planpb.AggregateOp_count:
			value = NewFieldValue(int64(0))
		default:
			value = NewNullFieldValue()
		}
		if err := AssembleSingleValue(value, field); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// ReduceForFinal keeps each source array separate so Proxy can select rows
// before selecting bounds and requesting exact candidates.
func (reducer *GroupAggReducer) ReduceForFinal(ctx context.Context, results []*PartialAggregationResult) (*FinalAggregationResult, error) {
	values := make([]*PartialAggregationResult, 0, len(results))
	var count int64
	for _, result := range results {
		count += result.allRetrieveCount
		if !result.IsEmpty() {
			values = append(values, result)
		}
	}
	output := &FinalAggregationResult{}
	if _, err := reducer.reducePercentile(ctx, values, output); err != nil {
		return nil, err
	}
	output.allRetrieveCount = count
	return output, nil
}

func fieldDataRowCount(field *schemapb.FieldData) (int, error) {
	if field == nil || field.GetScalars() == nil {
		return 0, merr.WrapErrDataIntegrityMsg("aggregation result has invalid field data")
	}
	if field.GetType() == schemapb.DataType_Array {
		if field.GetScalars().GetArrayData() == nil {
			return 0, merr.WrapErrDataIntegrityMsg("aggregation array column is missing array data")
		}
		return len(field.GetScalars().GetArrayData().GetData()), nil
	}
	accessor, err := NewFieldAccessor(field.GetType())
	if err != nil {
		return 0, merr.WrapErrDataIntegrityMsg("unsupported aggregation result column type %s", field.GetType().String())
	}
	accessor.SetVals(field)
	return accessor.RowCount(), nil
}

func (reducer *GroupAggReducer) reducePercentile(ctx context.Context, results []*PartialAggregationResult, final *FinalAggregationResult) (*PartialAggregationResult, error) {
	if len(results) == 0 {
		empty, err := reducer.emptyPercentileResult()
		if err != nil {
			return nil, err
		}
		results = []*PartialAggregationResult{empty}
	}
	inputTemplates, err := reducer.percentileTemplates(true)
	if err != nil {
		return nil, err
	}
	operations := make([]AggregateBase, len(reducer.aggregates))
	for index, aggregate := range reducer.aggregates {
		operations[index], err = FromPB(aggregate)
		if err != nil {
			return nil, err
		}
	}
	keyCount := len(reducer.groupByFieldIds)
	rows := make([]*Row, 0)
	buckets := make(map[uint64]*Bucket)
	allRetrieveCount := int64(0)
	candidatePass := len(reducer.aggregates) > 0 && len(reducer.aggregates[0].GetPercentile().GetTargets()) > 0
	maxGroups := paramtable.Get().CommonCfg.GroupByMaxGroups.GetAsInt64()
	for sourceIndex, result := range results {
		if err := ctx.Err(); err != nil {
			return nil, merr.Wrap(err, "percentile reduce cancelled")
		}
		if result == nil || len(result.fieldDatas) != len(inputTemplates) {
			return nil, merr.WrapErrDataIntegrityMsg("aggregation column count mismatch from source %d", sourceIndex)
		}
		rowCount := -1
		accessors := make([]FieldAccessor, len(result.fieldDatas))
		for column, field := range result.fieldDatas {
			if field == nil || field.GetType() != inputTemplates[column].GetType() {
				return nil, merr.WrapErrDataIntegrityMsg("aggregation column type mismatch")
			}
			count, err := fieldDataRowCount(field)
			if err != nil {
				return nil, err
			}
			if rowCount < 0 {
				rowCount = count
			} else if rowCount != count {
				return nil, merr.WrapErrDataIntegrityMsg("aggregation columns have different row counts")
			}
			valid := typeutil.GetFieldDataValidData(field)
			if len(valid) != 0 && len(valid) != count {
				return nil, merr.WrapErrDataIntegrityMsg("aggregation column validity count mismatch")
			}
			if field.GetType() != schemapb.DataType_Array {
				accessors[column], err = NewFieldAccessor(field.GetType())
				if err != nil {
					return nil, merr.WrapErrDataIntegrityMsg("unsupported aggregation result column type %s", field.GetType().String())
				}
				accessors[column].SetVals(field)
			}
		}
		if keyCount == 0 && rowCount != 1 {
			return nil, merr.WrapErrDataIntegrityMsg("global aggregate must have exactly one row")
		}
		if result.allRetrieveCount < 0 || result.allRetrieveCount > math.MaxInt64-allRetrieveCount {
			return nil, merr.WrapErrDataIntegrityMsg("retrieve count overflow")
		}
		allRetrieveCount += result.allRetrieveCount
		for rowIndex := 0; rowIndex < rowCount; rowIndex++ {
			if rowIndex&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, merr.Wrap(err, "percentile reduce cancelled")
				}
			}
			// Candidate scans emit empty cells for unselected groups. A cell
			// containing only counts still has a nonempty record header.
			if candidatePass && keyCount > 0 {
				found := false
				for _, field := range result.fieldDatas[keyCount:] {
					cell := field.GetScalars().GetArrayData().GetData()[rowIndex]
					if len(cell.GetLongData().GetData()) > 0 {
						found = true
						break
					}
				}
				if !found {
					continue
				}
			}
			values := make([]*FieldValue, keyCount+len(reducer.aggregates))
			var hash uint64
			for key := 0; key < keyCount; key++ {
				accessor := accessors[key]
				if key == 0 {
					hash = accessor.Hash(rowIndex)
				} else {
					hash = typeutil2.HashMix(hash, accessor.Hash(rowIndex))
				}
				if accessor.IsNullAt(rowIndex) {
					values[key] = NewNullFieldValue()
				} else {
					values[key] = NewFieldValue(accessor.ValAt(rowIndex))
				}
			}
			for aggregateIndex, aggregate := range reducer.aggregates {
				column := keyCount + aggregateIndex
				if aggregate.GetOp() == planpb.AggregateOp_exact_percentile {
					array := result.fieldDatas[column].GetScalars().GetArrayData()
					if array.GetElementType() != schemapb.DataType_Int64 {
						return nil, merr.WrapErrDataIntegrityMsg("invalid percentile state element type")
					}
					words := array.GetData()[rowIndex].GetLongData().GetData()
					values[column] = NewFieldValue(percentileSources{words})
					continue
				}
				accessor := accessors[column]
				if accessor.IsNullAt(rowIndex) {
					values[column] = NewNullFieldValue()
				} else {
					values[column] = NewFieldValue(accessor.ValAt(rowIndex))
				}
			}
			newRow := NewRow(values)
			bucket := buckets[hash]
			if bucket == nil {
				bucket = NewBucket()
				buckets[hash] = bucket
			}
			if existing := bucket.Find(newRow, keyCount); existing != NONE {
				if err := bucket.Accumulate(newRow, existing, keyCount, operations); err != nil {
					return nil, err
				}
				continue
			}
			if keyCount > 0 && int64(len(rows)) >= maxGroups {
				return nil, merr.WrapErrServiceQuotaExceededMsg("GROUP BY produced too many groups; common.groupBy.maxGroups is %d", maxGroups)
			}
			bucket.AddRow(newRow)
			rows = append(rows, newRow)
		}
	}

	if final != nil {
		fields, err := reducer.percentileTemplates(false)
		if err != nil {
			return nil, err
		}
		output := final
		output.fieldDatas = fields
		output.allRetrieveCount = allRetrieveCount
		output.stateInputs = make(map[int][]percentileSources)
		for _, row := range rows {
			outputColumn := 0
			for key := 0; key < keyCount; key++ {
				if err := AssembleSingleValue(row.FieldValueAt(key), output.fieldDatas[outputColumn]); err != nil {
					return nil, err
				}
				outputColumn++
			}
			for aggregateIndex, aggregate := range reducer.aggregates {
				value := row.FieldValueAt(keyCount + aggregateIndex)
				if aggregate.GetOp() == planpb.AggregateOp_exact_percentile {
					sources, ok := value.val.(percentileSources)
					if !ok {
						return nil, merr.WrapErrDataIntegrityMsg("invalid percentile accumulator")
					}
					output.stateInputs[aggregateIndex] = append(output.stateInputs[aggregateIndex], sources)
					continue
				}
				if err := AssembleSingleValue(value, output.fieldDatas[outputColumn]); err != nil {
					return nil, err
				}
				outputColumn++
			}
		}
		return nil, nil
	}

	output := newPartialAggregationResult(typeutil.PrepareResultFieldData(inputTemplates, int64(len(rows))), allRetrieveCount)
	for _, row := range rows {
		for column := 0; column < keyCount; column++ {
			if err := AssembleSingleValue(row.FieldValueAt(column), output.fieldDatas[column]); err != nil {
				return nil, err
			}
		}
		for aggregateIndex, aggregate := range reducer.aggregates {
			column := keyCount + aggregateIndex
			value := row.FieldValueAt(column)
			if aggregate.GetOp() == planpb.AggregateOp_exact_percentile {
				sources, ok := value.val.(percentileSources)
				if !ok {
					return nil, merr.WrapErrDataIntegrityMsg("invalid percentile accumulator")
				}
				var words []int64
				if len(aggregate.GetPercentile().GetTargets()) > 0 {
					words, err = packCandidateRecords(sources)
					if err != nil {
						return nil, err
					}
				} else {
					for _, src := range sources {
						words = append(words, src...)
					}
				}
				cell := &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: words}}}
				if err := AssembleSingleValue(NewFieldValue(cell), output.fieldDatas[column]); err != nil {
					return nil, err
				}
				continue
			}
			if err := AssembleSingleValue(value, output.fieldDatas[column]); err != nil {
				return nil, err
			}
		}
	}
	// QN/Delegator check grouped output after their query pipeline, including
	// any user-requested ORDER BY/LIMIT selection. A global aggregate has no
	// grouped pipeline output and remains guarded here.
	if keyCount == 0 {
		maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
		wire, err := reducer.EncodePartial(output)
		if err != nil {
			return nil, err
		}
		if maxOutputSize > 0 && int64(proto.Size(wire)) > maxOutputSize {
			return nil, merr.WrapErrServiceQuotaExceededMsg("query aggregate result exceeds maximum output size")
		}
	}
	return output, nil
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
			rowCount = len(rows)
		} else if rowCount != len(rows) {
			return 0, merr.WrapErrDataIntegrityMsg("percentile input rows are not aligned")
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
		selected.stateInputs = make(map[int][]percentileSources, len(result.stateInputs))
		for slot, rows := range result.stateInputs {
			// Copy the selected input pointers, not their sample arrays.
			selectedRows := make([]percentileSources, len(indices))
			for index, row := range indices {
				selectedRows[index] = rows[row]
			}
			selected.stateInputs[slot] = selectedRows
		}
	}
	return selected, nil
}
