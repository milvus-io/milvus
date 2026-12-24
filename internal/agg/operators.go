package agg

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SumAggregate struct {
	fieldID      int64
	originalName string
}

func (sum *SumAggregate) Name() string {
	return kSum
}

func (*SumAggregate) Finalize(v BatchView) (*schemapb.FieldData, error) { return identityColumn(v) }
func (sum *SumAggregate) ToPB() *planpb.Aggregate {
	return &planpb.Aggregate{Op: planpb.AggregateOp_sum, FieldId: sum.FieldID()}
}

func (sum *SumAggregate) FieldID() int64 {
	return sum.fieldID
}

func (sum *SumAggregate) OriginalName() string {
	return sum.originalName
}

type CountAggregate struct {
	fieldID      int64
	originalName string
}

func (count *CountAggregate) Name() string {
	return kCount
}

func (*CountAggregate) Finalize(v BatchView) (*schemapb.FieldData, error) { return identityColumn(v) }
func (count *CountAggregate) ToPB() *planpb.Aggregate {
	return &planpb.Aggregate{Op: planpb.AggregateOp_count, FieldId: count.FieldID()}
}

func (count *CountAggregate) FieldID() int64 {
	return count.fieldID
}

func (count *CountAggregate) OriginalName() string {
	return count.originalName
}

type AvgAggregate struct {
	fieldID      int64
	originalName string
}

func NewAvgAggregate(fieldID int64, originalName string) *AvgAggregate {
	return &AvgAggregate{
		fieldID:      fieldID,
		originalName: originalName,
	}
}

func (avg *AvgAggregate) Name() string {
	return kAvg
}

func (avg *AvgAggregate) FieldID() int64 {
	return avg.fieldID
}

func (avg *AvgAggregate) OriginalName() string {
	return avg.originalName
}

type MinAggregate struct {
	fieldID      int64
	originalName string
}

func (min *MinAggregate) Name() string {
	return kMin
}

func (*MinAggregate) Finalize(v BatchView) (*schemapb.FieldData, error) { return identityColumn(v) }
func (min *MinAggregate) ToPB() *planpb.Aggregate {
	return &planpb.Aggregate{Op: planpb.AggregateOp_min, FieldId: min.FieldID()}
}

func (min *MinAggregate) FieldID() int64 {
	return min.fieldID
}

func (min *MinAggregate) OriginalName() string {
	return min.originalName
}

type MaxAggregate struct {
	fieldID      int64
	originalName string
}

func (max *MaxAggregate) Name() string {
	return kMax
}

func (*MaxAggregate) Finalize(v BatchView) (*schemapb.FieldData, error) { return identityColumn(v) }
func (max *MaxAggregate) ToPB() *planpb.Aggregate {
	return &planpb.Aggregate{Op: planpb.AggregateOp_max, FieldId: max.FieldID()}
}

func (max *MaxAggregate) FieldID() int64 {
	return max.fieldID
}

func (max *MaxAggregate) OriginalName() string {
	return max.originalName
}

func (op *SumAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{op.ToPB()}
}

func (op *CountAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{op.ToPB()}
}

func (op *MinAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{op.ToPB()}
}

func (op *MaxAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{op.ToPB()}
}

func (avg *AvgAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{
		{Op: planpb.AggregateOp_sum, FieldId: avg.fieldID},
		{Op: planpb.AggregateOp_count, FieldId: avg.fieldID},
	}
}

func independentMerge(fn planpb.AggregateMergeRule_Function, ref uint32) *planpb.AggregateMergeRule {
	return &planpb.AggregateMergeRule{Function: fn, ReadRefs: []uint32{ref}, WriteRefs: []uint32{ref}}
}

func (*SumAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_ADD, 0)}
}

func (*CountAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_ADD, 0)}
}

func (*MinAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_MINIMUM, 0)}
}

func (*MaxAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_MAXIMUM, 0)}
}

func (*AvgAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_ADD, 0), independentMerge(planpb.AggregateMergeRule_ADD, 1)}
}

// Even a packed varint or an empty string occupies at least one byte.
// Derived doubles also carry a validity byte in each of the two wire locations.
const nullableDoubleBytes = 8 + 2

func (*CountAggregate) MinOutputBytesPerRow() int64 { return 1 }
func (*SumAggregate) MinOutputBytesPerRow() int64   { return 1 }
func (*MinAggregate) MinOutputBytesPerRow() int64   { return 1 }
func (*MaxAggregate) MinOutputBytesPerRow() int64   { return 1 }
func (*AvgAggregate) MinOutputBytesPerRow() int64   { return nullableDoubleBytes }

func identityColumn(v BatchView) (*schemapb.FieldData, error) {
	if len(v.refs) != 1 {
		return nil, merr.WrapErrServiceInternalMsg("expected one aggregate state column")
	}
	return v.column(0), nil
}

func doubleColumn(n int) *schemapb.FieldData {
	return doubleResult(make([]float64, n), make([]bool, n))
}

func doubleResult(data []float64, valid []bool) *schemapb.FieldData {
	f, _ := genEmptyFieldDataByType(schemapb.DataType_Double)
	f.GetScalars().GetDoubleData().Data = data
	typeutil.SetFieldDataValidData(f, valid)
	return f
}

func (*AvgAggregate) Finalize(v BatchView) (*schemapb.FieldData, error) {
	if len(v.refs) != 2 {
		return nil, merr.WrapErrServiceInternalMsg("avg expects two state columns")
	}
	sum, count := v.column(0), v.column(1)
	if count.Type != schemapb.DataType_Int64 {
		return nil, merr.WrapErrServiceInternalMsg("invalid avg count")
	}
	counts := count.GetScalars().GetLongData().GetData()
	sv, cv := typeutil.GetFieldDataValidData(sum), typeutil.GetFieldDataValidData(count)
	switch sum.Type {
	case schemapb.DataType_Int64:
		return averageColumn(sum.GetScalars().GetLongData().GetData(), counts, sv, cv)
	case schemapb.DataType_Double:
		return averageColumn(sum.GetScalars().GetDoubleData().GetData(), counts, sv, cv)
	default:
		return nil, merr.WrapErrServiceInternalMsg("invalid avg sum type %v", sum.Type)
	}
}

func averageColumn[T int64 | float64](sums []T, counts []int64, sv, cv []bool) (*schemapb.FieldData, error) {
	if len(sums) != len(counts) {
		return nil, merr.WrapErrServiceInternalMsg("inconsistent avg state")
	}
	values, valid := make([]float64, len(counts)), make([]bool, len(counts))
	for i, n := range counts {
		if n != 0 && validAt(sv, i) && validAt(cv, i) {
			values[i] = float64(sums[i]) / float64(n)
			valid[i] = true
		}
	}
	return doubleResult(values, valid), nil
}
