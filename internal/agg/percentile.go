package agg

import (
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type PercentileAggregate struct {
	fieldID      int64
	originalName string
	inputType    schemapb.DataType
	p            float64
	continuous   bool
	approximate  bool
	scan         *planpb.PercentileScan
	Buckets      uint32 // Zero means no explicit bucket count.
}

func NewPercentileAggregate(name string, fieldID int64, originalName string, inputType schemapb.DataType, p float64) (*PercentileAggregate, error) {
	if (name != "percentile_cont" && name != "percentile_disc" && name != "approx_percentile") || math.IsNaN(p) || p < 0 || p > 1 {
		return nil, merr.WrapErrParameterInvalidMsg("invalid percentile function or parameter")
	}
	if inputType != schemapb.DataType_Timestamptz && !isSupportedAggFieldType(kSum, inputType) {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires a numeric or Timestamptz schema field, got %s", name, inputType)
	}
	return &PercentileAggregate{fieldID: fieldID, originalName: originalName, inputType: inputType, p: p, continuous: name == "percentile_cont", approximate: name == "approx_percentile"}, nil
}

func (a *PercentileAggregate) Name() string         { return "percentile" }
func (a *PercentileAggregate) FieldID() int64       { return a.fieldID }
func (a *PercentileAggregate) OriginalName() string { return a.originalName }
func (a *PercentileAggregate) ToPB() *planpb.Aggregate {
	return &planpb.Aggregate{Op: planpb.AggregateOp_percentile, FieldId: a.fieldID, InputType: a.inputType}
}

type percentileColumn []percentileSources

func (p percentileColumn) size() int { return len(p) }
func (p percentileColumn) selectRows(ids []int) retainedColumn {
	out := make(percentileColumn, len(ids))
	for i, id := range ids {
		out[i] = p[id]
	}
	return out
}

type percentileState struct {
	rows       percentileColumn
	candidates bool
}

func percentileOperator(pb *planpb.Aggregate) physicalOperator {
	a := &PercentileAggregate{fieldID: pb.FieldId, inputType: pb.InputType, scan: pb.Percentile}
	candidates := len(a.scan.GetTargets()) > 0
	op := physicalOperator{
		resultType: func(t schemapb.DataType) (schemapb.DataType, error) {
			if t != a.inputType {
				return 0, merr.WrapErrDataIntegrityMsg("percentile plan input type does not match field schema")
			}
			return schemapb.DataType_Array, nil
		},
		newState: func(_ schemapb.DataType, _ bool) (columnState, error) {
			return &percentileState{candidates: candidates}, nil
		},
		validate: a.validatePartialColumns,
	}
	if candidates {
		op.contributes = func(f *schemapb.FieldData, i int) bool {
			return len(f.GetScalars().GetArrayData().GetData()[i].GetLongData().GetData()) > 0
		}
	}
	return op
}

func (s *percentileState) grow(n, capacity int) { s.rows = growSlice(s.rows, n, capacity) }
func (s *percentileState) update(BatchView) error {
	return merr.WrapErrServiceInternalMsg("percentile needs segment partials")
}

func mergePercentile(dst stateWriter, v BatchView) error {
	s := dst.at(0).(*percentileState)
	cells := v.column(0).GetScalars().GetArrayData().GetData()
	for i, g := range v.groups {
		cell := cells[v.row(i)]
		if cell.GetLongData() == nil {
			return merr.WrapErrDataIntegrityMsg("invalid percentile state element type")
		}
		if words := cell.GetLongData().Data; len(words) > 0 {
			s.rows[g] = append(s.rows[g], words)
		}
	}
	return nil
}

func (s *percentileState) partial() (*schemapb.FieldData, error) {
	out := newArrayFieldData()
	cells := make([]*schemapb.ScalarField, len(s.rows))
	valid := make([]bool, len(s.rows))
	for i, sources := range s.rows {
		var words []int64
		if s.candidates {
			var err error
			words, err = packCandidateRecords(sources)
			if err != nil {
				return nil, err
			}
		} else if len(sources) == 1 {
			// Borrow the immutable summary without exposing spare capacity.
			words = slices.Clip(sources[0])
		} else {
			words = slices.Concat(sources...)
		}
		cells[i] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: words}}}
		valid[i] = true
	}
	out.GetScalars().GetArrayData().Data = cells
	typeutil.SetFieldDataValidData(out, valid)
	return out, nil
}

func (a *PercentileAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{a.ToPB()}
}

func (a *PercentileAggregate) outputType() schemapb.DataType {
	if a.continuous && a.inputType != schemapb.DataType_Timestamptz {
		return schemapb.DataType_Double
	}
	return a.inputType
}

func (a *PercentileAggregate) MinOutputBytesPerRow() int64 {
	switch a.outputType() {
	case schemapb.DataType_Double:
		return nullableDoubleBytes
	case schemapb.DataType_Float:
		return 4 + 2
	default:
		return 1 + 2
	}
}

func (a *PercentileAggregate) Finalize(BatchView) (*schemapb.FieldData, error) {
	return nil, merr.WrapErrServiceInternalMsg("percentile must be finalized as a batch")
}

func HasExactPercentile(aggs []LogicalAggregate) bool {
	for _, a := range aggs {
		if p, ok := a.(*PercentileAggregate); ok && !p.approximate {
			return true
		}
	}
	return false
}

func (*PercentileAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_PERCENTILE, 0)}
}

type percentileFinalizer struct {
	percentiles     []*PercentileAggregate
	percentileSlots []int
}

// All ranks on a field use the same validated bucket count.
func (a *PercentileAggregate) resultKey() any {
	return struct {
		field                   int64
		rank                    float64
		continuous, approximate bool
	}{a.fieldID, a.p, a.continuous, a.approximate}
}

func (*PercentileAggregate) bindDeferred(bindings []aggregateOutputBinding) (batchFinalizer, error) {
	if len(bindings) == 0 {
		return nil, nil
	}
	finalizer := &percentileFinalizer{}
	for _, binding := range bindings {
		op, ok := binding.operator.(*PercentileAggregate)
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("unsupported batch aggregate %s", binding.operator.Name())
		}
		finalizer.percentiles = append(finalizer.percentiles, op)
		finalizer.percentileSlots = append(finalizer.percentileSlots, int(binding.columns[0]))
	}
	return finalizer, nil
}

func (a *PercentileAggregate) validatePartialColumns(columns []*schemapb.FieldData) error {
	if len(columns) != 1 {
		return merr.WrapErrDataIntegrityMsg("invalid percentile column count")
	}
	array := columns[0].GetScalars().GetArrayData()
	if array == nil || array.GetElementType() != schemapb.DataType_Int64 {
		return merr.WrapErrDataIntegrityMsg("invalid percentile state element type")
	}
	for _, cell := range array.GetData() {
		if cell == nil || cell.GetLongData() == nil {
			return merr.WrapErrDataIntegrityMsg("invalid percentile state cell")
		}
	}
	return nil
}

// A cell contains consecutive self-delimiting records, one per source segment.
type percentileSources [][]int64

func newArrayFieldData() *schemapb.FieldData {
	return &schemapb.FieldData{Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64}}}}}
}
