package agg

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type PercentileAggregate struct {
	fieldID      int64
	originalName string
	inputType    schemapb.DataType
	p            float64
	continuous   bool
	approximate  bool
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

func (a *PercentileAggregate) Update(target, value *FieldValue) error {
	left, ok := target.val.(percentileSources)
	if !ok {
		return merr.WrapErrServiceInternalMsg("invalid percentile accumulator")
	}
	right, ok := value.val.(percentileSources)
	if !ok {
		return merr.WrapErrServiceInternalMsg("invalid percentile partial state")
	}
	target.val = append(left, right...)
	return nil
}

func (a *PercentileAggregate) NewState() []*FieldValue {
	return []*FieldValue{NewFieldValue(percentileSources{})}
}

func (a *PercentileAggregate) UpdateState(slots []*FieldValue, value *FieldValue) error {
	if len(slots) != 1 {
		return merr.WrapErrServiceInternalMsg("invalid percentile state slots")
	}
	return a.Update(slots[0], value)
}

func (a *PercentileAggregate) Terminate([]*FieldValue) (any, error) {
	return nil, merr.WrapErrServiceInternalMsg("percentile must be finalized as a batch")
}

func HasPercentile(aggregates []*planpb.Aggregate) bool {
	for _, aggregate := range aggregates {
		if aggregate.GetOp() == planpb.AggregateOp_percentile {
			return true
		}
	}
	return false
}

func HasExactPercentile(aggs []AggregateBase) bool {
	for _, a := range aggs {
		if p, ok := a.(*PercentileAggregate); ok && !p.approximate {
			return true
		}
	}
	return false
}
