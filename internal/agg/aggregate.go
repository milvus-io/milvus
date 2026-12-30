package agg

import (
	"regexp"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	kSum   = "sum"
	kCount = "count"
	kAvg   = "avg"
	kMin   = "min"
	kMax   = "max"

	kApproxCountDistinct = "approx_count_distinct"

	kVarPop     = "var_pop"
	kVarSamp    = "var_samp"
	kStddevPop  = "stddev_pop"
	kStddevSamp = "stddev_samp"
	kMean       = "mean"
	kM2         = "m2"
)

var (
	// Define the regular expression pattern once to avoid repeated concatenation.
	aggregationTypes = kSum + `|` + kCount + `|` + kAvg + `|` + kMin + `|` + kMax + `|` +
		kVarPop + `|` + kVarSamp + `|` + kStddevPop + `|` + kStddevSamp + `|` + kApproxCountDistinct
	aggregationPattern = regexp.MustCompile(`(?i)^(` + aggregationTypes + `)\s*\(\s*([\w\*]*)\s*\)$`)
)

// MatchAggregationExpression return isAgg, operator name, operator parameter
func MatchAggregationExpression(expression string) (bool, string, string) {
	// FindStringSubmatch returns the full match and submatches.
	matches := aggregationPattern.FindStringSubmatch(expression)
	if len(matches) > 0 {
		// Return true, the operator, and the captured parameter.
		return true, strings.ToLower(matches[1]), strings.TrimSpace(matches[2])
	}
	return false, "", ""
}

// CanonicalExpression normalizes the function name and spacing while
// preserving the case of the input field. Group keys pass through unchanged.
func CanonicalExpression(name string) string {
	if ok, op, arg := MatchAggregationExpression(name); ok {
		return op + "(" + arg + ")"
	}
	return name
}

// LogicalAggregate declares a logical result and its physical aggregates.
// MergeRules references local indices into PhysicalAggregates. Only the planner
// translates them to wire positions.
type LogicalAggregate interface {
	Name() string
	FieldID() int64
	OriginalName() string
	PhysicalAggregates() []*planpb.Aggregate
	MergeRules() []*planpb.AggregateMergeRule
	// MinOutputBytesPerRow bounds the encoded payload before allocating derived columns.
	MinOutputBytesPerRow() int64
	Finalize(BatchView) (*schemapb.FieldData, error)
}

// Bound at plan construction. Runtime dispatches these functions without
// inspecting the operation or the state representation.
type physicalOperator struct {
	resultType   func(schemapb.DataType) (schemapb.DataType, error)
	newState     func(schemapb.DataType, bool) (columnState, error)
	validityOnly bool
	validate     func([]*schemapb.FieldData) error
	retain       func(columnState) retainedColumn
	contributes  func(*schemapb.FieldData, int) bool
}

func isSupportedAggregateName(aggregateName string) bool {
	switch aggregateName {
	case kApproxCountDistinct, kCount, kSum, kAvg, kMin, kMax, kVarPop, kVarSamp, kStddevPop, kStddevSamp:
		return true
	default:
		return false
	}
}

func NewAggregate(aggregateName string, aggFieldID int64, originalName string, fieldType schemapb.DataType) (LogicalAggregate, error) {
	if !isSupportedAggregateName(aggregateName) {
		return nil, merr.WrapErrParameterInvalidMsg("invalid Aggregation operator %s", aggregateName)
	}

	if err := ValidateAggFieldType(aggregateName, fieldType); err != nil {
		return nil, err
	}

	switch aggregateName {
	case kApproxCountDistinct:
		if aggFieldID <= 0 {
			return nil, merr.WrapErrParameterInvalidMsg("approx_count_distinct requires a field")
		}
		return &ApproxCountDistinctAggregate{fieldID: aggFieldID, originalName: originalName, inputType: fieldType}, nil
	case kCount:
		return &CountAggregate{fieldID: aggFieldID, originalName: originalName}, nil
	case kSum:
		return &SumAggregate{fieldID: aggFieldID, originalName: originalName}, nil
	case kAvg:
		return NewAvgAggregate(aggFieldID, originalName), nil
	case kMin:
		return &MinAggregate{fieldID: aggFieldID, originalName: originalName}, nil
	case kMax:
		return &MaxAggregate{fieldID: aggFieldID, originalName: originalName}, nil
	case kVarPop, kVarSamp, kStddevPop, kStddevSamp:
		return newVarianceAggregate(aggregateName, aggFieldID, originalName), nil
	default:
		// should never happen due to isSupportedAggregateName check
		return nil, merr.WrapErrParameterInvalidMsg("invalid Aggregation operator %s", aggregateName)
	}
}

func physicalFromPB(pb *planpb.Aggregate) (physicalOperator, error) {
	factory := physicalFactories[pb.Op]
	if factory.bind == nil {
		return physicalOperator{}, merr.WrapErrServiceInternalMsg("invalid physical aggregation operator %d", pb.Op)
	}
	op := factory.bind(pb)
	op.retain = factory.retain
	return op, nil
}
