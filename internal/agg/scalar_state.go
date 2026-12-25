package agg

import (
	"cmp"
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Query routing can inspect the retention contract without binding an operator.
type physicalFactory struct {
	// Optional raw-value visitor for a column of non-null element sets.
	bindArray func(schemapb.DataType) func(columnState, BatchView) error
	bind      func(*planpb.Aggregate) physicalOperator
	retain    func(columnState) retainedColumn
}

var physicalFactories = map[planpb.AggregateOp]physicalFactory{
	planpb.AggregateOp_distinct_set: {bind: distinctOperator},
	planpb.AggregateOp_sum: {bindArray: bindArraySum, bind: func(*planpb.Aggregate) physicalOperator {
		return physicalOperator{resultType: sumType, newState: newSum}
	}},
	planpb.AggregateOp_count: {bindArray: bindArrayCount, bind: func(*planpb.Aggregate) physicalOperator {
		return physicalOperator{validityOnly: true, resultType: fixedType(schemapb.DataType_Int64), newState: newCount}
	}},
	planpb.AggregateOp_min:  {bind: orderedOperator},
	planpb.AggregateOp_max:  {bind: orderedOperator},
	planpb.AggregateOp_mean: {bindArray: bindArrayVariance, bind: varianceOperator},
	planpb.AggregateOp_m2:   {bindArray: bindArrayVariance, bind: varianceOperator},
	planpb.AggregateOp_percentile: {
		bind:   percentileOperator,
		retain: func(s columnState) retainedColumn { return s.(*percentileState).rows },
	},
}

var mergeFunctions = map[planpb.AggregateMergeRule_Function][]mergeSignature{
	planpb.AggregateMergeRule_SET_UNION:  {unarySignature(planpb.AggregateOp_distinct_set, mergeDistinct)},
	planpb.AggregateMergeRule_ADD:        {unarySignature(planpb.AggregateOp_sum, mergeSum), unarySignature(planpb.AggregateOp_count, mergeSum)},
	planpb.AggregateMergeRule_MINIMUM:    {unarySignature(planpb.AggregateOp_min, mergeOrdered)},
	planpb.AggregateMergeRule_MAXIMUM:    {unarySignature(planpb.AggregateOp_max, mergeOrdered)},
	planpb.AggregateMergeRule_PERCENTILE: {unarySignature(planpb.AggregateOp_percentile, mergePercentile)},
	planpb.AggregateMergeRule_VARIANCE:   {{inputs: []planpb.AggregateOp{planpb.AggregateOp_mean, planpb.AggregateOp_count, planpb.AggregateOp_m2}, outputs: []int{0, 2}, apply: mergeVariance}},
}

func fixedType(t schemapb.DataType) func(schemapb.DataType) (schemapb.DataType, error) {
	return func(schemapb.DataType) (schemapb.DataType, error) { return t, nil }
}

func sumType(t schemapb.DataType) (schemapb.DataType, error) {
	switch t {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		return schemapb.DataType_Int64, nil
	case schemapb.DataType_Float, schemapb.DataType_Double:
		return schemapb.DataType_Double, nil
	case schemapb.DataType_Timestamptz:
		return t, nil
	default:
		return 0, merr.WrapErrServiceInternalMsg("unsupported sum input %v", t)
	}
}

// Own the typed storage directly in its wire column. No transposition on
// output. Only the operator holds the mutable slice pointer.
type scalarState[T any] struct {
	field     *schemapb.FieldData
	values    *[]T
	zeroValid bool
	apply     func(BatchView) error
}

func (s *scalarState[T]) grow(n, capacity int) {
	prev := len(*s.values)
	if n <= prev {
		return
	}
	*s.values = growSlice(*s.values, n, capacity)
	valid := growSlice(typeutil.GetFieldDataValidData(s.field), n, capacity)
	if s.zeroValid {
		for i := prev; i < n; i++ {
			valid[i] = true
		}
	}
	typeutil.SetFieldDataValidData(s.field, valid)
}

func (s *scalarState[T]) update(v BatchView) error              { return s.apply(v) }
func (s *scalarState[T]) partial() (*schemapb.FieldData, error) { return s.field, nil }

func newCount(_ schemapb.DataType, _ bool) (columnState, error) {
	f := genEmptyLongFieldData(schemapb.DataType_Int64, nil)
	s := &scalarState[int64]{field: f, values: &f.GetScalars().GetLongData().Data, zeroValid: true}
	s.apply = func(v BatchView) error {
		valid := typeutil.GetFieldDataValidData(v.column(0))
		for i, g := range v.groups {
			if validAt(valid, v.row(i)) {
				(*s.values)[g]++
			}
		}
		return nil
	}
	return s, nil
}

func newSum(t schemapb.DataType, _ bool) (columnState, error) {
	f, err := genEmptyFieldDataByType(t)
	if err != nil {
		return nil, err
	}
	switch t {
	case schemapb.DataType_Int64:
		return sumState(f, &f.GetScalars().GetLongData().Data), nil
	case schemapb.DataType_Timestamptz:
		return sumState(f, &f.GetScalars().GetTimestamptzData().Data), nil
	case schemapb.DataType_Double:
		return sumState(f, &f.GetScalars().GetDoubleData().Data), nil
	default:
		return nil, merr.WrapErrServiceInternalMsg("invalid sum type %v", t)
	}
}

func sumState[T int64 | float64](f *schemapb.FieldData, data *[]T) columnState {
	s := &scalarState[T]{field: f, values: data}
	s.apply = func(v BatchView) error { return addColumn(s, v) }
	return s
}

func mergeSum(dst stateWriter, v BatchView) error {
	switch s := dst.at(0).(type) {
	case *scalarState[int64]:
		return addColumn(s, v)
	case *scalarState[float64]:
		return addColumn(s, v)
	default:
		return merr.WrapErrServiceInternalMsg("invalid add state")
	}
}

func addColumn[T int64 | float64](s *scalarState[T], v BatchView) error {
	f := v.column(0)
	typ, err := sumType(f.Type)
	if err != nil || typ != s.field.Type {
		return merr.WrapErrServiceInternalMsg("invalid add input %v", f.Type)
	}
	return numericBatch(v, addValues(s))
}

func addValues[T int64 | float64](s *scalarState[T]) func(int, T) {
	valid := typeutil.GetFieldDataValidData(s.field)
	return func(g int, x T) {
		(*s.values)[g] += x
		valid[g] = true
	}
}

func numericBatch[T int64 | float64](v BatchView, add func(int, T)) error {
	f := v.column(0)
	vals := f.GetScalars()
	switch f.Type {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		return visit(v, vals.GetIntData().GetData(), func(g int, x int32) { add(g, T(x)) })
	case schemapb.DataType_Int64:
		return visit(v, vals.GetLongData().GetData(), func(g int, x int64) { add(g, T(x)) })
	case schemapb.DataType_Timestamptz:
		return visit(v, vals.GetTimestamptzData().GetData(), func(g int, x int64) { add(g, T(x)) })
	case schemapb.DataType_Float:
		return visit(v, vals.GetFloatData().GetData(), func(g int, x float32) { add(g, T(x)) })
	case schemapb.DataType_Double:
		return visit(v, vals.GetDoubleData().GetData(), func(g int, x float64) { add(g, T(x)) })
	default:
		return merr.WrapErrServiceInternalMsg("invalid numeric input %v", f.Type)
	}
}

func visit[T any](v BatchView, data []T, apply func(int, T)) error {
	valid, idx := typeutil.GetFieldDataValidData(v.column(0)), v.indices()
	for i, g := range v.groups {
		row := v.row(i)
		if !validAt(valid, row) {
			continue
		}
		if idx != nil {
			row = idx[row]
		}
		if uint(row) >= uint(len(data)) {
			return merr.WrapErrDataIntegrityMsg("aggregate input index %d out of range", row)
		}
		apply(g, data[row])
	}
	return nil
}

func orderedOperator(a *planpb.Aggregate) physicalOperator {
	minimum := a.Op == planpb.AggregateOp_min
	return physicalOperator{resultType: func(t schemapb.DataType) (schemapb.DataType, error) { return t, nil }, newState: func(t schemapb.DataType, _ bool) (columnState, error) {
		f, err := genEmptyFieldDataByType(t)
		if err != nil {
			return nil, err
		}
		switch t {
		case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
			return orderedState(f, minimum, func(s *schemapb.ScalarField) *[]int32 { return &s.GetIntData().Data }), nil
		case schemapb.DataType_Int64:
			return orderedState(f, minimum, func(s *schemapb.ScalarField) *[]int64 { return &s.GetLongData().Data }), nil
		case schemapb.DataType_Timestamptz:
			return orderedState(f, minimum, func(s *schemapb.ScalarField) *[]int64 { return &s.GetTimestamptzData().Data }), nil
		case schemapb.DataType_Float:
			return orderedState(f, minimum, func(s *schemapb.ScalarField) *[]float32 { return &s.GetFloatData().Data }), nil
		case schemapb.DataType_Double:
			return orderedState(f, minimum, func(s *schemapb.ScalarField) *[]float64 { return &s.GetDoubleData().Data }), nil
		case schemapb.DataType_String, schemapb.DataType_VarChar:
			return orderedState(f, minimum, func(s *schemapb.ScalarField) *[]string { return &s.GetStringData().Data }), nil
		default:
			return nil, merr.WrapErrServiceInternalMsg("invalid ordered type %v", t)
		}
	}}
}

func orderedState[T cmp.Ordered](f *schemapb.FieldData, min bool, values func(*schemapb.ScalarField) *[]T) columnState {
	s := &scalarState[T]{field: f, values: values(f.GetScalars())}
	s.apply = func(v BatchView) error {
		in := v.column(0)
		if in.Type != f.Type || in.GetScalars() == nil || in.GetScalars().Data == nil {
			return merr.WrapErrServiceInternalMsg("invalid ordered input")
		}
		valid := typeutil.GetFieldDataValidData(f)
		return visit(v, *values(in.GetScalars()), func(g int, x T) {
			prev := (*s.values)[g]
			if !valid[g] || (min && x < prev) || (!min && x > prev) {
				(*s.values)[g] = x
				valid[g] = true
			}
		})
	}
	return s
}

func mergeOrdered(dst stateWriter, v BatchView) error { return dst.at(0).update(v) }

func longValues(c *schemapb.ScalarField) []int64     { return c.GetLongData().GetData() }
func doubleValues(c *schemapb.ScalarField) []float64 { return c.GetDoubleData().GetData() }

func bindArraySum(element schemapb.DataType) func(columnState, BatchView) error {
	switch element {
	case schemapb.DataType_Int64:
		return func(s columnState, v BatchView) error {
			add := addValues(s.(*scalarState[int64]))
			return visitArray(v, longValues, func(g int, xs []int64) error {
				sum := xs[0]
				for _, x := range xs[1:] {
					if (x > 0 && sum > math.MaxInt64-x) || (x < 0 && sum < math.MinInt64-x) {
						return merr.WrapErrServiceInternalMsg("integer overflow while summing DISTINCT values")
					}
					sum += x
				}
				add(g, sum)
				return nil
			})
		}
	case schemapb.DataType_Double:
		return func(s columnState, v BatchView) error {
			add := addValues(s.(*scalarState[float64]))
			return visitArray(v, doubleValues, func(g int, xs []float64) error {
				// Neumaier compensation retains small terms across cancellation
				// even when the next value is larger than the running sum.
				sum, correction := xs[0], 0.0
				for _, x := range xs[1:] {
					next := sum + x
					if next > math.MaxFloat64 || next < -math.MaxFloat64 {
						return merr.WrapErrServiceInternalMsg("floating-point overflow while summing DISTINCT values")
					}
					if math.Abs(sum) >= math.Abs(x) {
						correction += (sum - next) + x
					} else {
						correction += (x - next) + sum
					}
					sum = next
				}
				sum += correction
				if math.IsInf(sum, 0) || math.IsNaN(sum) {
					return merr.WrapErrServiceInternalMsg("floating-point overflow while summing DISTINCT values")
				}
				add(g, sum)
				return nil
			})
		}
	default:
		return nil
	}
}

func bindArrayCount(element schemapb.DataType) func(columnState, BatchView) error {
	var size func(*schemapb.ScalarField) int
	switch element {
	case schemapb.DataType_Int64:
		size = func(c *schemapb.ScalarField) int { return len(longValues(c)) }
	case schemapb.DataType_Double:
		size = func(c *schemapb.ScalarField) int { return len(doubleValues(c)) }
	case schemapb.DataType_VarChar:
		size = func(c *schemapb.ScalarField) int { return len(c.GetStringData().GetData()) }
	default:
		return nil
	}
	return func(s columnState, v BatchView) error {
		counts := *s.(*scalarState[int64]).values
		for g, cell := range v.column(0).GetScalars().GetArrayData().GetData() {
			counts[g] = int64(size(cell))
		}
		return nil
	}
}
