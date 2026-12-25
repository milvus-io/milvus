package agg

import (
	"cmp"
	"math"
	"math/bits"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A single sorted, non-null set is shared by all modifiers on the same field.
// Only the final consumer binds the wrapped aggregate's raw input states.
type distinctAggregate struct {
	LogicalAggregate
	input  schemapb.DataType
	reduce []func(BatchView, int) (*schemapb.FieldData, error)
	refs   []uint32
}

// WithDistinct binds the modifier after validating the ordinary function.
func WithDistinct(inner LogicalAggregate, input schemapb.DataType) (LogicalAggregate, error) {
	if inner.FieldID() == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("DISTINCT requires a field")
	}
	if inner.Name() == kMin || inner.Name() == kMax {
		return inner, nil
	}
	element := distinctElement(input)
	if element == schemapb.DataType_None {
		return nil, merr.WrapErrParameterInvalidMsg("unsupported DISTINCT field type %v", input)
	}
	d := &distinctAggregate{LogicalAggregate: inner, input: input}
	for i, spec := range inner.PhysicalAggregates() {
		factory := physicalFactories[spec.Op]
		if factory.bindArray == nil {
			return nil, merr.WrapErrParameterInvalidMsg("%s does not support DISTINCT", inner.Name())
		}
		op := factory.bind(spec)
		resultType, err := op.resultType(element)
		if err != nil {
			return nil, err
		}
		apply := factory.bindArray(element)
		if apply == nil {
			return nil, merr.WrapErrServiceInternalMsg("unsupported DISTINCT binding for %s on %v", inner.Name(), element)
		}
		d.refs = append(d.refs, uint32(i))
		d.reduce = append(d.reduce, func(v BatchView, n int) (*schemapb.FieldData, error) {
			state, err := op.newState(resultType, true)
			if err != nil {
				return nil, err
			}
			state.grow(n, n)
			if err := apply(state, v); err != nil {
				return nil, err
			}
			return state.partial()
		})
	}
	return d, nil
}

func (d *distinctAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{{Op: planpb.AggregateOp_distinct_set, FieldId: d.FieldID(), InputType: d.input}}
}

func (*distinctAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(planpb.AggregateMergeRule_SET_UNION, 0)}
}

func (d *distinctAggregate) Finalize(v BatchView) (*schemapb.FieldData, error) {
	if len(v.refs) != 1 || v.rows != nil || v.groups != nil {
		return nil, merr.WrapErrServiceInternalMsg("DISTINCT expects a single unselected state column")
	}
	a := v.column(0).GetScalars().GetArrayData()
	if a == nil || a.ElementType != distinctElement(d.input) {
		return nil, merr.WrapErrDataIntegrityMsg("unexpected DISTINCT state type")
	}
	out := BatchView{columns: make([]*schemapb.FieldData, len(d.reduce)), refs: d.refs}
	for i, reduce := range d.reduce {
		col, err := reduce(v, len(a.Data))
		if err != nil {
			return nil, err
		}
		out.columns[i] = col
	}
	return d.LogicalAggregate.Finalize(out)
}

// Keep this lossless widening in sync with DistinctElementType in segcore.
func distinctElement(input schemapb.DataType) schemapb.DataType {
	switch input {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		return schemapb.DataType_Int64
	case schemapb.DataType_Float, schemapb.DataType_Double:
		return schemapb.DataType_Double
	case schemapb.DataType_VarChar:
		return schemapb.DataType_VarChar
	default:
		return schemapb.DataType_None
	}
}

func distinctOperator(pb *planpb.Aggregate) physicalOperator {
	element := distinctElement(pb.InputType)
	switch element {
	case schemapb.DataType_Int64:
		return bindDistinct(pb, element, func(c *schemapb.ScalarField) ([]int64, bool) {
			return c.GetLongData().GetData(), c.GetLongData() != nil
		}, func(values []int64) *schemapb.ScalarField {
			return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
		})
	case schemapb.DataType_Double:
		return bindDistinct(pb, element, func(c *schemapb.ScalarField) ([]float64, bool) {
			return c.GetDoubleData().GetData(), c.GetDoubleData() != nil
		}, func(values []float64) *schemapb.ScalarField {
			return &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: values}}}
		})
	default:
		return bindDistinct(pb, element, func(c *schemapb.ScalarField) ([]string, bool) {
			return c.GetStringData().GetData(), c.GetStringData() != nil
		}, func(values []string) *schemapb.ScalarField {
			return &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values}}}
		})
	}
}

type distinctState[T cmp.Ordered] struct {
	rows    []distinctRun[T]
	element schemapb.DataType
	read    func(*schemapb.ScalarField) ([]T, bool)
	encode  func([]T) *schemapb.ScalarField
}

func bindDistinct[T cmp.Ordered](pb *planpb.Aggregate, element schemapb.DataType, read func(*schemapb.ScalarField) ([]T, bool), encode func([]T) *schemapb.ScalarField) physicalOperator {
	return physicalOperator{
		resultType: func(t schemapb.DataType) (schemapb.DataType, error) {
			if element == schemapb.DataType_None || t != pb.InputType || pb.FieldId <= 0 || pb.Percentile != nil {
				return 0, merr.WrapErrDataIntegrityMsg("invalid DISTINCT plan for field %d", pb.FieldId)
			}
			return schemapb.DataType_Array, nil
		},
		newState: func(_ schemapb.DataType, raw bool) (columnState, error) {
			if raw {
				return nil, merr.WrapErrServiceInternalMsg("DISTINCT expects segment partials")
			}
			return &distinctState[T]{element: element, read: read, encode: encode}, nil
		},
		validate: func(cols []*schemapb.FieldData) error {
			a := cols[0].GetScalars().GetArrayData()
			if a == nil || a.ElementType != element {
				return merr.WrapErrDataIntegrityMsg("invalid DISTINCT array type")
			}
			valid := typeutil.GetFieldDataValidData(cols[0])
			for i, cell := range a.Data {
				values, ok := read(cell)
				if !ok || len(cell.GetValidData()) != 0 || len(valid) > 0 && (i >= len(valid) || !valid[i]) {
					return merr.WrapErrDataIntegrityMsg("invalid DISTINCT cell at row %d", i)
				}
				for j, x := range values {
					if j > 0 && !(values[j-1] < x) {
						return merr.WrapErrDataIntegrityMsg("DISTINCT values must be strictly increasing")
					}
					if f, ok := any(x).(float64); ok && (math.IsInf(f, 0) || math.IsNaN(f)) {
						return merr.WrapErrDataIntegrityMsg("non-finite DISTINCT value")
					}
				}
			}
			return nil
		},
	}
}

func (s *distinctState[T]) grow(n, capacity int) { s.rows = growSlice(s.rows, n, capacity) }

func mergeDistinct(dst stateWriter, v BatchView) error {
	return dst.at(0).update(v)
}

func (s *distinctState[T]) update(v BatchView) error {
	cells := v.column(0).GetScalars().GetArrayData().GetData()
	return visit(v, cells, func(g int, cell *schemapb.ScalarField) {
		incoming, _ := s.read(cell)
		s.rows[g].add(incoming)
	})
}

// Keep one sorted run per size class [2^k, 2^(k+1)), smallest first.
// The first run lives inline so a single contribution needs no extra allocation.
// Runs and exported cells may borrow partials. Treat all payloads as immutable.
type distinctRun[T cmp.Ordered] struct {
	values []T
	larger *distinctRun[T]
}

func (r *distinctRun[T]) add(values []T) {
	if len(values) == 0 {
		return
	}
	values = slices.Clip(values)
	for len(r.values) != 0 {
		size, incoming := bits.Len(uint(len(r.values))), bits.Len(uint(len(values)))
		switch {
		case size < incoming:
			if r.larger == nil {
				r.larger = &distinctRun[T]{values: values}
				return
			}
			r = r.larger
		case size > incoming:
			r.larger = &distinctRun[T]{values: r.values, larger: r.larger}
			r.values = values
			return
		default:
			values = sortedUnion(r.values, values)
			if r.larger == nil {
				r.values = values
				return
			}
			*r = *r.larger
		}
	}
	r.values = values
}

func sortedUnion[T cmp.Ordered](a, b []T) []T {
	if slices.Equal(a, b) {
		return a
	}
	out := make([]T, 0, len(a)+len(b))
	if a[len(a)-1] < b[0] {
		return append(append(out, a...), b...)
	}
	if b[len(b)-1] < a[0] {
		return append(append(out, b...), a...)
	}
	for len(a) > 0 && len(b) > 0 {
		switch {
		case a[0] < b[0]:
			out = append(out, a[0])
			a = a[1:]
		case b[0] < a[0]:
			out = append(out, b[0])
			b = b[1:]
		default:
			out = append(out, a[0])
			a = a[1:]
			b = b[1:]
		}
	}
	return append(append(out, a...), b...)
}

func (s *distinctState[T]) partial() (*schemapb.FieldData, error) {
	f := newArrayFieldData()
	a := f.GetScalars().GetArrayData()
	a.ElementType = s.element
	a.Data = make([]*schemapb.ScalarField, len(s.rows))
	for i, run := range s.rows {
		values := run.values
		for next := run.larger; next != nil; next = next.larger {
			values = sortedUnion(values, next.values)
		}
		a.Data[i] = s.encode(values)
	}
	return f, nil
}
