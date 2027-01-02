package agg

import (
	"math"
	"math/bits"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type distinctFinalizer func(BatchView, int) (*schemapb.FieldData, error)

// A single set of unique non-null values is shared by all modifiers on the same field.
// Only the final consumer binds the wrapped aggregate's raw input states.
type distinctAggregate struct {
	LogicalAggregate
	input    schemapb.DataType
	finalize distinctFinalizer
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
	// Multi-column aggregates may compute all statistics in one pass.
	if op, ok := inner.(interface {
		bindDistinct(schemapb.DataType) distinctFinalizer
	}); ok {
		d.finalize = op.bindDistinct(element)
		if d.finalize == nil {
			return nil, merr.WrapErrParameterInvalidMsg("%s does not support DISTINCT on %s", inner.Name(), input)
		}
		return d, nil
	}
	var reducers []distinctFinalizer
	var refs []uint32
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
		refs = append(refs, uint32(i))
		reducers = append(reducers, func(v BatchView, n int) (*schemapb.FieldData, error) {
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
	d.finalize = func(v BatchView, n int) (*schemapb.FieldData, error) {
		out := BatchView{columns: make([]*schemapb.FieldData, len(reducers)), refs: refs}
		for i, reduce := range reducers {
			col, err := reduce(v, n)
			if err != nil {
				return nil, err
			}
			out.columns[i] = col
		}
		return inner.Finalize(out)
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
	return d.finalize(v, len(a.Data))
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
		}, encodeDistinctLong)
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

func encodeDistinctLong(values []int64) *schemapb.ScalarField {
	return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
}

type distinctState[T comparable] struct {
	rows            []typeutil.Set[T]
	limit, retained int64
	element         schemapb.DataType
	read            func(*schemapb.ScalarField) ([]T, bool)
	encode          func([]T) *schemapb.ScalarField
}

func bindDistinct[T comparable](pb *planpb.Aggregate, element schemapb.DataType, read func(*schemapb.ScalarField) ([]T, bool), encode func([]T) *schemapb.ScalarField) physicalOperator {
	limit := paramtable.Get().CommonCfg.GroupByMaxDistinctValues.GetAsInt64()
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	switch pb.InputType {
	case schemapb.DataType_Int8:
		lo, hi = math.MinInt8, math.MaxInt8
	case schemapb.DataType_Int16:
		lo, hi = math.MinInt16, math.MaxInt16
	case schemapb.DataType_Int32:
		lo, hi = math.MinInt32, math.MaxInt32
	}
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
			if pb.InputType == schemapb.DataType_Int8 {
				return &int8DistinctState{limit: limit}, nil
			}
			return &distinctState[T]{limit: limit, element: element, read: read, encode: encode}, nil
		},
		contributes: func(f *schemapb.FieldData, row int) bool {
			values, _ := read(f.GetScalars().GetArrayData().Data[row])
			return len(values) != 0
		},
		validate: func(cols []*schemapb.FieldData) error {
			a := cols[0].GetScalars().GetArrayData()
			if a == nil || a.ElementType != element {
				return merr.WrapErrDataIntegrityMsg("invalid DISTINCT array type")
			}
			remaining := limit
			valid := typeutil.GetFieldDataValidData(cols[0])
			for i, cell := range a.Data {
				values, ok := read(cell)
				if !ok || len(typeutil.GetArrayElementValidData(cell)) != 0 || len(valid) > 0 && (i >= len(valid) || !valid[i]) {
					return merr.WrapErrDataIntegrityMsg("invalid DISTINCT cell at row %d", i)
				}
				// A single partial may bypass the merger entirely.
				remaining -= int64(len(values))
				if remaining < 0 {
					return distinctLimitError(limit)
				}
				// Producers emit unique values in arbitrary order. Narrowed
				// integers must be checked at every position in the cell.
				switch xs := any(values).(type) {
				case []int64:
					if pb.InputType != schemapb.DataType_Int64 {
						for _, x := range xs {
							if x < lo || x > hi {
								return merr.WrapErrDataIntegrityMsg("DISTINCT value outside %s range at row %d", pb.InputType, i)
							}
						}
					}
				case []float64:
					for _, f := range xs {
						if math.IsInf(f, 0) || math.IsNaN(f) {
							return merr.WrapErrDataIntegrityMsg("non-finite DISTINCT value")
						}
						if pb.InputType == schemapb.DataType_Float && float64(float32(f)) != f {
							return merr.WrapErrDataIntegrityMsg("DISTINCT value is not representable as Float at row %d", i)
						}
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
	// Decoding validates that every row has a non-null typed array.
	for i, g := range v.groups {
		incoming, _ := s.read(cells[v.row(i)])
		if err := s.add(g, incoming); err != nil {
			return err
		}
	}
	return nil
}

func distinctLimitError(limit int64) error {
	return merr.WrapErrServiceQuotaExceededMsg("DISTINCT exceeds common.groupBy.maxDistinctValues (%d)", limit)
}

// Charge each (group, value) pair once across all partials of this field.
func (s *distinctState[T]) add(g int, incoming []T) error {
	set := s.rows[g]
	if set == nil {
		// The producer guarantees uniqueness within each cell.
		if len(incoming) == 0 {
			return nil
		}
		n := int64(len(incoming))
		if n > s.limit-s.retained {
			return distinctLimitError(s.limit)
		}
		set = make(typeutil.Set[T], len(incoming))
		set.Insert(incoming...)
		s.rows[g] = set
		s.retained += n
		return nil
	}
	for _, value := range incoming {
		if _, exists := set[value]; exists {
			continue
		}
		if s.retained >= s.limit {
			return distinctLimitError(s.limit)
		}
		set[value] = struct{}{}
		s.retained++
	}
	return nil
}

func (s *distinctState[T]) partial() (*schemapb.FieldData, error) {
	f := newArrayFieldData()
	a := f.GetScalars().GetArrayData()
	a.ElementType = s.element
	a.Data = make([]*schemapb.ScalarField, len(s.rows))
	var empty *schemapb.ScalarField
	for i, set := range s.rows {
		if len(set) == 0 {
			if empty == nil {
				empty = s.encode(nil)
			}
			a.Data[i] = empty
			continue
		}
		a.Data[i] = s.encode(set.Collect())
	}
	return f, nil
}

// Int8 uses the same signed bit positions as Segcore. The wire cells remain Int64.
type int8DistinctState struct {
	rows            [][4]uint64
	limit, retained int64
}

func (s *int8DistinctState) grow(n, capacity int) { s.rows = growSlice(s.rows, n, capacity) }

func (s *int8DistinctState) update(v BatchView) error {
	cells := v.column(0).GetScalars().GetArrayData().GetData()
	for i, g := range v.groups {
		row := &s.rows[g]
		if row[0]&row[1]&row[2]&row[3] == math.MaxUint64 {
			continue
		}
		for _, x := range longValues(cells[v.row(i)]) {
			// DecodePartial has already checked the signed Int8 range.
			bit := uint8(x - math.MinInt8)
			word, mask := &row[bit/64], uint64(1)<<(bit%64)
			if *word&mask != 0 {
				continue
			}
			if s.retained >= s.limit {
				return distinctLimitError(s.limit)
			}
			*word |= mask
			s.retained++
		}
	}
	return nil
}

func (s *int8DistinctState) partial() (*schemapb.FieldData, error) {
	f := newArrayFieldData()
	a := f.GetScalars().GetArrayData()
	a.Data = make([]*schemapb.ScalarField, len(s.rows))
	var empty, full *schemapb.ScalarField
	for i, row := range s.rows {
		n := 0
		for _, word := range row {
			n += bits.OnesCount64(word)
		}
		if n == 0 {
			if empty == nil {
				empty = encodeDistinctLong(nil)
			}
			a.Data[i] = empty
			continue
		}
		if n == 256 && full != nil {
			a.Data[i] = full
			continue
		}
		values := make([]int64, 0, n)
		for j, word := range row {
			for ; word != 0; word &= word - 1 {
				values = append(values, int64(math.MinInt8+j*64+bits.TrailingZeros64(word)))
			}
		}
		a.Data[i] = encodeDistinctLong(values)
		if n == 256 {
			full = a.Data[i]
		}
	}
	return f, nil
}
