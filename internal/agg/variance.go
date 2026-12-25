package agg

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Variance outputs share the same physical inputs and differ at finalization.
type VarianceAggregate struct {
	fieldID      int64
	originalName string
	op           string
}

func newVarianceAggregate(op string, fieldID int64, originalName string) *VarianceAggregate {
	return &VarianceAggregate{op: op, fieldID: fieldID, originalName: originalName}
}

func (v *VarianceAggregate) Name() string         { return v.op }
func (v *VarianceAggregate) FieldID() int64       { return v.fieldID }
func (v *VarianceAggregate) OriginalName() string { return v.originalName }

func (v *VarianceAggregate) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{
		{Op: planpb.AggregateOp_mean, FieldId: v.fieldID},
		{Op: planpb.AggregateOp_count, FieldId: v.fieldID},
		{Op: planpb.AggregateOp_m2, FieldId: v.fieldID},
	}
}

func (*VarianceAggregate) MergeRules() []*planpb.AggregateMergeRule {
	return varianceMergeRules(0)
}

func varianceMergeRules(base uint32) []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{
		independentMerge(planpb.AggregateMergeRule_ADD, base+1),
		{Function: planpb.AggregateMergeRule_VARIANCE, ReadRefs: []uint32{base, base + 1, base + 2}, WriteRefs: []uint32{base, base + 2}},
	}
}

type varianceStats struct {
	count    int64
	mean, m2 float64
}

func combineVariance(a, b varianceStats) (varianceStats, error) {
	na, nb := a.count, b.count
	if na > math.MaxInt64-nb {
		return varianceStats{}, merr.WrapErrServiceInternalMsg("invalid variance count: %d + %d", na, nb)
	}
	if na == 0 {
		return b, nil
	}
	nt := na + nb
	d := b.mean - a.mean
	// Multiplying the weight before the second delta avoids premature overflow.
	m2 := a.m2 + b.m2 + d*(float64(na)*float64(nb)/float64(nt))*d
	if math.IsInf(a.m2, 1) || math.IsInf(b.m2, 1) || math.IsNaN(m2) {
		m2 = math.Inf(1)
	}
	return varianceStats{mean: a.mean + d*float64(nb)/float64(nt), count: nt, m2: m2}, nil
}

// Only raw accumulation needs private statistics. Query mergers keep the
// shared count in its own column and read it before the ADD rule runs.
type varianceState struct {
	*scalarState[float64]
	mean, raw bool
	stats     []varianceStats
}

func varianceOperator(a *planpb.Aggregate) physicalOperator {
	return physicalOperator{resultType: fixedType(schemapb.DataType_Double), newState: func(_ schemapb.DataType, raw bool) (columnState, error) {
		f := doubleColumn(0)
		return &varianceState{scalarState: &scalarState[float64]{field: f, values: &f.GetScalars().GetDoubleData().Data}, mean: a.Op == planpb.AggregateOp_mean, raw: raw}, nil
	}}
}

func (s *varianceState) grow(n, capacity int) {
	s.scalarState.grow(n, capacity)
	if s.raw {
		s.stats = growSlice(s.stats, n, capacity)
	}
}

func (s *varianceState) store(g int, x varianceStats) {
	if s.raw {
		s.stats[g] = x
	}
	value := x.m2
	if s.mean {
		value = x.mean
	}
	(*s.values)[g] = value
	typeutil.GetFieldDataValidData(s.field)[g] = true
}

func (s *varianceState) update(v BatchView) error {
	if !s.raw {
		return merr.WrapErrServiceInternalMsg("invalid variance update")
	}
	var err error
	visitErr := numericBatch(v, func(g int, x float64) {
		if err != nil {
			return
		}
		var next varianceStats
		next, err = combineVariance(s.stats[g], varianceStats{count: 1, mean: x})
		if err == nil {
			s.store(g, next)
		}
	})
	if visitErr != nil {
		return visitErr
	}
	return err
}

type varianceColumns struct {
	mean, m2   []float64
	count      []int64
	mv, qv, cv []bool
}

func readStats(v BatchView) (varianceColumns, error) {
	if len(v.refs) != 3 {
		return varianceColumns{}, merr.WrapErrServiceInternalMsg("variance expects three state columns")
	}
	m, n, q := v.column(0), v.column(1), v.column(2)
	c := varianceColumns{m.GetScalars().GetDoubleData().GetData(), q.GetScalars().GetDoubleData().GetData(), n.GetScalars().GetLongData().GetData(), typeutil.GetFieldDataValidData(m), typeutil.GetFieldDataValidData(q), typeutil.GetFieldDataValidData(n)}
	if m.Type != schemapb.DataType_Double || q.Type != m.Type || n.Type != schemapb.DataType_Int64 || len(c.mean) != len(c.count) || len(c.m2) != len(c.count) {
		return c, merr.WrapErrServiceInternalMsg("invalid variance state")
	}
	return c, nil
}

func (c *varianceColumns) at(i int) (varianceStats, error) {
	n := c.count[i]
	if n < 0 || !validAt(c.cv, i) {
		return varianceStats{}, merr.WrapErrServiceInternalMsg("invalid variance count")
	}
	if n == 0 {
		return varianceStats{}, nil
	}
	if !validAt(c.mv, i) || !validAt(c.qv, i) || !(c.m2[i] >= 0) {
		return varianceStats{}, merr.WrapErrServiceInternalMsg("invalid variance state")
	}
	return varianceStats{count: n, mean: c.mean[i], m2: c.m2[i]}, nil
}

func mergeVariance(dst stateWriter, in BatchView) error {
	src, err := readStats(in)
	if err != nil {
		return err
	}
	m, q := dst.at(0).(*varianceState), dst.at(1).(*varianceState)
	counts := *dst.previous(1).(*scalarState[int64]).values
	for i, g := range in.groups {
		b, err := src.at(in.row(i))
		if err != nil {
			return err
		}
		if b.count == 0 {
			continue
		}
		a := varianceStats{count: counts[g], mean: (*m.values)[g], m2: (*q.values)[g]}
		x, err := combineVariance(a, b)
		if err != nil {
			return err
		}
		m.store(g, x)
		q.store(g, x)
	}
	return nil
}

func (*VarianceAggregate) MinOutputBytesPerRow() int64 { return nullableDoubleBytes }

func (v *VarianceAggregate) Finalize(input BatchView) (*schemapb.FieldData, error) {
	c, err := readStats(input)
	if err != nil {
		return nil, err
	}
	correction, std := v.parameters()
	counts, m2 := c.count, c.m2
	cv, mv, qv := c.cv, c.mv, c.qv
	data, valid := make([]float64, len(counts)), make([]bool, len(counts))
	for i, n := range counts {
		if n < 0 || !validAt(cv, i) {
			return nil, merr.WrapErrServiceInternalMsg("invalid variance count")
		}
		if n == 0 {
			continue
		}
		x := m2[i]
		if !(x >= 0) || !validAt(mv, i) || !validAt(qv, i) {
			return nil, merr.WrapErrServiceInternalMsg("invalid variance state")
		}
		data[i], valid[i] = finalizeVariance(x, n, correction, std)
	}
	return doubleResult(data, valid), nil
}

func finalizeVariance(m2 float64, count, correction int64, std bool) (float64, bool) {
	if count <= correction {
		return 0, false
	}
	x := m2 / float64(count-correction)
	if std {
		x = math.Sqrt(x)
	}
	return x, true
}

func (v *VarianceAggregate) parameters() (correction int64, std bool) {
	if v.op == kVarSamp || v.op == kStddevSamp {
		correction = 1
	}
	return correction, v.op == kStddevPop || v.op == kStddevSamp
}

func (v *VarianceAggregate) bindDistinct(element schemapb.DataType) distinctFinalizer {
	correction, std := v.parameters()
	switch element {
	case schemapb.DataType_Int64:
		return arrayVariance(longValues, correction, std)
	case schemapb.DataType_Double:
		return arrayVariance(doubleValues, correction, std)
	default:
		return nil
	}
}

func arrayVariance[T int64 | float64](values func(*schemapb.ScalarField) []T, correction int64, std bool) distinctFinalizer {
	return func(v BatchView, n int) (*schemapb.FieldData, error) {
		data, valid := make([]float64, n), make([]bool, n)
		err := visitArray(v, values, func(g int, xs []T) error {
			var stats varianceStats
			for _, x := range xs {
				next, err := combineVariance(stats, varianceStats{count: 1, mean: float64(x)})
				if err != nil {
					return err
				}
				stats = next
			}
			data[g], valid[g] = finalizeVariance(stats.m2, stats.count, correction, std)
			return nil
		})
		if err != nil {
			return nil, err
		}
		return doubleResult(data, valid), nil
	}
}
