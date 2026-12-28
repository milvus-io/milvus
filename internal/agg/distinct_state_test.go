package agg

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// An extension probe only. These IDs never enter a production plan.
const (
	distinctOp planpb.AggregateOp                 = 10001
	unionRule  planpb.AggregateMergeRule_Function = 10001
)

type distinctCount struct{ *CountAggregate }

func (*distinctCount) Name() string { return "count_distinct" }
func (d *distinctCount) PhysicalAggregates() []*planpb.Aggregate {
	return []*planpb.Aggregate{{Op: distinctOp, FieldId: d.FieldID()}}
}

func (*distinctCount) MergeRules() []*planpb.AggregateMergeRule {
	return []*planpb.AggregateMergeRule{independentMerge(unionRule, 0)}
}

func (*distinctCount) Finalize(v BatchView) (*schemapb.FieldData, error) {
	cells := v.column(0).GetScalars().GetArrayData().Data
	sizes := make([]int64, len(cells))
	for i, cell := range cells {
		sizes[i] = int64(len(cell.GetLongData().Data))
	}
	return genEmptyLongFieldData(schemapb.DataType_Int64, sizes), nil
}

func setColumn(rows ...[]int64) *schemapb.FieldData {
	f := newArrayFieldData()
	a := f.GetScalars().GetArrayData()
	for _, ids := range rows {
		a.Data = append(a.Data, &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}})
	}
	return f
}

type distinctSets []map[int64]struct{}

func (s *distinctSets) grow(n, _ int) {
	for len(*s) < n {
		*s = append(*s, make(map[int64]struct{}))
	}
}

func (s *distinctSets) update(v BatchView) error {
	return visit(v, v.column(0).GetScalars().GetLongData().Data, func(g int, x int64) { (*s)[g][x] = struct{}{} })
}

func (s *distinctSets) partial() (*schemapb.FieldData, error) {
	rows := make([][]int64, len(*s))
	for i, set := range *s {
		for x := range set {
			rows[i] = append(rows[i], x)
		}
		slices.Sort(rows[i])
	}
	return setColumn(rows...), nil
}

func unionSets(dst stateWriter, v BatchView) error {
	sets := *dst.at(0).(*distinctSets)
	cells := v.column(0).GetScalars().GetArrayData().Data
	for i, g := range v.groups {
		for _, x := range cells[v.row(i)].GetLongData().Data {
			sets[g][x] = struct{}{}
		}
	}
	return nil
}

func TestDistinctStateExtension(t *testing.T) {
	physicalFactories[distinctOp] = physicalFactory{bind: func(*planpb.Aggregate) physicalOperator {
		return physicalOperator{resultType: fixedType(schemapb.DataType_Array), newState: func(schemapb.DataType, bool) (columnState, error) { return new(distinctSets), nil }}
	}}
	mergeFunctions[unionRule] = []mergeSignature{unarySignature(distinctOp, unionSets)}
	t.Cleanup(func() { delete(physicalFactories, distinctOp); delete(mergeFunctions, unionRule) })
	ops := []LogicalAggregate{&CountAggregate{fieldID: 2, originalName: "count"}, &distinctCount{&CountAggregate{fieldID: 2, originalName: "distinct"}}}
	p, err := CompileAggregationPlan(ops)
	require.NoError(t, err)
	require.Len(t, p.Physical, 2)
	raw := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{7, 9, 9, 10})
	typeutil.SetFieldDataValidData(raw, []bool{true, true, false, true, true})
	core, err := NewCore(ops)
	require.NoError(t, err)
	v, err := core.BindInputs(func(int64) (*schemapb.FieldData, error) { return raw, nil })
	require.NoError(t, err)
	out, err := core.Aggregate(v, []int{0, 1, 2, 3, 4}, []int{0, 0, 1, 0, 0}, 2)
	require.NoError(t, err)
	require.Equal(t, []int64{4, 0}, out[0].GetScalars().GetLongData().Data)
	require.Equal(t, []int64{3, 0}, out[1].GetScalars().GetLongData().Data)
	// Independent wire inputs have one duplicate across shards.
	r := NewGroupAggReducer(nil, p.Physical, -1, makeTestSchema())
	var parts []*PartialAggregationResult
	for _, ids := range [][]int64{{7, 9}, {9, 10}} {
		f := genEmptyLongFieldData(schemapb.DataType_Int64, []int64{2})
		part, err := r.DecodePartial([]*schemapb.FieldData{f, setColumn(ids)}, 2)
		require.NoError(t, err)
		parts = append(parts, part)
	}
	m, err := p.FieldMap([]string{"distinct", "count"}, nil)
	require.NoError(t, err)
	fields, err := r.ReduceAndFinalize(t.Context(), parts, m)
	require.NoError(t, err)
	require.Equal(t, []int64{3}, fields[0].GetScalars().GetLongData().Data)
	require.Equal(t, []int64{4}, fields[1].GetScalars().GetLongData().Data)
}
