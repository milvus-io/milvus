package agg

import (
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestNewAggregateAvgOwnsPhysicalSumAndCount(t *testing.T) {
	aggregate, err := NewAggregate("avg", 100, "avg(value)", schemapb.DataType_Int64)
	require.NoError(t, err)
	require.IsType(t, &AvgAggregate{}, aggregate)
	pbs := mustPhysical([]LogicalAggregate{aggregate})
	require.Len(t, pbs, 2)
	require.Equal(t, planpb.AggregateOp_sum, pbs[0].GetOp())
	require.Equal(t, planpb.AggregateOp_count, pbs[1].GetOp())
}

// TestNewAggregateVarianceReturnsMeanCountAndM2 checks the planned state and
// its plan round trip for every variance function.
func TestNewAggregateVarianceReturnsMeanCountAndM2(t *testing.T) {
	_, err := NewAggregate("stddev", 100, "stddev(value)", schemapb.DataType_Float)
	require.ErrorContains(t, err, "invalid Aggregation operator")

	for _, op := range []string{kVarPop, kVarSamp, kStddevPop, kStddevSamp} {
		isAgg, name, field := MatchAggregationExpression(strings.ToUpper(op) + "( value )")
		require.True(t, isAgg)
		require.Equal(t, op, name)
		require.Equal(t, "value", field)

		aggregate, err := NewAggregate(op, 100, op+"(value)", schemapb.DataType_Float)
		require.NoError(t, err)
		pbs := mustPhysical([]LogicalAggregate{aggregate})
		require.Len(t, pbs, 3)
		for i, want := range []planpb.AggregateOp{planpb.AggregateOp_mean, planpb.AggregateOp_count, planpb.AggregateOp_m2} {
			require.Equal(t, want, pbs[i].GetOp())
			require.Equal(t, int64(100), pbs[i].GetFieldId())
			require.Equal(t, op+"(value)", aggregate.OriginalName())
		}

		_, err = NewAggregate(op, 100, op+"(value)", schemapb.DataType_VarChar)
		require.ErrorContains(t, err, "does not support data type VarChar")
	}
	for _, op := range []planpb.AggregateOp{planpb.AggregateOp_mean, planpb.AggregateOp_m2} {
		spec := &planpb.Aggregate{Op: op, FieldId: 100}
		component, err := physicalFromPB(spec)
		require.NoError(t, err)
		state, err := component.newState(schemapb.DataType_Double, true)
		require.NoError(t, err)
		require.Equal(t, op == planpb.AggregateOp_mean, state.(*varianceState).mean)
		_, err = bindPhysicalAggregates([]*planpb.Aggregate{spec})
		require.ErrorContains(t, err, "variance state")
	}
}

func TestAggregateMetadataAndPB(t *testing.T) {
	tests := []struct {
		name                 string
		aggregate            LogicalAggregate
		expectedName         string
		expectedOriginalName string
		expectedOp           planpb.AggregateOp
	}{
		{name: "sum", aggregate: &SumAggregate{fieldID: 100, originalName: "sum(v)"}, expectedName: kSum, expectedOriginalName: "sum(v)", expectedOp: planpb.AggregateOp_sum},
		{name: "count", aggregate: &CountAggregate{fieldID: 100, originalName: "count(v)"}, expectedName: kCount, expectedOriginalName: "count(v)", expectedOp: planpb.AggregateOp_count},
		{name: "min", aggregate: &MinAggregate{fieldID: 100, originalName: "min(v)"}, expectedName: kMin, expectedOriginalName: "min(v)", expectedOp: planpb.AggregateOp_min},
		{name: "max", aggregate: &MaxAggregate{fieldID: 100, originalName: "max(v)"}, expectedName: kMax, expectedOriginalName: "max(v)", expectedOp: planpb.AggregateOp_max},
		{name: "avg", aggregate: NewAvgAggregate(100, "avg(v)"), expectedName: kAvg, expectedOriginalName: "avg(v)", expectedOp: planpb.AggregateOp_sum},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.expectedName, test.aggregate.Name())
			require.Equal(t, int64(100), test.aggregate.FieldID())
			require.Equal(t, test.expectedOriginalName, test.aggregate.OriginalName())

			pb := test.aggregate.PhysicalAggregates()[0]
			require.Equal(t, test.expectedOp, pb.GetOp())
			require.Equal(t, int64(100), pb.GetFieldId())
		})
	}
}

func TestBatchOrderedAndNulls(t *testing.T) {
	for _, tc := range []struct {
		typ       schemapb.DataType
		low, high any
	}{
		{schemapb.DataType_Int32, int32(-10), int32(20)},
		{schemapb.DataType_Int64, int64(1), int64(2)},
		{schemapb.DataType_Float, float32(1), float32(4)},
		{schemapb.DataType_Double, 1.0, 2.0},
		{schemapb.DataType_Timestamptz, int64(10), int64(20)},
		{schemapb.DataType_VarChar, "a", "b"},
	} {
		c, err := NewCore([]LogicalAggregate{&MinAggregate{}, &MaxAggregate{}, &CountAggregate{}})
		require.NoError(t, err)
		f := testRawColumn(t, tc.typ, tc.high, tc.low, tc.high)
		f.ValidData = []bool{true, true, true, false}
		out, err := c.Aggregate(BatchView{columns: []*schemapb.FieldData{f}}, []int{0, 1, 2, 3}, []int{0, 0, 0, 1}, 2)
		require.NoError(t, err)
		for i, want := range []any{tc.low, tc.high, int64(3)} {
			a, err := NewFieldAccessor(out[i].Type)
			require.NoError(t, err)
			a.SetVals(out[i])
			require.Equal(t, want, a.ValAt(0))
			require.Equal(t, i != 2, a.IsNullAt(1))
		}
		require.Zero(t, out[2].GetScalars().GetLongData().Data[1])
	}
}

func floatingColumn(t testing.TB, typ schemapb.DataType, values ...float64) *schemapb.FieldData {
	t.Helper()
	data := make([]any, len(values))
	for i, v := range values {
		if typ == schemapb.DataType_Float {
			data[i] = float32(v)
		} else {
			data[i] = v
		}
	}
	return testRawColumn(t, typ, data...)
}

func floatingValue(f *schemapb.FieldData, row int) float64 {
	if f.Type == schemapb.DataType_Float {
		return float64(f.GetScalars().GetFloatData().Data[row])
	}
	return f.GetScalars().GetDoubleData().Data[row]
}

func TestOrderedNaN(t *testing.T) {
	for _, typ := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		t.Run(typ.String(), func(t *testing.T) {
			c, err := NewCore([]LogicalAggregate{
				&MinAggregate{}, &MaxAggregate{}, &SumAggregate{}, NewAvgAggregate(0, "avg(v)"), &CountAggregate{},
			})
			require.NoError(t, err)
			// NaNs on either side of a number, all-NaN and all-NULL.
			f := floatingColumn(t, typ, 1, math.NaN(), -math.NaN(), math.Inf(1), math.NaN(), math.NaN())
			f.ValidData = []bool{true, true, true, true, true, false}
			out, err := c.Aggregate(BatchView{columns: []*schemapb.FieldData{f}}, []int{0, 1, 2, 3, 4, 5}, []int{0, 0, 1, 1, 2, 3}, 4)
			require.NoError(t, err)
			require.Len(t, out, 5)
			require.Equal(t, typ, out[0].Type)
			require.Equal(t, typ, out[1].Type)
			require.Equal(t, 1.0, floatingValue(out[0], 0))
			require.True(t, math.IsInf(floatingValue(out[0], 1), 1))
			require.True(t, math.IsNaN(floatingValue(out[0], 2)))
			for i, col := range out[:4] {
				require.Equal(t, []bool{true, true, true, false}, col.GetValidData())
				if i > 0 {
					for g := 0; g < 3; g++ {
						require.True(t, math.IsNaN(floatingValue(col, g)))
					}
				}
			}
			require.Equal(t, []int64{2, 2, 1, 0}, out[4].GetScalars().GetLongData().GetData())
		})
	}
}

func TestVarianceNonFiniteRawSamples(t *testing.T) {
	for _, op := range []string{kVarPop, kVarSamp, kStddevPop, kStddevSamp} {
		c, err := NewCore([]LogicalAggregate{newVarianceAggregate(op, 1, op)})
		require.NoError(t, err)
		for _, x := range []float64{math.NaN(), math.Inf(-1), math.Inf(1)} {
			f := floatingColumn(t, schemapb.DataType_Double, 1, x, x, x, 1, x)
			f.ValidData = []bool{true, true, true, true, true, false}
			out, err := c.Aggregate(BatchView{columns: []*schemapb.FieldData{f}}, []int{0, 1, 2, 3, 4, 5}, []int{0, 0, 1, 2, 2, 3}, 4)
			require.NoError(t, err)
			pop := op == kVarPop || op == kStddevPop
			require.Equal(t, []bool{true, pop, true, false}, out[0].GetValidData())
			for i, valid := range out[0].GetValidData() {
				if valid {
					require.True(t, math.IsNaN(floatingValue(out[0], i)), "%s, %v, group %d", op, x, i)
				}
			}
		}
	}
}

func TestBadFinalizationWidth(t *testing.T) {
	for _, op := range sharedMetrics() {
		_, err := op.Finalize(BatchView{})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

func testRawColumn(t testing.TB, typ schemapb.DataType, xs ...any) *schemapb.FieldData {
	t.Helper()
	f, err := genEmptyFieldDataByType(typ)
	require.NoError(t, err)
	s := f.GetScalars()
	for _, x := range xs {
		switch typ {
		case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
			s.GetIntData().Data = append(s.GetIntData().Data, x.(int32))
		case schemapb.DataType_Int64:
			s.GetLongData().Data = append(s.GetLongData().Data, x.(int64))
		case schemapb.DataType_Timestamptz:
			s.GetTimestamptzData().Data = append(s.GetTimestamptzData().Data, x.(int64))
		case schemapb.DataType_Float:
			s.GetFloatData().Data = append(s.GetFloatData().Data, x.(float32))
		case schemapb.DataType_Double:
			s.GetDoubleData().Data = append(s.GetDoubleData().Data, x.(float64))
		case schemapb.DataType_VarChar:
			s.GetStringData().Data = append(s.GetStringData().Data, x.(string))
		default:
			t.Fatalf("unexpected fixture type %v", typ)
		}
	}
	return f
}
