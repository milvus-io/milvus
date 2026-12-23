package tests

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/exprutil"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func edgeTestRangeColumn(dataType schemapb.DataType) *planpb.ColumnInfo {
	column := &planpb.ColumnInfo{
		FieldId:  101,
		DataType: dataType,
	}
	if dataType == schemapb.DataType_JSON {
		column.NestedPath = []string{"value"}
	}
	return column
}

func edgeTestIntValue(value int64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: value}}
}

func edgeTestFloatValue(value float64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: value}}
}

func edgeTestStringValue(value string) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: value}}
}

func edgeTestBoolValue(value bool) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: value}}
}

func edgeTestUnaryRange(column *planpb.ColumnInfo, op planpb.OpType, value *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: column,
				Op:         op,
				Value:      value,
			},
		},
	}
}

func edgeTestBinaryRange(column *planpb.ColumnInfo, lower, upper *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryRangeExpr{
			BinaryRangeExpr: &planpb.BinaryRangeExpr{
				ColumnInfo:     column,
				LowerInclusive: true,
				UpperInclusive: true,
				LowerValue:     lower,
				UpperValue:     upper,
			},
		},
	}
}

func edgeTestTerm(column *planpb.ColumnInfo, values ...*planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_TermExpr{
			TermExpr: &planpb.TermExpr{
				ColumnInfo: column,
				Values:     values,
			},
		},
	}
}

func edgeTestLogical(op planpb.BinaryExpr_BinaryOp, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryExpr{
			BinaryExpr: &planpb.BinaryExpr{
				Op:    op,
				Left:  left,
				Right: right,
			},
		},
	}
}

// Normalization does not merge native comparisons. Check this separately from
// typed admission: a refusal and a successful opaque round trip are different.
func requireUnmerged(t *testing.T, source *planpb.Expr) {
	t.Helper()
	got := normalization.Normalize(proto.CloneOf(source))
	require.True(t, proto.Equal(source, got), "want %v, got %v", source, got)
}

func TestRewrite_JSONBinaryRangeMixedBoundTypesSkipMerge(t *testing.T) {
	logicalOps := []struct {
		name string
		op   planpb.BinaryExpr_BinaryOp
	}{
		{name: "and", op: planpb.BinaryExpr_LogicalAnd},
		{name: "or", op: planpb.BinaryExpr_LogicalOr},
	}
	unsupportedUpperBounds := []struct {
		name  string
		value *planpb.GenericValue
	}{
		{name: "string", value: edgeTestStringValue("z")},
		{name: "bool", value: edgeTestBoolValue(true)},
	}

	for _, logicalOp := range logicalOps {
		for _, unsupportedUpper := range unsupportedUpperBounds {
			for _, mixedFirst := range []bool{true, false} {
				order := "numeric_first"
				if mixedFirst {
					order = "mixed_first"
				}
				t.Run(logicalOp.name+"_"+unsupportedUpper.name+"_"+order, func(t *testing.T) {
					column := edgeTestRangeColumn(schemapb.DataType_JSON)
					mixed := edgeTestBinaryRange(column, edgeTestIntValue(1), unsupportedUpper.value)
					numeric := edgeTestBinaryRange(column, edgeTestIntValue(2), edgeTestIntValue(4))
					left, right := numeric, mixed
					if mixedFirst {
						left, right = mixed, numeric
					}

					source := edgeTestLogical(logicalOp.op, left, right)
					requireUnmerged(t, source)
					requireRefusal(t, source, rangeUnionSchema(t, column), "import")
				})
			}
		}
	}
}

func TestRewrite_JSONBinaryRangeMixedNumericBounds(t *testing.T) {
	t.Run("and", func(t *testing.T) {
		column := edgeTestRangeColumn(schemapb.DataType_JSON)
		left := edgeTestBinaryRange(column, edgeTestIntValue(1), edgeTestFloatValue(5.5))
		right := edgeTestBinaryRange(column, edgeTestFloatValue(2.5), edgeTestIntValue(4))

		source := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, left, right)
		snapshot := proto.CloneOf(source)
		result := normalization.Normalize(proto.CloneOf(source))
		require.True(t, proto.Equal(snapshot, result), "operator, bounds and column descriptors must survive")
		got, err := builtin.Optimize(result, rangeUnionSchema(t, column), func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		want := edgeTestLogical(planpb.BinaryExpr_LogicalAnd,
			edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestFloatValue(2.5)),
			edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(4)))
		require.True(t, proto.Equal(want, got), "want %s, got %s", want, got)
		rows := []pt.Row{{}, {101: map[string]any{}}}
		for _, value := range []any{nil, "a", true, int64(1), 1.5, 2.5, int64(3), 3.5, int64(4), int64(5), 5.5, int64(6), math.NaN()} {
			rows = append(rows, pt.Row{101: map[string]any{"value": value}})
		}
		pt.RequireSameThreeValued(t, source, got, rows, "mixed numeric range")
		pt.RequireSameThreeValued(t, pt.Negate(source), pt.Negate(got), rows, "NOT mixed numeric range")
	})

	t.Run("or", func(t *testing.T) {
		column := edgeTestRangeColumn(schemapb.DataType_JSON)
		left := edgeTestBinaryRange(column, edgeTestIntValue(1), edgeTestFloatValue(3.5))
		right := edgeTestBinaryRange(column, edgeTestFloatValue(2.5), edgeTestIntValue(5))

		source := edgeTestLogical(planpb.BinaryExpr_LogicalOr, left, right)
		snapshot := proto.CloneOf(source)
		result := normalization.Normalize(proto.CloneOf(source))
		require.True(t, proto.Equal(snapshot, result), "operator, bounds and column descriptors must survive")
		got, err := builtin.Optimize(result, rangeUnionSchema(t, column), func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		want := edgeTestLogical(planpb.BinaryExpr_LogicalAnd,
			edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestIntValue(1)),
			edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestIntValue(5)))
		require.True(t, proto.Equal(want, got), "want %s, got %s", want, got)
		rows := []pt.Row{{}, {101: map[string]any{}}}
		for _, value := range []any{nil, "a", true, int64(1), 1.5, 2.5, int64(3), 3.5, int64(4), int64(5), 5.5, int64(6), math.NaN()} {
			rows = append(rows, pt.Row{101: map[string]any{"value": value}})
		}
		pt.RequireSameThreeValued(t, source, got, rows, "mixed numeric range")
		pt.RequireSameThreeValued(t, pt.Negate(source), pt.Negate(got), rows, "NOT mixed numeric range")
	})
}

func TestRewrite_NaNUnaryRangeSkipsMerge(t *testing.T) {
	columnTypes := []struct {
		name     string
		dataType schemapb.DataType
	}{
		{name: "json", dataType: schemapb.DataType_JSON},
		{name: "double", dataType: schemapb.DataType_Double},
	}
	logicalOps := []struct {
		name string
		op   planpb.BinaryExpr_BinaryOp
	}{
		{name: "and", op: planpb.BinaryExpr_LogicalAnd},
		{name: "or", op: planpb.BinaryExpr_LogicalOr},
	}

	for _, columnType := range columnTypes {
		for _, logicalOp := range logicalOps {
			for _, nanFirst := range []bool{true, false} {
				order := "finite_first"
				if nanFirst {
					order = "nan_first"
				}
				t.Run(columnType.name+"_"+logicalOp.name+"_"+order, func(t *testing.T) {
					column := edgeTestRangeColumn(columnType.dataType)
					nanRange := edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestFloatValue(math.NaN()))
					finiteRange := edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestFloatValue(1))
					left, right := finiteRange, nanRange
					if nanFirst {
						left, right = nanRange, finiteRange
					}

					source := edgeTestLogical(logicalOp.op, left, right)
					requireUnmerged(t, source)
					schema := rangeUnionSchema(t, column)
					if column.DataType == schemapb.DataType_JSON {
						requireRefusal(t, source, schema, "import")
						return
					}
					result := optimizeChecked(t, source, schema)
					if logicalOp.op == planpb.BinaryExpr_LogicalAnd {
						require.True(t, isPlanFalse(result), "got %v", result)
					} else {
						require.True(t, proto.Equal(finiteRange, result), "got %v", result)
					}
				})
			}
		}
	}
}

func TestRewrite_NaNBinaryRangeSkipsMerge(t *testing.T) {
	columnTypes := []struct {
		name     string
		dataType schemapb.DataType
	}{
		{name: "json", dataType: schemapb.DataType_JSON},
		{name: "double", dataType: schemapb.DataType_Double},
	}
	logicalOps := []struct {
		name string
		op   planpb.BinaryExpr_BinaryOp
	}{
		{name: "and", op: planpb.BinaryExpr_LogicalAnd},
		{name: "or", op: planpb.BinaryExpr_LogicalOr},
	}

	for _, columnType := range columnTypes {
		for _, logicalOp := range logicalOps {
			for _, nanFirst := range []bool{true, false} {
				order := "finite_first"
				if nanFirst {
					order = "nan_first"
				}
				t.Run(columnType.name+"_"+logicalOp.name+"_"+order, func(t *testing.T) {
					column := edgeTestRangeColumn(columnType.dataType)
					nanRange := edgeTestBinaryRange(column, edgeTestFloatValue(1), edgeTestFloatValue(math.NaN()))
					finiteRange := edgeTestBinaryRange(column, edgeTestFloatValue(2), edgeTestFloatValue(4))
					left, right := finiteRange, nanRange
					if nanFirst {
						left, right = nanRange, finiteRange
					}

					source := edgeTestLogical(logicalOp.op, left, right)
					requireUnmerged(t, source)
					schema := rangeUnionSchema(t, column)
					if column.DataType == schemapb.DataType_JSON {
						requireRefusal(t, source, schema, "import")
						return
					}
					result := optimizeChecked(t, source, schema)
					// A native-only NaN interval stays opaque. The finite interval expands.
					lower := edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, edgeTestFloatValue(2))
					upper := edgeTestUnaryRange(column, planpb.OpType_LessEqual, edgeTestFloatValue(4))
					expected := []*planpb.Expr{edgeTestLogical(planpb.BinaryExpr_LogicalAnd, lower, upper)}
					if logicalOp.op == planpb.BinaryExpr_LogicalAnd {
						expected = []*planpb.Expr{lower, upper}
					}
					if nanFirst {
						expected = append([]*planpb.Expr{nanRange}, expected...)
					} else {
						expected = append(expected, nanRange)
					}
					require.NotNil(t, result.GetBinaryExpr())
					require.Equal(t, logicalOp.op, result.GetBinaryExpr().Op)
					parts := exprutil.FlattenLogicalExpr(result.GetBinaryExpr())
					require.Len(t, parts, len(expected))
					for i, want := range expected {
						require.True(t, proto.Equal(want, parts[i]), "operand %d: want %v got %v", i, want, parts[i])
					}
				})
			}
		}
	}
}

func TestRewrite_NaNInWithRangeSkipsOptimization(t *testing.T) {
	testcases := []struct {
		name      string
		dataType  schemapb.DataType
		nanInTerm bool
	}{
		{name: "json_range", dataType: schemapb.DataType_JSON},
		{name: "json_term", dataType: schemapb.DataType_JSON, nanInTerm: true},
		{name: "double_range", dataType: schemapb.DataType_Double},
		{name: "double_term", dataType: schemapb.DataType_Double, nanInTerm: true},
	}

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			column := edgeTestRangeColumn(testcase.dataType)
			termValues := []*planpb.GenericValue{edgeTestFloatValue(1), edgeTestFloatValue(2)}
			rangeValue := edgeTestFloatValue(math.NaN())
			if testcase.nanInTerm {
				termValues[0] = edgeTestFloatValue(math.NaN())
				rangeValue = edgeTestFloatValue(1)
			}
			term := edgeTestTerm(column, termValues...)
			rangeExpr := edgeTestUnaryRange(column, planpb.OpType_GreaterEqual, rangeValue)

			source := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, term, rangeExpr)
			want := source
			if testcase.nanInTerm && testcase.dataType == schemapb.DataType_Double {
				// Numeric scans sort NaN last; JSON retains the original order.
				want = edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestTerm(column, edgeTestFloatValue(2), edgeTestFloatValue(math.NaN())), rangeExpr)
			}
			prepared := normalization.Normalize(proto.CloneOf(source))
			require.True(t, proto.Equal(want, prepared), "want %v, got %v", want, prepared)
			schema := rangeUnionSchema(t, column)
			switch {
			case testcase.nanInTerm:
				requireRefusal(t, prepared, schema, "export")
			case testcase.dataType == schemapb.DataType_JSON:
				requireRefusal(t, source, schema, "import")
			default:
				require.True(t, isPlanFalse(optimizeChecked(t, source, schema)))
			}
		})
	}
}

func TestFloat32MembershipAndElementDomain(t *testing.T) {
	t.Run("indexed ARRAY<FLOAT> IN with NotEqual is not dropped via float64 mismatch", func(t *testing.T) {
		col := &planpb.ColumnInfo{FieldId: 201, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float, NestedPath: []string{"0"}}
		term := edgeTestTerm(col, edgeTestFloatValue(1), edgeTestFloatValue(1.00000001))
		ne := edgeTestUnaryRange(col, planpb.OpType_NotEqual, edgeTestFloatValue(1))
		source := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, term, ne)
		requireUnmerged(t, source)
		got := optimizeChecked(t, source, rangeUnionSchema(t, col))
		// Narrowing collapses the term to equality but a missing index prevents
		// replacing the entire conjunction with a valid FALSE.
		want := edgeTestLogical(planpb.BinaryExpr_LogicalAnd, edgeTestUnaryRange(col, planpb.OpType_Equal, edgeTestFloatValue(1)), ne)
		require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
	})
	t.Run("element cover excludes stored NaN", func(t *testing.T) {
		col := &planpb.ColumnInfo{FieldId: 401, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float, IsElementLevel: true}
		cmp := func(op planpb.OpType) *planpb.Expr { return edgeTestUnaryRange(col, op, edgeTestFloatValue(0)) }
		cover := edgeTestLogical(planpb.BinaryExpr_LogicalOr, cmp(planpb.OpType_LessThan),
			edgeTestLogical(planpb.BinaryExpr_LogicalOr, cmp(planpb.OpType_Equal), cmp(planpb.OpType_GreaterThan)))
		match := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchAny, Predicate: cover}}}
		got := optimizeChecked(t, match, rangeUnionSchema(t, col)).GetMatchExpr()
		require.NotNil(t, got)
		require.Equal(t, "items", got.StructName)
		require.Equal(t, planpb.MatchType_MatchAny, got.MatchType)
		require.NotNil(t, got.Predicate)
		require.Nil(t, got.Predicate.GetAlwaysTrueExpr())
	})
}

func TestRewrite_NaNNotGroupedIntoTermExpr(t *testing.T) {
	col := edgeTestRangeColumn(schemapb.DataType_Float)
	col.FieldId = 104
	schema := rangeUnionSchema(t, col)
	eq := func(v float64) *planpb.Expr {
		return edgeTestUnaryRange(col, planpb.OpType_Equal, edgeTestFloatValue(v))
	}
	ne := func(v float64) *planpb.Expr {
		return edgeTestUnaryRange(col, planpb.OpType_NotEqual, edgeTestFloatValue(v))
	}
	or := planpb.BinaryExpr_LogicalOr
	for _, tc := range []struct {
		name        string
		input, want *planpb.Expr
	}{
		{"OR equal with NaN is not merged into TermExpr", edgeTestLogical(or, eq(1), eq(math.NaN())), eq(1)},
		{"OR groups only finite comparisons", edgeTestLogical(or, edgeTestLogical(or, eq(1), eq(2)), eq(math.NaN())), edgeTestTerm(col, edgeTestFloatValue(1), edgeTestFloatValue(2))},
		{"AND not-equal with NaN is not merged into NOT TermExpr", edgeTestLogical(planpb.BinaryExpr_LogicalAnd, ne(1), ne(math.NaN())), ne(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireUnmerged(t, tc.input)
			got := optimizeChecked(t, tc.input, schema)
			require.True(t, proto.Equal(tc.want, got), "want %v, got %v", tc.want, got)
		})
	}
}
