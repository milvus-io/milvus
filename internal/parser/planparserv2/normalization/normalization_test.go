package normalization

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func integer(v int64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
}

func TestNormalizeTraversal(t *testing.T) {
	for _, tc := range []struct {
		name string
		wrap func(*planpb.Expr) *planpb.Expr
		body func(*planpb.Expr) *planpb.Expr
	}{
		{"root", func(e *planpb.Expr) *planpb.Expr { return e }, func(e *planpb.Expr) *planpb.Expr { return e }},
		{"binary", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: e, Right: &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetBinaryExpr().Left }},
		{"not", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: e}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetUnaryExpr().Child }},
		{"sampling", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{Predicate: e}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetRandomSampleExpr().Predicate }},
		{"element body", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{ElementExpr: e}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetElementFilterExpr().ElementExpr }},
		{"element predicate", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{Predicate: e}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetElementFilterExpr().Predicate }},
		{"match", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{Predicate: e}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetMatchExpr().Predicate }},
		{"call", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionParameters: []*planpb.Expr{e}}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetCallExpr().FunctionParameters[0] }},
		{"arithmetic", func(e *planpb.Expr) *planpb.Expr {
			return &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{Left: e}}}
		}, func(e *planpb.Expr) *planpb.Expr { return e.GetBinaryArithExpr().Left }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := &planpb.ColumnInfo{FieldId: 1, DataType: schemapb.DataType_JSON, NestedPath: []string{"p"}, Nullable: true}
			source := tc.wrap(newTermExpr(column, []*planpb.GenericValue{integer(3), integer(1), integer(3), {Val: &planpb.GenericValue_StringVal{StringVal: "a"}}}))
			result := Normalize(source)
			split := tc.body(result).GetBinaryExpr()
			require.NotNil(t, split)
			require.Equal(t, planpb.BinaryExpr_LogicalOr, split.Op)
			term := split.Left.GetTermExpr()
			require.NotNil(t, term)
			expected := []*planpb.GenericValue{integer(3), integer(1), integer(3)}
			require.True(t, proto.Equal(&planpb.TermExpr{ColumnInfo: column, Values: expected}, term))
			require.Len(t, split.Right.GetTermExpr().GetValues(), 1)
			require.Equal(t, "a", split.Right.GetTermExpr().Values[0].GetStringVal())
			require.Same(t, column, split.Right.GetTermExpr().ColumnInfo)
			snapshot := proto.Clone(result)
			require.True(t, proto.Equal(snapshot, Normalize(result)))

			// Generated empty equalities with same_type=false still need the workaround.
			arrayColumn := &planpb.ColumnInfo{FieldId: 2, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}
			arrays := tc.wrap(newTermExpr(arrayColumn, []*planpb.GenericValue{{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{ElementType: schemapb.DataType_JSON}}}}))
			length := tc.body(Normalize(arrays)).GetBinaryArithOpEvalRangeExpr()
			require.NotNil(t, length)
			require.Equal(t, planpb.ArithOpType_ArrayLength, length.ArithOp)
			require.Equal(t, planpb.OpType_Equal, length.Op)
			require.Equal(t, int64(0), length.Value.GetInt64Val())
			require.Same(t, arrayColumn, length.ColumnInfo)
		})
	}
}

func TestNormalizeNestedArrayExpansion(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}
	ordinary := arrayLiteral(schemapb.DataType_None)
	mixed := arrayLiteral(schemapb.DataType_JSON)
	mixed.GetArrayVal().SameType = false
	one := arrayLiteral(col.ElementType, integer(1))
	two := arrayLiteral(col.ElementType, integer(2))
	wrap := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{
			SampleFactor: 0.25, Predicate: logical(planpb.BinaryExpr_LogicalAnd, negate(left), right),
		}}}
	}
	eq, ne, or := planpb.OpType_Equal, planpb.OpType_NotEqual, planpb.BinaryExpr_LogicalOr
	input := wrap(term(col, ordinary, one, mixed, two), comparison(col, ne, mixed))
	// Generated and direct comparisons share the workaround. Preserve the
	// balanced OR, including the untouched empty literal under NOT.
	want := wrap(logical(or,
		logical(or, comparison(col, eq, ordinary), comparison(col, eq, one)),
		logical(or, lengthZero(col, eq), comparison(col, eq, two))),
		lengthZero(col, ne))
	requireNormalized(t, input, want)
}

func TestNormalizeBoundaries(t *testing.T) {
	require.Nil(t, Normalize(nil))
	unbound := &planpb.Expr{IsTemplate: true, Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{DataType: schemapb.DataType_JSON}, TemplateVariableName: "values"}}}
	opaque := &planpb.Expr{Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: &planpb.JSONContainsExpr{Elements: []*planpb.GenericValue{integer(3), integer(1), integer(3)}}}}
	for _, source := range []*planpb.Expr{unbound, opaque} {
		snapshot := proto.Clone(source)
		require.Same(t, source, Normalize(source))
		require.True(t, proto.Equal(snapshot, source))
	}
}

func TestNormalizePreservesNegatedEqualities(t *testing.T) {
	scalar := &planpb.ColumnInfo{DataType: schemapb.DataType_Int64, Nullable: true}
	json := &planpb.ColumnInfo{DataType: schemapb.DataType_JSON, NestedPath: []string{"a"}, Nullable: true}
	element := &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, NestedPath: []string{"0"}}
	for _, eq := range []*planpb.Expr{
		comparison(scalar, planpb.OpType_Equal, integer(5)),
		comparison(json, planpb.OpType_Equal, integer(1)),
		comparison(json, planpb.OpType_Equal, arrayLiteral(schemapb.DataType_Int64, integer(1))),
		comparison(element, planpb.OpType_Equal, integer(1)),
		comparison(scalar, planpb.OpType_Equal, &planpb.GenericValue{}),
	} {
		source := negate(eq)
		before := proto.Clone(source)
		require.Same(t, source, Normalize(source))
		require.True(t, proto.Equal(before, source), "changed %v", before)
	}
}

func TestNormalizePreservesInFieldValues(t *testing.T) {
	term := newTermExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_Array}, []*planpb.GenericValue{integer(3), integer(1), integer(3)})
	term.GetTermExpr().IsInField = true
	before := proto.Clone(term)
	require.True(t, proto.Equal(before, Normalize(term)))

	// Ordinary mixed JSON membership must split; reverse membership must not.
	column := &planpb.ColumnInfo{DataType: schemapb.DataType_JSON, NestedPath: []string{"items"}}
	ordinary := newTermExpr(column, []*planpb.GenericValue{integer(3), text("a"), integer(3)})
	inField := proto.Clone(ordinary).(*planpb.Expr)
	inField.GetTermExpr().IsInField = true
	snapshot := proto.Clone(inField)
	want := logical(planpb.BinaryExpr_LogicalOr, intTerm(column, 3, 3), newTermExpr(column, []*planpb.GenericValue{text("a")}))
	require.True(t, proto.Equal(want, Normalize(ordinary)), "ordinary membership must split by kind")
	require.True(t, proto.Equal(snapshot, Normalize(inField)), "IsInField must preserve order and duplicates")
}

func TestNormalizePreservesTemplateBinding(t *testing.T) {
	or := planpb.BinaryExpr_LogicalOr
	withBinding := func(e *planpb.Expr, name string) *planpb.Expr {
		e.IsTemplate = true
		switch payload := e.GetExpr().(type) {
		case *planpb.Expr_TermExpr:
			payload.TermExpr.TemplateVariableName = name
		case *planpb.Expr_UnaryRangeExpr:
			payload.UnaryRangeExpr.TemplateVariableName = name
		}
		return e
	}
	templateTerm := func(col *planpb.ColumnInfo, name string, values ...*planpb.GenericValue) *planpb.Expr {
		return withBinding(term(col, values...), name)
	}

	jsonCol := &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_JSON, NestedPath: []string{"v"}}
	arr := arrayLiteral(schemapb.DataType_Int64, integer(7))
	wantJSON := withBinding(logical(or,
		withBinding(logical(or,
			withBinding(intTerm(jsonCol, 1), "mixed"),
			withBinding(term(jsonCol, text("secret")), "mixed")), "mixed"),
		withBinding(comparison(jsonCol, planpb.OpType_Equal, arr), "mixed")), "mixed")
	requireNormalized(t, templateTerm(jsonCol, "mixed", text("secret"), integer(1), arr), wantJSON)

	arrayCol := &planpb.ColumnInfo{FieldId: 104, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	first := arrayLiteral(arrayCol.ElementType, integer(1))
	second := arrayLiteral(arrayCol.ElementType, integer(2))
	wantArrays := withBinding(logical(or,
		withBinding(comparison(arrayCol, planpb.OpType_Equal, first), "pairs"),
		withBinding(comparison(arrayCol, planpb.OpType_Equal, second), "pairs")), "pairs")
	requireNormalized(t, templateTerm(arrayCol, "pairs", first, second), wantArrays)
}

func requireNormalized(t *testing.T, input, want *planpb.Expr) {
	t.Helper()
	got := Normalize(proto.CloneOf(input))
	require.True(t, proto.Equal(want, got), "input: %v\nwant: %v\ngot: %v", input, want, got)
	require.True(t, proto.Equal(want, Normalize(got)), "normalization is not idempotent: %v", input)
}

func logical(op planpb.BinaryExpr_BinaryOp, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: left, Right: right}}}
}

func negate(child *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: child}}}
}

func predicateConstant(v bool) *planpb.Expr {
	truth := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	if !v {
		return negate(truth)
	}
	return truth
}

func TestNormalizeWrappedPredicates(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64}
	sample := func(e *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5, Predicate: e}}}
	}
	filter := func(e, p *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{ElementExpr: e, Predicate: p}}}
	}
	match := func(e *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "s", MatchType: planpb.MatchType_MatchAny, Predicate: e}}}
	}
	requireNormalized(t, sample(intTerm(col, 3, 1, 2, 2)), sample(intTerm(col, 1, 2, 3)))
	requireNormalized(t, filter(intTerm(col, 6, 4, 5), intTerm(col, 9, 7, 8)), filter(intTerm(col, 4, 5, 6), intTerm(col, 7, 8, 9)))
	element := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true}
	requireNormalized(t, match(logical(planpb.BinaryExpr_LogicalAnd, intTerm(element, 3, 1, 2), predicateConstant(true))),
		match(logical(planpb.BinaryExpr_LogicalAnd, intTerm(element, 1, 2, 3), predicateConstant(true))))
}
