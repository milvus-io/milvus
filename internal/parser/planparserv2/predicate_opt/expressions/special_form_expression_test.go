package expressions

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Verify IN typing, owned operands, checked rebuilding and native duplicate preservation.
func TestSpecialFormIn(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}
	target := NewReferenceExpression(column, semantics.Int64TypeNullable, "age")
	candidate := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 18))
	args := []Expression{target, candidate, candidate}
	expression := NewSpecialFormExpression(In, args)
	require.Equal(t, In, expression.Form())
	require.Equal(t, SpecialFormKind, expression.Kind())
	require.True(t, expression.Type().Equal(semantics.BoolTypeNullable))
	require.Equal(t, 3, expression.ChildCount())
	args[0] = candidate
	expression.Children()[0] = candidate
	require.Same(t, target, expression.ChildAt(0))
	same, err := expression.WithChildren(expression.Children())
	require.NoError(t, err)
	require.Same(t, expression, same)
	equal := NewSpecialFormExpression(In, expression.Children())
	require.True(t, expression.Equal(equal))
	shortened, err := expression.WithChildren([]Expression{target, candidate})
	require.NoError(t, err)
	require.False(t, expression.Equal(shortened))
	native, err := expression.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(column, native.GetTermExpr().ColumnInfo))
	require.Len(t, native.GetTermExpr().Values, 2)
	require.Equal(t, int64(18), native.GetTermExpr().Values[0].GetInt64Val())
	require.Same(t, candidate.Value().GetGenericValue(), native.GetTermExpr().Values[0])
	require.Same(t, native.GetTermExpr().Values[0], native.GetTermExpr().Values[1])
	native = proto.Clone(native).(*planpb.Expr)
	native.GetTermExpr().ColumnInfo.FieldId = 999
	native.GetTermExpr().Values[0].Val = nil
	again, err := expression.ToExpr()
	require.NoError(t, err)
	require.Equal(t, int64(100), again.GetTermExpr().ColumnInfo.FieldId)
	require.Equal(t, int64(18), again.GetTermExpr().Values[0].GetInt64Val())
	require.Contains(t, expression.String(), "IN")
	// Changing only outer nullability is admitted for domains but cannot change the result Type on rebuilding.
	_, err = expression.WithChildren([]Expression{candidate, candidate})
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, IncompatibleChildren, failure.Category())
}

// Scalar placeholders do not identify a list binding, even when their names coincide.
func TestInTemplateExport(t *testing.T) {
	field := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, semantics.Int64Type, "age")
	value := semantics.NewInteger(semantics.Int64Type, 18)
	plain := NewLiteralExpression(value)
	x := NewTemplateLiteralExpression(value, "x")
	y := NewTemplateLiteralExpression(value, "y")
	path := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"age"}}, semantics.JSONNumericDomain, "age")
	fraction := NewTemplateLiteralExpression(semantics.NewFloat(semantics.Float64Type, 18.5), "y")

	for name, args := range map[string][]Expression{
		"plain first":    {field, plain, x},
		"named first":    {field, x, plain},
		"distinct names": {field, x, y},
		"same scalar":    {field, x, x},
	} {
		t.Run(name, func(t *testing.T) {
			native, err := NewSpecialFormExpression(In, args).ToExpr()
			require.NoError(t, err)
			require.Empty(t, native.GetTermExpr().GetTemplateVariableName())
			require.False(t, native.GetIsTemplate())
			require.Len(t, native.GetTermExpr().GetValues(), 2)
		})
	}

	bound := NewBoundInExpression([]Expression{field, x, x}, "x")
	rebuilt, err := bound.WithChildren([]Expression{field, x})
	require.NoError(t, err)
	native, err := rebuilt.ToExpr()
	require.NoError(t, err)
	require.Empty(t, native.GetTermExpr().GetTemplateVariableName())
	require.False(t, native.GetIsTemplate())

	union := NewBoundInExpression([]Expression{path, y, fraction}, "y")
	split, err := union.ToExpr()
	require.NoError(t, err)
	for _, part := range []*planpb.Expr{split.GetBinaryExpr().GetLeft(), split.GetBinaryExpr().GetRight()} {
		require.Len(t, part.GetTermExpr().GetValues(), 1)
		require.Empty(t, part.GetTermExpr().GetTemplateVariableName())
		require.False(t, part.GetIsTemplate())
	}
}

// Verify NULL testing accepts any semantic Type while native export distinguishes columns from paths and constants.
func TestSpecialFormIsNull(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, Nullable: true}
	target := NewReferenceExpression(column, semantics.Int64TypeNullable, "age")
	expression := NewSpecialFormExpression(IsNull, []Expression{target})
	require.Same(t, semantics.BoolType, expression.Type())
	native, err := expression.ToExpr()
	require.NoError(t, err)
	require.Equal(t, planpb.NullExpr_IsNull, native.GetNullExpr().Op)
	require.True(t, proto.Equal(column, native.GetNullExpr().ColumnInfo))
	literal := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	constantTest, err := expression.WithChildren([]Expression{literal})
	require.NoError(t, err)
	require.False(t, expression.Equal(constantTest))
	path := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_JSON, NestedPath: []string{"x"}}, semantics.Int64TypeNullable, "x")
	pathTest := NewSpecialFormExpression(IsNull, []Expression{path})
	emptyIn := NewSpecialFormExpression(In, []Expression{target})
	nonliteralIn := NewSpecialFormExpression(In, []Expression{target, target})
	for _, unsupported := range []Expression{constantTest, pathTest, emptyIn, nonliteralIn} {
		native, err := unsupported.ToExpr()
		require.Nil(t, native)
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, UnsupportedExpression, failure.Category())
	}
}

// Verify arity and exact nested domains are enforced without narrowing or coercion.
func TestSpecialFormTyping(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("debug assertions only")
	}
	integer := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	narrower := NewLiteralExpression(semantics.NewInteger(semantics.Int32Type, 1))
	array := NewLiteralExpression(semantics.NewArray(semantics.NewArrayType(semantics.Int64Type, false), nil))
	nullableElements := NewLiteralExpression(semantics.NewArray(semantics.NewArrayType(semantics.Int64TypeNullable, false), nil))
	for _, test := range []struct {
		form SpecialForm
		args []Expression
	}{
		{0, []Expression{integer}},
		{In, []Expression{nil}},
		{In, nil},
		{IsNull, nil},
		{IsNull, []Expression{integer, integer}},
		{In, []Expression{integer, narrower}},
		{In, []Expression{array, nullableElements}},
	} {
		require.Panics(t, func() { NewSpecialFormExpression(test.form, test.args) })
	}
}

// Sort only native IN predicate values, retaining duplicates, signed zeros and semantic candidate order.
func TestInPredicateExportOrdering(t *testing.T) {
	textType := semantics.NewVarCharType(nil, false)
	for _, values := range [][]*semantics.Value{
		{semantics.NewInteger(semantics.Int64Type, 21), semantics.NewInteger(semantics.Int64Type, 18), semantics.NewInteger(semantics.Int64Type, 21)},
		{semantics.NewBool(semantics.BoolType, true), semantics.NewBool(semantics.BoolType, false), semantics.NewBool(semantics.BoolType, true)},
		{semantics.NewVarChar(textType, "z"), semantics.NewVarChar(textType, "a"), semantics.NewVarChar(textType, "z")},
		{semantics.NewFloat(semantics.Float64Type, 1), semantics.NewFloat(semantics.Float64Type, math.Copysign(0, -1)), semantics.NewFloat(semantics.Float64Type, 0)},
	} {
		typ := values[0].Type()
		target := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: typ.Kind()}, typ, "field")
		args := []Expression{target}
		for _, value := range values {
			literal := NewLiteralExpression(value)
			args = append(args, literal)
		}
		expression := NewSpecialFormExpression(In, args)
		native, err := expression.ToExpr()
		require.NoError(t, err)
		order := []int{1, 0, 2}
		if typ.Kind() == schemapb.DataType_Double {
			order = []int{1, 2, 0}
		}
		require.Len(t, native.GetTermExpr().Values, len(values))
		for i, index := range order {
			require.True(t, proto.Equal(values[index].GetGenericValue(), native.GetTermExpr().Values[i]))
			require.Same(t, args[i+1], expression.ChildAt(i+1))
		}
		if typ.Kind() == schemapb.DataType_Double {
			require.True(t, math.Signbit(native.GetTermExpr().Values[0].GetFloatVal()))
			require.False(t, math.Signbit(native.GetTermExpr().Values[1].GetFloatVal()))
		}
		original := proto.Clone(native)
		native = proto.Clone(native).(*planpb.Expr)
		native.GetTermExpr().Values[0].Reset()
		native.GetTermExpr().ColumnInfo.Reset()
		again, err := expression.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(original, again))
	}
	// IN export retains its separate NaN restriction.
	target := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Double}, semantics.Float64Type, "field")
	nan := NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, math.NaN()))
	expression := NewSpecialFormExpression(In, []Expression{target, nan})
	native, err := expression.ToExpr()
	require.Nil(t, native)
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, UnsupportedExpression, failure.Category())
}
