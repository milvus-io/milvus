package translation

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	rd "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Register exact operand domains and native promotion without evaluator implementations.
func arithmeticDeclaration(name string, operator functionutils.OperatorType, left, right, result *semantics.Type) declarations.FunctionDeclaration {
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{left, right}, result), name,
		utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(operator), []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull})
	return functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", name), metadata)
}

// Build native arithmetic fixtures with ordered expression operands.
func arithmeticSource(op planpb.ArithOpType, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{Op: op, Left: left, Right: right}}}
}

// Build a native literal without supplying a Type on its expression carrier.
func arithmeticLiteral(value *semantics.Value) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: value.GetGenericValue()}}}
}

// Verify arithmetic operator identity, literal typing and ordered nested calls without folding.
func TestTranslateArithmetic(t *testing.T) {
	for _, test := range []struct {
		native   planpb.ArithOpType
		operator functionutils.OperatorType
	}{
		{planpb.ArithOpType_Add, functionutils.Add},
		{planpb.ArithOpType_Sub, functionutils.Subtract},
		{planpb.ArithOpType_Mul, functionutils.Multiply},
		{planpb.ArithOpType_Div, functionutils.Divide},
		{planpb.ArithOpType_Mod, functionutils.Modulus},
	} {
		for _, typ := range []*semantics.Type{semantics.Int64Type, semantics.Float64Type} {
			if test.operator == functionutils.Modulus && typ == semantics.Float64Type {
				continue
			}
			translator := referenceTranslator(t)
			declaration := arithmeticDeclaration("arithmetic", test.operator, typ, typ, typ)
			translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), nil)
			leftValue, rightValue := semantics.NewInteger(semantics.Int64Type, 8), semantics.NewInteger(semantics.Int64Type, 2)
			if typ == semantics.Float64Type {
				leftValue, rightValue = semantics.NewFloat(typ, 8), semantics.NewFloat(typ, 2)
			}
			left, right := arithmeticLiteral(leftValue), arithmeticLiteral(rightValue)
			source := arithmeticSource(test.native, arithmeticSource(test.native, left, right), right)
			result, err := translator.FromExpr(source, typ)
			require.NoError(t, err)
			call := result.(*expressions.CallExpression)
			require.True(t, call.Type().Equal(typ))
			inner := call.ChildAt(0).(*expressions.CallExpression)
			require.True(t, inner.ChildAt(0).(*expressions.LiteralExpression).Value().Equal(leftValue))
			require.True(t, inner.ChildAt(1).(*expressions.LiteralExpression).Value().Equal(rightValue))
			require.True(t, call.ChildAt(1).(*expressions.LiteralExpression).Value().Equal(rightValue))
			handle, err := translator.functions.ArithmeticFunction(test.operator, []*semantics.Type{typ, typ})
			require.NoError(t, err)
			require.True(t, handle.Equal(call.Handle()))
		}
	}
}

// Preserve a narrow reference while promoting arithmetic through an explicit overload or typed fallback.
func TestArithmeticPromotion(t *testing.T) {
	for _, literal := range []*semantics.Value{semantics.NewInteger(semantics.Int64Type, 256), semantics.NewFloat(semantics.Float64Type, 1.5)} {
		translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "narrow", DataType: schemapb.DataType_Int8, Nullable: true})
		column := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int8, Nullable: true}}}}
		source := arithmeticSource(planpb.ArithOpType_Sub, column, arithmeticLiteral(literal))
		expected := literal.Type().WithNullability(true)
		result, err := translator.FromExpr(source, expected)
		require.NoError(t, err)
		require.Equal(t, expressions.OpaqueKind, result.Kind())
		require.True(t, result.Type().Equal(expected))
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(source, exported))
		declaration := arithmeticDeclaration("promote", functionutils.Subtract, semantics.Int8Type, literal.Type(), literal.Type())
		translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), nil)
		result, err = translator.FromExpr(source, expected)
		require.NoError(t, err)
		require.Equal(t, expressions.CallKind, result.Kind())
		require.True(t, result.Type().Equal(expected))
		require.True(t, result.ChildAt(0).Type().Equal(semantics.Int8TypeNullable))
		require.True(t, result.ChildAt(1).Type().Equal(literal.Type()))
	}
}

// Keep typed integer bitwise regions opaque; unknown/shape-specific operators and ambiguous lookups remain errors.
func TestArithmeticFallbackBoundaries(t *testing.T) {
	translator := referenceTranslator(t)
	left := arithmeticLiteral(semantics.NewInteger(semantics.Int64Type, 8))
	right := arithmeticLiteral(semantics.NewInteger(semantics.Int64Type, 2))
	for _, op := range []planpb.ArithOpType{planpb.ArithOpType_BitAnd, planpb.ArithOpType_Shr} {
		result, err := translator.FromExpr(arithmeticSource(op, left, right), nil)
		require.NoError(t, err)
		require.Equal(t, expressions.OpaqueKind, result.Kind())
		require.True(t, result.Type().Equal(semantics.Int64Type))
	}
	for _, op := range []planpb.ArithOpType{planpb.ArithOpType(99), planpb.ArithOpType_ArrayLength} {
		result, err := translator.FromExpr(arithmeticSource(op, left, nil), nil)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
	floating := arithmeticLiteral(semantics.NewFloat(semantics.Float64Type, 1.5))
	if assertions.Enabled {
		require.Panics(t, func() { _, _ = translator.FromExpr(arithmeticSource(planpb.ArithOpType_Mod, left, floating), nil) })
	}
	declarations := []declarations.FunctionDeclaration{
		arithmeticDeclaration("one", functionutils.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type),
		arithmeticDeclaration("two", functionutils.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type),
	}
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(declarations), nil)
	result, err := translator.FromExpr(arithmeticSource(planpb.ArithOpType_Add, left, right), nil)
	require.Nil(t, result)
	var lookup *functioncontext.CatalogError
	require.ErrorAs(t, err, &lookup)
	require.Equal(t, functioncontext.AmbiguousLookup, lookup.Category())
	if assertions.Enabled {
		require.Panics(t, func() {
			_, _ = translator.FromExpr(arithmeticSource(planpb.ArithOpType_Add, left, right), semantics.Float64Type)
		})
	}
}

// Decode specialized inline operands in their promoted domain, preserving field-first arithmetic and comparison order.
func TestTranslateArithmeticComparison(t *testing.T) {
	for _, test := range []struct {
		native   planpb.ArithOpType
		operator functionutils.OperatorType
	}{
		{planpb.ArithOpType_Add, functionutils.Add},
		{planpb.ArithOpType_Sub, functionutils.Subtract},
		{planpb.ArithOpType_Div, functionutils.Divide},
	} {
		for _, fieldType := range []*semantics.Type{semantics.Int8Type, semantics.Int64Type, semantics.Float64Type} {
			typ := semantics.Int64Type
			operand, value := semantics.NewInteger(typ, 2), semantics.NewInteger(typ, 18)
			if _, floating := fieldType.FloatWidth(); floating {
				typ = semantics.Float64Type
				operand, value = semantics.NewFloat(typ, 1.00000001), semantics.NewFloat(typ, 1.00000002)
			}
			translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "field", DataType: fieldType.Kind(), Nullable: true})
			catalog := functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{
				arithmeticDeclaration("arithmetic", test.operator, fieldType, typ, typ),
				arithmeticDeclaration("comparison", functionutils.GreaterThan, typ, typ, semantics.BoolType),
			})
			translator.functions = functioncontext.NewFunctionContext(catalog, nil)
			node := &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: fieldType.Kind(), Nullable: true}, ArithOp: test.native, RightOperand: operand.GetGenericValue(), Op: planpb.OpType_GreaterThan, Value: value.GetGenericValue()}
			source := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: node}}
			result, err := translator.FromExpr(source, semantics.BoolTypeNullable)
			require.NoError(t, err)
			comparison := result.(*expressions.CallExpression)
			require.True(t, comparison.Type().Equal(semantics.BoolTypeNullable))
			arithmetic := comparison.ChildAt(0).(*expressions.CallExpression)
			require.True(t, arithmetic.Type().Equal(typ.WithNullability(true)))
			require.True(t, arithmetic.ChildAt(0).Type().Equal(fieldType.WithNullability(true)))
			require.True(t, arithmetic.ChildAt(1).(*expressions.LiteralExpression).Value().Equal(operand))
			require.True(t, comparison.ChildAt(1).(*expressions.LiteralExpression).Value().Equal(value))
			handle, err := translator.functions.ArithmeticFunction(test.operator, []*semantics.Type{fieldType.WithNullability(true), typ})
			require.NoError(t, err)
			require.True(t, handle.Equal(arithmetic.Handle()))
			handle, err = translator.functions.ComparisonFunction(functionutils.GreaterThan, typ.WithNullability(true), typ)
			require.NoError(t, err)
			require.True(t, handle.Equal(comparison.Handle()))
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(source, exported))
		}
	}
}

// Narrow both constants and keep the arithmetic result at single precision.
func TestFloat32ArithmeticComparison(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "f", DataType: schemapb.DataType_Float, Nullable: true})
	translator.functions = runtime.SharedFunctionContext()
	for _, tc := range []struct {
		op             planpb.ArithOpType
		name           functionutils.BuiltInFunctionName
		operand, bound float64
	}{
		{planpb.ArithOpType_Add, functionutils.BuiltInFloat32Add, 0, 16777217},
		{planpb.ArithOpType_Add, functionutils.BuiltInFloat32Add, 1, 16777216},
		{planpb.ArithOpType_Sub, functionutils.BuiltInFloat32Subtract, 16777217, math.Copysign(0, -1)},
		{planpb.ArithOpType_Mul, functionutils.BuiltInFloat32Multiply, 1.00000001, math.MaxFloat64},
		{planpb.ArithOpType_Div, functionutils.BuiltInFloat32Divide, 1.00000001, 1.00000002},
	} {
		t.Run(tc.op.String(), func(t *testing.T) {
			node := &planpb.BinaryArithOpEvalRangeExpr{
				ColumnInfo:                  &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Float, Nullable: true},
				ArithOp:                     tc.op,
				RightOperand:                semantics.NewFloat(semantics.Float64Type, tc.operand).GetGenericValue(),
				Op:                          planpb.OpType_Equal,
				Value:                       semantics.NewFloat(semantics.Float64Type, tc.bound).GetGenericValue(),
				OperandTemplateVariableName: "operand", ValueTemplateVariableName: "bound",
			}
			source := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: node}}
			before := proto.Clone(source)
			result, err := translator.FromExpr(source, semantics.BoolTypeNullable)
			require.NoError(t, err)
			comparison := result.(*expressions.CallExpression)
			require.True(t, comparison.Type().Equal(semantics.BoolTypeNullable))
			arithmetic := comparison.ChildAt(0).(*expressions.CallExpression)
			require.True(t, arithmetic.Type().Equal(semantics.Float32TypeNullable))
			handle, err := translator.functions.LookupBuiltInFunction(tc.name, []*semantics.Type{semantics.Float32TypeNullable, semantics.Float32Type})
			require.NoError(t, err)
			require.True(t, handle.Equal(arithmetic.Handle()))
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(before, source))
			want := before.(*planpb.Expr).GetBinaryArithOpEvalRangeExpr()
			want.RightOperand = semantics.NewFloat(semantics.Float32Type, float64(float32(tc.operand))).GetGenericValue()
			want.Value = semantics.NewFloat(semantics.Float32Type, float64(float32(tc.bound))).GetGenericValue()
			require.True(t, proto.Equal(before, exported))
			require.Equal(t, math.Float64bits(want.Value.GetFloatVal()), math.Float64bits(exported.GetBinaryArithOpEvalRangeExpr().Value.GetFloatVal()))
			again, err := translator.FromExpr(exported, nil)
			require.NoError(t, err)
			require.True(t, result.Equal(again))
		})
	}
}

// Preserve native errors and lookup gaps, but report ambiguous bindings and malformed literals.
func TestFloat32ArithmeticFallback(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "f", DataType: schemapb.DataType_Float})
	translator.functions = runtime.SharedFunctionContext()
	node := &planpb.BinaryArithOpEvalRangeExpr{
		ColumnInfo:   &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Float},
		ArithOp:      planpb.ArithOpType_Div,
		RightOperand: semantics.NewFloat(semantics.Float64Type, math.SmallestNonzeroFloat64).GetGenericValue(),
		Op:           planpb.OpType_GreaterThan,
		Value:        semantics.NewFloat(semantics.Float64Type, 1).GetGenericValue(),
	}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: node}}
	checkOpaque := func() {
		t.Helper()
		result, err := translator.FromExpr(source, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.OpaqueKind, result.Kind())
		require.True(t, result.Type().Equal(semantics.BoolType))
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.Same(t, source, exported)
	}
	checkOpaque() // The divisor underflows to zero.
	node.RightOperand = semantics.NewFloat(semantics.Float64Type, 2).GetGenericValue()
	for _, entries := range [][]declarations.FunctionDeclaration{rd.ScalarArithmeticDeclarations(), rd.ScalarComparisonDeclarations()} {
		translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(entries), nil)
		checkOpaque()
	}

	entries := rd.ScalarArithmeticDeclarations()
	for _, entry := range entries {
		if name, _ := entry.BuiltInName.Get(); name == functionutils.BuiltInFloat32Divide {
			entry.Name = functionutils.NewFunctionName("test", "duplicate")
			entries = append(entries, entry)
			break
		}
	}
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(entries), nil)
	_, err := translator.FromExpr(source, nil)
	var lookup *functioncontext.CatalogError
	require.ErrorAs(t, err, &lookup)
	require.Equal(t, functioncontext.AmbiguousLookup, lookup.Category())

	translator.functions = runtime.SharedFunctionContext()
	node.RightOperand = semantics.NewInteger(semantics.Int64Type, 2).GetGenericValue()
	_, err = translator.FromExpr(source, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

// A missing path can yield NULL even when the JSON column is not nullable.
func TestJSONArithmeticComparison(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "doc", DataType: schemapb.DataType_JSON})
	translator.functions = runtime.SharedFunctionContext()
	node := &planpb.BinaryArithOpEvalRangeExpr{
		ColumnInfo:   &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_JSON, NestedPath: []string{"x"}},
		ArithOp:      planpb.ArithOpType_Add,
		RightOperand: semantics.NewInteger(semantics.Int64Type, 1).GetGenericValue(),
		Op:           planpb.OpType_GreaterThan,
		Value:        semantics.NewInteger(semantics.Int64Type, 3).GetGenericValue(),
	}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: node}}
	before := proto.Clone(source)
	result, err := translator.FromExpr(source, nil)
	require.NoError(t, err)
	require.Equal(t, expressions.OpaqueKind, result.Kind())
	require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
	exported, err := result.ToExpr()
	require.NoError(t, err)
	require.Same(t, source, exported)
	require.True(t, proto.Equal(before, exported))
}

// Missing either overload preserves the entire predicate; ambiguity and failed literal construction expose no partial call.
func TestArithmeticComparisonFallback(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	node := &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, ArithOp: planpb.ArithOpType_Add, RightOperand: semantics.NewInteger(semantics.Int64Type, 1).GetGenericValue(), Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue()}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: node}}
	arithmetic := arithmeticDeclaration("add", functionutils.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type)
	comparison := arithmeticDeclaration("gt", functionutils.GreaterThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType)
	for _, entries := range [][]declarations.FunctionDeclaration{{comparison}, {arithmetic}} {
		translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(entries), nil)
		result, err := translator.FromExpr(source, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.OpaqueKind, result.Kind())
		require.True(t, result.Type().Equal(semantics.BoolType))
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(source, exported))
	}
	duplicate := arithmeticDeclaration("other_gt", functionutils.GreaterThan, semantics.Int64Type, semantics.Int64Type, semantics.BoolType)
	translator.functions = functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{arithmetic, comparison, duplicate}), nil)
	result, err := translator.FromExpr(source, nil)
	require.Nil(t, result)
	var lookup *functioncontext.CatalogError
	require.ErrorAs(t, err, &lookup)
	require.Equal(t, functioncontext.AmbiguousLookup, lookup.Category())
	node.Value = &planpb.GenericValue{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{1}}}
	result, err = translator.FromExpr(source, nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

// ArrayLength's specialized predicate has no right operand and is preserved only for an admitted plain-array scope.
func TestArrayLengthComparisonFallback(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true})
	node := &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}, ArithOp: planpb.ArithOpType_ArrayLength, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 0).GetGenericValue()}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: node}}
	result, err := translator.FromExpr(source, semantics.BoolTypeNullable)
	require.NoError(t, err)
	require.Equal(t, expressions.OpaqueKind, result.Kind())
	require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
	exported, err := result.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(source, exported))
	for _, nullable := range []bool{false, true} {
		translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: nullable})
		node.ColumnInfo.Nullable = nullable
		node.ColumnInfo.NestedPath = []string{"0"}
		result, err = translator.FromExpr(source, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.OpaqueKind, result.Kind())
		require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
		exported, err = result.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(source, exported))
	}
}
