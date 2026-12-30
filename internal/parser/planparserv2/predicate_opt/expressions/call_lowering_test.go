package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Binds native-compatible calls without installing evaluators or relying on display names.
func loweringCall(t *testing.T, operator functionutils.OperatorType, builtin functionutils.BuiltInFunctionName, result *semantics.Type, arguments ...Expression) *CallExpression {
	t.Helper()
	types := make([]*semantics.Type, len(arguments))
	policies := make([]functionutils.NullPolicy, len(arguments))
	for i, argument := range arguments {
		types[i] = argument.Type().WithNullability(false)
		policies[i] = functionutils.PropagateNull
	}
	op := utils.Optional[functionutils.OperatorType]{}
	if operator != 0 {
		op = utils.Some(operator)
	}
	name := utils.Optional[functionutils.BuiltInFunctionName]{}
	if builtin != "" {
		name = utils.Some(builtin)
	}
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature(types, result), "diagnostic", name, op, policies)
	functionName := functionutils.NewFunctionName("test", "unrelated")
	ctx := context.NewFunctionContext(context.NewFunctionCatalog([]declarations.FunctionDeclaration{functions.DeclarationFromMetadata(functionName, metadata)}), nil)
	handle, err := ctx.LookupFunction(functionName, types)
	require.NoError(t, err)
	call, err := NewCallExpression(ctx, handle, arguments)
	require.NoError(t, err)
	return call
}

// Verify operator arithmetic with optional built-in names preserve direction, specialization and rewritten inline values.
func TestArithmeticCallExport(t *testing.T) {
	field := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}, semantics.Int64TypeNullable, "field")
	value := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	for _, test := range []struct {
		operator functionutils.OperatorType
		builtin  functionutils.BuiltInFunctionName
		native   planpb.ArithOpType
	}{
		{functionutils.Add, functionutils.BuiltInInt64Add, planpb.ArithOpType_Add},
		{functionutils.Subtract, functionutils.BuiltInInt64Subtract, planpb.ArithOpType_Sub},
		{functionutils.Multiply, functionutils.BuiltInInt64Multiply, planpb.ArithOpType_Mul},
		{functionutils.Divide, functionutils.BuiltInInt64Divide, planpb.ArithOpType_Div},
		{functionutils.Modulus, functionutils.BuiltInInt64Modulus, planpb.ArithOpType_Mod},
	} {
		for _, builtin := range []functionutils.BuiltInFunctionName{"", test.builtin} {
			arithmetic := loweringCall(t, test.operator, builtin, semantics.Int64Type, field, value)
			native, err := arithmetic.ToExpr()
			require.NoError(t, err)
			require.Equal(t, test.native, native.GetBinaryArithExpr().Op)
			require.Equal(t, int64(100), native.GetBinaryArithExpr().Left.GetColumnExpr().Info.FieldId)
			require.Equal(t, int64(2), native.GetBinaryArithExpr().Right.GetValueExpr().Value.GetInt64Val())
			require.True(t, arithmetic.Type().Nullable())
			comparison := loweringCall(t, functionutils.LessThan, "", semantics.BoolType, value, arithmetic)
			native, err = comparison.ToExpr()
			require.NoError(t, err)
			require.Equal(t, planpb.OpType_GreaterThan, native.GetBinaryArithOpEvalRangeExpr().Op)
			require.Equal(t, test.native, native.GetBinaryArithOpEvalRangeExpr().ArithOp)
			updated := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 3))
			changed, err := arithmetic.WithChildren([]Expression{field, updated})
			require.NoError(t, err)
			comparison = loweringCall(t, functionutils.Equal, "", semantics.BoolType, changed, value)
			native, err = comparison.ToExpr()
			require.NoError(t, err)
			require.Equal(t, int64(3), native.GetBinaryArithOpEvalRangeExpr().RightOperand.GetInt64Val())
			original := proto.Clone(native)
			native = proto.Clone(native).(*planpb.Expr)
			native.GetBinaryArithOpEvalRangeExpr().RightOperand.Reset()
			native.GetBinaryArithOpEvalRangeExpr().ColumnInfo.Reset()
			native, err = comparison.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(original, native))
		}
	}
	// Mixed arithmetic promotes the inline operand without changing its semantic integer Value.
	realField := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Double}, semantics.Float64Type, "real")
	arithmetic := loweringCall(t, functionutils.Subtract, "", semantics.Float64Type, realField, value)
	realValue := NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, 1.5))
	comparison := loweringCall(t, functionutils.Equal, "", semantics.BoolType, arithmetic, realValue)
	native, err := comparison.ToExpr()
	require.NoError(t, err)
	require.Equal(t, float64(2), native.GetBinaryArithOpEvalRangeExpr().RightOperand.GetFloatVal())
	require.Equal(t, int64(2), value.Value().Integer())
}

// Promoted floating-point arithmetic cannot execute at integer column width.
func TestIntegerArithmeticPromotionRefusal(t *testing.T) {
	field := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, semantics.Int64Type, "field")
	operand := NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, 1.1))
	bound := NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, 2.1))
	arithmetic := loweringCall(t, functionutils.Add, "", semantics.Float64Type, field, operand)
	native, err := loweringCall(t, functionutils.Equal, "", semantics.BoolType, arithmetic, bound).ToExpr()
	require.Nil(t, native)
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, UnsupportedExpression, failure.Category())
}

// Only dedicated calls retain single precision in a native field comparison.
func TestFloat32ArithmeticComparisonExport(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Float, Nullable: true}
	field := NewReferenceExpression(column, semantics.Float32TypeNullable, "f")
	operand := NewTemplateLiteralExpression(semantics.NewFloat(semantics.Float32Type, 2), "operand")
	bound := NewTemplateLiteralExpression(semantics.NewFloat(semantics.Float32Type, 16777216), "bound")
	args := []*semantics.Type{field.Type(), operand.Type()}
	for _, tc := range []struct {
		name     functionutils.BuiltInFunctionName
		operator functionutils.OperatorType
		op       planpb.ArithOpType
	}{
		{functionutils.BuiltInFloat32Add, functionutils.Add, planpb.ArithOpType_Add},
		{functionutils.BuiltInFloat32Subtract, functionutils.Subtract, planpb.ArithOpType_Sub},
		{functionutils.BuiltInFloat32Multiply, functionutils.Multiply, planpb.ArithOpType_Mul},
		{functionutils.BuiltInFloat32Divide, functionutils.Divide, planpb.ArithOpType_Div},
	} {
		t.Run(string(tc.name), func(t *testing.T) {
			handle, err := ctx.LookupBuiltInFunction(tc.name, args)
			require.NoError(t, err)
			call, err := NewCallExpression(ctx, handle, []Expression{field, operand})
			require.NoError(t, err)
			require.True(t, call.Type().Equal(semantics.Float32TypeNullable))
			comparison := loweringCall(t, functionutils.GreaterThan, "", semantics.BoolType, call, bound)
			native, err := comparison.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(&planpb.BinaryArithOpEvalRangeExpr{
				ColumnInfo: column, ArithOp: tc.op, RightOperand: operand.Value().GetGenericValue(),
				Op: planpb.OpType_GreaterThan, Value: bound.Value().GetGenericValue(),
				OperandTemplateVariableName: "operand", ValueTemplateVariableName: "bound",
			}, native.GetBinaryArithOpEvalRangeExpr()))

			promoted, err := ctx.ArithmeticFunction(tc.operator, args)
			require.NoError(t, err)
			require.True(t, promoted.Signature().ResultType().Equal(semantics.Float64Type))
			generic, err := NewCallExpression(ctx, promoted, []Expression{field, operand})
			require.NoError(t, err)
			double := NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, 16777217))
			_, err = loweringCall(t, functionutils.Equal, "", semantics.BoolType, generic, double).ToExpr()
			var failure *ExpressionError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, UnsupportedExpression, failure.Category())
		})
	}
}

// Reject invalid divisors and shapes that would change operand order or precision.
func TestFloat32ArithmeticExportRefusals(t *testing.T) {
	field := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Float}, semantics.Float32Type, "f")
	value := NewLiteralExpression(semantics.NewFloat(semantics.Float32Type, 2))
	zero := NewLiteralExpression(semantics.NewFloat(semantics.Float32Type, 0))
	for _, call := range []*CallExpression{
		loweringCall(t, 0, functionutils.BuiltInFloat32Divide, semantics.Float32Type, field, zero),
		loweringCall(t, 0, functionutils.BuiltInFloat32Subtract, semantics.Float32Type, value, field),
		loweringCall(t, 0, functionutils.BuiltInFloat32Add, semantics.Float32Type, field, NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, 2))),
	} {
		_, err := loweringCall(t, functionutils.Equal, "", semantics.BoolType, call, value).ToExpr()
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, UnsupportedExpression, failure.Category())
	}
}

// Distinguish scalar carrier construction from unsupported specialized predicate shapes.
func TestArithmeticExportRefusals(t *testing.T) {
	field := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, semantics.Int64Type, "field")
	value := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 2))
	zero := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 0))
	reversed := loweringCall(t, functionutils.Subtract, "", semantics.Int64Type, value, field)
	native, err := reversed.ToExpr()
	require.NoError(t, err)
	require.NotNil(t, native.GetBinaryArithExpr().Left.GetValueExpr())
	nested := loweringCall(t, functionutils.Add, "", semantics.Int64Type, reversed, value)
	for _, call := range []*CallExpression{
		loweringCall(t, 0, functionutils.BuiltInInt64Add, semantics.Int64Type, field, value),
		loweringCall(t, functionutils.Divide, "", semantics.Int64Type, field, zero),
		loweringCall(t, functionutils.Negate, "", semantics.Int64Type, field),
		loweringCall(t, functionutils.Equal, "", semantics.BoolType, reversed, value),
		loweringCall(t, functionutils.Equal, "", semantics.BoolType, nested, value),
		loweringCall(t, functionutils.Equal, "", semantics.BoolType, loweringCall(t, functionutils.Add, "", semantics.Int64Type, field, field), value),
	} {
		native, err := call.ToExpr()
		require.Nil(t, native)
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, UnsupportedExpression, failure.Category())
	}
	// Commutative arithmetic may put the field first only in the specialized native encoding.
	addition := loweringCall(t, functionutils.Add, "", semantics.Int64Type, value, field)
	comparison := loweringCall(t, functionutils.Equal, "", semantics.BoolType, addition, value)
	native, err = comparison.ToExpr()
	require.NoError(t, err)
	require.Equal(t, int64(100), native.GetBinaryArithOpEvalRangeExpr().ColumnInfo.FieldId)
	require.Same(t, value, addition.ChildAt(0))
}

// Preserve dedicated built-in carriers, candidate duplicates and array-length's absent operand.
func TestDedicatedBuiltInExport(t *testing.T) {
	arrayType := semantics.NewArrayType(semantics.Int64Type, true)
	field := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}, arrayType, "array")
	value := semantics.NewInteger(semantics.Int64Type, 2)
	literal := NewLiteralExpression(value)
	candidates := NewLiteralExpression(semantics.NewArray(arrayType.WithNullability(false), []*semantics.Value{value, semantics.NewInteger(semantics.Int64Type, 1), value}))
	for _, test := range []struct {
		name      functionutils.BuiltInFunctionName
		op        planpb.JSONContainsExpr_JSONOp
		candidate Expression
		count     int
	}{
		{functionutils.BuiltInArrayContains, planpb.JSONContainsExpr_Contains, literal, 1},
		{functionutils.BuiltInArrayContainsAny, planpb.JSONContainsExpr_ContainsAny, candidates, 3},
		{functionutils.BuiltInArrayContainsAll, planpb.JSONContainsExpr_ContainsAll, candidates, 3},
	} {
		for _, templateName := range []string{"", "ids"} {
			candidate := test.candidate
			if templateName != "" {
				candidate = NewTemplateLiteralExpression(test.candidate.(*LiteralExpression).Value(), templateName)
			}
			call := loweringCall(t, 0, test.name, semantics.BoolType, field, candidate)
			native, err := call.ToExpr()
			require.NoError(t, err)
			node := native.GetJsonContainsExpr()
			require.Equal(t, test.op, node.Op)
			require.Equal(t, templateName, node.TemplateVariableName)
			require.Len(t, node.Elements, test.count)
			require.Equal(t, int64(2), node.Elements[0].GetInt64Val())
			if test.count == 3 {
				require.Equal(t, int64(1), node.Elements[1].GetInt64Val())
				require.Equal(t, int64(2), node.Elements[2].GetInt64Val())
			}
			original := proto.Clone(native)
			proto.Clone(native).(*planpb.Expr).GetJsonContainsExpr().Elements[0].Reset()
			native, err = call.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(original, native))
		}
	}
	length := loweringCall(t, 0, functionutils.BuiltInArrayLength, semantics.Int64Type, field)
	native, err := length.ToExpr()
	require.NoError(t, err)
	require.Equal(t, planpb.ArithOpType_ArrayLength, native.GetBinaryArithExpr().Op)
	require.Nil(t, native.GetBinaryArithExpr().Right)
	comparison := loweringCall(t, functionutils.GreaterThan, "", semantics.BoolType, length, literal)
	native, err = comparison.ToExpr()
	require.NoError(t, err)
	require.Equal(t, planpb.ArithOpType_ArrayLength, native.GetBinaryArithOpEvalRangeExpr().ArithOp)
	require.Nil(t, native.GetBinaryArithOpEvalRangeExpr().RightOperand)
}
