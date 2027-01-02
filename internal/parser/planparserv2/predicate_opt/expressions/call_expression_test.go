package expressions

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Builds a comparison with strict NULL propagation and no evaluator, independent of native lowering.
func callTestCatalog() *context.FunctionCatalog {
	metadata := functions.NewFunctionMetadata(
		functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType),
		"equal", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(functionutils.Equal),
		[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull},
	)
	declaration := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "equal"), metadata)
	return context.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration})
}

// Verify effective typing, operand ownership, identity and successful rebuilding without an evaluator or carrier.
func TestCallExpression(t *testing.T) {
	catalog := callTestCatalog()
	ctx := context.NewFunctionContext(catalog, nil)
	handle, err := ctx.ComparisonFunction(functionutils.Equal, semantics.Int64TypeNullable, semantics.Int64Type)
	require.NoError(t, err)
	left := NewLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 18))
	right := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 21))
	args := []Expression{left, right}
	call, err := NewCallExpression(ctx, handle, args)
	require.NoError(t, err)
	require.Same(t, ctx, call.Context())
	require.Same(t, handle, call.Handle())
	require.Equal(t, CallKind, call.Kind())
	require.True(t, call.Type().Equal(semantics.BoolTypeNullable))
	require.False(t, handle.Signature().ResultType().Nullable())
	args[0] = right
	call.Children()[0] = right
	require.Same(t, left, call.ChildAt(0))
	require.Equal(t, 2, call.ChildCount())
	unchanged, err := call.WithChildren(call.Children())
	require.NoError(t, err)
	require.Same(t, call, unchanged)
	same, err := NewCallExpression(ctx, handle, call.Children())
	require.NoError(t, err)
	require.True(t, call.Equal(same))
	otherContext, err := NewCallExpression(context.NewFunctionContext(catalog, nil), handle, call.Children())
	require.NoError(t, err)
	require.False(t, call.Equal(otherContext))
	replaced, err := call.WithChildren([]Expression{left, left})
	require.NoError(t, err)
	require.True(t, replaced.Type().Equal(call.Type()))
	require.Same(t, handle, replaced.(*CallExpression).Handle())
	require.False(t, call.Equal(replaced))
	require.Same(t, right, call.ChildAt(1))
	require.Contains(t, call.String(), "test.equal")
	exported, err := call.ToExpr()
	require.Nil(t, exported)
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, UnsupportedExpression, failure.Category())
}

// Verify ownership and binding errors survive, and replacements cannot change arity or effective result Type.
func TestCallBindingFailures(t *testing.T) {
	ctx := context.NewFunctionContext(callTestCatalog(), nil)
	handle, err := ctx.ComparisonFunction(functionutils.Equal, semantics.Int64Type, semantics.Int64Type)
	require.NoError(t, err)
	integer := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	nullable := NewLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 1))
	boolean := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	call, err := NewCallExpression(ctx, handle, []Expression{integer, integer})
	require.NoError(t, err)
	for _, args := range [][]Expression{{integer}, {nullable, integer}} {
		replacement, err := call.WithChildren(args)
		require.Nil(t, replacement)
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, IncompatibleChildren, failure.Category())
	}
	_, err = call.WithChildren([]Expression{boolean, integer})
	var binding *functions.FunctionBindingError
	require.ErrorAs(t, err, &binding)
	require.True(t, binding.Unsupported())
	_, err = NewCallExpression(ctx, handle, nil)
	require.ErrorAs(t, err, &binding)
	foreign := context.NewFunctionContext(callTestCatalog(), nil)
	_, err = NewCallExpression(foreign, handle, call.Children())
	var ownership *context.CatalogError
	require.ErrorAs(t, err, &ownership)
	require.Equal(t, context.IncompatibleHandle, ownership.Category())
}

// Exercise every comparison direction with and without an accompanying built-in name without an evaluator.
func TestComparisonCallExport(t *testing.T) {
	for _, test := range []struct {
		operator         functionutils.OperatorType
		builtin          functionutils.BuiltInFunctionName
		native, reversed planpb.OpType
	}{
		{functionutils.Equal, functionutils.BuiltInInt64Equal, planpb.OpType_Equal, planpb.OpType_Equal},
		{functionutils.NotEqual, functionutils.BuiltInInt64NotEqual, planpb.OpType_NotEqual, planpb.OpType_NotEqual},
		{functionutils.LessThan, functionutils.BuiltInInt64LessThan, planpb.OpType_LessThan, planpb.OpType_GreaterThan},
		{functionutils.LessThanOrEqual, functionutils.BuiltInInt64LessThanOrEqual, planpb.OpType_LessEqual, planpb.OpType_GreaterEqual},
		{functionutils.GreaterThan, functionutils.BuiltInInt64GreaterThan, planpb.OpType_GreaterThan, planpb.OpType_LessThan},
		{functionutils.GreaterThanOrEqual, functionutils.BuiltInInt64GreaterThanOrEqual, planpb.OpType_GreaterEqual, planpb.OpType_LessEqual},
	} {
		t.Run(test.native.String(), func(t *testing.T) {
			for _, hasBuiltIn := range []bool{false, true} {
				operator := utils.Some(test.operator)
				builtin := utils.Optional[functionutils.BuiltInFunctionName]{}
				if hasBuiltIn {
					builtin = utils.Some(test.builtin)
				}
				left := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}, semantics.Int64TypeNullable, "age")
				right := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64}, semantics.Int64Type, "limit")
				literal := NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64Type, 18), "threshold")
				call := exportTestCall(t, operator, builtin, left, literal)
				native, err := call.ToExpr()
				require.NoError(t, err)
				require.Equal(t, test.native, native.GetUnaryRangeExpr().Op)
				require.Equal(t, "threshold", native.GetUnaryRangeExpr().TemplateVariableName)
				require.Equal(t, int64(18), native.GetUnaryRangeExpr().Value.GetInt64Val())
				require.True(t, native.GetUnaryRangeExpr().ColumnInfo.Nullable)
				require.Same(t, left, call.ChildAt(0))
				reversed := exportTestCall(t, operator, builtin, literal, left)
				native, err = reversed.ToExpr()
				require.NoError(t, err)
				require.Equal(t, test.reversed, native.GetUnaryRangeExpr().Op)
				require.Equal(t, "threshold", native.GetUnaryRangeExpr().TemplateVariableName)
				require.Same(t, literal, reversed.ChildAt(0))
				replacement, err := call.WithChildren([]Expression{left, right})
				require.NoError(t, err)
				native, err = replacement.ToExpr()
				require.NoError(t, err)
				require.Equal(t, test.native, native.GetCompareExpr().Op)
				require.Equal(t, int64(101), native.GetCompareExpr().RightColumnInfo.FieldId)
				updated := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 21))
				replacement, err = call.WithChildren([]Expression{left, updated})
				require.NoError(t, err)
				native, err = replacement.ToExpr()
				require.NoError(t, err)
				require.Equal(t, int64(21), native.GetUnaryRangeExpr().Value.GetInt64Val())
				require.Empty(t, native.GetUnaryRangeExpr().TemplateVariableName)
				native = proto.Clone(native).(*planpb.Expr)
				native.GetUnaryRangeExpr().ColumnInfo.Reset()
				native.GetUnaryRangeExpr().Value.Reset()
				native, err = replacement.ToExpr()
				require.NoError(t, err)
				require.Equal(t, int64(100), native.GetUnaryRangeExpr().ColumnInfo.FieldId)
				require.Equal(t, int64(21), native.GetUnaryRangeExpr().Value.GetInt64Val())
				require.Empty(t, native.GetUnaryRangeExpr().TemplateVariableName)
			}
		})
	}
}

// Build native-compatible metadata with deliberately unrelated names to exercise identity-based dispatch.
func exportTestCall(t *testing.T, operator utils.Optional[functionutils.OperatorType], builtin utils.Optional[functionutils.BuiltInFunctionName], left, right Expression) *CallExpression {
	t.Helper()
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{left.Type().WithNullability(false), right.Type().WithNullability(false)}, semantics.BoolType), "not a native name", builtin, operator, []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull})
	name := functionutils.NewFunctionName("test", "unrelated")
	ctx := context.NewFunctionContext(context.NewFunctionCatalog([]declarations.FunctionDeclaration{functions.DeclarationFromMetadata(name, metadata)}), nil)
	handle, err := ctx.LookupFunction(name, []*semantics.Type{left.Type(), right.Type()})
	require.NoError(t, err)
	call, err := NewCallExpression(ctx, handle, []Expression{left, right})
	require.NoError(t, err)
	return call
}

// Cover non-integer comparisons and reject unmapped identities, incompatible domains and unsupported operands.
func TestComparisonExportDomains(t *testing.T) {
	limit := uint64(32)
	textType := semantics.NewVarCharType(&limit, false)
	for _, test := range []struct {
		typ     *semantics.Type
		value   *semantics.Value
		builtin functionutils.BuiltInFunctionName
	}{
		{textType, semantics.NewVarChar(textType, "value"), functionutils.BuiltInVarCharEqual},
		{semantics.BoolType, semantics.NewBool(semantics.BoolType, true), functionutils.BuiltInBoolEqual},
		{semantics.Float32Type, semantics.NewFloat(semantics.Float32Type, math.NaN()), functionutils.BuiltInFloat32Equal},
		{semantics.Float64Type, semantics.NewFloat(semantics.Float64Type, math.NaN()), functionutils.BuiltInFloat64Equal},
		{semantics.Float32Type, semantics.NewFloat(semantics.Float32Type, 1.5), functionutils.BuiltInFloat32Equal},
		{semantics.Float64Type, semantics.NewFloat(semantics.Float64Type, 1.5), functionutils.BuiltInFloat64Equal},
	} {
		reference := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: test.typ.Kind()}, test.typ, "field")
		literal := NewLiteralExpression(test.value)
		call := exportTestCall(t, utils.Some(functionutils.Equal), utils.Some(test.builtin), reference, literal)
		native, err := call.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(test.value.GetGenericValue(), native.GetUnaryRangeExpr().Value))
	}
	reference := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Double}, semantics.Float64Type, "field")
	literal := NewLiteralExpression(semantics.NewFloat(semantics.Float64Type, 1))
	path := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"key"}}, semantics.Float64Type, "path")
	for _, call := range []*CallExpression{
		exportTestCall(t, utils.Optional[functionutils.OperatorType]{}, utils.Optional[functionutils.BuiltInFunctionName]{}, reference, literal),
		exportTestCall(t, utils.Optional[functionutils.OperatorType]{}, utils.Some(functionutils.BuiltInFloat64Equal), reference, literal),
		exportTestCall(t, utils.Some(functionutils.Equal), utils.Optional[functionutils.BuiltInFunctionName]{}, literal, literal),
		exportTestCall(t, utils.Some(functionutils.Equal), utils.Optional[functionutils.BuiltInFunctionName]{}, reference, path),
	} {
		native, err := call.ToExpr()
		require.Nil(t, native)
		var failure *ExpressionError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, UnsupportedExpression, failure.Category())
	}
}
