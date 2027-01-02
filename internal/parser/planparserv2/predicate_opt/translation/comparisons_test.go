package translation

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Register native-compatible strict comparisons without evaluators, so translation cannot rely on evaluation.
func comparisonContext(operator functionutils.OperatorType, typ *semantics.Type) *functioncontext.FunctionContext {
	metadata := functions.NewFunctionMetadata(
		functions.NewFunctionSignature([]*semantics.Type{typ, typ}, semantics.BoolType),
		"comparison", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(operator),
		[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull},
	)
	declaration := functions.DeclarationFromMetadata(functionutils.NewFunctionName("test", "comparison"), metadata)
	return functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), nil)
}

// Verify explicit operator mapping, field-first ordering and effective typing without native export.
func TestTranslateUnaryRange(t *testing.T) {
	bound := uint64(8)
	for _, test := range []struct {
		native   planpb.OpType
		operator functionutils.OperatorType
		value    *semantics.Value
	}{
		{planpb.OpType_Equal, functionutils.Equal, semantics.NewInteger(semantics.Int64Type, 18)},
		{planpb.OpType_NotEqual, functionutils.NotEqual, semantics.NewInteger(semantics.Int64Type, 18)},
		{planpb.OpType_LessThan, functionutils.LessThan, semantics.NewInteger(semantics.Int64Type, 18)},
		{planpb.OpType_LessEqual, functionutils.LessThanOrEqual, semantics.NewInteger(semantics.Int64Type, 18)},
		{planpb.OpType_GreaterThan, functionutils.GreaterThan, semantics.NewInteger(semantics.Int64Type, 18)},
		{planpb.OpType_GreaterEqual, functionutils.GreaterThanOrEqual, semantics.NewFloat(semantics.Float32Type, 1.5)},
		{planpb.OpType_Equal, functionutils.Equal, semantics.NewBool(semantics.BoolType, true)},
		{planpb.OpType_NotEqual, functionutils.NotEqual, semantics.NewVarChar(semantics.NewVarCharType(&bound, false), "value")},
	} {
		t.Run(test.value.Type().String()+test.native.String(), func(t *testing.T) {
			field := &schemapb.FieldSchema{FieldID: 100, Name: "field", DataType: test.value.Type().Kind(), Nullable: true}
			if field.DataType == schemapb.DataType_VarChar {
				field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "8"}}
			}
			translator := referenceTranslator(t, field)
			translator.functions = comparisonContext(test.operator, test.value.Type())
			node := &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: field.DataType, Nullable: true}, Op: test.native, Value: proto.Clone(test.value.GetGenericValue()).(*planpb.GenericValue)}
			source := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: node}}
			result, err := translator.FromExpr(source, semantics.BoolTypeNullable)
			require.NoError(t, err)
			call := result.(*expressions.CallExpression)
			require.True(t, call.Type().Equal(semantics.BoolTypeNullable))
			require.Equal(t, 2, call.ChildCount())
			reference := call.ChildAt(0).(*expressions.ReferenceExpression)
			require.True(t, reference.Type().Equal(test.value.Type().WithNullability(true)))
			require.True(t, call.ChildAt(1).(*expressions.LiteralExpression).Value().Equal(test.value))
			handle, err := translator.functions.ComparisonFunction(test.operator, reference.Type(), test.value.Type())
			require.NoError(t, err)
			require.True(t, handle.Equal(call.Handle()))
			require.False(t, call.Handle().Signature().ResultType().Nullable())
			if assertions.Enabled {
				require.Panics(t, func() { _, _ = translator.FromExpr(source, semantics.Int64Type) })
			}
			node.ColumnInfo.FieldId = 999
			node.Value.Reset()
			require.Equal(t, int64(100), reference.FieldID())
			require.True(t, call.ChildAt(1).(*expressions.LiteralExpression).Value().Equal(test.value))
		})
	}
}

// Preserve missing-overload comparisons while retaining capability errors and trusted metadata assertions.
func TestUnaryRangeRefusals(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	node := &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, Op: planpb.OpType_GreaterThan, Value: semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue()}
	result, err := translator.translateUnaryRange(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: node}}}, nil)
	require.NoError(t, err)
	require.Equal(t, expressions.OpaqueKind, result.Kind())
	translator.functions = comparisonContext(functionutils.GreaterThan, semantics.Int64Type)
	unsupported := proto.Clone(node).(*planpb.UnaryRangeExpr)
	unsupported.Op = planpb.OpType(999)
	result, err = translator.translateUnaryRange(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: unsupported}}}, nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	if assertions.Enabled {
		for _, edit := range []func(*planpb.UnaryRangeExpr){
			func(n *planpb.UnaryRangeExpr) { n.ExtraValues = []*planpb.GenericValue{n.Value} },
		} {
			copy := proto.Clone(node).(*planpb.UnaryRangeExpr)
			edit(copy)
			require.Panics(t, func() {
				_, _ = translator.translateUnaryRange(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: copy}}}, nil)
			})
		}
	}
	translator = referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "flag", DataType: schemapb.DataType_Bool})
	translator.functions = comparisonContext(functionutils.GreaterThan, semantics.BoolType)
	node.ColumnInfo.DataType = schemapb.DataType_Bool
	node.Value = semantics.NewBool(semantics.BoolType, true).GetGenericValue()
	result, err = translator.translateUnaryRange(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: node}}}, nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
}

// Preserve column order and derive result nullability from either operand without evaluation.
func TestTranslateCompare(t *testing.T) {
	for _, nullable := range [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
		left := &schemapb.FieldSchema{FieldID: 100, Name: "left", DataType: schemapb.DataType_Int64, Nullable: nullable[0]}
		right := &schemapb.FieldSchema{FieldID: 101, Name: "right", DataType: schemapb.DataType_Int64, Nullable: nullable[1]}
		translator := referenceTranslator(t, left, right)
		translator.functions = comparisonContext(functionutils.LessThan, semantics.Int64Type)
		node := &planpb.CompareExpr{
			LeftColumnInfo:  &planpb.ColumnInfo{FieldId: 100, DataType: left.DataType, Nullable: left.Nullable},
			RightColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: right.DataType, Nullable: right.Nullable},
			Op:              planpb.OpType_LessThan,
		}
		expected := semantics.BoolType.WithNullability(nullable[0] || nullable[1])
		result, err := translator.FromExpr(&planpb.Expr{Expr: &planpb.Expr_CompareExpr{CompareExpr: node}}, expected)
		require.NoError(t, err)
		call := result.(*expressions.CallExpression)
		require.True(t, call.Type().Equal(expected))
		require.Equal(t, int64(100), call.ChildAt(0).(*expressions.ReferenceExpression).FieldID())
		require.Equal(t, int64(101), call.ChildAt(1).(*expressions.ReferenceExpression).FieldID())
		require.Equal(t, nullable[0], call.ChildAt(0).Type().Nullable())
		require.Equal(t, nullable[1], call.ChildAt(1).Type().Nullable())
		handle, err := translator.functions.ComparisonFunction(functionutils.LessThan, call.ChildAt(0).Type(), call.ChildAt(1).Type())
		require.NoError(t, err)
		require.True(t, handle.Equal(call.Handle()))
	}
}

// Refuse incompatible domains, including varchar bounds, before lookup can choose an overload.
func TestCompareDomains(t *testing.T) {
	for _, fields := range [][2]*schemapb.FieldSchema{
		{{FieldID: 100, Name: "left", DataType: schemapb.DataType_Int32}, {FieldID: 101, Name: "right", DataType: schemapb.DataType_Int64}},
		{
			{FieldID: 100, Name: "left", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "8"}}},
			{FieldID: 101, Name: "right", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}}},
		},
	} {
		translator := referenceTranslator(t, fields[:]...)
		node := &planpb.CompareExpr{
			LeftColumnInfo:  &planpb.ColumnInfo{FieldId: 100, DataType: fields[0].DataType},
			RightColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: fields[1].DataType},
			Op:              planpb.OpType_Equal,
		}
		result, err := translator.FromExpr(&planpb.Expr{Expr: &planpb.Expr_CompareExpr{CompareExpr: node}}, nil)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		var lookup *functioncontext.CatalogError
		require.False(t, errors.As(err, &lookup))
	}
}
