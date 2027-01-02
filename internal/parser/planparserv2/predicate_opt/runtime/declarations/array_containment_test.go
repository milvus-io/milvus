package declarations_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	runtimedeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var containmentFamilies = []fu.BuiltInFunctionName{fu.BuiltInArrayContains, fu.BuiltInArrayContainsAny, fu.BuiltInArrayContainsAll}

func containmentCandidate(name fu.BuiltInFunctionName, element *semantics.Type) *semantics.Type {
	if name == fu.BuiltInArrayContains {
		return element
	}
	return semantics.NewArrayType(element, false)
}

func TestArrayContainmentContracts(t *testing.T) {
	require.Len(t, runtimedeclarations.ArrayContainmentDeclarations(), 3)
	ctx := runtime.SharedFunctionContext()
	bound := uint64(16)
	domains := []*semantics.Type{
		semantics.BoolType, semantics.Int8Type, semantics.Int16Type, semantics.Int32Type, semantics.Int64Type,
		semantics.Float32Type, semantics.Float64Type, semantics.NewVarCharType(&bound, false), semantics.NewVarCharType(nil, false), semantics.TimestamptzType,
	}
	for _, name := range containmentFamilies {
		for _, element := range domains {
			for _, nullable := range []bool{false, true} {
				array := semantics.NewArrayType(element, nullable)
				arguments := []*semantics.Type{array, containmentCandidate(name, element)}
				handle, err := ctx.LookupBuiltInFunction(name, arguments)
				require.NoError(t, err)
				named, err := ctx.LookupFunction(fu.NewFunctionName(translation.NativeFunctionNamespace, string(name)), arguments)
				require.NoError(t, err)
				require.True(t, handle.Equal(named))
				metadata, err := ctx.Metadata(handle)
				require.NoError(t, err)
				require.Equal(t, fu.PropagateNull, metadata.NullPolicyAt(0))
				require.Equal(t, fu.NullPolicyUnspecified, metadata.NullPolicyAt(1))
				effective, err := metadata.BindFunctionSignature(arguments)
				require.NoError(t, err)
				require.True(t, effective.ResultType().Equal(semantics.BoolType.WithNullability(nullable)))
				require.True(t, handle.Signature().ArgumentTypeAt(0).Equal(array.WithNullability(false)))
				require.Len(t, handle.Dependencies(), 1)
				equality, err := ctx.ComparisonFunction(fu.Equal, element, element)
				require.NoError(t, err)
				require.True(t, handle.Dependencies()[0].Equal(equality))
				arguments[1] = arguments[1].WithNullability(true)
				_, err = ctx.LookupBuiltInFunction(name, arguments)
				requireCatalogError(t, err, fc.UnsupportedLookup)
			}
		}
	}
}

func TestArrayContainmentLookupBoundaries(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	bound, otherBound := uint64(16), uint64(32)
	for _, name := range containmentFamilies {
		for _, element := range []*semantics.Type{
			semantics.Int64TypeNullable, semantics.NewScalarType(schemapb.DataType_JSON, false), semantics.JSONNumericDomain,
			semantics.NewArrayType(semantics.Int64Type, false), semantics.NewStructType(nil, false),
		} {
			_, err := ctx.LookupBuiltInFunction(name, []*semantics.Type{semantics.NewArrayType(element, false), containmentCandidate(name, element)})
			requireCatalogError(t, err, fc.UnsupportedLookup)
		}
		for _, pair := range [][2]*semantics.Type{
			{semantics.Int8Type, semantics.Int64Type},
			{semantics.Float32Type, semantics.Float64Type},
			{semantics.NewVarCharType(&bound, false), semantics.NewVarCharType(&otherBound, false)},
			{semantics.NewVarCharType(&bound, false), semantics.NewVarCharType(nil, false)},
		} {
			_, err := ctx.LookupBuiltInFunction(name, []*semantics.Type{semantics.NewArrayType(pair[0], false), containmentCandidate(name, pair[1])})
			requireCatalogError(t, err, fc.UnsupportedLookup)
		}
		_, err := ctx.LookupBuiltInFunction(name, nil)
		requireCatalogError(t, err, fc.UnsupportedLookup)
		args := []*semantics.Type{semantics.NewArrayType(semantics.Int64Type, false), containmentCandidate(name, semantics.Int64Type)}
		_, err = fc.NewFunctionCatalog(runtimedeclarations.ArrayContainmentDeclarations()).LookupBuiltInFunction(name, args)
		requireCatalogError(t, err, fc.UnsupportedLookup)
		comparisons := runtimedeclarations.ScalarComparisonDeclarations()
		for _, definition := range comparisons {
			op, _ := definition.Operator.Get()
			if op == fu.Equal && definition.Signature.ArgumentAt(0).Kind() == declarations.ConcreteSignatureKind && definition.Signature.ArgumentAt(0).Type().Equal(semantics.Int64Type) {
				definition.Name.Name = "duplicate_equality"
				comparisons = append(comparisons, definition)
				break
			}
		}
		_, err = fc.NewFunctionCatalog(append(comparisons, runtimedeclarations.ArrayContainmentDeclarations()...)).LookupBuiltInFunction(name, args)
		requireCatalogError(t, err, fc.AmbiguousLookup)
	}
}

func TestArrayContainmentEvaluationAvailability(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	array := semantics.NewArrayType(semantics.Int64Type, false)
	item := semantics.NewInteger(semantics.Int64Type, 1)
	for _, name := range containmentFamilies {
		candidate := item
		if name != fu.BuiltInArrayContains {
			candidate = semantics.NewArray(array, []*semantics.Value{item, item})
		}
		handle, err := ctx.LookupBuiltInFunction(name, []*semantics.Type{array, candidate.Type()})
		require.NoError(t, err)
		result, err := ctx.Evaluate(handle, []*semantics.Value{semantics.NewArray(array, nil), candidate})
		require.Nil(t, result)
		var failure *fc.EvaluationError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fc.EvaluationUnavailable, failure.Category())
		result, err = ctx.Evaluate(handle, []*semantics.Value{semantics.NewNull(array.WithNullability(true)), candidate})
		require.NoError(t, err)
		require.True(t, result.IsNull())
		require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
	}
}

func TestArrayContainmentNativeBoundaries(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	array := semantics.NewArrayType(semantics.Int64Type, true)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}}})
	require.NoError(t, err)
	item := semantics.NewInteger(semantics.Int64Type, 1)
	for i, name := range containmentFamilies {
		candidate := item
		if name != fu.BuiltInArrayContains {
			candidate = semantics.NewArray(array.WithNullability(false), []*semantics.Value{item, item})
		}
		handle, err := ctx.LookupBuiltInFunction(name, []*semantics.Type{array, candidate.Type()})
		require.NoError(t, err)
		call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{expressions.NewReferenceExpression(column, array, "items"), expressions.NewLiteralExpression(candidate)})
		require.NoError(t, err)
		native, err := call.ToExpr()
		require.NoError(t, err)
		expectedOp := []planpb.JSONContainsExpr_JSONOp{planpb.JSONContainsExpr_Contains, planpb.JSONContainsExpr_ContainsAny, planpb.JSONContainsExpr_ContainsAll}[i]
		require.Equal(t, expectedOp, native.GetJsonContainsExpr().Op)
		expectedCount := 1
		if name != fu.BuiltInArrayContains {
			expectedCount = 2
		}
		require.Len(t, native.GetJsonContainsExpr().Elements, expectedCount)
		named := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: string(name), FunctionParameters: []*planpb.Expr{
			{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: column}}},
			{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: candidate.GetGenericValue()}}},
		}}}}
		translated, err := translation.NewTranslator(helper, ctx).FromExpr(native, nil)
		require.NoError(t, err)
		require.Equal(t, expressions.CallKind, translated.Kind())
		exported, err := translated.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(native, exported))
		// Whole-array reference translation is still a prerequisite for named calls.
		translated, err = translation.NewTranslator(helper, ctx).FromExpr(named, nil)
		require.Nil(t, translated)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		require.ErrorContains(t, err, "unsupported reference domain Array")
	}
	// Type applicability does not relax the existing native export restrictions.
	for _, candidate := range []*semantics.Value{semantics.NewTimestamptz(semantics.TimestamptzType, 0), semantics.NewFloat(semantics.Float64Type, math.NaN())} {
		array := semantics.NewArrayType(candidate.Type(), false)
		handle, err := ctx.LookupBuiltInFunction(fu.BuiltInArrayContains, []*semantics.Type{array, candidate.Type()})
		require.NoError(t, err)
		column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: candidate.Type().Kind()}
		call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{expressions.NewReferenceExpression(column, array, "items"), expressions.NewLiteralExpression(candidate)})
		require.NoError(t, err)
		native, err := call.ToExpr()
		require.Nil(t, native)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
}
