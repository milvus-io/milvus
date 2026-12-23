package declarations_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	runtimedeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestScalarComparisonContracts(t *testing.T) {
	catalog := fc.NewFunctionCatalog(runtimedeclarations.ScalarComparisonDeclarations())
	bound := uint64(64)
	domains := []struct {
		typ     *semantics.Type
		ordered bool
	}{
		{semantics.BoolType, false},
		{semantics.Int8Type, true},
		{semantics.Int16Type, true},
		{semantics.Int32Type, true},
		{semantics.Int64Type, true},
		{semantics.TimestamptzType, true},
		{semantics.Float32Type, true},
		{semantics.Float64Type, true},
		{semantics.NewVarCharType(&bound, false), true},
		{semantics.NewVarCharType(nil, false), true},
	}
	operators := []fu.OperatorType{fu.Equal, fu.NotEqual, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual}
	for _, domain := range domains {
		for i, operator := range operators {
			for _, leftNullable := range []bool{false, true} {
				for _, rightNullable := range []bool{false, true} {
					left, right := domain.typ.WithNullability(leftNullable), domain.typ.WithNullability(rightNullable)
					handle, err := catalog.ComparisonFunction(operator, []*semantics.Type{left, right})
					if i >= 2 && !domain.ordered {
						requireCatalogError(t, err, fc.UnsupportedLookup)
						require.Nil(t, handle)
						continue
					}
					require.NoError(t, err)
					metadata, err := catalog.Metadata(handle)
					require.NoError(t, err)
					require.True(t, metadata.Signature().ArgumentTypeAt(0).Equal(domain.typ))
					require.True(t, metadata.Signature().ArgumentTypeAt(1).Equal(domain.typ))
					require.True(t, metadata.Signature().ResultType().Equal(semantics.BoolType))
					require.Equal(t, fu.PropagateNull, metadata.NullPolicyAt(0))
					require.Equal(t, fu.PropagateNull, metadata.NullPolicyAt(1))
					gotOperator, ok := functions.RecognizeScalarComparison(metadata, left, right)
					require.True(t, ok)
					require.Equal(t, operator, gotOperator)
					effective, err := metadata.BindFunctionSignature([]*semantics.Type{left, right})
					require.NoError(t, err)
					require.True(t, effective.ResultType().Equal(semantics.BoolType.WithNullability(leftNullable || rightNullable)))
					named, err := catalog.LookupFunction(fu.NewFunctionName(handle.Namespace(), handle.Name()), []*semantics.Type{left, right})
					require.NoError(t, err)
					require.True(t, handle.Equal(named))
				}
			}
		}
	}
}

func requireCatalogError(t *testing.T, err error, category fc.CatalogErrorCategory) {
	t.Helper()
	var catalogErr *fc.CatalogError
	require.ErrorAs(t, err, &catalogErr)
	require.Equal(t, category, catalogErr.Category())
}

func TestScalarComparisonLookupBoundaries(t *testing.T) {
	definitions := runtimedeclarations.ScalarComparisonDeclarations()
	catalog := fc.NewFunctionCatalog(definitions)
	short, long := uint64(8), uint64(16)
	shortText, longText := semantics.NewVarCharType(&short, false), semantics.NewVarCharType(&long, false)
	for _, pair := range [][2]*semantics.Type{
		{semantics.Int8Type, semantics.Int16Type},
		{semantics.TimestamptzType, semantics.Int64Type},
		{semantics.Int32Type, semantics.Float32Type},
		{shortText, longText},
		{shortText, semantics.NewVarCharType(nil, false)},
		{semantics.NewArrayType(semantics.Int64Type, false), semantics.NewArrayType(semantics.Int64Type, false)},
	} {
		handle, err := catalog.ComparisonFunction(fu.Equal, []*semantics.Type{pair[0], pair[1]})
		require.Nil(t, handle)
		requireCatalogError(t, err, fc.UnsupportedLookup)
	}
	_, err := catalog.ComparisonFunction(fu.Add, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
	requireCatalogError(t, err, fc.UnsupportedLookup)

	original, err := catalog.ComparisonFunction(fu.Equal, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
	require.NoError(t, err)
	var overlap int
	for i, definition := range definitions {
		if definition.Name.Name == original.Name() {
			overlap = i
			break
		}
	}
	conflict := definitions[overlap]
	conflict.Name = fu.NewFunctionName("other", conflict.Name.Name)
	ambiguous := fc.NewFunctionCatalog(append(definitions, conflict))
	_, err = ambiguous.ComparisonFunction(fu.Equal, []*semantics.Type{semantics.Int64Type, semantics.Int64Type})
	requireCatalogError(t, err, fc.AmbiguousLookup)

	definitions[overlap].NullPolicies[0] = fu.NullPolicyUnspecified
	_, err = catalog.ComparisonFunction(fu.Equal, []*semantics.Type{semantics.Int64TypeNullable, semantics.Int64Type})
	require.NoError(t, err)
	fresh := fc.NewFunctionCatalog(runtimedeclarations.ScalarComparisonDeclarations())
	_, err = fresh.ComparisonFunction(fu.Equal, []*semantics.Type{semantics.Int64TypeNullable, semantics.Int64Type})
	require.NoError(t, err)
}

func TestScalarComparisonsHaveNoEvaluator(t *testing.T) {
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(runtimedeclarations.ScalarComparisonDeclarations()), nil)
	handle, err := ctx.ComparisonFunction(fu.Equal, semantics.Int64Type, semantics.Int64Type)
	require.NoError(t, err)
	result, err := ctx.Evaluate(handle, []*semantics.Value{semantics.NewInteger(semantics.Int64Type, 1), semantics.NewInteger(semantics.Int64Type, 1)})
	require.Nil(t, result)
	var failure *fc.EvaluationError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fc.EvaluationUnavailable, failure.Category())
}

func TestScalarComparisonNativeRoundTrip(t *testing.T) {
	bound := uint64(16)
	for _, test := range []struct {
		field   *schemapb.FieldSchema
		value   *semantics.Value
		ordered bool
	}{
		{&schemapb.FieldSchema{FieldID: 100, Name: "b", DataType: schemapb.DataType_Bool, Nullable: true}, semantics.NewBool(semantics.BoolType, true), false},
		{&schemapb.FieldSchema{FieldID: 100, Name: "i8", DataType: schemapb.DataType_Int8, Nullable: true}, semantics.NewInteger(semantics.Int8Type, 1), true},
		{&schemapb.FieldSchema{FieldID: 100, Name: "i16", DataType: schemapb.DataType_Int16, Nullable: true}, semantics.NewInteger(semantics.Int16Type, 1), true},
		{&schemapb.FieldSchema{FieldID: 100, Name: "i32", DataType: schemapb.DataType_Int32, Nullable: true}, semantics.NewInteger(semantics.Int32Type, 1), true},
		{&schemapb.FieldSchema{FieldID: 100, Name: "i64", DataType: schemapb.DataType_Int64, Nullable: true}, semantics.NewInteger(semantics.Int64Type, 1), true},
		{&schemapb.FieldSchema{FieldID: 100, Name: "f32", DataType: schemapb.DataType_Float, Nullable: true}, semantics.NewFloat(semantics.Float32Type, 1.5), true},
		{&schemapb.FieldSchema{FieldID: 100, Name: "f64", DataType: schemapb.DataType_Double, Nullable: true}, semantics.NewFloat(semantics.Float64Type, 1.5), true},
		{&schemapb.FieldSchema{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}}}, semantics.NewVarChar(semantics.NewVarCharType(&bound, false), "text"), true},
	} {
		t.Run(test.field.Name, func(t *testing.T) {
			helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{test.field}})
			require.NoError(t, err)
			ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(runtimedeclarations.ScalarComparisonDeclarations()), nil)
			translator := translation.NewTranslator(helper, ctx)
			for i, op := range []planpb.OpType{
				planpb.OpType_Equal, planpb.OpType_NotEqual, planpb.OpType_LessThan,
				planpb.OpType_LessEqual, planpb.OpType_GreaterThan, planpb.OpType_GreaterEqual,
			} {
				if i >= 2 && !test.ordered {
					break
				}
				source := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: &planpb.ColumnInfo{FieldId: test.field.FieldID, DataType: test.field.DataType, Nullable: true},
					Op:         op, Value: test.value.GetGenericValue(),
				}}}
				result, err := translator.FromExpr(source, semantics.BoolType)
				require.NoError(t, err)
				require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
				exported, err := result.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(source, exported))
			}
		})
	}
}

func TestScalarComparisonsRewriteWithoutEvaluation(t *testing.T) {
	definitions := runtimedeclarations.ScalarComparisonDeclarations()
	evaluations := 0
	registrations := make([]fc.ImplementationRegistration, 0, len(definitions))
	for _, definition := range definitions {
		registrations = append(registrations, fc.ImplementationRegistration{
			Name: definition.Name, Signature: definition.Signature,
			Implementation: func([]*semantics.Value) (*semantics.Value, error) {
				evaluations++
				t.Fatal("rewrite invoked an evaluator")
				return nil, nil
			},
		})
	}
	ctx := fc.NewFunctionContext(fc.NewFunctionCatalog(definitions), registrations)
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true},
	}})
	require.NoError(t, err)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}
	comparison := func(op planpb.OpType, value int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: column, Op: op, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: value}},
		}}}
	}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op: planpb.BinaryExpr_LogicalAnd, Left: comparison(planpb.OpType_GreaterThan, 5), Right: comparison(planpb.OpType_GreaterThan, 2),
	}}}
	result, err := translation.NewTranslator(helper, ctx).FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	for _, rule := range []rewriter.ExpressionRewriter[struct{}]{
		scoped.NewScopedContextualRewriter(ctx), cr.NewBooleanCleanupRewriter(ctx), cr.NewLogicalFlatteningRewriter(),
		cr.NewArrayContainsNormalizationRewriter(), cr.NewArrayContainmentGroupingRewriter(),
	} {
		result, err = rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(result, struct{}{})
		require.NoError(t, err)
	}
	require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
	_, err = result.ToExpr()
	require.NoError(t, err)
	require.Zero(t, evaluations)
}
