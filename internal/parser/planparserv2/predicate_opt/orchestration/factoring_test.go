package orchestration

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	factoring "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/common_factoring_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	runtimedeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestOptimizeScheduledFactoring(t *testing.T) {
	helper := testutil.FactoringSchema(t)
	source := testutil.FactoringSource()
	before := proto.Clone(source)
	root := testutil.FactoringImport(t, source)
	prefix, err := applyRewriters(root, rewriteRules(runtime.SharedFunctionContext())[:3])
	require.NoError(t, err)
	require.Equal(t, 3, testutil.LogicalBranchCount(prefix)) // Four predicates remain before the new phase.
	validations := 0
	result, err := Optimize(source, helper, func(*planpb.Expr) error { validations++; return nil })
	require.NoError(t, err)
	require.Equal(t, 1, validations)
	require.Equal(t, 2, testutil.LogicalBranchCount(testutil.FactoringImport(t, result)))
	want := testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, testutil.FactoringComparison(100, 1), testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr, testutil.FactoringComparison(101, 1), testutil.FactoringComparison(102, 1)))
	require.True(t, proto.Equal(want, result), "got %s", result)
	require.True(t, proto.Equal(before, source))
	again, err := Optimize(result, helper, func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.True(t, proto.Equal(result, again))
}

// Omission of a residual IN needs no equality service in the factoring phase.
func TestFactoringINWithoutLookup(t *testing.T) {
	f, b := testutil.FactoringComparison(100, 1), testutil.FactoringComparison(102, 1)
	in := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64, Nullable: true}, Values: []*planpb.GenericValue{testutil.Integer(1)}}}}
	not := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: in}}}
	source := testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr, testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, not), testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, f, b))
	phase := factoring.NewCommonFactoringRewriter(fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil))
	patch := mockey.Mock(rewriteRules).Return([]rewriter.ExpressionRewriter[struct{}]{phase}).Build()
	defer patch.UnPatch()
	before := proto.Clone(source)
	candidate, err := Optimize(source, testutil.FactoringSchema(t), func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.Equal(t, 2, testutil.LogicalBranchCount(testutil.FactoringImport(t, candidate)))
	require.True(t, proto.Equal(before, source))
}

func TestFactoringDoesNotEvaluate(t *testing.T) {
	definitions := runtimedeclarations.ScalarComparisonDeclarations()
	var registrations []fc.ImplementationRegistration
	for _, definition := range definitions {
		registrations = append(registrations, fc.ImplementationRegistration{
			Name: definition.Name, Signature: definition.Signature,
			Implementation: func([]*semantics.Value) (*semantics.Value, error) {
				t.Fatal("factoring phase invoked an evaluator")
				return nil, nil
			},
		})
	}
	context := fc.NewFunctionContext(fc.NewFunctionCatalog(definitions), registrations)
	root, err := translation.NewTranslator(testutil.FactoringSchema(t), context).FromExpr(testutil.FactoringSource(), semantics.BoolType)
	require.NoError(t, err)
	result, err := rewrite(root, context)
	require.NoError(t, err)
	require.Equal(t, 2, testutil.LogicalBranchCount(result))
}
