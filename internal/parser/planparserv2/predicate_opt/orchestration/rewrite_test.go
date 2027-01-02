package orchestration

import (
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	factoring "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/common_factoring_rewriter"
	merge "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/domain_merge_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	runtimedeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// trackingRule records pass visits and can replace a literal or inject a failure.
type trackingRule struct {
	rewriter.BaseExpressionRewriter[struct{}]
	id      int
	order   *[]int
	err     error
	replace bool
}

func (r trackingRule) RewriteLiteral(node *expressions.LiteralExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	*r.order = append(*r.order, r.id)
	if r.replace {
		return utils.Some[expressions.Expression](expressions.NewLiteralExpression(semantics.NewBool(node.Type(), !node.Value().Bool()))), r.err
	}
	return utils.Optional[expressions.Expression]{}, r.err
}

func scheduledPassNumbers() []int {
	passes := make([]int, len(rewriteRules(runtime.SharedFunctionContext())))
	for i := range passes {
		passes[i] = i + 1
	}
	return passes
}

func TestRewriteSchedule(t *testing.T) {
	rules := rewriteRules(runtime.SharedFunctionContext())
	require.Len(t, rules, 9)
	require.IsType(t, &cr.TermNormalizationRewriter{}, rules[0])
	require.IsType(t, &cr.LogicalFlatteningRewriter{}, rules[1])
	require.IsType(t, &scoped.ScopedContextualRewriter{}, rules[2])
	require.IsType(t, &cr.BooleanCleanupRewriter{}, rules[3])
	require.IsType(t, &factoring.CommonFactoringRewriter{}, rules[4])
	require.IsType(t, &merge.DomainMergeRewriter{}, rules[5])
	require.IsType(t, &cr.BooleanCleanupRewriter{}, rules[6])
	require.IsType(t, &cr.ArrayContainsNormalizationRewriter{}, rules[7])
	require.IsType(t, &cr.ArrayContainmentGroupingRewriter{}, rules[8])

	var order []int
	want := scheduledPassNumbers()
	tracked := make([]rewriter.ExpressionRewriter[struct{}], 0, len(want))
	for i := 1; i <= len(want); i++ {
		tracked = append(tracked, trackingRule{id: i, order: &order, replace: i == 1})
	}
	root := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	result, err := applyRewriters(root, tracked)
	require.NoError(t, err)
	require.NotSame(t, root, result)
	require.False(t, result.(*expressions.LiteralExpression).Value().Bool())
	require.Equal(t, want, order)
}

func TestOptimizeRewriteFailures(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{})
	require.NoError(t, err)
	source := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	before := proto.Clone(source)
	want := scheduledPassNumbers()
	for fail := 1; fail <= len(want); fail++ {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			injected := errors.New("rewrite failure")
			var order []int
			rules := make([]rewriter.ExpressionRewriter[struct{}], 0, len(want))
			for i := 1; i <= len(want); i++ {
				rule := trackingRule{id: i, order: &order}
				if i == fail {
					rule.err = injected
				}
				rules = append(rules, rule)
			}
			validated := false
			candidate, err := attempt(source, helper, func(*planpb.Expr) error {
				validated = true
				return nil
			}, func(root expressions.Expression, _ *fc.FunctionContext) (expressions.Expression, error) {
				return applyRewriters(root, rules)
			})
			require.Nil(t, candidate)
			require.ErrorIs(t, err, injected)
			require.ErrorContains(t, err, fmt.Sprintf("pass %d", fail))
			require.False(t, validated)
			require.Equal(t, want[:fail], order)
			require.True(t, proto.Equal(before, source))
		})
	}
}

// Inject at each pass boundary, not at Optimize: exercise real import, pass
// wrapping, orchestration wrapping, and the caller's whole-input fallback.
func TestPipelineRewriteAndExportFailureFallback(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{})
	require.NoError(t, err)
	source := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	want := scheduledPassNumbers()
	for fail := 1; fail <= len(want); fail++ {
		t.Run(fmt.Sprintf("pass_%d", fail), func(t *testing.T) {
			injected := merr.WrapErrServiceInternalMsg("injected pass failure")
			var order []int
			rules := make([]rewriter.ExpressionRewriter[struct{}], 0, len(want))
			for i := 1; i <= len(want); i++ {
				rule := trackingRule{id: i, order: &order}
				if i == fail {
					rule.err = injected
				}
				rules = append(rules, rule)
			}
			patch := mockey.Mock(rewriteRules).Return(rules).Build()
			defer patch.UnPatch()
			validate := func(*planpb.Expr) error { t.Fatal("early failure reached validation"); return nil }
			candidate, err := Optimize(source, helper, validate)
			require.Nil(t, candidate)
			require.ErrorIs(t, err, injected)
			require.Equal(t, merr.Code(injected), merr.Code(err))
			require.ErrorContains(t, err, fmt.Sprintf("predicate orchestration: rewrite: predicate rewrite pass %d", fail))
			require.Equal(t, want[:fail], order)
			order = nil
			require.Same(t, source, Apply(source, helper, validate))
			require.Equal(t, want[:fail], order)
		})
	}
	t.Run("unsupported export shape", func(t *testing.T) {
		literal := expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
		bad := expressions.NewSpecialFormExpression(expressions.In, []expressions.Expression{literal, literal})
		patch := mockey.Mock(rewrite).To(func(expressions.Expression, *fc.FunctionContext) (expressions.Expression, error) { return bad, nil }).Build()
		defer patch.UnPatch()
		validate := func(*planpb.Expr) error { t.Fatal("unexportable candidate reached validation"); return nil }
		candidate, err := Optimize(source, helper, validate)
		require.Nil(t, candidate)
		require.ErrorContains(t, err, "predicate orchestration: export")
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		require.Same(t, source, Apply(source, helper, validate))
	})
}

func TestRewriteDoesNotEvaluate(t *testing.T) {
	definitions := runtimedeclarations.ScalarComparisonDeclarations()
	calls := 0
	registrations := make([]fc.ImplementationRegistration, 0, len(definitions))
	for _, definition := range definitions {
		registrations = append(registrations, fc.ImplementationRegistration{
			Name: definition.Name, Signature: definition.Signature,
			Implementation: func([]*semantics.Value) (*semantics.Value, error) {
				calls++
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
	comparison := func(value int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true},
			Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: value}},
		}}}
	}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op: planpb.BinaryExpr_LogicalAnd, Left: comparison(3), Right: comparison(2),
	}}}
	root, err := translation.NewTranslator(helper, ctx).FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	rewritten, err := rewrite(root, ctx)
	require.NoError(t, err)
	require.True(t, root.Type().Equal(rewritten.Type()))
	require.Zero(t, calls)
}
