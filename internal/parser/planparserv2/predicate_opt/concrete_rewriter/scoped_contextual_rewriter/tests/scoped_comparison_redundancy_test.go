package tests

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Resolves the single tested reference by semantic identity.
type compositionEnvironment func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error)

func (f compositionEnvironment) Lookup(reference *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
	return f(reference)
}

// Declares an integer comparison whose implementation only counts evaluation-time work.
func comparisonDeclaration(name string, operator fu.OperatorType) declarations.FunctionDeclaration {
	metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType), name,
		utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(operator), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
	return functions.DeclarationFromMetadata(fu.NewFunctionName("test", name), metadata)
}

// Builds a catalog admitting integer greater-than with a counting implementation.
func comparisonContext(evaluations *int) *fc.FunctionContext {
	declaration := comparisonDeclaration("gt", fu.GreaterThan)
	return fc.NewFunctionContext(fc.NewFunctionCatalog([]declarations.FunctionDeclaration{declaration}), []fc.ImplementationRegistration{{
		Name: declaration.Name, Signature: declaration.Signature,
		Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
			*evaluations++
			return semantics.NewBool(semantics.BoolType, args[0].Integer() > args[1].Integer()), nil
		},
	}})
}

// Runs one public traversal and checks the complete result Type.
func runScopedPass(t *testing.T, source expressions.Expression, rule rewriter.ExpressionRewriter[struct{}]) expressions.Expression {
	t.Helper()
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(source, struct{}{})
	require.NoError(t, err)
	require.True(t, source.Type().Equal(result.Type()), expressions.PrettyPrint(result))
	return result
}

// Verifies the scoped rewriter drops a conjunct implied by an ordered-comparison guard,
// producing the stronger conjunct alone after cleanup.
func TestScopedOrderedComparisonRedundancy(t *testing.T) {
	evaluations := 0
	ctx := comparisonContext(&evaluations)
	ref := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, semantics.Int64Type, "x")
	greaterThan := func(n int64) expressions.Expression {
		t.Helper()
		handle, err := ctx.ComparisonFunction(fu.GreaterThan, ref.Type(), semantics.Int64Type)
		require.NoError(t, err)
		call, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{ref, expressions.NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, n))})
		require.NoError(t, err)
		return call
	}
	strong, weak := greaterThan(10), greaterThan(1)
	for _, tc := range []struct {
		name   string
		source expressions.Expression
	}{
		{name: "forward", source: expressions.NewLogicalExpression(expressions.And, []expressions.Expression{strong, weak})},
		{name: "reverse", source: expressions.NewLogicalExpression(expressions.And, []expressions.Expression{weak, strong})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := expressions.PrettyPrint(tc.source)
			before := evaluations
			accepted := runScopedPass(t, tc.source, scoped.NewScopedContextualRewriter(ctx))
			// The scoped pass keeps the AND shape and neutralizes exactly the weaker conjunct.
			require.Equal(t, 2, accepted.ChildCount(), expressions.PrettyPrint(accepted))
			literalSeen, strongSeen := false, false
			for i := 0; i < accepted.ChildCount(); i++ {
				child := accepted.ChildAt(i)
				if literal, ok := child.(*expressions.LiteralExpression); ok {
					require.True(t, literal.Value().Bool())
					literalSeen = true
				} else {
					require.True(t, strong.Equal(child), expressions.PrettyPrint(accepted))
					strongSeen = true
				}
			}
			require.True(t, literalSeen && strongSeen)
			cleaned := runScopedPass(t, accepted, cr.NewBooleanCleanupRewriter(ctx))
			flattened := runScopedPass(t, cleaned, cr.NewLogicalFlatteningRewriter())
			require.True(t, strong.Equal(flattened), expressions.PrettyPrint(flattened))
			// Rewriting is pure, stable under repetition and leaves the source untouched.
			require.Equal(t, before, evaluations)
			repeated := runScopedPass(t, flattened, scoped.NewScopedContextualRewriter(ctx))
			repeated = runScopedPass(t, repeated, cr.NewBooleanCleanupRewriter(ctx))
			repeated = runScopedPass(t, repeated, cr.NewLogicalFlatteningRewriter())
			require.True(t, strong.Equal(repeated), expressions.PrettyPrint(repeated))
			require.Equal(t, snapshot, expressions.PrettyPrint(tc.source))
			// Source and result agree on ordered integer inputs.
			evaluator := interpreter.NewExpressionInterpreterWithFunctionContext(ctx)
			for _, n := range []int64{0, 1, 5, 9, 10, 11, 100} {
				env := compositionEnvironment(func(r *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
					require.True(t, ref.Equal(r))
					return utils.Some(semantics.NewInteger(semantics.Int64Type, n)), nil
				})
				for _, stage := range []expressions.Expression{tc.source, accepted, flattened} {
					got, err := evaluator.Evaluate(stage, env)
					require.NoError(t, err)
					require.Equal(t, n > 10, got.Bool(), expressions.PrettyPrint(stage))
				}
			}
		})
	}
}
