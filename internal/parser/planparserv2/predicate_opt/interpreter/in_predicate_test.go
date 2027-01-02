package interpreter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

func equalityMetadata() *functions.FunctionMetadata {
	return functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType), "equal", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(fu.Equal), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
}

func inPredicate(t *testing.T, args ...expressions.Expression) *expressions.SpecialFormExpression {
	t.Helper()
	node := expressions.NewSpecialFormExpression(expressions.In, args)
	return node
}

// IN uses registered equality, examines all candidates after a match, and admits shape before any input lookup.
func TestInPredicate(t *testing.T) {
	one := literal(t, semantics.NewInteger(semantics.Int64Type, 1))
	two := literal(t, semantics.NewInteger(semantics.Int64Type, 2))
	comparisons := 0
	failLater := false
	failure := fc.NewEvaluationError(fc.EvaluationFailure, nil)
	ctx := contextFor(equalityMetadata(), func(args []*semantics.Value) (*semantics.Value, error) {
		comparisons++
		if failLater && args[1].Integer() == 2 {
			return nil, failure
		}
		return semantics.NewBool(semantics.BoolType, args[0].Integer() == args[1].Integer()), nil
	})
	i := NewExpressionInterpreterWithFunctionContext(ctx)
	node := inPredicate(t, one, one, two)
	got, err := i.Evaluate(node, emptyEnvironment)
	require.NoError(t, err)
	require.True(t, got.Bool())
	require.Equal(t, 2, comparisons)
	failLater = true
	_, err = i.PartialEvaluate(node, emptyEnvironment)
	require.ErrorIs(t, err, failure)
	require.Equal(t, 4, comparisons)
	nullable := reference(1, semantics.Int64TypeNullable)
	env := environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		return utils.Some(semantics.NewNull(nullable.Type())), nil
	})
	got, err = i.Evaluate(inPredicate(t, nullable, one, two), env)
	require.NoError(t, err)
	require.True(t, got.IsNull())
	require.True(t, got.Type().Equal(semantics.BoolTypeNullable))
	require.Equal(t, 4, comparisons)
	visits := 0
	env = environmentFunc(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		visits++
		return utils.Optional[*semantics.Value]{}, failure
	})
	dynamic := call(t, semantics.Int64Type, func([]*semantics.Value) (*semantics.Value, error) {
		t.Fatal("gated candidate evaluated")
		return nil, nil
	})
	for _, node := range []*expressions.SpecialFormExpression{inPredicate(t, nullable), inPredicate(t, nullable, dynamic), inPredicate(t, nullable, literal(t, semantics.NewInteger(semantics.Int64TypeNullable, 1)))} {
		result, err := i.PartialEvaluate(node, env)
		require.NoError(t, err)
		residual, _ := result.Residual()
		require.Same(t, node, residual)
	}
	require.Zero(t, visits)
	unknown := inPredicate(t, reference(1, semantics.Int64Type), one)
	result, err := i.PartialEvaluate(unknown, emptyEnvironment)
	require.NoError(t, err)
	residual, _ := result.Residual()
	require.Same(t, unknown, residual)
}

// Missing equality or execution stays residual, but ambiguous lookup and incorrect results remain errors.
func TestInPredicateAvailability(t *testing.T) {
	one := literal(t, semantics.NewInteger(semantics.Int64Type, 1))
	node := inPredicate(t, one, one)
	for _, i := range []*ExpressionInterpreter{NewExpressionInterpreter(), NewExpressionInterpreterWithFunctionContext(fc.NewFunctionContext(fc.NewFunctionCatalog(nil), nil)), NewExpressionInterpreterWithFunctionContext(contextFor(equalityMetadata(), nil))} {
		result, err := i.PartialEvaluate(node, emptyEnvironment)
		require.NoError(t, err)
		residual, _ := result.Residual()
		require.Same(t, node, residual)
		_, err = i.Evaluate(node, emptyEnvironment)
		requireCategory(t, err, EvaluationUnavailable)
	}
	declarations := []declarations.FunctionDeclaration{
		functions.DeclarationFromMetadata(fu.NewFunctionName("test", "a"), equalityMetadata()),
		functions.DeclarationFromMetadata(fu.NewFunctionName("test", "b"), equalityMetadata()),
	}
	ambiguous := NewExpressionInterpreterWithFunctionContext(fc.NewFunctionContext(fc.NewFunctionCatalog(declarations), nil))
	_, err := ambiguous.PartialEvaluate(node, emptyEnvironment)
	var lookup *fc.CatalogError
	require.ErrorAs(t, err, &lookup)
	require.Equal(t, fc.AmbiguousLookup, lookup.Category())
	wrong := NewExpressionInterpreterWithFunctionContext(contextFor(equalityMetadata(), func([]*semantics.Value) (*semantics.Value, error) {
		return semantics.NewInteger(semantics.Int64Type, 1), nil
	}))
	_, err = wrong.PartialEvaluate(node, emptyEnvironment)
	var evaluation *fc.EvaluationError
	require.ErrorAs(t, err, &evaluation)
	require.Equal(t, fc.EvaluationContractViolation, evaluation.Category())
}
