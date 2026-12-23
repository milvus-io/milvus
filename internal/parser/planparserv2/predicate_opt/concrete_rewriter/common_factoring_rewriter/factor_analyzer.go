package common_factoring_rewriter

import (
	"math"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/boolean_cleanup"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/expression_matcher"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Separates factor selection from safety checks on affected groups.
type factorAnalyzer struct {
	// Omission policy for affected groups.
	cleanup *boolean_cleanup.BooleanCleanupAnalyzer
	// Collision-checked grouping of admitted factors.
	matcher *expression_matcher.ExpressionMatcher
	// Completed eligibility decisions keyed by immutable expression identity.
	eligibility map[expressions.Expression]bool
}

// Comparison calls retain their own contexts; omission needs no catalog.
func newFactorAnalyzer(_ *functioncontext.FunctionContext) *factorAnalyzer {
	return &factorAnalyzer{
		cleanup: boolean_cleanup.NewMemoizedBooleanCleanupAnalyzer(),
		matcher: expression_matcher.NewExpressionMatcher(),
	}
}

// Reuses completed decisions for this attempt; errors are never memoized.
func (a *factorAnalyzer) isEligibleFactor(node expressions.Expression) (bool, error) {
	// Other shapes are rejected by their kind alone; caching them costs more than checking.
	switch node.(type) {
	case *expressions.CallExpression, *expressions.SpecialFormExpression:
	default:
		return false, nil
	}
	if eligible, found := a.eligibility[node]; found {
		return eligible, nil
	}
	eligible, err := a.checkFactorEligibility(node)
	if err != nil {
		return false, err
	}
	if a.eligibility == nil {
		a.eligibility = make(map[expressions.Expression]bool)
	}
	a.eligibility[node] = eligible
	return eligible, nil
}

// Admits plain-column scalar comparisons and nonempty literal IN predicates.
// Unsupported shapes are misses; catalog failures propagate unchanged.
func (a *factorAnalyzer) checkFactorEligibility(node expressions.Expression) (bool, error) {
	switch node := node.(type) {
	case *expressions.CallExpression:
		metadata, err := node.Context().Metadata(node.Handle())
		if err != nil {
			return false, err
		}
		if node.ChildCount() != 2 {
			return false, nil
		}
		operator, present := metadata.Operator().Get()
		if !present || !operator.IsComparisonOperator() {
			return false, nil
		}
		left, right := node.ChildAt(0), node.ChildAt(1)
		if (!plainFactorReference(left) || !scalarFactorLiteral(right)) &&
			(!plainFactorReference(right) || !scalarFactorLiteral(left)) {
			return false, nil
		}
		// Classified comparisons of a reference and literal need no recursive omission scan.
		return true, nil
	case *expressions.SpecialFormExpression:
		if node.Form() != expressions.In || node.ChildCount() < 2 || !plainFactorReference(node.ChildAt(0)) {
			return false, nil
		}
		for i := 1; i < node.ChildCount(); i++ {
			candidate := node.ChildAt(i)
			if !scalarFactorLiteral(candidate) || candidate.Type().Nullable() {
				return false, nil
			}
		}
	default:
		return false, nil
	}
	// Only opaque descendants need omission admission.
	return a.cleanup.IsOmittable(node), nil
}

// Selects and groups candidates without changing source operands or admitting residuals.
func (a *factorAnalyzer) admittedFactors(operands []expressions.Expression) ([]expressions.Expression, error) {
	admitted := make([]expressions.Expression, 0, len(operands))
	for _, operand := range operands {
		ok, err := a.isEligibleFactor(operand)
		if err != nil {
			return nil, err
		}
		if ok {
			admitted = append(admitted, operand)
		}
	}
	return a.matcher.Deduplicate(admitted), nil
}

// Requires safe affected computations and unchanged complete type.
// The caller separately proves the proposed factoring or absorption identity.
func (a *factorAnalyzer) isReplaceable(source, candidate expressions.Expression) (bool, error) {
	safeSource := a.cleanup.IsOmittable(source)
	// Factoring only rearranges source computations and introduces logical operators.
	return safeSource && source.Type().Equal(candidate.Type()), nil
}

// Admits plain scalar references and explicitly bound scalar element references.
func plainFactorReference(node expressions.Expression) bool {
	reference, ok := node.(*expressions.ReferenceExpression)
	if !ok || !functions.IsScalarComparison(functionutils.Equal, reference.Type(), reference.Type()) {
		return false
	}
	carrier := reference.GetExpr()
	column := carrier.GetColumnExpr().Info
	return len(column.NestedPath) == 0 && (!column.IsElementLevel || reference.FieldScopeId() != nil)
}

// Excludes NULL, composites and NaN without coercing values or signed zero.
func scalarFactorLiteral(node expressions.Expression) bool {
	literal, ok := node.(*expressions.LiteralExpression)
	if !ok || literal.Value().IsNull() || !functions.IsScalarComparison(functionutils.Equal, literal.Type(), literal.Type()) {
		return false
	}
	if _, floating := literal.Type().FloatWidth(); floating {
		return !math.IsNaN(literal.Value().Float())
	}
	return true
}
