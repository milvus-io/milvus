package concrete_rewriter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/boolean_cleanup"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Applies Boolean identities while preserving complete Types and computations outside the omission subset.
// Opaque descendants govern omission; eliminated ordinary computations need not be evaluated.
type BooleanCleanupRewriter struct {
	rewriter.BaseExpressionRewriter[struct{}]
	// Shared omission policy for affected computations.
	analyzer *boolean_cleanup.BooleanCleanupAnalyzer
}

var _ rewriter.ExpressionRewriter[struct{}] = (*BooleanCleanupRewriter)(nil)

// Creates a cleanup rule without evaluating expressions.
func NewBooleanCleanupRewriter(_ *functioncontext.FunctionContext) *BooleanCleanupRewriter {
	return &BooleanCleanupRewriter{analyzer: boolean_cleanup.NewBooleanCleanupAnalyzer()}
}

// Cleans the rebuilt logical node once, retaining accepted child changes on a local miss.
func (r *BooleanCleanupRewriter) RewriteLogical(node *expressions.LogicalExpression, context struct{}, tree *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	rebuilt, err := tree.DefaultRewrite(node, context)
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	result, err := r.cleanupLogical(rebuilt.(*expressions.LogicalExpression))
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	return utils.Some(result), nil
}

// Removes neutral literals and folds literal or safely absorbable groups without narrowing their Type.
func (r *BooleanCleanupRewriter) cleanupLogical(node *expressions.LogicalExpression) (expressions.Expression, error) {
	constant := func(value bool) (expressions.Expression, error) {
		return expressions.NewLiteralExpression(semantics.NewBool(node.Type(), value)), nil
	}
	left, leftLiteral := booleanLiteral(node.ChildAt(0))
	if node.Operator() == expressions.Not {
		if leftLiteral {
			return constant(!left)
		}
		return node, nil
	}
	neutral := node.Operator() == expressions.And
	retained := make([]expressions.Expression, 0, node.ChildCount())
	allLiteral, decisive := true, false
	for _, child := range node.Children() {
		truth, literal := booleanLiteral(child)
		allLiteral = allLiteral && literal
		decisive = decisive || (literal && truth != neutral)
		if !literal || truth != neutral {
			retained = append(retained, child)
		}
	}
	if allLiteral {
		return constant(neutral != decisive)
	}
	if decisive {
		if r.analyzer.IsOmittable(node) {
			return constant(!neutral)
		}
	}
	if len(retained) == node.ChildCount() {
		return node, nil
	}
	var candidate expressions.Expression
	if len(retained) == 1 {
		candidate = retained[0]
	} else {
		candidate = expressions.NewLogicalExpression(node.Operator(), retained)
	}
	if candidate.Type().Equal(node.Type()) {
		return candidate, nil
	}
	return node, nil
}

// Reads a Boolean literal; native-backed literals cannot contain SQL NULL.
func booleanLiteral(node expressions.Expression) (bool, bool) {
	literal, ok := node.(*expressions.LiteralExpression)
	if !ok {
		return false, false
	}
	return literal.Value().Bool(), true
}
