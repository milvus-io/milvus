package concrete_rewriter

import (
	"cmp"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Simplify membership and negated equality before later passes run.
//
// Simplifications:
//   - Remove equal scalar candidates after field conversion
//   - IN [a] → == a (all scalar targets, including indexed array elements)
//   - IN [true, false] → true on a foldable Boolean column
//   - NOT IN [a] → != a where the negation is equivalently rewritable
//   - NOT IN [true, false] → false on a foldable Boolean column
//   - NOT (col == a) → col != a where the negation is equivalently rewritable
type TermNormalizationRewriter struct {
	rewriter.BaseExpressionRewriter[struct{}]
	context *functioncontext.FunctionContext
}

var _ rewriter.ExpressionRewriter[struct{}] = (*TermNormalizationRewriter)(nil)

// Borrow the shared function context for comparison lookups.
func NewTermNormalizationRewriter(context *functioncontext.FunctionContext) *TermNormalizationRewriter {
	return &TermNormalizationRewriter{context: context}
}

// Lower a positive IN predicate without revisiting its leaf operands.
func (r *TermNormalizationRewriter) RewriteSpecialForm(node *expressions.SpecialFormExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	return r.rewriteIn(node, nil)
}

// Handle NOT before rewriting its child so unsafe negations retain their
// original NOT(...) shape.
func (r *TermNormalizationRewriter) RewriteLogical(node *expressions.LogicalExpression, _ struct{}, _ *rewriter.ExpressionTreeRewriter[struct{}]) (utils.Optional[expressions.Expression], error) {
	if node.Operator() != expressions.Not || node.ChildCount() != 1 {
		return utils.Optional[expressions.Expression]{}, nil
	}
	switch child := node.ChildAt(0).(type) {
	case *expressions.SpecialFormExpression:
		return r.rewriteIn(child, node)
	case *expressions.CallExpression:
		return r.rewriteNegatedEqual(node, child)
	}
	return utils.Optional[expressions.Expression]{}, nil
}

// Normalize membership before singleton lowering, retaining NOT around terms
// whose missing-element semantics prevent conversion to !=.
func (r *TermNormalizationRewriter) rewriteIn(in *expressions.SpecialFormExpression, negation *expressions.LogicalExpression) (utils.Optional[expressions.Expression], error) {
	var unchanged utils.Optional[expressions.Expression]
	if in.Form() != expressions.In {
		return unchanged, nil
	}
	if negation != nil {
		unchanged = utils.Some[expressions.Expression](negation)
	}
	reference, literals, ok := termOperands(in)
	if !ok {
		return unchanged, nil
	}
	literals = uniqueTermLiterals(literals)
	if len(literals) == 1 && (negation == nil || canRewriteNotEqual(reference)) {
		op := functionutils.Equal
		if negation != nil {
			op = functionutils.NotEqual
		}
		comparison, ok, err := r.comparison(op, reference, literals[0])
		if err != nil {
			return utils.Optional[expressions.Expression]{}, err
		}
		if ok && comparison.Type().Equal(in.Type()) {
			return utils.Some[expressions.Expression](comparison), nil
		}
	}
	if reference.Type().Kind() == schemapb.DataType_Bool && literalsCoverBoolDomain(literals) && foldableBoolReference(reference) {
		constant := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, negation == nil))
		if constant.Type().Equal(in.Type()) {
			return utils.Some[expressions.Expression](constant), nil
		}
	}
	if len(literals) == in.ChildCount()-1 {
		return unchanged, nil
	}
	args := make([]expressions.Expression, 1, len(literals)+1)
	args[0] = reference
	for _, literal := range literals {
		args = append(args, executionLiteral(literal))
	}
	var result expressions.Expression
	if listTemplate := firstCandidateTemplate(literals); listTemplate != "" {
		result = expressions.NewBoundInExpression(args, listTemplate)
	} else {
		result = expressions.NewSpecialFormExpression(expressions.In, args)
	}
	if negation != nil {
		result = expressions.NewLogicalExpression(expressions.Not, []expressions.Expression{result})
	}
	return utils.Some(result), nil
}

// Replace NOT(col == a) with col != a only when the two are equivalent.
func (r *TermNormalizationRewriter) rewriteNegatedEqual(node *expressions.LogicalExpression, call *expressions.CallExpression) (utils.Optional[expressions.Expression], error) {
	operator, present := call.Operator()
	if !present || operator != functionutils.Equal || call.ChildCount() != 2 {
		return utils.Optional[expressions.Expression]{}, nil
	}
	reference, ok := call.ChildAt(0).(*expressions.ReferenceExpression)
	literal, literalOK := call.ChildAt(1).(*expressions.LiteralExpression)
	if !ok || !literalOK || !canRewriteNotEqual(reference) {
		return utils.Some[expressions.Expression](node), nil
	}
	comparison, ok, err := r.comparison(functionutils.NotEqual, reference, literal)
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	if ok && comparison.Type().Equal(node.Type()) {
		return utils.Some[expressions.Expression](comparison), nil
	}
	return utils.Some[expressions.Expression](node), nil
}

// Skip the rewrite if the catalog lacks the operator. Propagate other errors.
func (r *TermNormalizationRewriter) comparison(operator functionutils.OperatorType, reference *expressions.ReferenceExpression, literal *expressions.LiteralExpression) (expressions.Expression, bool, error) {
	handle, err := r.context.ComparisonFunction(operator, reference.Type(), literal.Type())
	if err != nil {
		var failure *functioncontext.CatalogError
		if errors.As(err, &failure) && failure.Category() == functioncontext.UnsupportedLookup {
			return nil, false, nil
		}
		return nil, false, err
	}
	call, err := expressions.NewCallExpression(r.context, handle, []expressions.Expression{reference, literal})
	if err != nil {
		return nil, false, err
	}
	return call, true, nil
}

// Rewritten terms use bound values, not the original parameter's name or shape.
func executionLiteral(literal *expressions.LiteralExpression) *expressions.LiteralExpression {
	if literal.TemplateVariableName() == "" {
		return literal
	}
	return expressions.NewLiteralExpression(literal.Value())
}

// firstCandidateTemplate returns the first non-empty candidate template name,
// which identifies the whole-list binding of an imported IN.
func firstCandidateTemplate(literals []*expressions.LiteralExpression) string {
	for _, literal := range literals {
		if name := literal.TemplateVariableName(); name != "" {
			return name
		}
	}
	return ""
}

// For JSON scalars, != preserves the behavior of NOT IN [a] on missing paths,
// nulls and type mismatches. Keep NOT for other nested accesses.
func canRewriteNotEqual(reference *expressions.ReferenceExpression) bool {
	column := reference.GetExpr().GetColumnExpr().Info
	if column.DataType == schemapb.DataType_JSON {
		return true
	}
	return len(column.NestedPath) == 0
}

// Check for both Boolean values after deduplication.
func literalsCoverBoolDomain(literals []*expressions.LiteralExpression) bool {
	return len(literals) == 2 && literals[0].Value().Bool() != literals[1].Value().Bool()
}

// Only plain, non-nullable Boolean columns can fold to constants.
func foldableBoolReference(reference *expressions.ReferenceExpression) bool {
	column := reference.GetExpr().GetColumnExpr().Info
	return column.DataType != schemapb.DataType_JSON && !column.Nullable && len(column.NestedPath) == 0
}

// Collect non-null literals in a private slice for in-place compaction.
func termOperands(node *expressions.SpecialFormExpression) (*expressions.ReferenceExpression, []*expressions.LiteralExpression, bool) {
	if node.ChildCount() < 2 {
		return nil, nil, false
	}
	reference, ok := node.ChildAt(0).(*expressions.ReferenceExpression)
	if !ok {
		return nil, nil, false
	}
	literals := make([]*expressions.LiteralExpression, node.ChildCount()-1)
	for i := 1; i < node.ChildCount(); i++ {
		literal, ok := node.ChildAt(i).(*expressions.LiteralExpression)
		if !ok || literal.Value().IsNull() {
			return nil, nil, false
		}
		literals[i-1] = literal
	}
	return reference, literals, true
}

// Compact only homogeneous lists. A JSON reference can admit several literal
// types; coercing an integer to double for comparison could lose precision.
func uniqueTermLiterals(literals []*expressions.LiteralExpression) []*expressions.LiteralExpression {
	if len(literals) < 2 {
		return literals
	}
	typ := literals[0].Type()
	for _, literal := range literals[1:] {
		if !typ.Equal(literal.Type()) {
			return literals
		}
	}
	switch typ.Kind() {
	case schemapb.DataType_Bool:
		first := literals[0].Value().Bool()
		for _, literal := range literals[1:] {
			if literal.Value().Bool() != first {
				literals[1] = literal
				return literals[:2]
			}
		}
		return literals[:1]
	case schemapb.DataType_VarChar:
		return uniqueBy(literals, (*semantics.Value).VarChar)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		return uniqueBy(literals, (*semantics.Value).Integer)
	case schemapb.DataType_Timestamptz:
		return uniqueBy(literals, (*semantics.Value).UnixMicros)
	case schemapb.DataType_Float, schemapb.DataType_Double:
		// Numeric equality treats signed zeros as equal; bitwise equality does not.
		return uniqueBy(literals, (*semantics.Value).Float)
	default:
		return literals
	}
}

// Avoid a hash table for already prepared numeric scans. Otherwise compact
// the private operand slice in first-seen order; export owns sorting.
func uniqueBy[K cmp.Ordered](literals []*expressions.LiteralExpression, key func(*semantics.Value) K) []*expressions.LiteralExpression {
	if isOrderedLiterals(literals, key) {
		return literals
	}
	seen := make(map[K]struct{}, len(literals))
	unique := literals[:0]
	for _, literal := range literals {
		value := key(literal.Value())
		if _, found := seen[value]; !found {
			seen[value] = struct{}{}
			unique = append(unique, literal)
		}
	}
	return unique
}

// Require strictly increasing keys to rule out duplicates.
func isOrderedLiterals[K cmp.Ordered](literals []*expressions.LiteralExpression, key func(*semantics.Value) K) bool {
	var prev K
	for i, literal := range literals {
		current := key(literal.Value())
		if i == 0 || prev < current {
			prev = current
			continue
		}
		return false
	}
	return true
}
