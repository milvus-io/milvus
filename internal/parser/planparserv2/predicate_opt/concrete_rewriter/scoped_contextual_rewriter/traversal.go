package scoped_contextual_rewriter

import (
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/scoped_reasoning"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Binds one conditional literal replacement to its original occurrence and proof.
type rewriteStep struct {
	// Owned path in the attempt source.
	path occurrencePath
	// Original predicate pointer at that path.
	source expressions.Expression
	// Exact-Type constant produced from the proof.
	literal *expressions.LiteralExpression
	// Uniform truth under this attempt's inputs.
	proof scoped.ScopedConclusion
	// Present only for nullable whole-conjunct neutralization.
	certificate *conjunctCertificate
}

// Keeps tentative children and evidence together so a refused parent rolls both back.
type rewriteResult struct {
	// Set only after a complete root traversal.
	owner *rewriteAttempt
	// Admission services retained for complete-region validation.
	rule *ScopedContextualRewriter
	// Tentative expression, never published before acceptance.
	expression expressions.Expression
	// Ordered, nonoverlapping replacement occurrences.
	steps []rewriteStep
}

// Returns only a validated and structurally beneficial rewrite.
func (a *rewriteAttempt) rewrite(rule *ScopedContextualRewriter) (utils.Optional[expressions.Expression], error) {
	result, err := a.rewriteTentative(rule)
	if err != nil {
		return utils.Optional[expressions.Expression]{}, err
	}
	return a.accept(result)
}

// Completes a private traversal without exposing conditional changes to the generic tree service.
func (a *rewriteAttempt) rewriteTentative(rule *ScopedContextualRewriter) (rewriteResult, error) {
	if err := a.checkAttempt(); err != nil {
		return rewriteResult{}, err
	}
	steps := []rewriteStep{}
	expression, err := a.visit(rule, a.source, make(occurrencePath, 0, pathBufferCapacity), &steps)
	if err != nil {
		return rewriteResult{}, err
	}
	return rewriteResult{owner: a, rule: rule, expression: expression, steps: steps}, nil
}

// Visits original children in order, freezing the guard and protecting its ancestors from substitution.
// Replacement steps accumulate in one shared slice, rolled back when an enclosing node rejects a change.
func (a *rewriteAttempt) visit(rule *ScopedContextualRewriter, source expressions.Expression, path occurrencePath, steps *[]rewriteStep) (expressions.Expression, error) {
	if a.guard.path.isPrefixOf(path) {
		return source, nil
	}
	if a.guard.expression.Type().Nullable() {
		group, logical := source.(*expressions.LogicalExpression)
		if !logical || group.Operator() != expressions.And {
			return a.proveNullableConjunct(rule, source, path, steps)
		}
	}
	if !a.guard.expression.Type().Nullable() && !path.isPrefixOf(a.guard.path) && source.Type().Kind() == schemapb.DataType_Bool {
		analysis := rule.extractor.Extract(source)
		if summary, exact := analysis.Summary().Get(); exact && summary.Operand().Equal(a.input.Operand()) {
			if proof, present := scoped.ProveUniformTruth(summary, a.input).Get(); present && proof.Kind() == scoped.KnownTruth {
				truth, _ := proof.Truth().Get()
				if truth != semantics.Null {
					eligible, err := rule.isOmittable(source)
					if err != nil {
						return nil, err
					}
					if eligible {
						literal := expressions.NewLiteralExpression(semantics.NewBool(source.Type(), truth == semantics.True))
						*steps = append(*steps, rewriteStep{path: slices.Clone(path), source: source, literal: literal, proof: proof})
						return literal, nil
					}
				}
			}
		}
	}
	before := len(*steps)
	var children []expressions.Expression
	for i, count := 0, source.ChildCount(); i < count; i++ {
		child := source.ChildAt(i)
		rewritten, err := a.visit(rule, child, append(path, i), steps)
		if err != nil {
			return nil, err
		}
		if rewritten != child {
			if children == nil {
				children = source.Children()
			}
			children[i] = rewritten
		}
	}
	if children == nil {
		*steps = (*steps)[:before]
		return source, nil
	}
	admitted, err := areScopedChildrenReplaceable(rule.context, source, children)
	if err != nil {
		return nil, err
	}
	if !admitted {
		*steps = (*steps)[:before]
		return source, nil
	}
	rebuilt, err := source.WithChildren(children)
	if err != nil {
		return nil, err
	}
	return rebuilt, nil
}

// Checks the scalar extraction subset for omission without executing any computations.
func (r *ScopedContextualRewriter) isOmittable(source expressions.Expression) (bool, error) {
	invocations := true
	switch node := source.(type) {
	case *expressions.LiteralExpression, *expressions.ReferenceExpression:
		return true, nil
	case *expressions.LogicalExpression:
	case *expressions.CallExpression:
		metadata, err := node.Context().Metadata(node.Handle())
		if err != nil {
			return false, err
		}
		if node.ChildCount() != 2 {
			return false, nil
		}
		name, _ := metadata.BuiltInName().Get()
		if name == fu.BuiltInArrayContains || name == fu.BuiltInArrayContainsAny {
			return false, nil
		}
		operator, present := metadata.Operator().Get()
		if !present || !operator.IsComparisonOperator() {
			return false, nil
		}
	case *expressions.SpecialFormExpression:
		if node.Form() != expressions.In || !isScopedInPredicateShapeSupported(node.Children()) {
			return false, nil
		}
		// IN construction matches candidate domains; the shape check excludes nullable candidates.
		admitted, err := r.extractor.ComparisonAdmission().Check(r.context, fu.Equal, node.ChildAt(0).Type(), node.ChildAt(1).Type())
		if err != nil {
			return false, err
		}
		invocations = admitted
	default:
		return false, nil
	}
	admitted := invocations
	for i := 0; i < source.ChildCount(); i++ {
		eligible, err := r.isOmittable(source.ChildAt(i))
		if err != nil {
			return false, err
		}
		admitted = admitted && eligible
	}
	return admitted, nil
}
