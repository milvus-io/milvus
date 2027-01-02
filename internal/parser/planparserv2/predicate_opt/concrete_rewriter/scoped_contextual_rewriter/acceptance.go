package scoped_contextual_rewriter

import (
	"slices"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/scoped_reasoning"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Checks attempt associations and independently derived guard-outcome restrictions.
func (a *rewriteAttempt) checkAttempt() error {
	if a == nil || a.source == nil || a.guard.expression == nil || a.guard.summary == nil || a.scope == nil || a.premise == nil || a.original == nil || a.input == nil {
		return invalidAttempt("incomplete attempt")
	}
	if a.guard.summary.Source() != a.guard.expression {
		return invalidAttempt("expected an exact guard")
	}
	if err := checkConjunct(a.source, a.guard); err != nil {
		return err
	}
	if !a.scope.EqualsTo(a.premise.Scope()) || !a.scope.EqualsTo(a.original.Scope()) || !a.scope.EqualsTo(a.input.Scope()) || a.premise.Expression() != a.guard.expression {
		return invalidAttempt("foreign attempt associations")
	}
	if !a.input.Operand().Equal(a.guard.summary.Operand()) || !a.original.Operand().Equal(a.input.Operand()) || a.original.PremiseOutcomeCount() != 0 || !a.original.InputSet().IsUniversal() {
		return invalidAttempt("invalid original input domain")
	}
	if a.input.PremiseOutcomeCount() != 1 || !a.input.PremiseOutcomeAt(0).Premise().EqualsTo(a.premise) || a.input.PremiseOutcomeAt(0).Outcome() != semantics.True {
		return invalidAttempt("input must depend on retained guard=True")
	}
	if a.input.InputSet().IsEmpty() || a.input.InputSet().EqualsTo(a.original.InputSet()) || !a.input.InputSet().EqualsTo(a.guard.summary.TrueSet()) {
		return invalidAttempt("invalid True restriction")
	}
	if a.trueRestriction.Kind() != scoped.RestrictedDomain || a.trueRestriction.InputDomain() != a.original || a.trueRestriction.Summary() != a.guard.summary {
		return invalidAttempt("foreign restriction evidence")
	}
	restricted, present := a.trueRestriction.RestrictedDomain().Get()
	if !present || restricted != a.input {
		return invalidAttempt("restriction does not identify inputs")
	}
	branch, present := a.nullRestriction.Get()
	if present != a.guard.expression.Type().Nullable() {
		return invalidAttempt("guard NULL branch mismatch")
	}
	if present {
		if branch.InputDomain() != a.original || branch.Summary() != a.guard.summary || !proofDependency(branch, a.premise, semantics.Null) {
			return invalidAttempt("foreign NULL restriction")
		}
		if branch.Kind() == scoped.Unreachable {
			if !a.guard.summary.NullSet().IsEmpty() {
				return invalidAttempt("reachable NULL restriction")
			}
		} else {
			domain, exists := branch.RestrictedDomain().Get()
			if branch.Kind() != scoped.RestrictedDomain || !exists || !domain.Scope().EqualsTo(a.scope) || !domain.Operand().Equal(a.input.Operand()) || !domain.InputSet().EqualsTo(a.guard.summary.NullSet()) || domain.InputSet().IsEmpty() {
				return invalidAttempt("invalid NULL domain")
			}
			if domain.PremiseOutcomeCount() != 1 || !domain.PremiseOutcomeAt(0).Premise().EqualsTo(a.premise) || domain.PremiseOutcomeAt(0).Outcome() != semantics.Null {
				return invalidAttempt("foreign NULL domain dependency")
			}
		}
	}
	return nil
}

// Validates a completed result against the already checked attempt, returning the
// result's size and operation estimate measured during this walk.
func (a *rewriteAttempt) validateResult(result rewriteResult) (reconstruction.ExpressionSize, error) {
	if result.owner != a || result.rule == nil || result.expression == nil || !result.expression.Type().Equal(a.source.Type()) {
		return reconstruction.ExpressionSize{}, invalidAttempt("foreign or incomplete result")
	}
	if err := checkConjunct(result.expression, a.guard); err != nil {
		return reconstruction.ExpressionSize{}, err
	}
	cursor := 0
	var size reconstruction.ExpressionSize
	var check func(expressions.Expression, expressions.Expression, occurrencePath) error
	check = func(before, after expressions.Expression, path occurrencePath) error {
		if after == nil || !before.Type().Equal(after.Type()) {
			return invalidAttempt("changed result Type")
		}
		size.EstimatedOperations += reconstruction.EstimateNodeOperations(after)
		size.NodeCount++
		switch typed := after.(type) {
		case *expressions.LiteralExpression:
			size.LiteralOccurrences++
		case *expressions.SpecialFormExpression:
			if typed.Form() == expressions.In {
				size.InPredicateEntries += typed.ChildCount() - 1
			}
		}
		if cursor < len(result.steps) && slices.Equal(result.steps[cursor].path, path) {
			step := result.steps[cursor]
			cursor++
			if step.source != before || step.literal == nil || after != step.literal || a.guard.path.isPrefixOf(path) || path.isPrefixOf(a.guard.path) {
				return invalidAttempt("stale or protected proof occurrence")
			}
			proof := step.proof
			if proof.Kind() != scoped.KnownTruth || proof.InputDomain() != a.input || proof.Summary().Source() != before || !proof.Summary().Operand().Equal(a.input.Operand()) {
				return invalidAttempt("foreign truth evidence")
			}
			if proof.PremiseOutcomeCount() != 1 || !proof.PremiseOutcomeAt(0).Premise().EqualsTo(a.premise) || proof.PremiseOutcomeAt(0).Outcome() != semantics.True {
				return invalidAttempt("foreign proof dependency")
			}
			truth, present := proof.Truth().Get()
			if !present || truth == semantics.Null || step.literal.Value().Bool() != (truth == semantics.True) {
				return invalidAttempt("literal disagrees with proof")
			}
			if a.guard.expression.Type().Nullable() {
				if truth != semantics.True {
					return invalidAttempt("nullable replacement must be True")
				}
				if err := a.checkCertificate(step); err != nil {
					return err
				}
			} else if step.certificate != nil {
				return invalidAttempt("unexpected conjunct certificate")
			}
			return nil
		}
		if before.ChildCount() != after.ChildCount() {
			return invalidAttempt("unproved structural change")
		}
		for i := 0; i < before.ChildCount(); i++ {
			if err := check(before.ChildAt(i), after.ChildAt(i), append(path, i)); err != nil {
				return err
			}
		}
		if before != after {
			children := after.Children()
			admitted, err := areScopedChildrenReplaceable(result.rule.context, before, children)
			if err != nil {
				return err
			}
			if !admitted {
				return invalidAttempt("unsupported changed parent")
			}
			rebuilt, err := before.WithChildren(children)
			if err != nil {
				return err
			}
			if !rebuilt.Equal(after) {
				return invalidAttempt("unproved enclosing operation change")
			}
		}
		return nil
	}
	if err := check(a.source, result.expression, make(occurrencePath, 0, pathBufferCapacity)); err != nil {
		return reconstruction.ExpressionSize{}, err
	}
	if cursor != len(result.steps) {
		return reconstruction.ExpressionSize{}, invalidAttempt("unconsumed proof evidence")
	}
	return size, nil
}

// Accepts only results produced for the checked attempt by rewrite.
func (a *rewriteAttempt) accept(result rewriteResult) (utils.Optional[expressions.Expression], error) {
	absent := utils.Optional[expressions.Expression]{}
	after, err := a.validateResult(result)
	if err != nil {
		return absent, err
	}
	if result.expression == a.source {
		return absent, nil
	}
	before := reconstruction.MeasureExpression(a.source)
	if !after.LessThan(before) {
		return absent, nil
	}
	return utils.Some(result.expression), nil
}
