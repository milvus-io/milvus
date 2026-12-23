package scoped_contextual_rewriter

import (
	"slices"

	inputs "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/scoped_reasoning"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/factory"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Owns a source snapshot and alternative guard assumptions; construction does not rewrite or authorize publication.
type rewriteAttempt struct {
	// Original conjunction retained unchanged.
	source *expressions.LogicalExpression
	// Retained occurrence with independently owned path storage.
	guard guardCandidate
	// Fresh reasoning identity for each attempt.
	scope *scoped.Scope
	// Occurrence token shared by alternative outcomes.
	premise *scoped.Premise
	// Unrestricted declared input universe.
	original *scoped.InputDomain
	// Proper nonempty True restriction.
	input *scoped.InputDomain
	// Derivation from the original domain.
	trueRestriction scoped.ScopedConclusion
	// Independent NULL branch for nullable guards, possibly unreachable.
	nullRestriction utils.Optional[scoped.ScopedConclusion]
}

// Requires a complete retained conjunct reached exclusively through valid AND edges.
func checkConjunct(source expressions.Expression, guard guardCandidate) error {
	if len(guard.path) == 0 {
		return invalidAttempt("guard must be below its owner")
	}
	current := source
	for _, index := range guard.path {
		group, ok := current.(*expressions.LogicalExpression)
		if !ok || group.Operator() != expressions.And || index < 0 || index >= group.ChildCount() {
			return invalidAttempt("guard path must follow AND edges")
		}
		current = group.ChildAt(index)
	}
	if current != guard.expression {
		return invalidAttempt("stale guard occurrence")
	}
	if group, ok := current.(*expressions.LogicalExpression); ok && group.Operator() == expressions.And {
		return invalidAttempt("guard must be a complete enumerated conjunct")
	}
	return nil
}

// Creates fresh conditional inputs for a selected exact guard; empty or unchanged True restrictions yield absence.
// Snapshot associations remain checked, while admitted scalar construction uses assertions.
func newRewriteAttempt(source *expressions.LogicalExpression, guard guardCandidate) (utils.Optional[*rewriteAttempt], error) {
	absent := utils.Optional[*rewriteAttempt]{}
	assertions.True(source != nil, "expected a source conjunction")
	if guard.expression == nil || guard.summary == nil || guard.summary.Source() != guard.expression {
		return absent, invalidAttempt("guard must match its summary source")
	}
	if err := checkConjunct(source, guard); err != nil {
		return absent, err
	}
	operand := guard.summary.Operand()
	universe, err := factory.NewExcludedValueSet(operand.Type(), nil)
	assertions.True(err == nil, "exact guard must admit its universe")
	region, err := inputs.NewInputValueSet(operand.Type(), universe, operand.Type().Nullable())
	assertions.True(err == nil, "universe must match the guard operand")
	scope := scoped.NewScope()
	original := scoped.NewInputDomain(scope, operand, region, nil)
	premise := scope.RegisterPremise(guard.expression)
	truth := scoped.RestrictToOutcome(guard.summary, original, premise, semantics.True)
	if truth.Kind() == scoped.Unreachable {
		return absent, nil
	}
	restricted, _ := truth.RestrictedDomain().Get()
	if restricted.InputSet().EqualsTo(original.InputSet()) {
		return absent, nil
	}
	guard.path = slices.Clone(guard.path)
	attempt := &rewriteAttempt{source: source, guard: guard, scope: scope, premise: premise, original: original, input: restricted, trueRestriction: truth}
	if guard.expression.Type().Nullable() {
		attempt.nullRestriction = utils.Some(scoped.RestrictToOutcome(guard.summary, original, premise, semantics.Null))
	}
	return utils.Some(attempt), nil
}
