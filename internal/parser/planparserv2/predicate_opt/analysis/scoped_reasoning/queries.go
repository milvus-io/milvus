package scoped_reasoning

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Tests whether the full input region lies in one outcome region. Empty inputs yield Unreachable; uniform inputs yield KnownTruth, including NULL.
func ProveUniformTruth(summary *facts.PredicateSummary, input *InputDomain) utils.Optional[ScopedConclusion] {
	absent := utils.Optional[ScopedConclusion]{}
	assertOperand(summary, input)
	conclusion := ScopedConclusion{summary: summary, input: input, premiseOutcomes: input.premiseOutcomes}
	region := input.InputSet()
	empty := region.IsEmpty()
	if empty {
		conclusion.kind = Unreachable
		return utils.Some(conclusion)
	}
	// Empty inputs were handled first, so subset evidence proves a unique truth.
	for _, outcome := range []struct {
		set   *input_value_set.InputValueSet
		truth semantics.TruthValue
	}{{summary.TrueSet(), semantics.True}, {summary.NullSet(), semantics.Null}} {
		subset := region.IsSubsetOf(outcome.set)
		if subset {
			conclusion.kind = KnownTruth
			conclusion.truth = utils.Some(outcome.truth)
			return utils.Some(conclusion)
		}
	}
	// False is the complement of both True and NULL, not merely of True.
	notFalse := summary.TrueSet().Union(summary.NullSet())
	falseSet := notFalse.Complement()
	subset := region.IsSubsetOf(falseSet)
	if !subset {
		return absent
	}
	conclusion.kind = KnownTruth
	conclusion.truth = utils.Some(semantics.False)
	return utils.Some(conclusion)
}

// Proves D is contained in the predicate's True set. Empty inputs yield Unreachable; nonempty success yields KnownTruth(True).
func ProveTrue(summary *facts.PredicateSummary, input *InputDomain) utils.Optional[ScopedConclusion] {
	absent := utils.Optional[ScopedConclusion]{}
	assertOperand(summary, input)
	conclusion := ScopedConclusion{summary: summary, input: input, premiseOutcomes: input.premiseOutcomes}
	empty := input.InputSet().IsEmpty()
	if empty {
		conclusion.kind = Unreachable
		return utils.Some(conclusion)
	}
	subset := input.InputSet().IsSubsetOf(summary.TrueSet())
	if !subset {
		return absent
	}
	conclusion.kind = KnownTruth
	conclusion.truth = utils.Some(semantics.True)
	return utils.Some(conclusion)
}

// Proves D is contained in T union N, equivalently D intersect F is empty. Empty inputs yield Unreachable; nonempty success yields KnownNonFalse without a uniform Truth payload.
func ProveNonFalse(summary *facts.PredicateSummary, input *InputDomain) utils.Optional[ScopedConclusion] {
	absent := utils.Optional[ScopedConclusion]{}
	assertOperand(summary, input)
	conclusion := ScopedConclusion{summary: summary, input: input, premiseOutcomes: input.premiseOutcomes}
	empty := input.InputSet().IsEmpty()
	if empty {
		conclusion.kind = Unreachable
		return utils.Some(conclusion)
	}
	notFalse := summary.TrueSet().Union(summary.NullSet())
	subset := input.InputSet().IsSubsetOf(notFalse)
	if !subset {
		return absent
	}
	conclusion.kind = KnownNonFalse
	return utils.Some(conclusion)
}

// Intersects inputs with the exact region for the selected result. It retains inherited premise outcomes and adds this occurrence/outcome dependency, even when unreachable.
func RestrictToOutcome(summary *facts.PredicateSummary, input *InputDomain, condition *Premise, outcome semantics.TruthValue) ScopedConclusion {
	assertOperand(summary, input)
	condition.assertConstructed()
	assertions.True(input.Scope().EqualsTo(condition.Scope()), "condition must belong to the input scope")
	assertions.True(summary.Source().Equal(condition.Expression()), "condition must match the summary source")

	premiseOutcome := NewPremiseOutcome(condition, outcome)
	var selected *input_value_set.InputValueSet
	switch outcome {
	case semantics.True:
		selected = summary.TrueSet()
	case semantics.Null:
		selected = summary.NullSet()
	case semantics.False:
		selected = summary.TrueSet().Union(summary.NullSet()).Complement()
	}
	possible := input.InputSet().Intersect(selected)
	premiseOutcomes := append(input.PremiseOutcomes(), premiseOutcome)
	restricted := NewInputDomainWithPremiseOutcomes(input.Scope(), input.Operand(), possible, premiseOutcomes)
	conclusion := ScopedConclusion{summary: summary, input: input, premiseOutcomes: restricted.premiseOutcomes}
	empty := possible.IsEmpty()
	// Even unreachability is conditional on retaining the source premise.
	if empty {
		conclusion.kind = Unreachable
	} else {
		conclusion.kind = RestrictedDomain
		conclusion.restricted = utils.Some(restricted)
	}
	return conclusion
}

// Requires the same column and full declared Type. Set compatibility alone cannot establish that two restrictions describe the same input.
func assertOperand(summary *facts.PredicateSummary, input *InputDomain) {
	if assertions.Enabled {
		operand := summary.Operand()
		input.assertConstructed()
		assertions.True(operand.Equal(input.Operand()), "summary and input must describe the same operand and full Type")
	}
}
