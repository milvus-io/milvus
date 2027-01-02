package scoped_reasoning

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Holds an immutable input region with scoped dependencies. It may overapproximate runtime inputs and does not authorize rewriting.
type InputDomain struct {
	// Scope in which the restriction and its premises apply.
	scope *Scope
	// Shared reference retaining its full declared Type.
	operand *expressions.ReferenceExpression
	// Possible inputs, including NULL membership; Type matches operand.Type().
	inputSet *input_value_set.InputValueSet
	// Owned, deduplicated dependencies in first-occurrence order.
	premiseOutcomes []*PremiseOutcome
}

// Labels each supplied occurrence True; use NewInputDomainWithPremiseOutcomes for other outcomes.
func NewInputDomain(scope *Scope, operand *expressions.ReferenceExpression, region *input_value_set.InputValueSet, premises []*Premise) *InputDomain {
	premiseOutcomes := make([]*PremiseOutcome, 0, len(premises))
	for _, premise := range premises {
		premiseOutcome := NewPremiseOutcome(premise, semantics.True)
		premiseOutcomes = append(premiseOutcomes, premiseOutcome)
	}
	return NewInputDomainWithPremiseOutcomes(scope, operand, region, premiseOutcomes)
}

// Shares a matching full-Type region and copies dependencies, deduplicating identical labels in order.
// Asserts matching Types, scope ownership and consistent labels; soundness remains the caller’s obligation.
func NewInputDomainWithPremiseOutcomes(scope *Scope, operand *expressions.ReferenceExpression, region *input_value_set.InputValueSet, premiseOutcomes []*PremiseOutcome) *InputDomain {
	scope.assertConstructed()
	assertions.True(operand != nil && region != nil, "expected a constructed operand and input region")
	assertions.True(operand.Type().Equal(region.Type()), "input region must match the full operand Type")
	owned := make([]*PremiseOutcome, 0, len(premiseOutcomes))
	seen := make(map[*premiseIdentity]semantics.TruthValue, len(premiseOutcomes))
	for _, premiseOutcome := range premiseOutcomes {
		premiseOutcome.assertConstructed()
		assertions.True(scope.EqualsTo(premiseOutcome.Scope()), "premise outcome must belong to the domain scope")
		identity := premiseOutcome.premise.identity
		if outcome, exists := seen[identity]; exists {
			assertions.True(outcome == premiseOutcome.outcome, "outcomes for one occurrence must agree")
			continue
		}
		seen[identity] = premiseOutcome.outcome
		owned = append(owned, premiseOutcome)
	}
	return &InputDomain{scope: scope, operand: operand, inputSet: region, premiseOutcomes: owned}
}

// Returns the owner of this domain's premise outcomes.
func (d *InputDomain) Scope() *Scope { d.assertConstructed(); return d.scope }

// Returns the shared reference with its original full Type.
func (d *InputDomain) Operand() *expressions.ReferenceExpression {
	d.assertConstructed()
	return d.operand
}

// Returns the shared full input region; it may overapproximate runtime inputs.
func (d *InputDomain) InputSet() *input_value_set.InputValueSet {
	d.assertConstructed()
	return d.inputSet
}

// Returns the number of dependencies in retained order.
func (d *InputDomain) PremiseOutcomeCount() int {
	d.assertConstructed()
	return len(d.premiseOutcomes)
}

// Returns a shared immutable dependency; an out-of-range index panics.
func (d *InputDomain) PremiseOutcomeAt(index int) *PremiseOutcome {
	d.assertConstructed()
	return d.premiseOutcomes[index]
}

// Returns an owned slice sharing immutable labeled dependencies.
func (d *InputDomain) PremiseOutcomes() []*PremiseOutcome {
	d.assertConstructed()
	return append([]*PremiseOutcome(nil), d.premiseOutcomes...)
}

// Rejects nil/zero domains; shared inputs remain trusted immutable values.
func (d *InputDomain) assertConstructed() {
	assertions.True(d != nil && d.scope != nil, "expected a constructed InputDomain")
}
