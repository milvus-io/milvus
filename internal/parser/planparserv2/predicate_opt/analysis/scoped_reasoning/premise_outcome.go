package scoped_reasoning

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Labels a retained occurrence with an assumed result. Registration alone proves nothing.
type PremiseOutcome struct {
	// Identifies the retained occurrence and its scope.
	premise *Premise
	// Is the result assumed for this occurrence.
	outcome semantics.TruthValue
}

// Labels a constructed occurrence with a defined truth value without proving it.
// Even an impossible outcome is representable; restriction determines reachability.
func NewPremiseOutcome(premise *Premise, outcome semantics.TruthValue) *PremiseOutcome {
	premise.assertConstructed()
	assertions.True(outcome == semantics.True || outcome == semantics.False || outcome == semantics.Null, "expected a defined truth value")
	return &PremiseOutcome{premise: premise, outcome: outcome}
}

// Returns the shared retained occurrence.
func (a *PremiseOutcome) Premise() *Premise { a.assertConstructed(); return a.premise }

// Returns the assumed result, not a proved truth.
func (a *PremiseOutcome) Outcome() semantics.TruthValue { a.assertConstructed(); return a.outcome }

// Returns the occurrence's scope.
func (a *PremiseOutcome) Scope() *Scope { return a.Premise().Scope() }

// Compares occurrence identity and outcome together.
func (a *PremiseOutcome) EqualsTo(other *PremiseOutcome) bool {
	a.assertConstructed()
	other.assertConstructed()
	return a.premise.EqualsTo(other.premise) && a.outcome == other.outcome
}

func (a *PremiseOutcome) assertConstructed() {
	assertions.True(a != nil && a.premise != nil, "expected a constructed PremiseOutcome")
}
