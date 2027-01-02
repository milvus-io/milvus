package scoped_reasoning

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Identifies the evidence carried by a ScopedConclusion. Its zero value is invalid.
type ConclusionKind uint8

const (
	KnownTruth ConclusionKind = iota + 1
	RestrictedDomain
	Unreachable
	// KnownNonFalse proves a nonempty domain contains only True/NULL outcomes.
	KnownNonFalse
)

// Is immutable evidence relative to an input domain and its premise outcomes. It is not authorization to replace a predicate globally.
type ScopedConclusion struct {
	// Distinguishes uniform truth, non-False evidence, restriction and unreachability.
	kind ConclusionKind
	// Retains the exact predicate being analyzed.
	summary *facts.PredicateSummary
	// Retains the original contextual inputs, including their scope.
	input *InputDomain
	// Is present only for KnownTruth, including a known Null result.
	truth utils.Optional[semantics.TruthValue]
	// Is present only for RestrictedDomain.
	restricted utils.Optional[*InputDomain]
	// Shares immutable domain dependencies, including restriction outcomes.
	premiseOutcomes []*PremiseOutcome
}

// Returns the kind of conditional evidence.
func (c ScopedConclusion) Kind() ConclusionKind { c.assertConstructed(); return c.kind }

// Returns the shared exact predicate summary.
func (c ScopedConclusion) Summary() *facts.PredicateSummary { c.assertConstructed(); return c.summary }

// Returns the original contextual input domain.
func (c ScopedConclusion) InputDomain() *InputDomain { c.assertConstructed(); return c.input }

// Returns the reasoning scope of the original domain.
func (c ScopedConclusion) Scope() *Scope { c.assertConstructed(); return c.input.Scope() }

// Returns a known truth only for uniform-truth conclusions.
func (c ScopedConclusion) Truth() utils.Optional[semantics.TruthValue] {
	c.assertConstructed()
	return c.truth
}

// Returns the restricted output domain only when reachable.
func (c ScopedConclusion) RestrictedDomain() utils.Optional[*InputDomain] {
	c.assertConstructed()
	return c.restricted
}

// Returns the number of dependencies in retained order.
func (c ScopedConclusion) PremiseOutcomeCount() int {
	c.assertConstructed()
	return len(c.premiseOutcomes)
}

// Returns a shared immutable dependency; an out-of-range index panics.
func (c ScopedConclusion) PremiseOutcomeAt(index int) *PremiseOutcome {
	c.assertConstructed()
	return c.premiseOutcomes[index]
}

// Returns an owned slice sharing immutable labeled dependencies.
func (c ScopedConclusion) PremiseOutcomes() []*PremiseOutcome {
	c.assertConstructed()
	return append([]*PremiseOutcome(nil), c.premiseOutcomes...)
}

func (c ScopedConclusion) assertConstructed() {
	assertions.True(c.summary != nil, "expected a constructed ScopedConclusion")
}
