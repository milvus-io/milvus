package scoped_contextual_rewriter

import (
	"slices"

	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/scoped_reasoning"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Binds independent True and NULL branch evidence to one complete conjunct occurrence.
type conjunctCertificate struct {
	// Attempt that owns both branch assumptions.
	owner *rewriteAttempt
	// Independently owned path through AND ancestors.
	path occurrencePath
	// Original complete conjunct.
	target expressions.Expression
	// Target=True under guard=True.
	trueProof scoped.ScopedConclusion
	// Target non-False under guard=NULL, or the guard's unreachable NULL restriction.
	nullProof scoped.ScopedConclusion
}

// Neutralizes only complete conjuncts satisfying both branch obligations and full-domain omission admission.
func (a *rewriteAttempt) proveNullableConjunct(rule *ScopedContextualRewriter, source expressions.Expression, path occurrencePath, steps *[]rewriteStep) (expressions.Expression, error) {
	summary, exact := rule.extractor.Extract(source).Summary().Get()
	if !exact || !summary.Operand().Equal(a.input.Operand()) {
		return source, nil
	}
	proof, present := scoped.ProveTrue(summary, a.input).Get()
	if !present || proof.Kind() != scoped.KnownTruth {
		return source, nil
	}
	branch, _ := a.nullRestriction.Get()
	nullProof := branch
	if branch.Kind() != scoped.Unreachable {
		domain, _ := branch.RestrictedDomain().Get()
		nullProof, present = scoped.ProveNonFalse(summary, domain).Get()
		if !present {
			return source, nil
		}
	}
	eligible, err := rule.isOmittable(source)
	if err != nil {
		return nil, err
	}
	if !eligible {
		return source, nil
	}
	literal := expressions.NewLiteralExpression(semantics.NewBool(source.Type(), true))
	certificate := &conjunctCertificate{a, slices.Clone(path), source, proof, nullProof}
	step := rewriteStep{path: slices.Clone(path), source: source, literal: literal, proof: proof, certificate: certificate}
	*steps = append(*steps, step)
	return literal, nil
}

// Verifies certificate ownership, occurrence binding and both branch associations before publication.
func (a *rewriteAttempt) checkCertificate(step rewriteStep) error {
	c := step.certificate
	if c == nil || c.owner != a || c.target != step.source || !slices.Equal(c.path, step.path) || !step.literal.Value().Bool() {
		return invalidAttempt("foreign conjunct certificate")
	}
	if err := checkConjunct(a.source, guardCandidate{conjunctOccurrence: conjunctOccurrence{c.path, c.target}}); err != nil {
		return err
	}
	proof := c.trueProof
	truth, known := proof.Truth().Get()
	if proof.Kind() != scoped.KnownTruth || !known || truth != semantics.True || proof.InputDomain() != a.input || proof.Summary() != step.proof.Summary() {
		return invalidAttempt("invalid conjunct True evidence")
	}
	if !proofDependency(proof, a.premise, semantics.True) {
		return invalidAttempt("foreign conjunct True dependency")
	}
	branch, _ := a.nullRestriction.Get()
	null := c.nullProof
	if !proofDependency(null, a.premise, semantics.Null) {
		return invalidAttempt("foreign conjunct NULL dependency")
	}
	if branch.Kind() == scoped.Unreachable {
		if null.Kind() != scoped.Unreachable || null.InputDomain() != a.original || null.Summary() != a.guard.summary {
			return invalidAttempt("invalid unreachable NULL evidence")
		}
	} else {
		domain, _ := branch.RestrictedDomain().Get()
		if null.Kind() != scoped.KnownNonFalse || null.InputDomain() != domain || null.Summary() != proof.Summary() {
			return invalidAttempt("invalid non-False NULL evidence")
		}
	}
	return nil
}

// Requires exactly the retained occurrence and the requested alternative outcome.
func proofDependency(proof scoped.ScopedConclusion, premise *scoped.Premise, outcome semantics.TruthValue) bool {
	return proof.PremiseOutcomeCount() == 1 && proof.PremiseOutcomeAt(0).Premise().EqualsTo(premise) && proof.PremiseOutcomeAt(0).Outcome() == outcome
}
