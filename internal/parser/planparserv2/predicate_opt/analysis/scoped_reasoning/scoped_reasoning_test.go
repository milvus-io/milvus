package scoped_reasoning_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	inputs "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/input_value_set"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/scoped_reasoning"
	finite "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func reference(typ *semantics.Type, id int64) *expressions.ReferenceExpression {
	return expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: id, DataType: typ.Kind(), Nullable: typ.Nullable()}, typ, "x")
}

func region(t *testing.T, typ *semantics.Type, mask int) *inputs.InputValueSet {
	t.Helper()
	var entries []*semantics.Value
	for i := 0; i < 2; i++ {
		if mask&(1<<i) != 0 {
			entries = append(entries, semantics.NewBool(semantics.BoolType, i == 1))
		}
	}
	set, err := finite.NewEquatableValueSet(semantics.BoolType, entries)
	require.NoError(t, err)
	result, err := inputs.NewInputValueSet(typ, set, mask&4 != 0)
	require.NoError(t, err)
	return result
}

func premiseOutcome(t *testing.T, p *scoped.Premise, v semantics.TruthValue) *scoped.PremiseOutcome {
	t.Helper()
	return scoped.NewPremiseOutcome(p, v)
}

// Exhausts all three-valued assignments and input subsets, separating absent proof, known NULL and unreachable input.
func TestProofAndRestriction(t *testing.T) {
	typ := semantics.BoolTypeNullable
	operand := reference(typ, 1)
	scope := scoped.NewScope()
	premise := scope.RegisterPremise(operand)
	for code := 0; code < 27; code++ {
		masks := [3]int{}
		n := code
		for i := 0; i < 3; i++ {
			masks[n%3] |= 1 << i
			n /= 3
		}
		// The source fixture tests representation and query algebra; exactness remains a producer obligation.
		summary := facts.NewPredicateSummary(operand, region(t, typ, masks[semantics.True]), region(t, typ, masks[semantics.Null]), operand)
		for mask := 0; mask < 8; mask++ {
			domain := scoped.NewInputDomain(scope, operand, region(t, typ, mask), nil)
			for _, query := range []struct {
				run  func(*facts.PredicateSummary, *scoped.InputDomain) utils.Optional[scoped.ScopedConclusion]
				mode int
			}{{scoped.ProveUniformTruth, 0}, {scoped.ProveTrue, 1}, {scoped.ProveNonFalse, 2}} {
				result := query.run(summary, domain)
				proof, present := result.Get()
				uniform := -1
				for truth, outcomes := range masks {
					if mask != 0 && mask&^outcomes == 0 {
						uniform = truth
					}
				}
				want := mask == 0 || query.mode == 0 && uniform >= 0 || query.mode == 1 && uniform == int(semantics.True) || query.mode == 2 && mask&masks[semantics.False] == 0
				require.Equal(t, want, present)
				if !present {
					continue
				}
				require.Same(t, summary, proof.Summary())
				require.Same(t, domain, proof.InputDomain())
				require.Same(t, scope, proof.Scope())
				require.Zero(t, proof.PremiseOutcomeCount())
				_, restricted := proof.RestrictedDomain().Get()
				require.False(t, restricted)
				truth, known := proof.Truth().Get()
				if mask == 0 {
					require.Equal(t, scoped.Unreachable, proof.Kind())
					require.False(t, known)
				} else if query.mode == 2 {
					require.Equal(t, scoped.KnownNonFalse, proof.Kind())
					require.False(t, known)
				} else {
					require.Equal(t, scoped.KnownTruth, proof.Kind())
					require.True(t, known)
					require.Equal(t, semantics.TruthValue(uniform), truth)
				}
			}
			for outcome := semantics.False; outcome <= semantics.Null; outcome++ {
				conclusion := scoped.RestrictToOutcome(summary, domain, premise, outcome)
				require.Same(t, domain, conclusion.InputDomain())
				require.Equal(t, 1, conclusion.PremiseOutcomeCount())
				require.Equal(t, outcome, conclusion.PremiseOutcomeAt(0).Outcome())
				require.Same(t, premise, conclusion.PremiseOutcomeAt(0).Premise())
				conclusion.PremiseOutcomes()[0] = nil
				require.NotNil(t, conclusion.PremiseOutcomeAt(0))
				_, known := conclusion.Truth().Get()
				require.False(t, known)
				restricted, present := conclusion.RestrictedDomain().Get()
				selected := mask & masks[outcome]
				if selected == 0 {
					require.Equal(t, scoped.Unreachable, conclusion.Kind())
					require.False(t, present)
				} else {
					require.Equal(t, scoped.RestrictedDomain, conclusion.Kind())
					require.True(t, present)
					require.True(t, restricted.InputSet().EqualsTo(region(t, typ, selected)))
					require.Equal(t, outcome, restricted.PremiseOutcomeAt(0).Outcome())
					proof := scoped.ProveUniformTruth(summary, restricted)
					p, ok := proof.Get()
					require.True(t, ok)
					truth, ok := p.Truth().Get()
					require.True(t, ok)
					require.Equal(t, outcome, truth)
					require.Equal(t, 1, p.PremiseOutcomeCount())
				}
			}
		}
	}
}

// Scope/occurrence identity survives token copies but never collapses separate registrations or mutable slice views.
func TestIdentityAndAssociations(t *testing.T) {
	typ := semantics.BoolTypeNullable
	x := reference(typ, 1)
	scope := scoped.NewScope()
	foreign := scoped.NewScope()
	require.False(t, scope.EqualsTo(foreign))
	scopeCopy := *scope
	require.True(t, scope.EqualsTo(&scopeCopy))
	p := scope.RegisterPremise(x)
	q := scope.RegisterPremise(x)
	require.False(t, p.EqualsTo(q))
	pCopy := *p
	require.True(t, p.EqualsTo(&pCopy))
	require.Same(t, x, p.Expression())
	a := premiseOutcome(t, p, semantics.True)
	same := premiseOutcome(t, &pCopy, semantics.True)
	other := premiseOutcome(t, q, semantics.True)
	require.True(t, a.EqualsTo(same))
	require.False(t, a.EqualsTo(premiseOutcome(t, p, semantics.Null)))
	labels := []*scoped.PremiseOutcome{a, same, other}
	domain := scoped.NewInputDomainWithPremiseOutcomes(scope, x, region(t, typ, 7), labels)
	labels[0] = nil
	domain.PremiseOutcomes()[0] = nil
	require.Equal(t, 2, domain.PremiseOutcomeCount())
	require.Same(t, a, domain.PremiseOutcomeAt(0))
	require.Same(t, other, domain.PremiseOutcomeAt(1))
	if assertions.Enabled {
		require.Panics(t, func() {
			scoped.NewInputDomainWithPremiseOutcomes(scope, x, region(t, typ, 7), []*scoped.PremiseOutcome{a, premiseOutcome(t, p, semantics.Null)})
		})
	}
	foreignPremise := foreign.RegisterPremise(x)
	if assertions.Enabled {
		require.Panics(t, func() { scoped.NewInputDomain(scope, x, region(t, typ, 7), []*scoped.Premise{foreignPremise}) })
	}
	if assertions.Enabled {
		require.Panics(t, func() { scoped.NewInputDomain(scope, x, region(t, semantics.BoolType, 3), nil) })
	}
	if assertions.Enabled {
		require.Panics(t, func() { scope.RegisterPremise(reference(semantics.Int64Type, 2)) })
		require.Panics(t, func() { scope.RegisterPremise(nil) })
	}
	if assertions.Enabled {
		require.Panics(t, func() { scoped.NewPremiseOutcome(p, semantics.TruthValue(99)) })
		require.Panics(t, func() { scoped.NewPremiseOutcome(nil, semantics.True) })
	}
	summary := facts.NewPredicateSummary(x, region(t, typ, 2), region(t, typ, 4), x)
	for _, operand := range []*expressions.ReferenceExpression{reference(typ, 2), reference(semantics.BoolType, 1)} {
		r := region(t, operand.Type(), 3)
		wrong := scoped.NewInputDomain(scope, operand, r, nil)
		for _, query := range []func(*facts.PredicateSummary, *scoped.InputDomain) utils.Optional[scoped.ScopedConclusion]{scoped.ProveUniformTruth, scoped.ProveTrue, scoped.ProveNonFalse} {
			if assertions.Enabled {
				require.Panics(t, func() { query(summary, wrong) })
			}
		}
		if assertions.Enabled {
			require.Panics(t, func() { scoped.RestrictToOutcome(summary, wrong, p, semantics.True) })
		}
	}
	if assertions.Enabled {
		require.Panics(t, func() { scoped.RestrictToOutcome(summary, domain, foreignPremise, semantics.True) })
	}
	wrongPremise := scope.RegisterPremise(reference(typ, 2))
	if assertions.Enabled {
		require.Panics(t, func() { scoped.RestrictToOutcome(summary, domain, wrongPremise, semantics.True) })
	}
	if assertions.Enabled {
		require.Panics(t, func() { scoped.RestrictToOutcome(summary, domain, p, semantics.Null) })
	}
	restricted := scoped.RestrictToOutcome(summary, domain, p, semantics.True)
	require.Equal(t, 2, restricted.PremiseOutcomeCount())
}

// A NULL outcome on a non-nullable predicate is representable as an unreachable restriction, never a truth proof.
func TestNonNullableNullRestriction(t *testing.T) {
	x := reference(semantics.BoolType, 1)
	scope := scoped.NewScope()
	sourceCopy := reference(semantics.BoolType, 1)
	premise := scope.RegisterPremise(sourceCopy)
	summary := facts.NewPredicateSummary(x, region(t, x.Type(), 2), region(t, x.Type(), 0), x)
	domain := scoped.NewInputDomain(scope, x, region(t, x.Type(), 3), nil)
	result := scoped.RestrictToOutcome(summary, domain, premise, semantics.Null)
	require.Equal(t, scoped.Unreachable, result.Kind())
	require.Equal(t, semantics.Null, result.PremiseOutcomeAt(0).Outcome())
	_, present := result.Truth().Get()
	require.False(t, present)
	require.Equal(t, 0, domain.PremiseOutcomeCount())
}
