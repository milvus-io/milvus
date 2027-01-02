package common_factoring_rewriter

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/expression_fingerprint"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
)

// Keeps source occurrences for rebuilding and a set view for intersection.
// With admitted scalar predicates A–E, the first two clauses share factors A and C:
//
//	(A OR A OR NOT B OR C) AND (C OR D OR A) AND E
//	→ (A OR C OR (NOT B AND D)) AND E
//
// Each clause has its own group; replacement still requires safety and type checks.
type factoringGroup struct {
	// Original ordered operands, including unsupported residuals and duplicates.
	// Above: [A, A, NOT B, C], [C, D, A], [E]; the selected clauses leave [NOT B] and [D].
	operands []expressions.Expression
	// Admitted factors in first-occurrence order.
	// Above: [A, C], [C, D, A], [E]; the selected clauses intersect to [A, C] in first-clause order.
	factors []expressions.Expression
}

// Greedily extracts the largest matching groups under AND or OR, breaking ties by first occurrence.
// Tries another candidate on refusal and recomputes candidates after each reduction.
func (r *CommonFactoringRewriter) extract(node *expressions.LogicalExpression) (expressions.Expression, error) {
	if node.Operator() == expressions.Not {
		return node, nil
	}
	for {
		// 1. Collect admitted factors from each clause and deduplicate in source order.
		groups, err := r.factoringGroups(node)
		if err != nil {
			return nil, err
		}
		var factors []expressions.Expression
		for _, group := range groups {
			factors = append(factors, group.factors...)
		}
		factors = r.analyzer.matcher.Deduplicate(factors)
		for {
			// 2. Pick the most frequent factor; stop when no factor spans multiple clauses.
			selected, picked := r.selectMostFrequentFactor(groups, factors)
			if len(selected) < 2 {
				return node, nil
			}
			// 3. Extract all shared factors from the selected clauses, checking safety and reduction.
			result, err := r.extractSelected(node, groups, selected)
			if err != nil {
				return nil, err
			}
			// 4. On refusal, discard this candidate and try the next most frequent factor.
			if result == node {
				factors = append(factors[:picked], factors[picked+1:]...)
				continue
			}
			// 5. Recompute candidates on a smaller region with the same operator; otherwise return the result.
			remaining, ok := result.(*expressions.LogicalExpression)
			if !ok || remaining.Operator() != node.Operator() || remaining.ChildCount() >= node.ChildCount() {
				return result, nil
			}
			node = remaining
			break
		}
	}
}

// Collects original operands and admitted factors without changing their order.
// For (A OR A OR NOT B OR C) AND (C OR D OR A) AND E, with admitted scalar A–E:
//
//	operands: [A, A, NOT B, C], [C, D, A], [E]
//	factors:  [A, C],          [C, D, A], [E]
//
// Outer AND splits OR clauses; outer OR similarly splits AND branches.
// An operand without the opposite operator remains a singleton group.
func (r *CommonFactoringRewriter) factoringGroups(node *expressions.LogicalExpression) ([]factoringGroup, error) {
	// 1. Choose the opposite operator: the example's outer AND contains OR clauses.
	inner := expressions.And
	if node.Operator() == expressions.And {
		inner = expressions.Or
	}
	// 2. Allocate one group per outer child: the two OR clauses and singleton E.
	groups := make([]factoringGroup, node.ChildCount())
	for i := range groups {
		// 3. Collect operands without deduplication: [A, A, NOT B, C], [C, D, A], [E].
		groups[i].operands = []expressions.Expression{node.ChildAt(i)}
		if child, ok := node.ChildAt(i).(*expressions.LogicalExpression); ok && child.Operator() == inner {
			groups[i].operands = child.Children()
		}
		// 4. Admit and deduplicate factors in order: [A, C], [C, D, A], [E].
		// NOT B remains an operand but is not a factor candidate.
		factors, err := r.analyzer.admittedFactors(groups[i].operands)
		if err != nil {
			return nil, err
		}
		groups[i].factors = factors
	}

	return groups, nil
}

// Builds and checks one selected group before replacing its original clauses.
// In the shared example, selected = [0, 1]; singleton E remains outside the selection.
func (r *CommonFactoringRewriter) extractSelected(node *expressions.LogicalExpression, groups []factoringGroup, selected []int) (expressions.Expression, error) {
	innerOp := expressions.And
	if node.Operator() == expressions.And {
		innerOp = expressions.Or
	}
	// 1. Intersect factors, preserving their order in the first selected group.
	// [A, C] intersected with [C, D, A] gives [A, C].
	factorSets := make([][]expressions.Expression, len(selected))
	for i, index := range selected {
		factorSets[i] = groups[index].factors
	}
	common := r.analyzer.matcher.IntersectAll(factorSets...)
	if len(common) == 0 {
		return node, nil
	}

	// 2. Remove common occurrences and build the candidate from ordered residuals.
	// [A, A, NOT B, C] and [C, D, A] leave [NOT B] and [D], removing both copies of A.
	var originals, residuals []expressions.Expression
	for _, index := range selected {
		originals = append(originals, node.ChildAt(index))
		residual := r.analyzer.matcher.SetDifference(groups[index].operands, common)
		if len(residual) > 0 {
			residuals = append(residuals, combineLogical(innerOp, residual))
		}
	}
	source := expressions.NewLogicalExpression(node.Operator(), originals)
	var candidate expressions.Expression
	if len(residuals) < len(selected) {
		// Empty residuals require absorption: A ∨ (A ∧ B) = A and A ∧ (A ∨ B) = A.
		// Simply omitting them would yield A ∧ B or A ∨ B; reuse omission-safety and type checks.
		var err error
		candidate, err = r.absorb(source)
		if err != nil {
			return nil, err
		}
	} else {
		// Join residuals with the outer AND, then common factors with the inner OR:
		// A OR C OR (NOT B AND D).
		operands := append([]expressions.Expression(nil), common...)
		operands = append(operands, combineLogical(node.Operator(), residuals))
		candidate = combineLogical(innerOp, operands)
	}
	// 3. Require omission safety, identical complete type and fewer predicate occurrences.
	// The selected clauses shrink from seven occurrences to four; safety and type must still hold.
	allowed, err := r.analyzer.isReplaceable(source, candidate)
	if err != nil {
		return nil, err
	}
	if !allowed || predicateOccurrences(candidate) >= predicateOccurrences(source) {
		return node, nil
	}

	// 4. Replace at the first selected position, preserving order and the final complete type.
	// Retain [A OR C OR (NOT B AND D), E], yielding (A OR C OR (NOT B AND D)) AND E.
	var retained []expressions.Expression
	next := 0
	for i := 0; i < node.ChildCount(); i++ {
		if next < len(selected) && i == selected[next] {
			if next == 0 {
				retained = append(retained, candidate)
			}
			next++
		} else {
			retained = append(retained, node.ChildAt(i))
		}
	}
	result := combineLogical(node.Operator(), retained)
	if !result.Type().Equal(node.Type()) {
		return node, nil
	}
	return result, nil
}

// Chooses f⋆ = argmax (f ∈ factors) |{g ∈ groups : f ∈ g.factors}|, breaking ties by first occurrence,
// and returns the matching group indices and factor index; no matches yields (nil, -1).
func (r *CommonFactoringRewriter) selectMostFrequentFactor(groups []factoringGroup, factors []expressions.Expression) ([]int, int) {
	if len(factors) == 0 {
		return nil, -1
	}
	if len(groups) > factorIndexThreshold {
		return r.selectMostFrequentFactorIndexed(groups, factors)
	}
	return r.selectMostFrequentFactorDirect(groups, factors)
}

func (r *CommonFactoringRewriter) selectMostFrequentFactorDirect(groups []factoringGroup, factors []expressions.Expression) ([]int, int) {
	var selected []int
	picked := -1
	for index, factor := range factors {
		// Collect the group indices containing this factor.
		var occurrences []int
		for i, group := range groups {
			if r.analyzer.matcher.Contains(group.factors, factor) {
				occurrences = append(occurrences, i)
			}
		}
		// Replace only on a larger count, retaining the first candidate on ties.
		if len(occurrences) > len(selected) {
			selected = occurrences
			picked = index
		}
	}
	return selected, picked
}

// Small regions avoid the allocation and hashing cost of an inverted index.
const factorIndexThreshold = 16

// Indexes branch membership with exact collision checks, retaining candidate and branch order.
func (r *CommonFactoringRewriter) selectMostFrequentFactorIndexed(groups []factoringGroup, factors []expressions.Expression) ([]int, int) {
	buckets := make(map[expression_fingerprint.Fingerprint][]int, len(factors))
	for i, factor := range factors {
		fingerprint := r.analyzer.matcher.Fingerprint(factor)
		buckets[fingerprint] = append(buckets[fingerprint], i)
	}
	occurrences := make([][]int, len(factors))
	for groupIndex, group := range groups {
		for _, operand := range group.factors {
			for _, index := range buckets[r.analyzer.matcher.Fingerprint(operand)] {
				if !operand.EquivalentConservatively(factors[index]) {
					continue
				}
				members := occurrences[index]
				if len(members) == 0 || members[len(members)-1] != groupIndex {
					occurrences[index] = append(members, groupIndex)
				}
			}
		}
	}
	var selected []int
	picked := -1
	for index, members := range occurrences {
		if len(members) > len(selected) {
			selected, picked = members, index
		}
	}
	return selected, picked
}

// Counts Boolean leaf occurrences, including repeated references to shared subtrees.
// In the shared example:
//
//	(A OR A OR NOT B OR C) AND (C OR D OR A) AND E → 8
//	(A OR C OR (NOT B AND D)) AND E              → 5
//
// NOT B contributes one occurrence; scalar calls and IN are each counted as one leaf.
func predicateOccurrences(node expressions.Expression) int {
	// 1. Stop at a nonlogical predicate without counting its arguments.
	group, ok := node.(*expressions.LogicalExpression)
	if !ok {
		return 1
	}
	// 2. Sum logical children by occurrence: both copies of A count, even if shared.
	count := 0
	for i := 0; i < group.ChildCount(); i++ {
		count += predicateOccurrences(group.ChildAt(i))
	}
	return count
}

// Reuses a singleton and flattens newly exposed same-operator chains otherwise.
// In the shared example, OR over [A, C, NOT B AND D] builds A OR C OR (NOT B AND D).
// AND over that result and E builds the final expression; a singleton [D] reuses D.
func combineLogical(operator expressions.LogicalOperator, children []expressions.Expression) expressions.Expression {
	// 1. A singleton residual needs no logical wrapper.
	if len(children) == 1 {
		return children[0]
	}
	// 2. Build the group and splice same-operator children; the residual AND stays inside OR.
	return flattenRegion(expressions.NewLogicalExpression(operator, children))
}

// Splices same-operator children in source order, preserving duplicates and boundaries.
// The shared example's first clause may arrive as A OR (A OR NOT B) OR C.
// Its children become [A, A, NOT B, C]; both copies of A and the NOT boundary remain.
// In A OR C OR (NOT B AND D), the inner AND remains a single child of OR.
func flattenRegion(node *expressions.LogicalExpression) *expressions.LogicalExpression {
	// 1. Keep NOT intact; flattening does not apply De Morgan's law.
	if node.Operator() == expressions.Not {
		return node
	}
	// 2. Reuse an already-flat region without allocating a child slice.
	nested := false
	for i := 0; i < node.ChildCount(); i++ {
		if group, ok := node.ChildAt(i).(*expressions.LogicalExpression); ok && group.Operator() == node.Operator() {
			nested = true
			break
		}
	}
	if !nested {
		return node
	}
	// 3. Recursively splice only matching operators, keeping encounter order and duplicates.
	var children []expressions.Expression
	var appendChild func(expressions.Expression)
	appendChild = func(child expressions.Expression) {
		if group, ok := child.(*expressions.LogicalExpression); ok && group.Operator() == node.Operator() {
			for i := 0; i < group.ChildCount(); i++ {
				appendChild(group.ChildAt(i))
			}
		} else {
			children = append(children, child)
		}
	}
	for i := 0; i < node.ChildCount(); i++ {
		appendChild(node.ChildAt(i))
	}
	// 4. Rebuild only when splicing changed the child count.
	if len(children) == node.ChildCount() {
		return node
	}
	return expressions.NewLogicalExpression(node.Operator(), children)
}
