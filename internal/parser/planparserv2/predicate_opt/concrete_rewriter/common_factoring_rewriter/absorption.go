package common_factoring_rewriter

import "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"

// Small regions avoid fingerprinting solely for containment filtering.
const absorptionSignatureThreshold = 16

// Keeps the original group separate from its eligible factor set.
type absorptionGroup struct {
	// First-occurrence representatives of admitted factors.
	factors []expressions.Expression
	// Rejects impossible subsets; all groups retain zero when filtering is disabled.
	signature uint64
	// Every operand must be admitted before this group can absorb another.
	allOperandsAdmitted bool
}

// Removes supersets under either Boolean operator without changing surviving groups.
func (r *CommonFactoringRewriter) absorb(node *expressions.LogicalExpression) (expressions.Expression, error) {
	if node.Operator() == expressions.Not {
		return node, nil
	}
	// 1. Build admitted factor sets without changing the original groups.
	groups, err := r.absorptionGroups(node)
	if err != nil {
		return nil, err
	}
	// 2. Find subset pairs, preferring the first occurrence for equal groups.
	removed, err := r.findAbsorbedGroups(node, groups)
	if err != nil {
		return nil, err
	}
	// 3. Rebuild survivors in source order.
	retained := make([]expressions.Expression, 0, len(groups))
	for i := range groups {
		if !removed[i] {
			retained = append(retained, node.ChildAt(i))
		}
	}
	if len(retained) == len(groups) {
		return node, nil
	}
	candidate := retained[0]
	if len(retained) > 1 {
		candidate = expressions.NewLogicalExpression(node.Operator(), retained)
	}
	return candidate, nil
}

// Converts each child using the operator opposite to the parent.
func (r *CommonFactoringRewriter) absorptionGroups(node *expressions.LogicalExpression) ([]absorptionGroup, error) {
	innerOp := expressions.And
	if node.Operator() == expressions.And {
		innerOp = expressions.Or
	}
	groups := make([]absorptionGroup, node.ChildCount())
	for i := range groups {
		group, err := r.absorptionGroup(node.ChildAt(i), innerOp)
		if err != nil {
			return nil, err
		}
		if len(groups) > absorptionSignatureThreshold {
			for _, factor := range group.factors {
				group.signature |= r.analyzer.matcher.Fingerprint(factor).Signature()
			}
		}
		groups[i] = group
	}
	return groups, nil
}

// Builds distinct admitted factors from a child and records whether every operand is eligible.
// Splits children with the supplied operator; treats other expressions as singleton groups.
func (r *CommonFactoringRewriter) absorptionGroup(child expressions.Expression, innerOp expressions.LogicalOperator) (absorptionGroup, error) {
	operands := []expressions.Expression{child}
	if group, ok := child.(*expressions.LogicalExpression); ok && group.Operator() == innerOp {
		operands = group.Children()
	}
	result := absorptionGroup{allOperandsAdmitted: true}
	for _, operand := range operands {
		admitted, err := r.analyzer.isEligibleFactor(operand)
		if err != nil {
			return absorptionGroup{}, err
		}
		result.allOperandsAdmitted = result.allOperandsAdmitted && admitted
		if admitted {
			result.factors = append(result.factors, operand)
		}
	}
	result.factors = r.analyzer.matcher.DeduplicateUnstable(result.factors)
	return result, nil
}

// Rejects impossible absorption without treating a signature match as proof.
func (g absorptionGroup) mayAbsorb(other absorptionGroup) bool {
	return g.allOperandsAdmitted && len(g.factors) <= len(other.factors) &&
		g.signature&other.signature == g.signature
}

// Marks groups safely absorbed by a subset, preferring the earlier group for equal factor sets.
func (r *CommonFactoringRewriter) findAbsorbedGroups(node *expressions.LogicalExpression, groups []absorptionGroup) ([]bool, error) {
	removed := make([]bool, len(groups))
	for i := range groups {
		if removed[i] {
			continue
		}
		for j := i + 1; j < len(groups); j++ {
			if removed[j] {
				continue
			}
			iMayAbsorbJ := groups[i].mayAbsorb(groups[j])
			jMayAbsorbI := groups[j].mayAbsorb(groups[i])
			if !iMayAbsorbJ && !jMayAbsorbI {
				continue
			}
			common := r.analyzer.matcher.IntersectionSize(groups[i].factors, groups[j].factors)
			if common == 0 {
				continue
			}
			// Distinct factor sets satisfy A ⊆ B exactly when |A ∩ B| = |A|.
			keep, drop := i, j
			switch {
			case iMayAbsorbJ && common == len(groups[i].factors):
				// Prefer the earlier group when both sets are equal.
			case jMayAbsorbI && common == len(groups[j].factors):
				keep, drop = j, i
			default:
				continue
			}
			// Check omission safety and complete type for the affected pair before removal.
			source := expressions.NewLogicalExpression(node.Operator(), []expressions.Expression{node.ChildAt(i), node.ChildAt(j)})
			allowed, err := r.analyzer.isReplaceable(source, node.ChildAt(keep))
			if err != nil {
				return nil, err
			}
			if allowed {
				removed[drop] = true
				if drop == i {
					break
				}
			}
		}
	}
	return removed, nil
}
