package expression_matcher

import (
	"cmp"
	"slices"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/expression_fingerprint"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
)

// Matches immutable expressions by complete identity, without authorizing rewrites.
// Retains fingerprint caches and is not safe for concurrent use.
type ExpressionMatcher struct {
	// Memoized fingerprints; replaceable locally in tests to force collisions.
	hash func(expressions.Expression) expression_fingerprint.Fingerprint
}

// Bounds direct comparisons; larger inputs retain fingerprint filtering and sorted merging.
const smallSetSize = 4

// Retains one expression hasher for repeated candidate checks.
func NewExpressionMatcher() *ExpressionMatcher {
	hasher := &expression_fingerprint.ExpressionHasher{}
	return &ExpressionMatcher{hash: hasher.Hash}
}

// Reuses the cached fingerprint; matches still require exact equivalence checks.
// Scoped fingerprints are comparable only within this matcher.
func (m *ExpressionMatcher) Fingerprint(expr expressions.Expression) expression_fingerprint.Fingerprint {
	return m.hash(expr)
}

// Checks membership exactly, using fingerprints to filter larger candidate lists.
func (m *ExpressionMatcher) Contains(candidates []expressions.Expression, target expressions.Expression) bool {
	if len(candidates) <= smallSetSize {
		return containsDirect(candidates, target)
	}
	targetHash := m.hash(target)
	for _, candidate := range candidates {
		if m.hash(candidate) == targetHash && candidate.EquivalentConservatively(target) {
			return true
		}
	}
	return false
}

// Confirms membership without computing fingerprints.
func containsDirect(candidates []expressions.Expression, target expressions.Expression) bool {
	for _, candidate := range candidates {
		if candidate.EquivalentConservatively(target) {
			return true
		}
	}
	return false
}

// Returns distinct expressions in first-occurrence order without changing source operands.
// Retains the first representative of each equivalence class, checking fingerprint collisions exactly.
func (m *ExpressionMatcher) Deduplicate(operands []expressions.Expression) []expressions.Expression {
	if len(operands) <= smallSetSize {
		return deduplicateDirect(operands)
	}
	pairs := m.deduplicateFingerprinted(operands)
	restoreSourceOrder(pairs)
	return expressionsFromFingerprintPairs(pairs)
}

// Returns distinct expressions in unspecified order without changing source operands.
// Retains the first representative of each equivalence class, checking fingerprint collisions exactly.
func (m *ExpressionMatcher) DeduplicateUnstable(operands []expressions.Expression) []expressions.Expression {
	if len(operands) <= smallSetSize {
		return deduplicateDirect(operands)
	}
	return expressionsFromFingerprintPairs(m.deduplicateFingerprinted(operands))
}

// Keeps the first representative of each equivalence class in a private result slice.
func deduplicateDirect(operands []expressions.Expression) []expressions.Expression {
	result := make([]expressions.Expression, 0, len(operands))
	for _, operand := range operands {
		if !containsDirect(result, operand) {
			result = append(result, operand)
		}
	}
	return result
}

// Compacts distinct representatives within each fingerprint group.
func (m *ExpressionMatcher) deduplicateFingerprinted(operands []expressions.Expression) []fingerprintedExpression {
	pairs := m.sortedFingerprintPairs(operands)
	// Compact distinct representatives in place, comparing only within the current group.
	start, count := 0, 0
	for _, pair := range pairs {
		if count == 0 || pairs[count-1].fingerprint != pair.fingerprint {
			start = count
		}
		duplicate := false
		for _, candidate := range pairs[start:count] {
			if candidate.expression.EquivalentConservatively(pair.expression) {
				duplicate = true
				break
			}
		}
		if !duplicate {
			pairs[count] = pair
			count++
		}
	}
	return pairs[:count]
}

// Returns matching left-hand occurrences in source order without changing inputs.
// Preserves representatives and multiplicity; fingerprint matches require exact equivalence.
func (m *ExpressionMatcher) Intersect(left, right []expressions.Expression) []expressions.Expression {
	if len(left) == 0 || len(right) == 0 {
		return nil
	}
	if len(left) <= smallSetSize && len(right) <= smallSetSize {
		return filterDirect(left, right, true)
	}
	pairs := m.intersectAllFingerprinted(left, right)
	restoreSourceOrder(pairs)
	return expressionsFromFingerprintPairs(pairs)
}

// Returns matching left-hand occurrences in unspecified order without changing inputs.
// Preserves representatives and multiplicity; fingerprint matches require exact equivalence.
func (m *ExpressionMatcher) IntersectUnstable(left, right []expressions.Expression) []expressions.Expression {
	if len(left) == 0 || len(right) == 0 {
		return nil
	}
	if len(left) <= smallSetSize && len(right) <= smallSetSize {
		return filterDirect(left, right, true)
	}
	return expressionsFromFingerprintPairs(m.intersectAllFingerprinted(left, right))
}

// Counts matching left-hand occurrences without restoring order or allocating an expression result.
// Preserves left multiplicity; use distinct inputs when interpreting the count as set cardinality.
func (m *ExpressionMatcher) IntersectionSize(left, right []expressions.Expression) int {
	if len(left) <= smallSetSize && len(right) <= smallSetSize {
		count := 0
		for _, operand := range left {
			if containsDirect(right, operand) {
				count++
			}
		}
		return count
	}
	if len(left) == 0 || len(right) == 0 {
		return 0
	}
	return len(intersectSortedFingerprintPairs(m.sortedFingerprintPairs(left), m.sortedFingerprintPairs(right)))
}

// Returns first-input occurrences present in every input, preserving order and multiplicity without changing sources.
// Returns nil for zero inputs or any empty input, and a copy for one input.
func (m *ExpressionMatcher) IntersectAll(inputs ...[]expressions.Expression) []expressions.Expression {
	if result, handled := tryIntersectAllDirect(inputs); handled {
		return result
	}
	pairs := m.intersectAllFingerprinted(inputs...)
	restoreSourceOrder(pairs)
	return expressionsFromFingerprintPairs(pairs)
}

// Returns first-input occurrences present in every input, preserving multiplicity without changing sources; result order is unspecified.
// Returns nil for zero inputs or any empty input, and a possibly reordered copy for one input.
func (m *ExpressionMatcher) IntersectAllUnstable(inputs ...[]expressions.Expression) []expressions.Expression {
	if result, handled := tryIntersectAllDirect(inputs); handled {
		return result
	}
	return expressionsFromFingerprintPairs(m.intersectAllFingerprinted(inputs...))
}

// Handles empty inputs, a single input, or small sets; reports when sorted merging is needed.
func tryIntersectAllDirect(inputs [][]expressions.Expression) ([]expressions.Expression, bool) {
	if len(inputs) == 0 {
		return nil, true
	}
	small := true
	for _, input := range inputs {
		if len(input) == 0 {
			return nil, true
		}
		small = small && len(input) <= smallSetSize
	}
	if len(inputs) == 1 {
		return slices.Clone(inputs[0]), true
	}
	if !small {
		return nil, false
	}
	var result []expressions.Expression
	for _, operand := range inputs[0] {
		matched := true
		for _, input := range inputs[1:] {
			if !containsDirect(input, operand) {
				matched = false
				break
			}
		}
		if matched {
			if result == nil {
				result = make([]expressions.Expression, 0, len(inputs[0]))
			}
			result = append(result, operand)
		}
	}
	return result, true
}

// Keeps intermediate intersections sorted by fingerprint and stops on an empty result.
func (m *ExpressionMatcher) intersectAllFingerprinted(inputs ...[]expressions.Expression) []fingerprintedExpression {
	if len(inputs) == 0 {
		return nil
	}
	for _, input := range inputs {
		if len(input) == 0 {
			return nil
		}
	}
	common := m.sortedFingerprintPairs(inputs[0])
	for _, input := range inputs[1:] {
		common = intersectSortedFingerprintPairs(common, m.sortedFingerprintPairs(input))
		if len(common) == 0 {
			return nil
		}
	}
	return common
}

// Compacts matching occurrences into the private left-hand pair slice.
// Both inputs must be sorted by fingerprint; the result retains that ordering.
func intersectSortedFingerprintPairs(leftPairs, rightPairs []fingerprintedExpression) []fingerprintedExpression {
	count := 0
	for i, j := 0, 0; i < len(leftPairs) && j < len(rightPairs); {
		switch leftPairs[i].fingerprint.Compare(rightPairs[j].fingerprint) {
		case -1:
			i++
		case 1:
			j++
		default:
			// Every left occurrence may match any member of the right collision group.
			end := j + 1
			for end < len(rightPairs) && rightPairs[end].fingerprint == rightPairs[j].fingerprint {
				end++
			}
			for i < len(leftPairs) && leftPairs[i].fingerprint == rightPairs[j].fingerprint {
				for _, candidate := range rightPairs[j:end] {
					if candidate.expression.EquivalentConservatively(leftPairs[i].expression) {
						leftPairs[count] = leftPairs[i]
						count++
						break
					}
				}
				i++
			}
			j = end
		}
	}
	if count == 0 {
		return nil
	}
	return leftPairs[:count]
}

// Returns left-hand occurrences absent from the right in source order without changing inputs.
// Removes all matching occurrences, preserving surviving representatives and multiplicity.
func (m *ExpressionMatcher) SetDifference(left, right []expressions.Expression) []expressions.Expression {
	if len(right) == 0 {
		return slices.Clone(left)
	}
	if len(left) <= smallSetSize && len(right) <= smallSetSize {
		return filterDirect(left, right, false)
	}
	pairs := m.setDifferenceFingerprinted(left, right)
	restoreSourceOrder(pairs)
	return expressionsFromFingerprintPairs(pairs)
}

// Returns left-hand occurrences absent from the right in unspecified order without changing inputs.
// Removes all matching occurrences, preserving surviving representatives and multiplicity.
func (m *ExpressionMatcher) SetDifferenceUnstable(left, right []expressions.Expression) []expressions.Expression {
	if len(right) == 0 {
		return slices.Clone(left)
	}
	if len(left) <= smallSetSize && len(right) <= smallSetSize {
		return filterDirect(left, right, false)
	}
	return expressionsFromFingerprintPairs(m.setDifferenceFingerprinted(left, right))
}

// Compacts unmatched left-hand occurrences, checking exact equivalence within matching fingerprint groups.
func (m *ExpressionMatcher) setDifferenceFingerprinted(left, right []expressions.Expression) []fingerprintedExpression {
	if len(left) == 0 {
		return nil
	}
	leftPairs, rightPairs := m.sortedFingerprintPairs(left), m.sortedFingerprintPairs(right)
	count, i, j := 0, 0, 0
	for i < len(leftPairs) && j < len(rightPairs) {
		switch leftPairs[i].fingerprint.Compare(rightPairs[j].fingerprint) {
		case -1:
			leftPairs[count] = leftPairs[i]
			count++
			i++
		case 1:
			j++
		default:
			end := j + 1
			for end < len(rightPairs) && rightPairs[end].fingerprint == rightPairs[j].fingerprint {
				end++
			}
			for i < len(leftPairs) && leftPairs[i].fingerprint == rightPairs[j].fingerprint {
				matched := false
				for _, candidate := range rightPairs[j:end] {
					if candidate.expression.EquivalentConservatively(leftPairs[i].expression) {
						matched = true
						break
					}
				}
				if !matched {
					leftPairs[count] = leftPairs[i]
					count++
				}
				i++
			}
			j = end
		}
	}
	// Once the right side is exhausted, all remaining left occurrences survive.
	count += copy(leftPairs[count:], leftPairs[i:])
	if count == 0 {
		return nil
	}
	return leftPairs[:count]
}

// Selects matching or unmatched left occurrences without changing either source slice.
func filterDirect(left, right []expressions.Expression, retainMatches bool) []expressions.Expression {
	var result []expressions.Expression
	for _, operand := range left {
		if containsDirect(right, operand) == retainMatches {
			if result == nil {
				result = make([]expressions.Expression, 0, len(left))
			}
			result = append(result, operand)
		}
	}
	return result
}

// Pairs an expression with its fingerprint and original position.
type fingerprintedExpression struct {
	expression  expressions.Expression
	fingerprint expression_fingerprint.Fingerprint
	index       int
}

// Hashes each occurrence once and sorts a private copy, retaining source order within ties.
func (m *ExpressionMatcher) sortedFingerprintPairs(operands []expressions.Expression) []fingerprintedExpression {
	pairs := make([]fingerprintedExpression, len(operands))
	for i, operand := range operands {
		pairs[i] = fingerprintedExpression{expression: operand, fingerprint: m.hash(operand), index: i}
	}
	slices.SortFunc(pairs, func(a, b fingerprintedExpression) int {
		if order := a.fingerprint.Compare(b.fingerprint); order != 0 {
			return order
		}
		return cmp.Compare(a.index, b.index)
	})
	return pairs
}

// Restores source order only for callers that require it.
func restoreSourceOrder(pairs []fingerprintedExpression) {
	slices.SortFunc(pairs, func(a, b fingerprintedExpression) int {
		return cmp.Compare(a.index, b.index)
	})
}

// Selects expressions directly from the pairs, preserving nil results.
func expressionsFromFingerprintPairs(pairs []fingerprintedExpression) []expressions.Expression {
	if pairs == nil {
		return nil
	}
	result := make([]expressions.Expression, len(pairs))
	for i, pair := range pairs {
		result[i] = pair.expression
	}
	return result
}
