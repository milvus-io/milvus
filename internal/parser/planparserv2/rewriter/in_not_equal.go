package rewriter

import (
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

type scalarValueKey struct {
	kind uint8
	bits uint64
	text string
}

// Concrete keys avoid boxing every IN value. Keep equalsGeneric's literal-kind
// distinctions, normalize signed zero, and leave NaN unmatchable.
func genericScalarKey(value *planpb.GenericValue) (scalarValueKey, bool) {
	if value == nil {
		return scalarValueKey{}, false
	}
	switch v := value.GetVal().(type) {
	case *planpb.GenericValue_BoolVal:
		key := scalarValueKey{kind: 1}
		if v.BoolVal {
			key.bits = 1
		}
		return key, true
	case *planpb.GenericValue_Int64Val:
		return scalarValueKey{kind: 2, bits: uint64(v.Int64Val)}, true
	case *planpb.GenericValue_FloatVal:
		if math.IsNaN(v.FloatVal) {
			return scalarValueKey{}, false
		}
		bits := uint64(0)
		if v.FloatVal != 0 {
			bits = math.Float64bits(v.FloatVal)
		}
		return scalarValueKey{kind: 3, bits: bits}, true
	case *planpb.GenericValue_StringVal:
		return scalarValueKey{kind: 4, text: v.StringVal}, true
	default:
		return scalarValueKey{}, false
	}
}

type inNotEqualGroup struct {
	col             *planpb.ColumnInfo
	termIdxs        []int
	term            *planpb.TermExpr
	equal           *planpb.UnaryRangeExpr
	equalIdx        int
	exclusions      []exclusionOperand
	exclusionValues []*planpb.GenericValue
	hasNotIn        bool
}

type exclusionOperand struct {
	index    int
	valueEnd int
}

func collectInNotEqualGroups(parts []*planpb.Expr, op planpb.BinaryExpr_BinaryOp) map[string]*inNotEqualGroup {
	groups := make(map[string]*inNotEqualGroup)
	hasSupportedExclusions := false
	for i, part := range parts {
		var col *planpb.ColumnInfo
		var term *planpb.TermExpr
		var exclusions []*planpb.GenericValue
		var notIn bool
		var key string
		var ok bool
		switch node := part.GetExpr().(type) {
		case *planpb.Expr_TermExpr:
			term = node.TermExpr
			if term.GetIsInField() {
				continue
			}
			col = term.GetColumnInfo()
			key, ok = termGroupKey(term)
		case *planpb.Expr_UnaryRangeExpr:
			predicate := node.UnaryRangeExpr
			if predicate.GetOp() != planpb.OpType_NotEqual {
				continue
			}
			col = predicate.GetColumnInfo()
			exclusions = []*planpb.GenericValue{predicate.GetValue()}
			key, ok = valueGroupKey(col, predicate.GetValue())
		case *planpb.Expr_UnaryExpr:
			// The parser represents a multi-value NOT IN as NOT(TermExpr).
			if node.UnaryExpr.GetOp() != planpb.UnaryExpr_Not {
				continue
			}
			excludedTerm := node.UnaryExpr.GetChild().GetTermExpr()
			col = excludedTerm.GetColumnInfo()
			if excludedTerm.GetIsInField() || !supportsSetAndPointRangeRewrite(col) {
				continue
			}
			key, ok = termGroupKey(excludedTerm)
			exclusions = excludedTerm.GetValues()
			notIn = true
		default:
			continue
		}
		if !ok {
			continue
		}
		group := groups[key]
		if group == nil {
			group = &inNotEqualGroup{col: col}
			groups[key] = group
		}
		if term != nil {
			group.termIdxs = append(group.termIdxs, i)
			group.term = term
		} else {
			if len(group.exclusionValues) == 0 {
				// Borrow the first list without letting subsequent appends modify it.
				group.exclusionValues = slices.Clip(exclusions)
			} else {
				group.exclusionValues = append(group.exclusionValues, exclusions...)
			}
			group.exclusions = append(group.exclusions, exclusionOperand{index: i, valueEnd: len(group.exclusionValues)})
			group.hasNotIn = group.hasNotIn || notIn
			hasSupportedExclusions = hasSupportedExclusions || supportsSetAndPointRangeRewrite(col)
		}
	}
	if hasSupportedExclusions {
		// An equality is a singleton inclusion, including an IN normalized by
		// the visitor. OR can subtract it along with an explicit IN.
		for i, part := range parts {
			equal := part.GetUnaryRangeExpr()
			col := equal.GetColumnInfo()
			if equal.GetOp() != planpb.OpType_Equal || !supportsSetAndPointRangeRewrite(col) || !valueMatchesType(col, col.GetDataType(), equal.GetValue()) {
				continue
			}
			key, ok := valueGroupKey(col, equal.GetValue())
			group := groups[key]
			if ok && group != nil && len(group.exclusions) > 0 && group.equal == nil &&
				(len(group.termIdxs) == 0 || (op == planpb.BinaryExpr_LogicalOr && group.hasNotIn)) {
				group.equal = equal
				group.equalIdx = i
			}
		}
	}
	return groups
}

func canCombineInNotEqual(group *inNotEqualGroup, included []*planpb.GenericValue) bool {
	col := group.col
	if col.GetDataType() == schemapb.DataType_Float ||
		(col.GetIsElementLevel() && effectiveDataType(col) == schemapb.DataType_Float) {
		// Segcore narrows these literals to float32. Comparing their original
		// float64 values here could remove the wrong values or predicates.
		return false
	}
	kind := valueCase(included[0])
	for _, values := range [][]*planpb.GenericValue{included, group.exclusionValues} {
		for _, value := range values {
			if valueCaseWithNil(value) != kind || !canRewriteNotEqual(col, value) {
				return false
			}
			if kind == "float" && math.IsNaN(value.GetFloatVal()) {
				// In particular, JSON NaN comparisons cannot use this algebra.
				return false
			}
		}
	}
	return true
}

func newNotInExpr(col *planpb.ColumnInfo, values []*planpb.GenericValue) *planpb.Expr {
	if len(values) == 1 {
		return newUnaryRangeExpr(col, planpb.OpType_NotEqual, values[0])
	}
	return notExpr(newTermExpr(col, values))
}

// OR of exclusions excludes only values common to every exclusion list.
// An included value makes that value eligible even if every list excludes it.
func combineOrWithNotIn(group *inNotEqualGroup) *planpb.Expr {
	if !canBuildTermExpr(group.exclusionValues...) || !valueMatchesType(group.col, group.col.GetDataType(), group.exclusionValues[0]) {
		return nil
	}
	kind := valueCase(group.exclusionValues[0])
	lists := make([][]*planpb.GenericValue, 0, len(group.exclusions))
	start := 0
	for _, operand := range group.exclusions {
		lists = append(lists, group.exclusionValues[start:operand.valueEnd])
		start = operand.valueEnd
	}
	excluded, ok := intersectSortedTermValues(lists)
	if !ok {
		return nil
	}
	if included := group.term.GetValues(); len(excluded) != 0 && (len(included) != 0 || group.equal != nil) {
		if len(included) != 0 && valueCase(included[0]) != kind {
			return nil
		}
		difference := make([]*planpb.GenericValue, 0, len(excluded))
		j := 0
		for _, value := range excluded {
			if group.equal != nil && equalsGeneric(group.equal.GetValue(), value) {
				continue
			}
			for j < len(included) && compareSortedTermValue(kind, included[j], value) < 0 {
				j++
			}
			if j == len(included) || !equalsGeneric(included[j], value) {
				difference = append(difference, value)
			}
		}
		excluded = difference
	}
	if len(excluded) == 0 {
		if canFoldPredicateToBoolConstant(group.col) {
			return newAlwaysTrueExpr()
		}
		return nil
	}
	return newNotInExpr(group.col, excluded)
}

func (v *visitor) combineAndInWithNotEqual(parts []*planpb.Expr) []*planpb.Expr {
	return combineInNotEqual(parts, planpb.BinaryExpr_LogicalAnd)
}

func (v *visitor) combineOrInWithNotEqual(parts []*planpb.Expr) []*planpb.Expr {
	return combineInNotEqual(parts, planpb.BinaryExpr_LogicalOr)
}

// Build the exclusion set once and scan each IN list once: expected O(M+K)
// membership work for M IN values and K excluded values, using O(K) extra space.
func combineInNotEqual(parts []*planpb.Expr, op planpb.BinaryExpr_BinaryOp) []*planpb.Expr {
	groups := collectInNotEqualGroups(parts, op)
	removed := make([]bool, len(parts))
	replacements := make(map[int]*planpb.Expr)
	changed := false
	for _, group := range groups {
		// Nullable/missing-path intersections can leave multiple IN constraints.
		// Do not consume them while inspecting only the last one's values.
		if len(group.exclusions) == 0 || len(group.termIdxs) > 1 {
			continue
		}
		if group.hasNotIn && op == planpb.BinaryExpr_LogicalOr {
			if len(group.termIdxs) == 0 && group.equal == nil && len(group.exclusions) == 1 {
				continue
			}
			replacement := combineOrWithNotIn(group)
			if replacement == nil {
				continue
			}
			replacements[group.exclusions[0].index] = replacement
			for _, operand := range group.exclusions {
				removed[operand.index] = true
			}
			if len(group.termIdxs) == 1 {
				removed[group.termIdxs[0]] = true
			}
			if group.equal != nil {
				removed[group.equalIdx] = true
			}
			changed = true
			continue
		}
		if len(group.termIdxs) == 0 && group.equal == nil {
			if group.hasNotIn && len(group.exclusions) > 1 &&
				canBuildTermExpr(group.exclusionValues...) && valueMatchesType(group.col, group.col.GetDataType(), group.exclusionValues[0]) {
				// Multiple exclusions already required a copy of the first list.
				values := sortGenericValues(group.exclusionValues)
				replacements[group.exclusions[0].index] = newNotInExpr(group.col, values)
				for _, operand := range group.exclusions {
					removed[operand.index] = true
				}
				changed = true
			}
			continue
		}
		termIdx := group.equalIdx
		values := group.term.GetValues()
		if len(group.termIdxs) == 1 {
			termIdx = group.termIdxs[0]
		} else {
			values = []*planpb.GenericValue{group.equal.GetValue()}
		}
		if !canCombineInNotEqual(group, values) {
			continue
		}
		// A single != already needs only one comparison per IN value.
		// Avoid hashing overhead for that common case.
		single := len(group.exclusionValues) == 1
		var exclusions map[scalarValueKey]struct{}
		if !single {
			exclusions = make(map[scalarValueKey]struct{}, len(group.exclusionValues))
			for _, value := range group.exclusionValues {
				key, _ := genericScalarKey(value)
				exclusions[key] = struct{}{}
			}
		}
		if op == planpb.BinaryExpr_LogicalAnd {
			filtered := make([]*planpb.GenericValue, 0, len(values))
			for _, value := range values {
				excluded := false
				if single {
					excluded = equalsGeneric(value, group.exclusionValues[0])
				} else {
					key, _ := genericScalarKey(value)
					_, excluded = exclusions[key]
				}
				if !excluded {
					filtered = append(filtered, value)
				}
			}
			if len(filtered) == 0 && !canFoldPredicateToBoolConstant(group.col) {
				continue
			}
			if len(filtered) == 0 {
				replacements[termIdx] = newAlwaysFalseExpr()
			} else if len(filtered) != len(values) {
				replacements[termIdx] = newTermExpr(group.col, filtered)
			}
		} else {
			containsAny := false
			for _, value := range values {
				found := false
				if single {
					found = equalsGeneric(value, group.exclusionValues[0])
				} else {
					key, _ := genericScalarKey(value)
					_, found = exclusions[key]
				}
				if found {
					containsAny = true
					break
				}
			}
			if !containsAny {
				// IN implies every surviving !=, so it is redundant under OR.
				removed[termIdx] = true
				changed = true
				continue
			}
			if !canFoldPredicateToBoolConstant(group.col) {
				continue
			}
			replacements[termIdx] = newAlwaysTrueExpr()
		}
		for _, operand := range group.exclusions {
			removed[operand.index] = true
		}
		changed = true
	}
	if !changed {
		return parts
	}
	// Keep unaffected predicates in source order rather than map iteration order.
	result := make([]*planpb.Expr, 0, len(parts))
	for i, part := range parts {
		if replacement := replacements[i]; replacement != nil {
			result = append(result, replacement)
		} else if !removed[i] {
			result = append(result, part)
		}
	}
	return result
}
