package rewriter

import (
	"cmp"
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func (v *visitor) combineOrEqualsToIn(parts []*planpb.Expr) []*planpb.Expr {
	return applyOperandMerges(parts, planOrEqualsToIn(parts))
}

// planOrEqualsToIn returns the OR equality-to-IN merges of parts without
// applying them, so that a caller can apply them to a sublist.
func planOrEqualsToIn(parts []*planpb.Expr) []operandMerge {
	type group struct {
		col         *planpb.ColumnInfo
		values      []*planpb.GenericValue
		origIndices []int
	}
	groups := make(map[string]*group)
	for idx, e := range parts {
		u := e.GetUnaryRangeExpr()
		if u == nil || u.GetOp() != planpb.OpType_Equal || u.GetValue() == nil {
			continue
		}
		col := u.GetColumnInfo()
		if col == nil {
			continue
		}
		key, ok := valueGroupKey(col, u.GetValue())
		if !ok {
			continue
		}
		g, ok := groups[key]
		if !ok {
			g = &group{col: col, values: []*planpb.GenericValue{}, origIndices: []int{}}
			groups[key] = g
		}
		g.values = append(g.values, u.GetValue())
		g.origIndices = append(g.origIndices, idx)
	}
	var merges []operandMerge
	for _, g := range groups {
		if len(g.values) >= 2 {
			g.values = sortGenericValues(g.values)
			merges = append(merges, operandMerge{members: g.origIndices, expr: newTermExpr(g.col, g.values)})
		}
	}
	return merges
}

func (v *visitor) combineAndNotEqualsToNotIn(parts []*planpb.Expr) []*planpb.Expr {
	type group struct {
		col         *planpb.ColumnInfo
		values      []*planpb.GenericValue
		origIndices []int
	}
	groups := make(map[string]*group)
	for idx, e := range parts {
		u := e.GetUnaryRangeExpr()
		if u == nil || u.GetOp() != planpb.OpType_NotEqual || u.GetValue() == nil {
			continue
		}
		col := u.GetColumnInfo()
		if col == nil {
			continue
		}
		key, ok := valueGroupKey(col, u.GetValue())
		if !ok {
			continue
		}
		g, ok := groups[key]
		if !ok {
			g = &group{col: col, values: []*planpb.GenericValue{}, origIndices: []int{}}
			groups[key] = g
		}
		g.values = append(g.values, u.GetValue())
		g.origIndices = append(g.origIndices, idx)
	}
	var merges []operandMerge
	for _, g := range groups {
		if len(g.values) < 2 {
			continue
		}
		// This rewrite requires both an executable TermExpr and strict
		// != == NOT(==) semantics for every predicate under three-valued logic.
		if !canBuildTermExpr(g.values...) {
			continue
		}
		canRewrite := true
		for _, value := range g.values {
			if !canRewriteNotEqual(g.col, value) {
				canRewrite = false
				break
			}
		}
		if !canRewrite {
			continue
		}
		g.values = sortGenericValues(g.values)
		merges = append(merges, operandMerge{members: g.origIndices, expr: notExpr(newTermExpr(g.col, g.values))})
	}
	return applyOperandMerges(parts, merges)
}

func notExpr(child *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryExpr{
			UnaryExpr: &planpb.UnaryExpr{
				Op:    planpb.UnaryExpr_Not,
				Child: child,
			},
		},
	}
}

// AND: (a IN S) AND (a = v) with v in S -> a = v
func (v *visitor) combineAndInWithEqual(parts []*planpb.Expr) []*planpb.Expr {
	type agg struct {
		termIdxs []int
		eqIdxs   []int
		term     *planpb.TermExpr
		eqValues []*planpb.GenericValue
		col      *planpb.ColumnInfo
	}
	groups := map[string]*agg{}
	for idx, e := range parts {
		if te := e.GetTermExpr(); te != nil {
			k, ok := termGroupKey(te)
			if !ok {
				continue
			}
			g := groups[k]
			if g == nil {
				g = &agg{col: te.GetColumnInfo()}
			}
			g.termIdxs = append(g.termIdxs, idx)
			g.term = te
			groups[k] = g
			continue
		}
		if ue := e.GetUnaryRangeExpr(); ue != nil && ue.GetOp() == planpb.OpType_Equal && ue.GetValue() != nil && ue.GetColumnInfo() != nil {
			k, ok := valueGroupKey(ue.GetColumnInfo(), ue.GetValue())
			if !ok {
				continue
			}
			g := groups[k]
			if g == nil {
				g = &agg{col: ue.GetColumnInfo()}
			}
			g.eqIdxs = append(g.eqIdxs, idx)
			g.eqValues = append(g.eqValues, ue.GetValue())
			groups[k] = g
			continue
		}
	}
	var merges []operandMerge
	for _, g := range groups {
		if g.term == nil || len(g.eqIdxs) == 0 {
			continue
		}
		// An empty intersection on a nullable field or missing path leaves
		// multiple IN predicates intact. Checking only g.term (the last IN)
		// must not consume the other sets and lose their constraints.
		if len(g.termIdxs) != 1 {
			continue
		}
		members := append(slices.Clone(g.termIdxs), g.eqIdxs...)
		// Build set of eq values and check presence in term set.
		termVals := g.term.GetValues()
		eqUnique := []*planpb.GenericValue{}
		for _, ev := range g.eqValues {
			dup := false
			for _, u := range eqUnique {
				if equalsForColumn(g.col, u, ev) {
					dup = true
					break
				}
			}
			if !dup {
				eqUnique = append(eqUnique, ev)
			}
		}
		// If multiple different equals present, AND implies contradiction unless identical.
		if len(eqUnique) > 1 {
			if !canFoldPredicateToBoolConstant(g.col) {
				continue
			}
			// emit constant false
			merges = append(merges, operandMerge{members: members, expr: newAlwaysFalseExpr()})
			continue
		}
		// Single equal value
		ev := eqUnique[0]
		inSet := false
		for _, tv := range termVals {
			if equalsForColumn(g.col, tv, ev) {
				inSet = true
				break
			}
		}
		if !inSet && !canFoldPredicateToBoolConstant(g.col) {
			continue
		}
		if inSet {
			// reduce to equality
			merges = append(merges, operandMerge{members: members, expr: newUnaryRangeExpr(g.col, planpb.OpType_Equal, ev)})
		} else {
			// contradiction -> false
			merges = append(merges, operandMerge{members: members, expr: newAlwaysFalseExpr()})
		}
	}
	return applyOperandMerges(parts, merges)
}

// OR: (a IN S) OR (a = v) with v in S -> keep a IN S (drop equal)
// Optional extension (not enabled here): if v not in S, could union.
func (v *visitor) combineOrInWithEqual(parts []*planpb.Expr) []*planpb.Expr {
	type agg struct {
		termIdx int
		term    *planpb.TermExpr
		col     *planpb.ColumnInfo
		eqIdxs  []int
		eqVals  []*planpb.GenericValue
	}
	groups := map[string]*agg{}
	for idx, e := range parts {
		if te := e.GetTermExpr(); te != nil {
			k, ok := termGroupKey(te)
			if !ok {
				continue
			}
			g := groups[k]
			if g == nil {
				g = &agg{col: te.GetColumnInfo()}
				groups[k] = g
			}
			g.termIdx = idx
			g.term = te
			continue
		}
		if ue := e.GetUnaryRangeExpr(); ue != nil && ue.GetOp() == planpb.OpType_Equal && ue.GetValue() != nil && ue.GetColumnInfo() != nil {
			k, ok := valueGroupKey(ue.GetColumnInfo(), ue.GetValue())
			if !ok {
				continue
			}
			g := groups[k]
			if g == nil {
				g = &agg{col: ue.GetColumnInfo()}
				groups[k] = g
			}
			g.eqIdxs = append(g.eqIdxs, idx)
			g.eqVals = append(g.eqVals, ue.GetValue())
			continue
		}
	}
	var merges []operandMerge
	for _, g := range groups {
		if g.term == nil || len(g.eqIdxs) == 0 {
			continue
		}
		// union all equal values into term set; copy to avoid aliasing proto's backing array
		union := append([]*planpb.GenericValue(nil), g.term.GetValues()...)
		union = append(union, g.eqVals...)
		union = sortGenericValues(union)
		members := append([]int{g.termIdx}, g.eqIdxs...)
		merges = append(merges, operandMerge{members: members, expr: newTermExpr(g.col, union)})
	}
	return applyOperandMerges(parts, merges)
}

func resolveInRangeComparisonType(col *planpb.ColumnInfo, value *planpb.GenericValue) (schemapb.DataType, bool) {
	dt := effectiveDataType(col)
	if dt != schemapb.DataType_JSON {
		if !isSupportedScalarForRange(dt) || !valueMatchesType(col, dt, value) {
			return schemapb.DataType_None, false
		}
		return dt, true
	}

	// JSON is dynamically typed. Use the literal's exact kind instead of the
	// schema-level JSON type so cmpGeneric never treats an unsupported type as
	// equal. Keep int and float separate here to avoid losing int64 precision.
	switch valueCaseWithNil(value) {
	case "int64":
		return schemapb.DataType_Int64, true
	case "float":
		if math.IsNaN(value.GetFloatVal()) {
			return schemapb.DataType_None, false
		}
		return schemapb.DataType_Double, true
	case "string":
		return schemapb.DataType_VarChar, true
	default:
		return schemapb.DataType_None, false
	}
}

// AND: (a IN S) AND (range) -> filter S by range
func (v *visitor) combineAndInWithRange(parts []*planpb.Expr) []*planpb.Expr {
	type group struct {
		col            *planpb.ColumnInfo
		comparisonType schemapb.DataType
		comparable     bool
		termIdx        int
		term           *planpb.TermExpr
		lower          *planpb.GenericValue
		lowerInc       bool
		upper          *planpb.GenericValue
		upperInc       bool
		rangeIdxs      []int
	}
	groups := map[string]*group{}
	isRange := func(op planpb.OpType) bool {
		return op == planpb.OpType_GreaterThan || op == planpb.OpType_GreaterEqual || op == planpb.OpType_LessThan || op == planpb.OpType_LessEqual
	}
	for idx, e := range parts {
		if te := e.GetTermExpr(); te != nil {
			k, ok := termGroupKey(te)
			if !ok {
				continue
			}
			comparisonType, comparable := resolveInRangeComparisonType(te.GetColumnInfo(), te.GetValues()[0])
			for _, value := range te.GetValues()[1:] {
				valueType, ok := resolveInRangeComparisonType(te.GetColumnInfo(), value)
				if !ok || valueType != comparisonType {
					comparable = false
					break
				}
			}
			g := groups[k]
			if g == nil {
				g = &group{
					col:            te.GetColumnInfo(),
					comparisonType: comparisonType,
					comparable:     comparable,
				}
				groups[k] = g
			} else if !comparable || g.comparisonType != comparisonType {
				g.comparable = false
			}
			g.term = te
			g.termIdx = idx
			continue
		}
		if ue := e.GetUnaryRangeExpr(); ue != nil && isRange(ue.GetOp()) && ue.GetValue() != nil && ue.GetColumnInfo() != nil {
			k, ok := valueGroupKey(ue.GetColumnInfo(), ue.GetValue())
			if !ok {
				continue
			}
			comparisonType, comparable := resolveInRangeComparisonType(ue.GetColumnInfo(), ue.GetValue())
			g := groups[k]
			if g == nil {
				g = &group{
					col:            ue.GetColumnInfo(),
					comparisonType: comparisonType,
					comparable:     comparable,
				}
				groups[k] = g
			} else if !comparable || g.comparisonType != comparisonType {
				g.comparable = false
			}
			if g.comparable && (ue.GetOp() == planpb.OpType_GreaterThan || ue.GetOp() == planpb.OpType_GreaterEqual) {
				if g.lower == nil || cmpGeneric(g.comparisonType, ue.GetValue(), g.lower) > 0 || (cmpGeneric(g.comparisonType, ue.GetValue(), g.lower) == 0 && ue.GetOp() == planpb.OpType_GreaterThan && g.lowerInc) {
					g.lower = ue.GetValue()
					g.lowerInc = ue.GetOp() == planpb.OpType_GreaterEqual
				}
			} else if g.comparable {
				if g.upper == nil || cmpGeneric(g.comparisonType, ue.GetValue(), g.upper) < 0 || (cmpGeneric(g.comparisonType, ue.GetValue(), g.upper) == 0 && ue.GetOp() == planpb.OpType_LessThan && g.upperInc) {
					g.upper = ue.GetValue()
					g.upperInc = ue.GetOp() == planpb.OpType_LessEqual
				}
			}
			g.rangeIdxs = append(g.rangeIdxs, idx)
			continue
		}
	}
	var merges []operandMerge
	for _, g := range groups {
		if !g.comparable || g.term == nil || (g.lower == nil && g.upper == nil) {
			continue
		}
		termVals := g.term.GetValues()
		filtered := filterValuesByRange(g.comparisonType, termVals, g.lower, g.lowerInc, g.upper, g.upperInc)
		if len(filtered) == 0 && !canFoldPredicateToBoolConstant(g.col) {
			continue
		}
		members := append([]int{g.termIdx}, g.rangeIdxs...)
		if len(filtered) == 0 {
			// Empty IN list after filtering → AlwaysFalse
			merges = append(merges, operandMerge{members: members, expr: newAlwaysFalseExpr()})
		} else {
			merges = append(merges, operandMerge{members: members, expr: newTermExpr(g.col, filtered)})
		}
	}
	return applyOperandMerges(parts, merges)
}

// OR: (a IN S1) OR (a IN S2) -> a IN union(S1, S2)
func (v *visitor) combineOrInWithIn(parts []*planpb.Expr) []*planpb.Expr {
	type agg struct {
		col    *planpb.ColumnInfo
		idxs   []int
		values [][]*planpb.GenericValue
	}
	groups := map[string]*agg{}
	for idx, e := range parts {
		if te := e.GetTermExpr(); te != nil {
			k, ok := termGroupKey(te)
			if !ok {
				continue
			}
			g := groups[k]
			if g == nil {
				g = &agg{col: te.GetColumnInfo()}
				groups[k] = g
			}
			g.idxs = append(g.idxs, idx)
			g.values = append(g.values, te.GetValues())
		}
	}
	var merges []operandMerge
	for _, g := range groups {
		if len(g.idxs) <= 1 {
			continue
		}
		union := []*planpb.GenericValue{}
		for _, vs := range g.values {
			union = append(union, vs...)
		}
		union = sortGenericValues(union)
		merges = append(merges, operandMerge{members: g.idxs, expr: newTermExpr(g.col, union)})
	}
	return applyOperandMerges(parts, merges)
}

// AND: (a IN S1) AND (a IN S2) ... -> a IN intersection(S1, S2, ...)
func (v *visitor) combineAndInWithIn(parts []*planpb.Expr) []*planpb.Expr {
	type agg struct {
		col    *planpb.ColumnInfo
		idxs   []int
		values [][]*planpb.GenericValue
	}
	groups := map[string]*agg{}
	for idx, e := range parts {
		if te := e.GetTermExpr(); te != nil {
			k, ok := termGroupKey(te)
			if !ok {
				continue
			}
			g := groups[k]
			if g == nil {
				g = &agg{col: te.GetColumnInfo()}
				groups[k] = g
			}
			g.idxs = append(g.idxs, idx)
			g.values = append(g.values, te.GetValues())
		}
	}
	var merges []operandMerge
	for _, g := range groups {
		if len(g.idxs) <= 1 {
			continue
		}
		inter, ok := intersectSortedTermValuesForColumn(g.col, g.values)
		if !ok {
			continue
		}
		if len(inter) == 0 && !canFoldPredicateToBoolConstant(g.col) {
			continue
		}
		if len(inter) == 0 {
			merges = append(merges, operandMerge{members: g.idxs, expr: newAlwaysFalseExpr()})
		} else {
			merges = append(merges, operandMerge{members: g.idxs, expr: newTermExpr(g.col, inter)})
		}
	}
	return applyOperandMerges(parts, merges)
}

// intersectSortedTermValuesForColumn intersects normalized TermExpr value lists without
// mutating them. Unsupported values fall back to the original conjunction.
func intersectSortedTermValuesForColumn(col *planpb.ColumnInfo, valueSets [][]*planpb.GenericValue) ([]*planpb.GenericValue, bool) {
	if len(valueSets) == 0 || len(valueSets[0]) == 0 {
		return nil, false
	}
	kind := valueCaseWithNil(valueSets[0][0])
	switch kind {
	case "bool", "int64", "string":
	case "float":
		for _, values := range valueSets {
			for _, value := range values {
				if math.IsNaN(value.GetFloatVal()) {
					return nil, false
				}
			}
		}
	default:
		return nil, false
	}
	for _, values := range valueSets {
		if len(values) == 0 || !canBuildTermExpr(values...) || valueCaseWithNil(values[0]) != kind {
			return nil, false
		}
	}

	intersection := valueSets[0]
	for _, values := range valueSets[1:] {
		result := make([]*planpb.GenericValue, 0, min(len(intersection), len(values)))
		for i, j := 0, 0; i < len(intersection) && j < len(values); {
			switch compareSortedTermValueForColumn(col, kind, intersection[i], values[j]) {
			case -1:
				i++
			case 1:
				j++
			default:
				matched := intersection[i]
				result = append(result, matched)
				for i < len(intersection) && compareSortedTermValueForColumn(col, kind, intersection[i], matched) == 0 {
					i++
				}
				for j < len(values) && compareSortedTermValueForColumn(col, kind, values[j], matched) == 0 {
					j++
				}
			}
		}
		intersection = result
		if len(intersection) == 0 {
			break
		}
	}
	return intersection, true
}

func compareSortedTermValueForColumn(col *planpb.ColumnInfo, kind string, left, right *planpb.GenericValue) int {
	if effectiveDataType(col) == schemapb.DataType_Float && (kind == "float" || kind == "int64") {
		lf, lOK := numericAsFloat32(left)
		rf, rOK := numericAsFloat32(right)
		if lOK && rOK {
			return cmp.Compare(lf, rf)
		}
	}
	return compareSortedTermValue(kind, left, right)
}

func equalsForColumn(col *planpb.ColumnInfo, a, b *planpb.GenericValue) bool {
	if effectiveDataType(col) == schemapb.DataType_Float {
		af, aOK := numericAsFloat32(a)
		bf, bOK := numericAsFloat32(b)
		if aOK && bOK {
			return af == bf
		}
	}
	return equalsGeneric(a, b)
}

func numericAsFloat32(v *planpb.GenericValue) (float32, bool) {
	if v == nil || v.GetVal() == nil {
		return 0, false
	}
	switch x := v.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		if math.IsNaN(x.FloatVal) {
			return 0, false
		}
		return float32(x.FloatVal), true
	case *planpb.GenericValue_Int64Val:
		return float32(x.Int64Val), true
	default:
		return 0, false
	}
}

func compareSortedTermValue(kind string, left, right *planpb.GenericValue) int {
	switch kind {
	case "bool":
		if left.GetBoolVal() == right.GetBoolVal() {
			return 0
		}
		if !left.GetBoolVal() {
			return -1
		}
		return 1
	case "int64":
		return cmp.Compare(left.GetInt64Val(), right.GetInt64Val())
	case "float":
		return cmp.Compare(left.GetFloatVal(), right.GetFloatVal())
	case "string":
		return cmp.Compare(left.GetStringVal(), right.GetStringVal())
	default:
		return 0
	}
}
