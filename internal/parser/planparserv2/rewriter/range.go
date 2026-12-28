package rewriter

import (
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type bound struct {
	value     *planpb.GenericValue
	inclusive bool
	isLower   bool
	exprIndex int
}

func isSupportedScalarForRange(dt schemapb.DataType) bool {
	switch dt {
	case schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_VarChar:
		return true
	default:
		return false
	}
}

// resolveEffectiveType returns (dt, ok) where ok indicates this column is eligible for range optimization.
// Eligible when the column is a supported scalar, or an array whose element type is a supported scalar,
// or a JSON field with a nested path (type will be determined from literal values).
func resolveEffectiveType(col *planpb.ColumnInfo) (schemapb.DataType, bool) {
	if col == nil {
		return schemapb.DataType_None, false
	}
	dt := col.GetDataType()
	if isSupportedScalarForRange(dt) {
		return dt, true
	}
	if dt == schemapb.DataType_Array {
		et := col.GetElementType()
		if isSupportedScalarForRange(et) {
			return et, true
		}
	}
	// JSON fields with nested paths are eligible; the effective type will be
	// determined from the literal value in the comparison.
	if dt == schemapb.DataType_JSON && len(col.GetNestedPath()) > 0 {
		// Return a placeholder type; actual type checking happens in resolveJSONEffectiveType
		return schemapb.DataType_JSON, true
	}
	return schemapb.DataType_None, false
}

// resolveJSONEffectiveType returns the effective type for a JSON field based on the literal value.
// Returns (type, ok) where ok is false if the value is not suitable for range optimization.
// Numeric literals share the Double comparison group so int and float bounds
// can still be merged. cmpGeneric preserves their concrete literal kinds and
// compares int64 against float64 without lossy promotion.
func resolveJSONEffectiveType(v *planpb.GenericValue) (schemapb.DataType, bool) {
	if v == nil || v.GetVal() == nil {
		return schemapb.DataType_None, false
	}
	switch v.GetVal().(type) {
	case *planpb.GenericValue_Int64Val:
		return schemapb.DataType_Double, true
	case *planpb.GenericValue_FloatVal:
		if math.IsNaN(v.GetFloatVal()) {
			return schemapb.DataType_None, false
		}
		return schemapb.DataType_Double, true
	case *planpb.GenericValue_StringVal:
		return schemapb.DataType_VarChar, true
	case *planpb.GenericValue_BoolVal:
		// Boolean comparisons don't have meaningful ranges
		return schemapb.DataType_None, false
	default:
		return schemapb.DataType_None, false
	}
}

func valueMatchesType(col *planpb.ColumnInfo, dt schemapb.DataType, v *planpb.GenericValue) bool {
	// Segcore compares element literals after casting them to the element type.
	// Comparing the original plan bounds could turn a nonempty interval into FALSE.
	if col.GetIsElementLevel() {
		return elementLiteralIsExact(dt, v)
	}
	if v == nil || v.GetVal() == nil {
		return false
	}
	switch dt {
	case schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64:
		_, ok := v.GetVal().(*planpb.GenericValue_Int64Val)
		return ok
	case schemapb.DataType_Float, schemapb.DataType_Double:
		// For float columns, accept both float and int literal values
		switch v.GetVal().(type) {
		case *planpb.GenericValue_FloatVal:
			return !math.IsNaN(v.GetFloatVal())
		case *planpb.GenericValue_Int64Val:
			return true
		default:
			return false
		}
	case schemapb.DataType_VarChar:
		_, ok := v.GetVal().(*planpb.GenericValue_StringVal)
		return ok
	case schemapb.DataType_JSON:
		// For JSON, check if we can determine a valid type from the value
		_, ok := resolveJSONEffectiveType(v)
		return ok
	default:
		return false
	}
}

func resolveBinaryRangeEffectiveType(col *planpb.ColumnInfo, lower, upper *planpb.GenericValue) (schemapb.DataType, bool) {
	effDt, ok := resolveEffectiveType(col)
	if !ok {
		return schemapb.DataType_None, false
	}

	if effDt != schemapb.DataType_JSON {
		if !valueMatchesType(col, effDt, lower) || !valueMatchesType(col, effDt, upper) {
			return schemapb.DataType_None, false
		}
		return effDt, true
	}

	lowerType, lowerOK := resolveJSONEffectiveType(lower)
	upperType, upperOK := resolveJSONEffectiveType(upper)
	if !lowerOK || !upperOK || lowerType != upperType {
		return schemapb.DataType_None, false
	}
	return lowerType, true
}

func combineAndRangePredicates(parts []*planpb.Expr, canFoldEmpty func(*planpb.ColumnInfo) bool) []*planpb.Expr {
	type group struct {
		col    *planpb.ColumnInfo
		effDt  schemapb.DataType // effective type for comparison
		lowers []bound
		uppers []bound
	}
	groups := map[string]*group{}
	// exprs not eligible for range optimization
	others := []int{}
	isRangeOp := func(op planpb.OpType) bool {
		return op == planpb.OpType_GreaterThan || op == planpb.OpType_GreaterEqual ||
			op == planpb.OpType_LessThan || op == planpb.OpType_LessEqual
	}
	for idx, e := range parts {
		u := e.GetUnaryRangeExpr()
		if u == nil || !isRangeOp(u.GetOp()) || u.GetValue() == nil {
			others = append(others, idx)
			continue
		}
		col := u.GetColumnInfo()
		if col == nil {
			others = append(others, idx)
			continue
		}
		// Only optimize for supported types and matching value type
		effDt, ok := resolveEffectiveType(col)
		if !ok || !valueMatchesType(col, effDt, u.GetValue()) {
			others = append(others, idx)
			continue
		}
		// For JSON fields, determine the actual effective type from the literal value
		if effDt == schemapb.DataType_JSON {
			var typeOk bool
			effDt, typeOk = resolveJSONEffectiveType(u.GetValue())
			if !typeOk {
				others = append(others, idx)
				continue
			}
		}
		// Group by column + effective type (for JSON, type depends on literal)
		key := columnKey(col) + fmt.Sprintf("|%d", effDt)
		g, ok := groups[key]
		if !ok {
			g = &group{col: col, effDt: effDt}
			groups[key] = g
		}
		b := bound{
			value:     u.GetValue(),
			inclusive: u.GetOp() == planpb.OpType_GreaterEqual || u.GetOp() == planpb.OpType_LessEqual,
			isLower:   u.GetOp() == planpb.OpType_GreaterThan || u.GetOp() == planpb.OpType_GreaterEqual,
			exprIndex: idx,
		}
		if b.isLower {
			g.lowers = append(g.lowers, b)
		} else {
			g.uppers = append(g.uppers, b)
		}
	}
	used := make([]bool, len(parts))
	out := make([]*planpb.Expr, 0, len(parts))
	for _, idx := range others {
		out = append(out, parts[idx])
		used[idx] = true
	}
	for _, g := range groups {
		if len(g.lowers)+len(g.uppers) == 1 {
			continue
		}
		// Use the effective type stored in the group
		var bestLower *bound
		for i := range g.lowers {
			if bestLower == nil || cmpGeneric(g.effDt, g.lowers[i].value, bestLower.value) > 0 ||
				(cmpGeneric(g.effDt, g.lowers[i].value, bestLower.value) == 0 && !g.lowers[i].inclusive && bestLower.inclusive) {
				b := g.lowers[i]
				bestLower = &b
			}
		}
		var bestUpper *bound
		for i := range g.uppers {
			if bestUpper == nil || cmpGeneric(g.effDt, g.uppers[i].value, bestUpper.value) < 0 ||
				(cmpGeneric(g.effDt, g.uppers[i].value, bestUpper.value) == 0 && !g.uppers[i].inclusive && bestUpper.inclusive) {
				b := g.uppers[i]
				bestUpper = &b
			}
		}
		if bestLower != nil && bestUpper != nil {
			// Check if the interval is valid (non-empty)
			c := cmpGeneric(g.effDt, bestLower.value, bestUpper.value)
			isEmpty := false
			if c > 0 {
				// lower > upper: always empty
				isEmpty = true
			} else if c == 0 {
				// lower == upper: only valid if both bounds are inclusive
				if !bestLower.inclusive || !bestUpper.inclusive {
					isEmpty = true
				}
			}

			if isEmpty && !canFoldEmpty(g.col) {
				continue
			}

			for _, b := range g.lowers {
				used[b.exprIndex] = true
			}
			for _, b := range g.uppers {
				used[b.exprIndex] = true
			}

			if isEmpty {
				// Empty interval → constant false
				out = append(out, newAlwaysFalseExpr())
			} else {
				out = append(out, newBinaryRangeExpr(g.col, bestLower.inclusive, bestUpper.inclusive, bestLower.value, bestUpper.value))
			}
		} else if bestLower != nil {
			for _, b := range g.lowers {
				used[b.exprIndex] = true
			}
			op := planpb.OpType_GreaterThan
			if bestLower.inclusive {
				op = planpb.OpType_GreaterEqual
			}
			out = append(out, newUnaryRangeExpr(g.col, op, bestLower.value))
		} else if bestUpper != nil {
			for _, b := range g.uppers {
				used[b.exprIndex] = true
			}
			op := planpb.OpType_LessThan
			if bestUpper.inclusive {
				op = planpb.OpType_LessEqual
			}
			out = append(out, newUnaryRangeExpr(g.col, op, bestUpper.value))
		}
	}
	for i := range parts {
		if !used[i] {
			out = append(out, parts[i])
		}
	}
	return out
}

func (v *visitor) combineOrRangePredicates(parts []*planpb.Expr) []*planpb.Expr {
	type key struct {
		colKey  string
		isLower bool
		effDt   schemapb.DataType // effective type for JSON fields
	}
	type group struct {
		col      *planpb.ColumnInfo
		effDt    schemapb.DataType
		dirLower bool
		bounds   []bound
	}
	groups := map[key]*group{}
	others := []int{}
	isRangeOp := func(op planpb.OpType) bool {
		return op == planpb.OpType_GreaterThan || op == planpb.OpType_GreaterEqual ||
			op == planpb.OpType_LessThan || op == planpb.OpType_LessEqual
	}
	for idx, e := range parts {
		u := e.GetUnaryRangeExpr()
		if u == nil || !isRangeOp(u.GetOp()) || u.GetValue() == nil {
			others = append(others, idx)
			continue
		}
		col := u.GetColumnInfo()
		if col == nil {
			others = append(others, idx)
			continue
		}
		effDt, ok := resolveEffectiveType(col)
		if !ok || !valueMatchesType(col, effDt, u.GetValue()) {
			others = append(others, idx)
			continue
		}
		// For JSON fields, determine the actual effective type from the literal value
		if effDt == schemapb.DataType_JSON {
			var typeOk bool
			effDt, typeOk = resolveJSONEffectiveType(u.GetValue())
			if !typeOk {
				others = append(others, idx)
				continue
			}
		}
		isLower := u.GetOp() == planpb.OpType_GreaterThan || u.GetOp() == planpb.OpType_GreaterEqual
		k := key{colKey: columnKey(col), isLower: isLower, effDt: effDt}
		g, ok := groups[k]
		if !ok {
			g = &group{col: col, effDt: effDt, dirLower: isLower}
			groups[k] = g
		}
		g.bounds = append(g.bounds, bound{
			value:     u.GetValue(),
			inclusive: u.GetOp() == planpb.OpType_GreaterEqual || u.GetOp() == planpb.OpType_LessEqual,
			isLower:   isLower,
			exprIndex: idx,
		})
	}
	used := make([]bool, len(parts))
	out := make([]*planpb.Expr, 0, len(parts))
	for _, idx := range others {
		out = append(out, parts[idx])
		used[idx] = true
	}
	for _, g := range groups {
		if len(g.bounds) <= 1 {
			continue
		}
		if g.dirLower {
			var best *bound
			for i := range g.bounds {
				// Use the effective type stored in the group
				if best == nil || cmpGeneric(g.effDt, g.bounds[i].value, best.value) < 0 ||
					(cmpGeneric(g.effDt, g.bounds[i].value, best.value) == 0 && g.bounds[i].inclusive && !best.inclusive) {
					b := g.bounds[i]
					best = &b
				}
			}
			for _, b := range g.bounds {
				used[b.exprIndex] = true
			}
			op := planpb.OpType_GreaterThan
			if best.inclusive {
				op = planpb.OpType_GreaterEqual
			}
			out = append(out, newUnaryRangeExpr(g.col, op, best.value))
		} else {
			var best *bound
			for i := range g.bounds {
				// Use the effective type stored in the group
				if best == nil || cmpGeneric(g.effDt, g.bounds[i].value, best.value) > 0 ||
					(cmpGeneric(g.effDt, g.bounds[i].value, best.value) == 0 && g.bounds[i].inclusive && !best.inclusive) {
					b := g.bounds[i]
					best = &b
				}
			}
			for _, b := range g.bounds {
				used[b.exprIndex] = true
			}
			op := planpb.OpType_LessThan
			if best.inclusive {
				op = planpb.OpType_LessEqual
			}
			out = append(out, newUnaryRangeExpr(g.col, op, best.value))
		}
	}
	for i := range parts {
		if !used[i] {
			out = append(out, parts[i])
		}
	}
	return out
}

func newBinaryRangeExpr(col *planpb.ColumnInfo, lowerInclusive bool, upperInclusive bool, lower *planpb.GenericValue, upper *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryRangeExpr{
			BinaryRangeExpr: &planpb.BinaryRangeExpr{
				ColumnInfo:     col,
				LowerInclusive: lowerInclusive,
				UpperInclusive: upperInclusive,
				LowerValue:     lower,
				UpperValue:     upper,
			},
		},
	}
}

// compareInt64ToFloat64 compares an int64 and float64 without lossy integer
// promotion. Callers must reject NaN before relying on the result.
func compareInt64ToFloat64(lhs int64, rhs float64) int {
	if math.IsNaN(rhs) {
		return 0
	}
	const (
		int64Lower = -0x1p63
		int64Upper = 0x1p63
	)
	if rhs < int64Lower {
		return 1
	}
	if rhs >= int64Upper {
		return -1
	}

	rhsInteger := int64(rhs)
	if lhs < rhsInteger {
		return -1
	}
	if lhs > rhsInteger {
		return 1
	}

	rhsIntegerAsFloat := float64(rhsInteger)
	if rhs > rhsIntegerAsFloat {
		return -1
	}
	if rhs < rhsIntegerAsFloat {
		return 1
	}
	return 0
}

// CompareRangeValues compares two supported range literals exactly.
func CompareRangeValues(a, b *planpb.GenericValue) (int, bool) {
	aType, aOK := resolveJSONEffectiveType(a)
	bType, bOK := resolveJSONEffectiveType(b)
	if !aOK || !bOK || aType != bType {
		return 0, false
	}
	return cmpGeneric(aType, a, b), true
}

// -1 means a < b, 0 means a == b, 1 means a > b
func cmpGeneric(dt schemapb.DataType, a, b *planpb.GenericValue) int {
	switch dt {
	case schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64:
		ai, bi := a.GetInt64Val(), b.GetInt64Val()
		if ai < bi {
			return -1
		}
		if ai > bi {
			return 1
		}
		return 0
	case schemapb.DataType_Float:
		af, aOK := numericAsFloat32(a)
		bf, bOK := numericAsFloat32(b)
		if !aOK || !bOK {
			return 0
		}
		if af < bf {
			return -1
		}
		if af > bf {
			return 1
		}
		return 0
	case schemapb.DataType_Double:
		switch a.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			switch b.GetVal().(type) {
			case *planpb.GenericValue_Int64Val:
				ai, bi := a.GetInt64Val(), b.GetInt64Val()
				if ai < bi {
					return -1
				}
				if ai > bi {
					return 1
				}
				return 0
			case *planpb.GenericValue_FloatVal:
				return compareInt64ToFloat64(a.GetInt64Val(), b.GetFloatVal())
			}
		case *planpb.GenericValue_FloatVal:
			switch b.GetVal().(type) {
			case *planpb.GenericValue_Int64Val:
				return -compareInt64ToFloat64(b.GetInt64Val(), a.GetFloatVal())
			case *planpb.GenericValue_FloatVal:
				af, bf := a.GetFloatVal(), b.GetFloatVal()
				if af < bf {
					return -1
				}
				if af > bf {
					return 1
				}
				return 0
			}
		}
		// Should not happen because callers gate supported literal kinds.
		return 0
	case schemapb.DataType_String,
		schemapb.DataType_VarChar:
		as, bs := a.GetStringVal(), b.GetStringVal()
		if as < bs {
			return -1
		}
		if as > bs {
			return 1
		}
		return 0
	default:
		// Unsupported types are not optimized; callers gate with resolveEffectiveType.
		return 0
	}
}

// combineAndBinaryRanges merges BinaryRangeExpr nodes with AND semantics (intersection).
// Also handles unary bounds and treats an equality on a supported scalar column
// as a closed interval with the same lower and upper point.
func (v *visitor) combineAndBinaryRanges(parts []*planpb.Expr) []*planpb.Expr {
	type interval struct {
		lower         *planpb.GenericValue
		lowerInc      bool
		upper         *planpb.GenericValue
		upperInc      bool
		exprIndex     int
		isBinaryRange bool
	}
	type group struct {
		col       *planpb.ColumnInfo
		effDt     schemapb.DataType
		intervals []interval
		equality  *planpb.Expr
		hasRange  bool
	}
	groups := map[string]*group{}
	others := []int{}

	for idx, e := range parts {
		// Try BinaryRangeExpr
		if bre := e.GetBinaryRangeExpr(); bre != nil {
			col := bre.GetColumnInfo()
			if col == nil {
				others = append(others, idx)
				continue
			}
			effDt, ok := resolveBinaryRangeEffectiveType(col, bre.GetLowerValue(), bre.GetUpperValue())
			if !ok {
				others = append(others, idx)
				continue
			}
			key := columnKey(col) + fmt.Sprintf("|%d", effDt)
			g, exists := groups[key]
			if !exists {
				g = &group{col: col, effDt: effDt}
				groups[key] = g
			}
			g.intervals = append(g.intervals, interval{
				lower:         bre.GetLowerValue(),
				lowerInc:      bre.GetLowerInclusive(),
				upper:         bre.GetUpperValue(),
				upperInc:      bre.GetUpperInclusive(),
				exprIndex:     idx,
				isBinaryRange: true,
			})
			g.hasRange = true
			continue
		}

		// Try a unary bound or supported equality.
		if ure := e.GetUnaryRangeExpr(); ure != nil {
			op := ure.GetOp()
			col := ure.GetColumnInfo()
			isEquality := op == planpb.OpType_Equal && supportsSetAndPointRangeRewrite(col)
			if isEquality || op == planpb.OpType_GreaterThan || op == planpb.OpType_GreaterEqual ||
				op == planpb.OpType_LessThan || op == planpb.OpType_LessEqual {
				if col == nil {
					others = append(others, idx)
					continue
				}
				effDt, ok := resolveEffectiveType(col)
				if !ok || !valueMatchesType(col, effDt, ure.GetValue()) {
					others = append(others, idx)
					continue
				}
				if effDt == schemapb.DataType_JSON {
					var typeOk bool
					effDt, typeOk = resolveJSONEffectiveType(ure.GetValue())
					if !typeOk {
						others = append(others, idx)
						continue
					}
				}
				key := columnKey(col) + fmt.Sprintf("|%d", effDt)
				g, exists := groups[key]
				if !exists {
					g = &group{col: col, effDt: effDt}
					groups[key] = g
				}
				if isEquality {
					g.equality = e
					// Keep the original position if this point cannot be merged.
					others = append(others, idx)
					g.intervals = append(g.intervals, interval{
						lower:     ure.GetValue(),
						lowerInc:  true,
						upper:     ure.GetValue(),
						upperInc:  true,
						exprIndex: idx,
					})
					continue
				}
				g.hasRange = true
				isLower := op == planpb.OpType_GreaterThan || op == planpb.OpType_GreaterEqual
				inc := op == planpb.OpType_GreaterEqual || op == planpb.OpType_LessEqual
				if isLower {
					g.intervals = append(g.intervals, interval{
						lower:         ure.GetValue(),
						lowerInc:      inc,
						upper:         nil,
						upperInc:      false,
						exprIndex:     idx,
						isBinaryRange: false,
					})
				} else {
					g.intervals = append(g.intervals, interval{
						lower:         nil,
						lowerInc:      false,
						upper:         ure.GetValue(),
						upperInc:      inc,
						exprIndex:     idx,
						isBinaryRange: false,
					})
				}
				continue
			}
		}

		// Not a range expr we can optimize
		others = append(others, idx)
	}

	used := make([]bool, len(parts))
	var merged []*planpb.Expr

	for _, g := range groups {
		if g.effDt == schemapb.DataType_VarChar && !g.hasRange {
			continue
		}
		if len(g.intervals) == 0 {
			continue
		}
		if len(g.intervals) == 1 {
			// Single interval, keep as is
			continue
		}

		// Compute intersection: max lower, min upper
		var finalLower *planpb.GenericValue
		var finalLowerInc bool
		var finalUpper *planpb.GenericValue
		var finalUpperInc bool

		for _, iv := range g.intervals {
			if iv.lower != nil {
				if finalLower == nil {
					finalLower = iv.lower
					finalLowerInc = iv.lowerInc
				} else {
					c := cmpGeneric(g.effDt, iv.lower, finalLower)
					if c > 0 || (c == 0 && !iv.lowerInc) {
						finalLower = iv.lower
						finalLowerInc = iv.lowerInc
					}
				}
			}
			if iv.upper != nil {
				if finalUpper == nil {
					finalUpper = iv.upper
					finalUpperInc = iv.upperInc
				} else {
					c := cmpGeneric(g.effDt, iv.upper, finalUpper)
					if c < 0 || (c == 0 && !iv.upperInc) {
						finalUpper = iv.upper
						finalUpperInc = iv.upperInc
					}
				}
			}
		}

		// Check if intersection is empty
		if finalLower != nil && finalUpper != nil {
			c := cmpGeneric(g.effDt, finalLower, finalUpper)
			isEmpty := false
			if c > 0 {
				isEmpty = true
			} else if c == 0 {
				// Equal bounds: only valid if both inclusive
				if !finalLowerInc || !finalUpperInc {
					isEmpty = true
				}
			}
			if isEmpty {
				if !canFoldPredicateToBoolConstant(g.col) {
					continue
				}
				// Empty intersection → constant false
				for _, iv := range g.intervals {
					used[iv.exprIndex] = true
				}
				merged = append(merged, newAlwaysFalseExpr())
				continue
			}
		}

		// Mark all intervals as used
		for _, iv := range g.intervals {
			used[iv.exprIndex] = true
		}

		// Emit the merged interval
		if g.equality != nil {
			merged = append(merged, g.equality)
		} else if finalLower != nil && finalUpper != nil {
			merged = append(merged, newBinaryRangeExpr(g.col, finalLowerInc, finalUpperInc, finalLower, finalUpper))
		} else if finalLower != nil {
			op := planpb.OpType_GreaterThan
			if finalLowerInc {
				op = planpb.OpType_GreaterEqual
			}
			merged = append(merged, newUnaryRangeExpr(g.col, op, finalLower))
		} else if finalUpper != nil {
			op := planpb.OpType_LessThan
			if finalUpperInc {
				op = planpb.OpType_LessEqual
			}
			merged = append(merged, newUnaryRangeExpr(g.col, op, finalUpper))
		}
	}

	out := make([]*planpb.Expr, 0, len(parts))
	for _, idx := range others {
		if !used[idx] {
			out = append(out, parts[idx])
			used[idx] = true
		}
	}
	out = append(out, merged...)
	for i := range parts {
		if !used[i] {
			out = append(out, parts[i])
		}
	}

	return out
}

// combineOrPointRanges unions equality points with connected ranges on
// the same ordinary column. The legacy range-only rules run separately.
func combineOrPointRanges(parts []*planpb.Expr) []*planpb.Expr {
	type interval struct {
		lower, upper       *planpb.GenericValue
		lowerInc, upperInc bool
		index              int
		point              bool
	}
	type group struct {
		col       *planpb.ColumnInfo
		intervals []interval
	}
	type column struct {
		id       int64
		dataType schemapb.DataType
	}
	groups := map[column]*group{}
	for _, part := range parts {
		point := part.GetUnaryRangeExpr()
		col := point.GetColumnInfo()
		if point.GetOp() != planpb.OpType_Equal || !supportsSetAndPointRangeRewrite(col) || !valueMatchesType(col, col.GetDataType(), point.GetValue()) {
			continue
		}
		key := column{col.GetFieldId(), col.GetDataType()}
		if groups[key] == nil {
			groups[key] = &group{col: col}
		}
	}
	if len(groups) == 0 {
		return parts
	}
	hasRange := false
	for i, part := range parts {
		iv := interval{index: i}
		var col *planpb.ColumnInfo
		if rng := part.GetBinaryRangeExpr(); rng != nil {
			col = rng.GetColumnInfo()
			iv.lower, iv.upper = rng.GetLowerValue(), rng.GetUpperValue()
			iv.lowerInc, iv.upperInc = rng.GetLowerInclusive(), rng.GetUpperInclusive()
			if !supportsSetAndPointRangeRewrite(col) || !valueMatchesType(col, col.GetDataType(), iv.lower) || !valueMatchesType(col, col.GetDataType(), iv.upper) {
				continue
			}
			c := cmpGeneric(col.GetDataType(), iv.lower, iv.upper)
			if c > 0 || (c == 0 && (!iv.lowerInc || !iv.upperInc)) {
				continue
			}
		} else {
			rng := part.GetUnaryRangeExpr()
			switch rng.GetOp() {
			case planpb.OpType_GreaterThan, planpb.OpType_GreaterEqual:
				iv.lower, iv.lowerInc = rng.GetValue(), rng.GetOp() == planpb.OpType_GreaterEqual
			case planpb.OpType_LessThan, planpb.OpType_LessEqual:
				iv.upper, iv.upperInc = rng.GetValue(), rng.GetOp() == planpb.OpType_LessEqual
			default:
				continue
			}
			col = rng.GetColumnInfo()
			if !supportsSetAndPointRangeRewrite(col) || !valueMatchesType(col, col.GetDataType(), rng.GetValue()) {
				continue
			}
		}
		if g := groups[column{col.GetFieldId(), col.GetDataType()}]; g != nil {
			g.intervals = append(g.intervals, iv)
			hasRange = true
		}
	}
	if !hasRange {
		return parts
	}
	for i, part := range parts {
		point := part.GetUnaryRangeExpr()
		col := point.GetColumnInfo()
		if point.GetOp() != planpb.OpType_Equal || !supportsSetAndPointRangeRewrite(col) || !valueMatchesType(col, col.GetDataType(), point.GetValue()) {
			continue
		}
		if g := groups[column{col.GetFieldId(), col.GetDataType()}]; g != nil && len(g.intervals) > 0 {
			value := point.GetValue()
			g.intervals = append(g.intervals, interval{
				lower: value, upper: value, lowerInc: true, upperInc: true, index: i, point: true,
			})
		}
	}

	var out []*planpb.Expr
	for _, g := range groups {
		if len(g.intervals) < 2 {
			continue
		}
		dt := g.col.GetDataType()
		integer := typeutil.IsIntegerType(dt)
		sort.Slice(g.intervals, func(i, j int) bool {
			left, right := g.intervals[i], g.intervals[j]
			if left.lower == nil || right.lower == nil {
				return left.lower == nil && right.lower != nil
			}
			c := cmpGeneric(dt, left.lower, right.lower)
			return c < 0 || (c == 0 && left.lowerInc && !right.lowerInc)
		})
		for end := 0; end < len(g.intervals); {
			start := end
			merged := g.intervals[start]
			anchor, hasPoint, hasRange := merged.index, merged.point, !merged.point
			for end++; end < len(g.intervals); end++ {
				iv := g.intervals[end]
				if merged.upper != nil && iv.lower != nil {
					c := cmpGeneric(dt, merged.upper, iv.lower)
					upper := merged.upper.GetInt64Val()
					adjacent := integer && merged.upperInc && iv.lowerInc &&
						upper != math.MaxInt64 && upper+1 == iv.lower.GetInt64Val()
					if (c < 0 && !adjacent) || (c == 0 && !merged.upperInc && !iv.lowerInc) {
						break
					}
				}
				if merged.upper != nil {
					if iv.upper == nil {
						merged.upper, merged.upperInc = nil, false
					} else if c := cmpGeneric(dt, merged.upper, iv.upper); c < 0 {
						merged.upper, merged.upperInc = iv.upper, iv.upperInc
					} else if c == 0 {
						merged.upperInc = merged.upperInc || iv.upperInc
					}
				}
				anchor = min(anchor, iv.index)
				hasPoint = hasPoint || iv.point
				hasRange = hasRange || !iv.point
			}
			if !hasPoint || !hasRange {
				continue
			}
			var replacement *planpb.Expr
			switch {
			case merged.lower != nil && merged.upper != nil:
				replacement = newBinaryRangeExpr(g.col, merged.lowerInc, merged.upperInc, merged.lower, merged.upper)
			case merged.lower != nil:
				op := planpb.OpType_GreaterThan
				if merged.lowerInc {
					op = planpb.OpType_GreaterEqual
				}
				replacement = newUnaryRangeExpr(g.col, op, merged.lower)
			case merged.upper != nil:
				op := planpb.OpType_LessThan
				if merged.upperInc {
					op = planpb.OpType_LessEqual
				}
				replacement = newUnaryRangeExpr(g.col, op, merged.upper)
			default:
				if !canFoldPredicateToBoolConstant(g.col) {
					continue
				}
				return []*planpb.Expr{newAlwaysTrueExpr()}
			}
			if out == nil {
				out = slices.Clone(parts)
			}
			for _, iv := range g.intervals[start:end] {
				out[iv.index] = nil
			}
			out[anchor] = replacement
		}
	}
	if out == nil {
		return parts
	}
	return slices.DeleteFunc(out, func(e *planpb.Expr) bool { return e == nil })
}

// combineOrBinaryRanges merges BinaryRangeExpr nodes with OR semantics (union if overlapping/adjacent).
// Also handles mixing BinaryRangeExpr with UnaryRangeExpr.
func (v *visitor) combineOrBinaryRanges(parts []*planpb.Expr) []*planpb.Expr {
	type interval struct {
		lower         *planpb.GenericValue
		lowerInc      bool
		upper         *planpb.GenericValue
		upperInc      bool
		exprIndex     int
		isBinaryRange bool
	}
	type group struct {
		col       *planpb.ColumnInfo
		effDt     schemapb.DataType
		intervals []interval
	}
	groups := map[string]*group{}
	others := []int{}

	for idx, e := range parts {
		// Try BinaryRangeExpr
		if bre := e.GetBinaryRangeExpr(); bre != nil {
			col := bre.GetColumnInfo()
			if col == nil {
				others = append(others, idx)
				continue
			}
			effDt, ok := resolveBinaryRangeEffectiveType(col, bre.GetLowerValue(), bre.GetUpperValue())
			if !ok {
				others = append(others, idx)
				continue
			}
			key := columnKey(col) + fmt.Sprintf("|%d", effDt)
			g, exists := groups[key]
			if !exists {
				g = &group{col: col, effDt: effDt}
				groups[key] = g
			}
			g.intervals = append(g.intervals, interval{
				lower:         bre.GetLowerValue(),
				lowerInc:      bre.GetLowerInclusive(),
				upper:         bre.GetUpperValue(),
				upperInc:      bre.GetUpperInclusive(),
				exprIndex:     idx,
				isBinaryRange: true,
			})
			continue
		}

		// Try UnaryRangeExpr
		if ure := e.GetUnaryRangeExpr(); ure != nil {
			op := ure.GetOp()
			if op == planpb.OpType_GreaterThan || op == planpb.OpType_GreaterEqual ||
				op == planpb.OpType_LessThan || op == planpb.OpType_LessEqual {
				col := ure.GetColumnInfo()
				if col == nil {
					others = append(others, idx)
					continue
				}
				effDt, ok := resolveEffectiveType(col)
				if !ok || !valueMatchesType(col, effDt, ure.GetValue()) {
					others = append(others, idx)
					continue
				}
				if effDt == schemapb.DataType_JSON {
					var typeOk bool
					effDt, typeOk = resolveJSONEffectiveType(ure.GetValue())
					if !typeOk {
						others = append(others, idx)
						continue
					}
				}
				key := columnKey(col) + fmt.Sprintf("|%d", effDt)
				g, exists := groups[key]
				if !exists {
					g = &group{col: col, effDt: effDt}
					groups[key] = g
				}
				isLower := op == planpb.OpType_GreaterThan || op == planpb.OpType_GreaterEqual
				inc := op == planpb.OpType_GreaterEqual || op == planpb.OpType_LessEqual
				if isLower {
					g.intervals = append(g.intervals, interval{
						lower:         ure.GetValue(),
						lowerInc:      inc,
						upper:         nil,
						upperInc:      false,
						exprIndex:     idx,
						isBinaryRange: false,
					})
				} else {
					g.intervals = append(g.intervals, interval{
						lower:         nil,
						lowerInc:      false,
						upper:         ure.GetValue(),
						upperInc:      inc,
						exprIndex:     idx,
						isBinaryRange: false,
					})
				}
				continue
			}
		}

		others = append(others, idx)
	}

	used := make([]bool, len(parts))
	out := make([]*planpb.Expr, 0, len(parts))
	for _, idx := range others {
		out = append(out, parts[idx])
		used[idx] = true
	}

	for _, g := range groups {
		if len(g.intervals) == 0 {
			continue
		}
		if len(g.intervals) == 1 {
			// Single interval, keep as is
			continue
		}

		// For OR, try to merge overlapping/adjacent intervals
		// If any interval is unbounded on one side, check if it subsumes others
		// For simplicity, we'll handle the common cases:
		// 1. All bounded intervals: try to merge if overlapping/adjacent
		// 2. Mix of bounded/unbounded: merge unbounded with compatible bounds

		var hasUnboundedLower, hasUnboundedUpper bool
		var unboundedLowerVal *planpb.GenericValue
		var unboundedLowerInc bool
		var unboundedUpperVal *planpb.GenericValue
		var unboundedUpperInc bool

		// Check for unbounded intervals
		for _, iv := range g.intervals {
			if iv.lower != nil && iv.upper == nil {
				// Lower bound only (x > a)
				if !hasUnboundedLower {
					hasUnboundedLower = true
					unboundedLowerVal = iv.lower
					unboundedLowerInc = iv.lowerInc
				} else {
					// Multiple lower-only bounds: take weakest (minimum)
					c := cmpGeneric(g.effDt, iv.lower, unboundedLowerVal)
					if c < 0 || (c == 0 && iv.lowerInc && !unboundedLowerInc) {
						unboundedLowerVal = iv.lower
						unboundedLowerInc = iv.lowerInc
					}
				}
			}
			if iv.lower == nil && iv.upper != nil {
				// Upper bound only (x < b)
				if !hasUnboundedUpper {
					hasUnboundedUpper = true
					unboundedUpperVal = iv.upper
					unboundedUpperInc = iv.upperInc
				} else {
					// Multiple upper-only bounds: take weakest (maximum)
					c := cmpGeneric(g.effDt, iv.upper, unboundedUpperVal)
					if c > 0 || (c == 0 && iv.upperInc && !unboundedUpperInc) {
						unboundedUpperVal = iv.upper
						unboundedUpperInc = iv.upperInc
					}
				}
			}
		}

		// Case 1: Have both unbounded lower and upper → entire domain (always true, but we can't express that simply)
		// For now, keep them separate
		// Case 2: Have one unbounded side → merge with compatible bounded intervals
		// Case 3: All bounded → try to merge overlapping/adjacent

		if hasUnboundedLower && hasUnboundedUpper {
			// Both unbounded sides - this likely covers most values
			// Keep as separate predicates for now (more advanced merging could be done)
			continue
		}

		if hasUnboundedLower || hasUnboundedUpper {
			// Merge unbounded with bounded intervals where applicable
			// For unbounded lower (x > a): can merge with binary ranges that have compatible upper bounds
			// For unbounded upper (x < b): can merge with binary ranges that have compatible lower bounds
			// This is complex, so for now we'll keep it simple and just skip merging
			// In practice, unbounded intervals often dominate
			continue
		}

		// All bounded intervals: try to merge overlapping/adjacent ones
		// This requires sorting and checking overlap
		// For simplicity in this initial implementation, we'll check if there are exactly 2 intervals
		// and try to merge them if they overlap or are adjacent

		if len(g.intervals) == 2 {
			iv1, iv2 := g.intervals[0], g.intervals[1]
			if iv1.lower == nil || iv1.upper == nil || iv2.lower == nil || iv2.upper == nil {
				// One is not fully bounded, skip
				continue
			}

			// Check if they overlap or are adjacent
			// They overlap if: iv1.lower <= iv2.upper AND iv2.lower <= iv1.upper
			// They are adjacent if: iv1.upper == iv2.lower (or vice versa) with at least one inclusive

			// Determine order: which has smaller lower bound
			var first, second interval
			c := cmpGeneric(g.effDt, iv1.lower, iv2.lower)
			if c <= 0 {
				first, second = iv1, iv2
			} else {
				first, second = iv2, iv1
			}

			// Check if they can be merged
			// Overlap: first.upper >= second.lower
			cmpUpperLower := cmpGeneric(g.effDt, first.upper, second.lower)
			canMerge := false
			if cmpUpperLower > 0 {
				// Overlap
				canMerge = true
			} else if cmpUpperLower == 0 {
				// Adjacent: at least one bound must be inclusive
				if first.upperInc || second.lowerInc {
					canMerge = true
				}
			}

			if canMerge {
				// Merge: take min lower and max upper
				mergedLower := first.lower
				mergedLowerInc := first.lowerInc
				mergedUpper := second.upper
				mergedUpperInc := second.upperInc

				// Lower bound: same value, prefer inclusive
				if cmpGeneric(g.effDt, first.lower, second.lower) == 0 && second.lowerInc {
					mergedLowerInc = true
				}

				// Upper bound: take maximum
				cmpUppers := cmpGeneric(g.effDt, first.upper, second.upper)
				if cmpUppers > 0 {
					mergedUpper = first.upper
					mergedUpperInc = first.upperInc
				} else if cmpUppers == 0 {
					// Same value: prefer inclusive
					if first.upperInc {
						mergedUpperInc = true
					}
				}

				// Mark both as used
				used[first.exprIndex] = true
				used[second.exprIndex] = true

				// Emit merged interval
				out = append(out, newBinaryRangeExpr(g.col, mergedLowerInc, mergedUpperInc, mergedLower, mergedUpper))
			}
		}
		// For more than 2 intervals, we'd need more sophisticated merging logic
		// For now, we'll leave them separate
	}

	// Add unused parts
	for i := range parts {
		if !used[i] {
			out = append(out, parts[i])
		}
	}

	return out
}
