// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rewriter_test

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/sbbf"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// ---------------------------------------------------------------------------
// Scheme A: Complete 3VL Reference Evaluator (segcore-aligned physical semantics)
// ---------------------------------------------------------------------------

type ecTri int8

const (
	ecTriFalse ecTri = iota
	ecTriTrue
	ecTriUnknown
)

func (v ecTri) String() string {
	return [...]string{"FALSE", "TRUE", "UNKNOWN"}[v]
}

func ecTriAnd(a, b ecTri) ecTri {
	if a == ecTriFalse || b == ecTriFalse {
		return ecTriFalse
	}
	if a == ecTriTrue && b == ecTriTrue {
		return ecTriTrue
	}
	return ecTriUnknown
}

func ecTriOr(a, b ecTri) ecTri {
	if a == ecTriTrue || b == ecTriTrue {
		return ecTriTrue
	}
	if a == ecTriFalse && b == ecTriFalse {
		return ecTriFalse
	}
	return ecTriUnknown
}

func ecTriNot(a ecTri) ecTri {
	switch a {
	case ecTriTrue:
		return ecTriFalse
	case ecTriFalse:
		return ecTriTrue
	default:
		return ecTriUnknown
	}
}

func ecBoolTri(b bool) ecTri {
	if b {
		return ecTriTrue
	}
	return ecTriFalse
}

type ecTopResult struct {
	doc      ecTri
	elemHits []bool
	hasElem  bool
}

func ecEqualTopResult(a, b ecTopResult) bool {
	if a.doc != b.doc || a.hasElem != b.hasElem {
		return false
	}
	if !a.hasElem {
		return true
	}
	if len(a.elemHits) != len(b.elemHits) {
		return false
	}
	for i := range a.elemHits {
		if a.elemHits[i] != b.elemHits[i] {
			return false
		}
	}
	return true
}

func ecEvalTopLevel(t testing.TB, e *planpb.Expr, row ecRow) ecTopResult {
	t.Helper()
	if ef := e.GetElementFilterExpr(); ef != nil {
		doc := ecTriTrue
		if ef.GetPredicate() != nil {
			doc = ecEvalExpr(t, ef.GetPredicate(), row)
		}
		var hits []bool
		if doc == ecTriTrue && !row.structArr.isNull {
			hits = make([]bool, len(row.structArr.elems))
			for i, elem := range row.structArr.elems {
				hits[i] = ecEvalExpr(t, ef.GetElementExpr(), row.withElem(elem)) == ecTriTrue
			}
		}
		return ecTopResult{doc: doc, elemHits: hits, hasElem: true}
	}
	return ecTopResult{doc: ecEvalExpr(t, e, row)}
}

func ecEvalExpr(t testing.TB, e *planpb.Expr, row ecRow) ecTri {
	t.Helper()
	if e == nil {
		return ecTriTrue
	}
	switch real := e.GetExpr().(type) {
	case *planpb.Expr_AlwaysTrueExpr:
		return ecTriTrue
	case *planpb.Expr_ValueExpr:
		if b, ok := real.ValueExpr.GetValue().GetVal().(*planpb.GenericValue_BoolVal); ok {
			return ecBoolTri(b.BoolVal)
		}
		t.Fatalf("ecEvalExpr: non-bool ValueExpr %v", real.ValueExpr)
	case *planpb.Expr_UnaryExpr:
		if real.UnaryExpr.GetOp() != planpb.UnaryExpr_Not {
			t.Fatalf("ecEvalExpr: unsupported unary op %v", real.UnaryExpr.GetOp())
		}
		return ecTriNot(ecEvalExpr(t, real.UnaryExpr.GetChild(), row))
	case *planpb.Expr_BinaryExpr:
		l := ecEvalExpr(t, real.BinaryExpr.GetLeft(), row)
		switch real.BinaryExpr.GetOp() {
		case planpb.BinaryExpr_LogicalAnd:
			if l == ecTriFalse {
				return ecTriFalse
			}
			return ecTriAnd(l, ecEvalExpr(t, real.BinaryExpr.GetRight(), row))
		case planpb.BinaryExpr_LogicalOr:
			if l == ecTriTrue {
				return ecTriTrue
			}
			return ecTriOr(l, ecEvalExpr(t, real.BinaryExpr.GetRight(), row))
		default:
			t.Fatalf("ecEvalExpr: unsupported binary op %v", real.BinaryExpr.GetOp())
		}
	case *planpb.Expr_NullExpr:
		return ecEvalNullExpr(t, real.NullExpr, row)
	case *planpb.Expr_UnaryRangeExpr:
		return ecEvalUnaryRange(t, real.UnaryRangeExpr, row)
	case *planpb.Expr_BinaryRangeExpr:
		return ecEvalBinaryRange(t, real.BinaryRangeExpr, row)
	case *planpb.Expr_TermExpr:
		return ecEvalTermExpr(t, real.TermExpr, row)
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		return ecEvalBinaryArithRange(t, real.BinaryArithOpEvalRangeExpr, row)
	case *planpb.Expr_JsonContainsExpr:
		return ecEvalJSONContains(t, real.JsonContainsExpr, row)
	case *planpb.Expr_MatchExpr:
		return ecEvalMatchExpr(t, real.MatchExpr, row)
	case *planpb.Expr_GisfunctionFilterExpr:
		return ecEvalGISExpr(t, real.GisfunctionFilterExpr, row)
	case *planpb.Expr_RandomSampleExpr:
		if real.RandomSampleExpr.GetPredicate() == nil {
			return ecTriTrue
		}
		return ecEvalExpr(t, real.RandomSampleExpr.GetPredicate(), row)
	case *planpb.Expr_ElementFilterExpr:
		// Should never appear below root, but handle defensively for raw trees.
		return ecEvalTopLevel(t, e, row).doc
	case *planpb.Expr_BloomFilterExpr:
		// Deterministic evaluation of MBF1 bloom filter.
		bfe := real.BloomFilterExpr
		val, ok := ecResolveNonJSON(t, bfe.GetColumnInfo(), row)
		if !ok || val == nil {
			return ecTriUnknown
		}
		filter, err := sbbf.Parse(bfe.GetFilterBlob())
		require.NoError(t, err)
		if i, ok := val.(int64); ok {
			return ecBoolTri(filter.TestInt64(i))
		}
		return ecTriFalse
	default:
		t.Fatalf("ecEvalExpr: unsupported expr node %T", e.GetExpr())
	}
	return ecTriUnknown
}

// ecEvalReordered mimics segcore's ReorderConjunctExpr (leaf predicates before
// nested logical subtrees) to confirm 3VL evaluation order independence.
func ecEvalReordered(t testing.TB, e *planpb.Expr, row ecRow) ecTri {
	t.Helper()
	if e == nil {
		return ecTriTrue
	}
	be := e.GetBinaryExpr()
	if be == nil {
		if ue := e.GetUnaryExpr(); ue != nil && ue.GetOp() == planpb.UnaryExpr_Not {
			return ecTriNot(ecEvalReordered(t, ue.GetChild(), row))
		}
		return ecEvalExpr(t, e, row)
	}
	var leaves, nested []*planpb.Expr
	var collect func(*planpb.Expr)
	collect = func(cur *planpb.Expr) {
		if cb := cur.GetBinaryExpr(); cb != nil && cb.GetOp() == be.GetOp() {
			collect(cb.GetLeft())
			collect(cb.GetRight())
			return
		}
		if cur.GetBinaryExpr() != nil || cur.GetUnaryExpr() != nil {
			nested = append(nested, cur)
		} else {
			leaves = append(leaves, cur)
		}
	}
	collect(e)
	isAnd := be.GetOp() == planpb.BinaryExpr_LogicalAnd
	acc := ecTriTrue
	if !isAnd {
		acc = ecTriFalse
	}
	for _, x := range append(leaves, nested...) {
		v := ecEvalReordered(t, x, row)
		if isAnd {
			acc = ecTriAnd(acc, v)
			if acc == ecTriFalse {
				return ecTriFalse
			}
		} else {
			acc = ecTriOr(acc, v)
			if acc == ecTriTrue {
				return ecTriTrue
			}
		}
	}
	return acc
}

func ecEvalNullExpr(t testing.TB, ne *planpb.NullExpr, row ecRow) ecTri {
	t.Helper()
	col := ne.GetColumnInfo()
	isNull := false
	if col.GetDataType() == schemapb.DataType_JSON {
		raw, ok := row.fields[col.GetFieldId()]
		if !ok || raw == nil {
			isNull = true
		} else {
			jv := raw.(ecJSONVal).resolve(col.GetNestedPath())
			isNull = (jv.kind == ecJMissing || jv.kind == ecJNull)
		}
	} else {
		val, ok := ecResolveNonJSON(t, col, row)
		isNull = (!ok || val == nil)
	}
	if ne.GetOp() == planpb.NullExpr_IsNull {
		return ecBoolTri(isNull)
	}
	return ecBoolTri(!isNull)
}

func ecResolveStructSubfieldArray(col *planpb.ColumnInfo, row ecRow) ecArrayVal {
	if row.structArr.isNull {
		return ecArrayVal{isNull: true, elemType: col.GetElementType()}
	}
	elems := make([]any, 0, len(row.structArr.elems))
	for _, elem := range row.structArr.elems {
		elems = append(elems, elem[col.GetFieldId()])
	}
	return ecArrayVal{elemType: col.GetElementType(), elems: elems}
}

func ecIsStructSubfieldID(fid int64) bool {
	return fid >= ecStructSubInt && fid <= ecStructSubArrField
}

// ecResolveNonJSON resolves a non-JSON column reference (scalar, whole array,
// array subscript, struct subscript, or element-level struct subfield).
// Returns (val, true) when present and non-null, or (nil, false) for NULL / out-of-bounds.
func ecResolveNonJSON(t testing.TB, col *planpb.ColumnInfo, row ecRow) (any, bool) {
	t.Helper()
	if col.GetIsElementLevel() {
		if row.elemCtx == nil {
			return nil, false
		}
		v, ok := row.elemCtx[col.GetFieldId()]
		if !ok || v == nil {
			return nil, false
		}
		if av, isArr := v.(ecArrayVal); isArr && av.isNull {
			return nil, false
		}
		return v, true
	}

	if col.GetDataType() == schemapb.DataType_Array {
		var av ecArrayVal
		if ecIsStructSubfieldID(col.GetFieldId()) {
			av = ecResolveStructSubfieldArray(col, row)
		} else {
			raw, ok := row.fields[col.GetFieldId()]
			if !ok || raw == nil {
				return nil, false
			}
			av = raw.(ecArrayVal)
		}
		if av.isNull {
			return nil, false
		}
		if len(col.GetNestedPath()) > 0 {
			idx, err := strconv.Atoi(col.GetNestedPath()[0])
			require.NoError(t, err)
			if idx < 0 || idx >= len(av.elems) {
				return nil, false
			}
			elem := av.elems[idx]
			if elem == nil {
				return nil, false
			}
			if subArr, isArr := elem.(ecArrayVal); isArr && subArr.isNull {
				return nil, false
			}
			return elem, true
		}
		return av, true
	}

	raw, ok := row.fields[col.GetFieldId()]
	if !ok || raw == nil {
		return nil, false
	}
	return raw, true
}

func ecEffectiveScalarType(col *planpb.ColumnInfo) schemapb.DataType {
	if col == nil {
		return schemapb.DataType_None
	}
	dt := col.GetDataType()
	if dt == schemapb.DataType_Array && (len(col.GetNestedPath()) > 0 || col.GetIsElementLevel()) {
		if col.GetElementType() != schemapb.DataType_None {
			return col.GetElementType()
		}
	}
	return dt
}

func ecApplyCmpOp(op planpb.OpType, cmp int) ecTri {
	switch op {
	case planpb.OpType_Equal:
		return ecBoolTri(cmp == 0)
	case planpb.OpType_NotEqual:
		return ecBoolTri(cmp != 0)
	case planpb.OpType_LessThan:
		return ecBoolTri(cmp < 0)
	case planpb.OpType_LessEqual:
		return ecBoolTri(cmp <= 0)
	case planpb.OpType_GreaterThan:
		return ecBoolTri(cmp > 0)
	case planpb.OpType_GreaterEqual:
		return ecBoolTri(cmp >= 0)
	default:
		panic(fmt.Sprintf("unsupported comparison op %v", op))
	}
}

func ecCmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// ecCmpInt64Float64 performs exact lossless cross-type comparison between an
// int64 and a finite/infinite float64 (matching segcore's fixed JSON numeric
// comparison without casting >= 2^53 int64s to double or overflowing int64(double)).
func ecCmpInt64Float64(i int64, f float64) (cmp int, isNaN bool) {
	if math.IsNaN(f) {
		return 0, true
	}
	if math.IsInf(f, 1) {
		return -1, false
	}
	if math.IsInf(f, -1) {
		return 1, false
	}
	bi := new(big.Float).SetPrec(128).SetInt64(i)
	bf := new(big.Float).SetPrec(128).SetFloat64(f)
	return bi.Cmp(bf), false
}

func ecEvalFloat32Op(op planpb.OpType, a, b float32) ecTri {
	if math.IsNaN(float64(a)) || math.IsNaN(float64(b)) {
		return ecBoolTri(op == planpb.OpType_NotEqual)
	}
	switch {
	case a < b:
		return ecApplyCmpOp(op, -1)
	case a > b:
		return ecApplyCmpOp(op, 1)
	default:
		return ecApplyCmpOp(op, 0)
	}
}

func ecEvalFloat64Op(op planpb.OpType, a, b float64) ecTri {
	if math.IsNaN(a) || math.IsNaN(b) {
		return ecBoolTri(op == planpb.OpType_NotEqual)
	}
	switch {
	case a < b:
		return ecApplyCmpOp(op, -1)
	case a > b:
		return ecApplyCmpOp(op, 1)
	default:
		return ecApplyCmpOp(op, 0)
	}
}

func ecLiteralAsFloat32(lit *planpb.GenericValue) (float32, bool) {
	switch lv := lit.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		return float32(lv.FloatVal), true
	case *planpb.GenericValue_Int64Val:
		return float32(lv.Int64Val), true
	default:
		return 0, false
	}
}

func ecLiteralAsFloat64(lit *planpb.GenericValue) (float64, bool) {
	switch lv := lit.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		return lv.FloatVal, true
	case *planpb.GenericValue_Int64Val:
		return float64(lv.Int64Val), true
	default:
		return 0, false
	}
}

func ecArrayEqualsGeneric(av ecArrayVal, litArr *planpb.Array) bool {
	if len(av.elems) != len(litArr.GetArray()) {
		return false
	}
	for i, elem := range av.elems {
		if elem == nil {
			return false
		}
		lv := litArr.GetArray()[i]
		switch av.elemType {
		case schemapb.DataType_Float:
			rf, ok := elem.(float32)
			if !ok {
				return false
			}
			lf, ok := ecLiteralAsFloat32(lv)
			if !ok {
				return false
			}
			if ecEvalFloat32Op(planpb.OpType_Equal, rf, lf) != ecTriTrue {
				return false
			}
		case schemapb.DataType_Double:
			rf, ok := elem.(float64)
			if !ok {
				return false
			}
			lf, ok := ecLiteralAsFloat64(lv)
			if !ok {
				return false
			}
			if ecEvalFloat64Op(planpb.OpType_Equal, rf, lf) != ecTriTrue {
				return false
			}
		case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
			ri, ok := elem.(int64)
			if !ok {
				return false
			}
			if li, ok := lv.GetVal().(*planpb.GenericValue_Int64Val); ok {
				if ri != li.Int64Val {
					return false
				}
			} else if lf, ok := lv.GetVal().(*planpb.GenericValue_FloatVal); ok {
				c, isNaN := ecCmpInt64Float64(ri, lf.FloatVal)
				if isNaN || c != 0 {
					return false
				}
			} else {
				return false
			}
		case schemapb.DataType_Bool:
			rb, ok := elem.(bool)
			if !ok {
				return false
			}
			lb, ok := lv.GetVal().(*planpb.GenericValue_BoolVal)
			if !ok || rb != lb.BoolVal {
				return false
			}
		case schemapb.DataType_VarChar, schemapb.DataType_String:
			rs, ok := elem.(string)
			if !ok {
				return false
			}
			ls, ok := lv.GetVal().(*planpb.GenericValue_StringVal)
			if !ok || rs != ls.StringVal {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func ecCompareNonJSON(t testing.TB, col *planpb.ColumnInfo, op planpb.OpType, val any, lit *planpb.GenericValue) ecTri {
	t.Helper()
	if val == nil || lit == nil || lit.GetVal() == nil {
		return ecTriUnknown
	}
	if av, isArr := val.(ecArrayVal); isArr {
		litArr := lit.GetArrayVal()
		if litArr == nil {
			return ecTriUnknown
		}
		eq := ecArrayEqualsGeneric(av, litArr)
		if op == planpb.OpType_Equal {
			return ecBoolTri(eq)
		}
		if op == planpb.OpType_NotEqual {
			return ecBoolTri(!eq)
		}
		t.Fatalf("unsupported whole-array op %v", op)
	}

	effType := ecEffectiveScalarType(col)
	switch effType {
	case schemapb.DataType_Float:
		rf := val.(float32)
		lf, ok := ecLiteralAsFloat32(lit)
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat32Op(op, rf, lf)
	case schemapb.DataType_Double:
		rf := val.(float64)
		lf, ok := ecLiteralAsFloat64(lit)
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat64Op(op, rf, lf)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
		ri := val.(int64)
		switch lv := lit.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			return ecApplyCmpOp(op, ecCmpInt64(ri, lv.Int64Val))
		case *planpb.GenericValue_FloatVal:
			c, isNaN := ecCmpInt64Float64(ri, lv.FloatVal)
			if isNaN {
				return ecBoolTri(op == planpb.OpType_NotEqual)
			}
			return ecApplyCmpOp(op, c)
		default:
			return ecTriUnknown
		}
	case schemapb.DataType_Bool:
		rb := val.(bool)
		lb, ok := lit.GetVal().(*planpb.GenericValue_BoolVal)
		if !ok {
			return ecTriUnknown
		}
		cmp := 0
		if rb != lb.BoolVal {
			if !rb {
				cmp = -1
			} else {
				cmp = 1
			}
		}
		return ecApplyCmpOp(op, cmp)
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		rs := val.(string)
		ls, ok := lit.GetVal().(*planpb.GenericValue_StringVal)
		if !ok {
			return ecTriUnknown
		}
		if op == planpb.OpType_PrefixMatch {
			return ecBoolTri(strings.HasPrefix(rs, ls.StringVal))
		}
		return ecApplyCmpOp(op, strings.Compare(rs, ls.StringVal))
	default:
		t.Fatalf("ecCompareNonJSON: unsupported effective type %v", effType)
		return ecTriUnknown
	}
}

func ecJSONArrayEqualsGeneric(ja []ecJSONVal, litArr *planpb.Array) bool {
	if len(ja) != len(litArr.GetArray()) {
		return false
	}
	for i, elem := range ja {
		lv := litArr.GetArray()[i]
		if ecCompareJSONVal(planpb.OpType_Equal, elem, lv) != ecTriTrue {
			return false
		}
	}
	return true
}

func ecCompareJSONVal(op planpb.OpType, jv ecJSONVal, lit *planpb.GenericValue) ecTri {
	if jv.kind == ecJMissing || jv.kind == ecJNull || lit == nil || lit.GetVal() == nil {
		return ecTriUnknown
	}
	switch lv := lit.GetVal().(type) {
	case *planpb.GenericValue_BoolVal:
		if jv.kind != ecJBool {
			return ecTriUnknown
		}
		cmp := 0
		if jv.b != lv.BoolVal {
			if !jv.b {
				cmp = -1
			} else {
				cmp = 1
			}
		}
		return ecApplyCmpOp(op, cmp)
	case *planpb.GenericValue_StringVal:
		if jv.kind != ecJString {
			return ecTriUnknown
		}
		if op == planpb.OpType_PrefixMatch {
			return ecBoolTri(strings.HasPrefix(jv.s, lv.StringVal))
		}
		return ecApplyCmpOp(op, strings.Compare(jv.s, lv.StringVal))
	case *planpb.GenericValue_Int64Val:
		switch jv.kind {
		case ecJInt64:
			return ecApplyCmpOp(op, ecCmpInt64(jv.i, lv.Int64Val))
		case ecJFloat64:
			c, isNaN := ecCmpInt64Float64(lv.Int64Val, jv.f)
			if isNaN {
				return ecBoolTri(op == planpb.OpType_NotEqual)
			}
			// ecCmpInt64Float64 compared (lit, jv), negate to get (jv, lit).
			return ecApplyCmpOp(op, -c)
		default:
			return ecTriUnknown
		}
	case *planpb.GenericValue_FloatVal:
		switch jv.kind {
		case ecJInt64:
			c, isNaN := ecCmpInt64Float64(jv.i, lv.FloatVal)
			if isNaN {
				return ecBoolTri(op == planpb.OpType_NotEqual)
			}
			return ecApplyCmpOp(op, c)
		case ecJFloat64:
			return ecEvalFloat64Op(op, jv.f, lv.FloatVal)
		default:
			return ecTriUnknown
		}
	case *planpb.GenericValue_ArrayVal:
		if jv.kind != ecJArray {
			return ecTriUnknown
		}
		eq := ecJSONArrayEqualsGeneric(jv.arr, lv.ArrayVal)
		if op == planpb.OpType_Equal {
			return ecBoolTri(eq)
		}
		if op == planpb.OpType_NotEqual {
			return ecBoolTri(!eq)
		}
		return ecTriUnknown
	default:
		return ecTriUnknown
	}
}

func ecResolveJSON(col *planpb.ColumnInfo, row ecRow) (ecJSONVal, bool) {
	raw, ok := row.fields[col.GetFieldId()]
	if !ok || raw == nil {
		return ecJMissingVal(), false
	}
	return raw.(ecJSONVal).resolve(col.GetNestedPath()), true
}

// ecTokenize simulates multiple Milvus analyzer profiles so TEXT_MATCH OR
// concatenation bugs (char_group delimiters, language_identifier, multi-word
// synonyms, NUL truncation) produce deterministic truth-table divergence.
func ecTokenize(text, mode string) []string {
	switch mode {
	case "comma_delim":
		raw := strings.Split(text, ",")
		out := make([]string, 0, len(raw))
		for _, tok := range raw {
			if tok != "" {
				out = append(out, tok)
			}
		}
		return out
	case "lang_id":
		hasNonASCII := false
		for _, r := range text {
			if r > unicode.MaxASCII {
				hasNonASCII = true
				break
			}
		}
		parts := strings.Fields(text)
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if !hasNonASCII && p == "running" {
				out = append(out, "run")
			} else {
				out = append(out, p)
			}
		}
		return out
	case "synonym_nyc":
		parts := strings.Fields(text)
		out := make([]string, 0, len(parts))
		for i := 0; i < len(parts); i++ {
			if i+1 < len(parts) && parts[i] == "new" && parts[i+1] == "york" {
				out = append(out, "nyc")
				i++
				continue
			}
			out = append(out, parts[i])
		}
		return out
	default:
		return strings.FieldsFunc(text, func(r rune) bool {
			return unicode.IsSpace(r) || r == ','
		})
	}
}

func ecEvalTextMatch(doc, query, mode string, extraValues []*planpb.GenericValue) ecTri {
	// C FFI c_str() stops at the first NUL byte.
	if idx := strings.IndexByte(query, 0); idx >= 0 {
		query = query[:idx]
	}
	docTokens := map[string]struct{}{}
	for _, tok := range ecTokenize(doc, mode) {
		docTokens[tok] = struct{}{}
	}
	qTokens := ecTokenize(query, mode)
	if len(qTokens) == 0 {
		return ecTriFalse
	}
	minShouldMatch := 1
	if len(extraValues) > 0 && extraValues[0] != nil {
		if m := int(extraValues[0].GetInt64Val()); m > 0 {
			minShouldMatch = m
		}
	}
	matched := 0
	seen := map[string]struct{}{}
	for _, qt := range qTokens {
		if _, dup := seen[qt]; dup {
			continue
		}
		seen[qt] = struct{}{}
		if _, ok := docTokens[qt]; ok {
			matched++
		}
	}
	return ecBoolTri(matched >= minShouldMatch)
}

func ecEvalUnaryRange(t testing.TB, u *planpb.UnaryRangeExpr, row ecRow) ecTri {
	t.Helper()
	col := u.GetColumnInfo()
	if u.GetOp() == planpb.OpType_TextMatch || u.GetOp() == planpb.OpType_Match {
		val, ok := ecResolveNonJSON(t, col, row)
		if !ok || val == nil {
			return ecTriUnknown
		}
		return ecEvalTextMatch(val.(string), u.GetValue().GetStringVal(), row.textMode, u.GetExtraValues())
	}
	if col.GetDataType() == schemapb.DataType_JSON {
		jv, ok := ecResolveJSON(col, row)
		if !ok {
			return ecTriUnknown
		}
		return ecCompareJSONVal(u.GetOp(), jv, u.GetValue())
	}
	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	return ecCompareNonJSON(t, col, u.GetOp(), val, u.GetValue())
}

func ecEvalBinaryRange(t testing.TB, b *planpb.BinaryRangeExpr, row ecRow) ecTri {
	t.Helper()
	loOp := planpb.OpType_GreaterThan
	if b.GetLowerInclusive() {
		loOp = planpb.OpType_GreaterEqual
	}
	hiOp := planpb.OpType_LessThan
	if b.GetUpperInclusive() {
		hiOp = planpb.OpType_LessEqual
	}
	col := b.GetColumnInfo()
	if col.GetDataType() == schemapb.DataType_JSON {
		jv, ok := ecResolveJSON(col, row)
		if !ok {
			return ecTriUnknown
		}
		return ecTriAnd(
			ecCompareJSONVal(loOp, jv, b.GetLowerValue()),
			ecCompareJSONVal(hiOp, jv, b.GetUpperValue()),
		)
	}
	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	return ecTriAnd(
		ecCompareNonJSON(t, col, loOp, val, b.GetLowerValue()),
		ecCompareNonJSON(t, col, hiOp, val, b.GetUpperValue()),
	)
}

func ecEvalTermExpr(t testing.TB, te *planpb.TermExpr, row ecRow) ecTri {
	t.Helper()
	col := te.GetColumnInfo()
	if te.GetIsInField() {
		// Reverse containment: values[0] IN array_or_json_field.
		if len(te.GetValues()) == 0 {
			return ecTriFalse
		}
		needle := te.GetValues()[0]
		if col.GetDataType() == schemapb.DataType_JSON {
			jv, ok := ecResolveJSON(col, row)
			if !ok || jv.kind != ecJArray {
				return ecTriUnknown
			}
			for _, elem := range jv.arr {
				if ecCompareJSONVal(planpb.OpType_Equal, elem, needle) == ecTriTrue {
					return ecTriTrue
				}
			}
			return ecTriFalse
		}
		raw, ok := ecResolveNonJSON(t, col, row)
		if !ok {
			return ecTriUnknown
		}
		av := raw.(ecArrayVal)
		elemCol := &planpb.ColumnInfo{FieldId: col.GetFieldId(), DataType: av.elemType}
		for _, elem := range av.elems {
			if elem == nil {
				continue
			}
			if ecCompareNonJSON(t, elemCol, planpb.OpType_Equal, elem, needle) == ecTriTrue {
				return ecTriTrue
			}
		}
		return ecTriFalse
	}

	if col.GetDataType() == schemapb.DataType_JSON {
		// Matches segcore TermExpr.cpp:786-790: empty values list short-circuits
		// to (res=false, valid_res=true) before checking missing JSON path.
		if len(te.GetValues()) == 0 {
			return ecTriFalse
		}
		jv, ok := ecResolveJSON(col, row)
		if !ok || jv.kind == ecJMissing || jv.kind == ecJNull {
			return ecTriUnknown
		}
		acc := ecTriFalse
		for _, lit := range te.GetValues() {
			if lit == nil || lit.GetVal() == nil {
				continue
			}
			acc = ecTriOr(acc, ecCompareJSONVal(planpb.OpType_Equal, jv, lit))
			if acc == ecTriTrue {
				return ecTriTrue
			}
		}
		return acc
	}

	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	if len(te.GetValues()) == 0 {
		return ecTriFalse
	}
	for _, lit := range te.GetValues() {
		if lit == nil || lit.GetVal() == nil {
			continue
		}
		if ecCompareNonJSON(t, col, planpb.OpType_Equal, val, lit) == ecTriTrue {
			return ecTriTrue
		}
	}
	return ecTriFalse
}

func ecEvalBinaryArithRange(t testing.TB, ba *planpb.BinaryArithOpEvalRangeExpr, row ecRow) ecTri {
	t.Helper()
	col := ba.GetColumnInfo()
	if ba.GetArithOp() == planpb.ArithOpType_ArrayLength {
		val, ok := ecResolveNonJSON(t, col, row)
		if !ok {
			return ecTriUnknown
		}
		av := val.(ecArrayVal)
		lenCol := &planpb.ColumnInfo{DataType: schemapb.DataType_Int64}
		return ecCompareNonJSON(t, lenCol, ba.GetOp(), int64(len(av.elems)), ba.GetValue())
	}

	val, ok := ecResolveNonJSON(t, col, row)
	if !ok {
		return ecTriUnknown
	}
	effType := ecEffectiveScalarType(col)
	switch effType {
	case schemapb.DataType_Float:
		lhs := val.(float32)
		rhs, ok := ecLiteralAsFloat32(ba.GetRightOperand())
		if !ok {
			return ecTriUnknown
		}
		var res float32
		switch ba.GetArithOp() {
		case planpb.ArithOpType_Add:
			res = lhs + rhs
		case planpb.ArithOpType_Sub:
			res = lhs - rhs
		case planpb.ArithOpType_Mul:
			res = lhs * rhs
		case planpb.ArithOpType_Div:
			res = lhs / rhs
		default:
			t.Fatalf("unsupported float32 arith op %v", ba.GetArithOp())
		}
		target, ok := ecLiteralAsFloat32(ba.GetValue())
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat32Op(ba.GetOp(), res, target)
	case schemapb.DataType_Double:
		lhs := val.(float64)
		rhs, ok := ecLiteralAsFloat64(ba.GetRightOperand())
		if !ok {
			return ecTriUnknown
		}
		var res float64
		switch ba.GetArithOp() {
		case planpb.ArithOpType_Add:
			res = lhs + rhs
		case planpb.ArithOpType_Sub:
			res = lhs - rhs
		case planpb.ArithOpType_Mul:
			res = lhs * rhs
		case planpb.ArithOpType_Div:
			res = lhs / rhs
		default:
			t.Fatalf("unsupported float64 arith op %v", ba.GetArithOp())
		}
		target, ok := ecLiteralAsFloat64(ba.GetValue())
		if !ok {
			return ecTriUnknown
		}
		return ecEvalFloat64Op(ba.GetOp(), res, target)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		lhs := val.(int64)
		rhs := ba.GetRightOperand().GetInt64Val()
		var res int64
		switch ba.GetArithOp() {
		case planpb.ArithOpType_Add:
			res = lhs + rhs
		case planpb.ArithOpType_Sub:
			res = lhs - rhs
		case planpb.ArithOpType_Mul:
			res = lhs * rhs
		case planpb.ArithOpType_Div:
			if rhs == 0 {
				return ecTriFalse
			}
			res = lhs / rhs
		case planpb.ArithOpType_Mod:
			if rhs == 0 {
				return ecTriFalse
			}
			res = lhs % rhs
		default:
			t.Fatalf("unsupported int64 arith op %v", ba.GetArithOp())
		}
		return ecCompareNonJSON(t, &planpb.ColumnInfo{DataType: schemapb.DataType_Int64}, ba.GetOp(), res, ba.GetValue())
	default:
		t.Fatalf("ecEvalBinaryArithRange: unsupported type %v", effType)
		return ecTriUnknown
	}
}

func ecEvalJSONContains(t testing.TB, jc *planpb.JSONContainsExpr, row ecRow) ecTri {
	t.Helper()
	col := jc.GetColumnInfo()
	var containsOne func(lit *planpb.GenericValue) bool
	if col.GetDataType() == schemapb.DataType_JSON {
		jv, ok := ecResolveJSON(col, row)
		if !ok || jv.kind == ecJMissing || jv.kind == ecJNull {
			return ecTriUnknown
		}
		if jv.kind != ecJArray {
			return ecTriFalse
		}
		containsOne = func(lit *planpb.GenericValue) bool {
			for _, elem := range jv.arr {
				if ecCompareJSONVal(planpb.OpType_Equal, elem, lit) == ecTriTrue {
					return true
				}
			}
			return false
		}
	} else {
		val, ok := ecResolveNonJSON(t, col, row)
		if !ok {
			return ecTriUnknown
		}
		av := val.(ecArrayVal)
		elemCol := &planpb.ColumnInfo{FieldId: col.GetFieldId(), DataType: av.elemType}
		containsOne = func(lit *planpb.GenericValue) bool {
			for _, elem := range av.elems {
				if elem == nil {
					continue
				}
				if ecCompareNonJSON(t, elemCol, planpb.OpType_Equal, elem, lit) == ecTriTrue {
					return true
				}
			}
			return false
		}
	}

	switch jc.GetOp() {
	case planpb.JSONContainsExpr_Contains:
		if len(jc.GetElements()) == 0 {
			return ecTriFalse
		}
		return ecBoolTri(containsOne(jc.GetElements()[0]))
	case planpb.JSONContainsExpr_ContainsAny:
		for _, elem := range jc.GetElements() {
			if containsOne(elem) {
				return ecTriTrue
			}
		}
		return ecTriFalse
	case planpb.JSONContainsExpr_ContainsAll:
		for _, elem := range jc.GetElements() {
			if !containsOne(elem) {
				return ecTriFalse
			}
		}
		return ecTriTrue
	default:
		t.Fatalf("unsupported JSONContainsExpr op %v", jc.GetOp())
		return ecTriUnknown
	}
}

func ecEvalMatchExpr(t testing.TB, m *planpb.MatchExpr, row ecRow) ecTri {
	t.Helper()
	if row.structArr.isNull {
		return ecTriUnknown
	}
	hits := 0
	for _, elem := range row.structArr.elems {
		if ecEvalExpr(t, m.GetPredicate(), row.withElem(elem)) == ecTriTrue {
			hits++
		}
	}
	switch m.GetMatchType() {
	case planpb.MatchType_MatchAny:
		return ecBoolTri(hits > 0)
	case planpb.MatchType_MatchAll:
		return ecBoolTri(hits == len(row.structArr.elems))
	case planpb.MatchType_MatchLeast:
		return ecBoolTri(int64(hits) >= m.GetCount())
	case planpb.MatchType_MatchMost:
		return ecBoolTri(int64(hits) <= m.GetCount())
	case planpb.MatchType_MatchExact:
		return ecBoolTri(int64(hits) == m.GetCount())
	default:
		t.Fatalf("unsupported MatchType %v", m.GetMatchType())
		return ecTriUnknown
	}
}

func ecEvalGISExpr(t testing.TB, g *planpb.GISFunctionFilterExpr, row ecRow) ecTri {
	t.Helper()
	val, ok := ecResolveNonJSON(t, g.GetColumnInfo(), row)
	if !ok {
		return ecTriUnknown
	}
	pt := val.(ecPoint)
	wkt := strings.TrimSpace(g.GetWktString())
	wkt = strings.TrimPrefix(wkt, "POINT(")
	wkt = strings.TrimSuffix(wkt, ")")
	coords := strings.Fields(wkt)
	require.Len(t, coords, 2)
	x0, err := strconv.ParseFloat(coords[0], 64)
	require.NoError(t, err)
	y0, err := strconv.ParseFloat(coords[1], 64)
	require.NoError(t, err)
	dist := math.Hypot(pt.x-x0, pt.y-y0)
	if math.IsNaN(g.GetDistance()) {
		return ecTriFalse
	}
	return ecBoolTri(dist <= g.GetDistance())
}
