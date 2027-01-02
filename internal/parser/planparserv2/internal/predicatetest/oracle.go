// Package predicatetest shares fixtures and independent oracles across parser and optimizer tests.
package predicatetest

import (
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Truth represents a three-valued predicate result.
//
// The oracle evaluates a planpb predicate against one row with SQL/Kleene
// semantics, which is what segcore's ConjunctExpr (AND/OR) and
// ThreeValuedLogicOp::Not implement. A NULL column makes a comparison UNKNOWN.
// Comparing the full TRUE/FALSE/UNKNOWN value (not only the rows that pass a
// WHERE) is what makes an equivalence safe under an outer NOT.
// Floating comparisons follow IEEE semantics and IN uses equality. This oracle
// intentionally does not model the native binary-search NaN membership bug.
type Truth int8

const (
	False Truth = iota
	True
	Unknown
)

func (v Truth) String() string {
	return [...]string{"FALSE", "TRUE", "UNKNOWN"}[v]
}

func And(a, b Truth) Truth {
	if a == False || b == False {
		return False
	}
	if a == True && b == True {
		return True
	}
	return Unknown
}

func Or(a, b Truth) Truth {
	if a == True || b == True {
		return True
	}
	if a == False && b == False {
		return False
	}
	return Unknown
}

func Not(a Truth) Truth {
	switch a {
	case True:
		return False
	case False:
		return True
	}
	return Unknown
}

func Bool(b bool) Truth {
	if b {
		return True
	}
	return False
}

// Rows map field IDs to scalar values or JSON objects (map[string]any).
// Missing or nil entries are NULL.
type Row map[int64]any

// compareLiteral returns -1/0/1 comparing a row value with a literal.
func compareLiteral(t testing.TB, v any, lit *planpb.GenericValue) int {
	cmpFloat := func(a, b float64) int {
		switch {
		case a < b:
			return -1
		case a > b:
			return 1
		}
		return 0
	}
	switch x := v.(type) {
	case int64:
		switch l := lit.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			switch {
			case x < l.Int64Val:
				return -1
			case x > l.Int64Val:
				return 1
			}
			return 0
		case *planpb.GenericValue_FloatVal:
			if math.IsInf(l.FloatVal, 0) {
				return -int(math.Copysign(1, l.FloatVal))
			}
			return new(big.Rat).SetInt64(x).Cmp(new(big.Rat).SetFloat64(l.FloatVal))
		}
	case float32:
		if l, ok := lit.GetVal().(*planpb.GenericValue_FloatVal); ok {
			return cmpFloat(float64(x), float64(float32(l.FloatVal)))
		}
	case float64:
		switch l := lit.GetVal().(type) {
		case *planpb.GenericValue_Int64Val:
			if math.IsInf(x, 0) {
				return int(math.Copysign(1, x))
			}
			return new(big.Rat).SetFloat64(x).Cmp(new(big.Rat).SetInt64(l.Int64Val))
		case *planpb.GenericValue_FloatVal:
			return cmpFloat(x, l.FloatVal)
		}
	case string:
		if l, ok := lit.GetVal().(*planpb.GenericValue_StringVal); ok {
			return strings.Compare(x, l.StringVal)
		}
	case bool:
		if l, ok := lit.GetVal().(*planpb.GenericValue_BoolVal); ok {
			if x == l.BoolVal {
				return 0
			}
			if !x {
				return -1
			}
			return 1
		}
	}
	t.Fatalf("oracle: cannot compare %T with literal %v", v, lit)
	return 0
}

func evalCompare(t testing.TB, op planpb.OpType, v any, lit *planpb.GenericValue) Truth {
	// IEEE unordered comparisons are false except !=. Do not derive equality
	// from !(a < b) && !(a > b): that would make NaN match every IN entry.
	rowFloat, rowIsFloat := v.(float64)
	if rowIsFloat && math.IsNaN(rowFloat) || math.IsNaN(lit.GetFloatVal()) {
		return Bool(op == planpb.OpType_NotEqual)
	}
	if op == planpb.OpType_PrefixMatch {
		return Bool(strings.HasPrefix(v.(string), lit.GetStringVal()))
	}
	c := compareLiteral(t, v, lit)
	switch op {
	case planpb.OpType_GreaterThan:
		return Bool(c > 0)
	case planpb.OpType_GreaterEqual:
		return Bool(c >= 0)
	case planpb.OpType_LessThan:
		return Bool(c < 0)
	case planpb.OpType_LessEqual:
		return Bool(c <= 0)
	case planpb.OpType_Equal:
		return Bool(c == 0)
	case planpb.OpType_NotEqual:
		return Bool(c != 0)
	}
	t.Fatalf("oracle: unsupported op %v", op)
	return Unknown
}

// JSON path access and contextual type checks are independent of inference and sets.
func oracleColumnValue(row Row, column *planpb.ColumnInfo) any {
	value := row[column.GetFieldId()]
	if column.GetDataType() == schemapb.DataType_JSON {
		for _, key := range column.GetNestedPath() {
			object, ok := value.(map[string]any)
			if !ok {
				return nil
			}
			value = object[key]
		}
	}
	return value
}

func evalColumnCompare(t testing.TB, column *planpb.ColumnInfo, op planpb.OpType, value any, literal *planpb.GenericValue) Truth {
	if value == nil {
		return Unknown
	}
	if column.GetDataType() == schemapb.DataType_JSON {
		compatible := false
		switch value.(type) {
		case int64, float64:
			switch literal.GetVal().(type) {
			case *planpb.GenericValue_Int64Val, *planpb.GenericValue_FloatVal:
				compatible = true
			}
		case string:
			_, compatible = literal.GetVal().(*planpb.GenericValue_StringVal)
		case bool:
			_, compatible = literal.GetVal().(*planpb.GenericValue_BoolVal)
		}
		if !compatible {
			return Unknown
		}
	}
	return evalCompare(t, op, value, literal)
}

// Eval evaluates e on row.
func Eval(t testing.TB, e *planpb.Expr, row Row, counter *int) Truth {
	leaf := func() {
		if counter != nil {
			*counter++
		}
	}
	switch real := e.GetExpr().(type) {
	case *planpb.Expr_AlwaysTrueExpr:
		return True
	case *planpb.Expr_ValueExpr:
		return Bool(real.ValueExpr.GetValue().GetBoolVal())
	case *planpb.Expr_UnaryExpr:
		if real.UnaryExpr.GetOp() != planpb.UnaryExpr_Not {
			t.Fatalf("oracle: unsupported unary op %v", real.UnaryExpr.GetOp())
		}
		return Not(Eval(t, real.UnaryExpr.GetChild(), row, counter))
	case *planpb.Expr_BinaryExpr:
		l := Eval(t, real.BinaryExpr.GetLeft(), row, counter)
		switch real.BinaryExpr.GetOp() {
		case planpb.BinaryExpr_LogicalAnd:
			if l == False {
				return l
			}
			return And(l, Eval(t, real.BinaryExpr.GetRight(), row, counter))
		case planpb.BinaryExpr_LogicalOr:
			if l == True {
				return l
			}
			return Or(l, Eval(t, real.BinaryExpr.GetRight(), row, counter))
		}
		t.Fatalf("oracle: unsupported binary op %v", real.BinaryExpr.GetOp())
	case *planpb.Expr_UnaryRangeExpr:
		leaf()
		u := real.UnaryRangeExpr
		v := oracleColumnValue(row, u.GetColumnInfo())
		if v == nil {
			return Unknown
		}
		return evalColumnCompare(t, u.GetColumnInfo(), u.GetOp(), v, u.GetValue())
	case *planpb.Expr_BinaryRangeExpr:
		leaf()
		b := real.BinaryRangeExpr
		v := oracleColumnValue(row, b.GetColumnInfo())
		if v == nil {
			return Unknown
		}
		lo, hi := planpb.OpType_GreaterThan, planpb.OpType_LessThan
		if b.GetLowerInclusive() {
			lo = planpb.OpType_GreaterEqual
		}
		if b.GetUpperInclusive() {
			hi = planpb.OpType_LessEqual
		}
		return And(evalColumnCompare(t, b.GetColumnInfo(), lo, v, b.GetLowerValue()), evalColumnCompare(t, b.GetColumnInfo(), hi, v, b.GetUpperValue()))
	case *planpb.Expr_TermExpr:
		leaf()
		te := real.TermExpr
		v := oracleColumnValue(row, te.GetColumnInfo())
		if v == nil {
			return Unknown
		}
		result := False
		for _, val := range te.GetValues() {
			result = Or(result, evalColumnCompare(t, te.GetColumnInfo(), planpb.OpType_Equal, v, val))
		}
		return result
	case *planpb.Expr_NullExpr:
		leaf()
		isNull := row[real.NullExpr.GetColumnInfo().GetFieldId()] == nil
		if real.NullExpr.GetOp() == planpb.NullExpr_IsNull {
			return Bool(isNull)
		}
		return Bool(!isNull)
	}
	t.Fatalf("oracle: unsupported expression %T", e.GetExpr())
	return Unknown
}

// EvalCounting evaluates e on row like segcore with expression optimization
// enabled and counts the leaf predicates it runs. ConjunctExpr evaluates the
// operands of a flattened AND/OR chain with column predicates before nested
// conjunctions (ReorderConjunctExpr) and stops a row once AND is FALSE or OR is
// TRUE.
func EvalCounting(t testing.TB, e *planpb.Expr, row Row, counter *int) Truth {
	be := e.GetBinaryExpr()
	if be == nil {
		if ue := e.GetUnaryExpr(); ue != nil && ue.GetOp() == planpb.UnaryExpr_Not {
			return Not(EvalCounting(t, ue.GetChild(), row, counter))
		}
		return Eval(t, e, row, counter)
	}
	var operands, nested []*planpb.Expr
	var collect func(*planpb.Expr)
	collect = func(x *planpb.Expr) {
		if xb := x.GetBinaryExpr(); xb != nil && xb.GetOp() == be.GetOp() {
			collect(xb.GetLeft())
			collect(xb.GetRight())
			return
		}
		if x.GetBinaryExpr() != nil || x.GetUnaryExpr() != nil {
			nested = append(nested, x)
		} else {
			operands = append(operands, x)
		}
	}
	collect(e)
	isAnd := be.GetOp() == planpb.BinaryExpr_LogicalAnd
	acc := True
	if !isAnd {
		acc = False
	}
	for _, x := range append(operands, nested...) {
		v := EvalCounting(t, x, row, counter)
		if isAnd {
			acc = And(acc, v)
			if acc == False {
				return acc
			}
		} else {
			acc = Or(acc, v)
			if acc == True {
				return acc
			}
		}
	}
	return acc
}

// EnumerateRows returns the cartesian product of the per-field domains.
func EnumerateRows(fields []int64, domains map[int64][]any) []Row {
	rows := []Row{{}}
	for _, f := range fields {
		next := make([]Row, 0, len(rows)*len(domains[f]))
		for _, r := range rows {
			for _, v := range domains[f] {
				nr := make(Row, len(r)+1)
				for k, x := range r {
					nr[k] = x
				}
				nr[f] = v
				next = append(next, nr)
			}
		}
		rows = next
	}
	return rows
}

// RequireSameThreeValued checks original and rewritten agree on every row,
// including UNKNOWN, and checks reordered evaluation of the result.
func RequireSameThreeValued(t testing.TB, original, rewritten *planpb.Expr, rows []Row, msg string) {
	for _, row := range rows {
		want := Eval(t, original, row, nil)
		got := Eval(t, rewritten, row, nil)
		if want != got {
			t.Fatalf("%s: row %v: original=%v rewritten=%v", msg, row, want, got)
		}
		if reordered := EvalCounting(t, rewritten, row, nil); reordered != got {
			t.Fatalf("%s: row %v: reordered evaluation %v differs from %v", msg, row, reordered, got)
		}
	}
}
