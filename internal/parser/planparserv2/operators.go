package planparserv2

import (
	"math"
	"math/big"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2/generated"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var arithExprMap = map[int]planpb.ArithOpType{
	parser.PlanParserADD:  planpb.ArithOpType_Add,
	parser.PlanParserSUB:  planpb.ArithOpType_Sub,
	parser.PlanParserMUL:  planpb.ArithOpType_Mul,
	parser.PlanParserDIV:  planpb.ArithOpType_Div,
	parser.PlanParserMOD:  planpb.ArithOpType_Mod,
	parser.PlanParserBAND: planpb.ArithOpType_BitAnd,
	parser.PlanParserBOR:  planpb.ArithOpType_BitOr,
	parser.PlanParserBXOR: planpb.ArithOpType_BitXor,
	parser.PlanParserSHL:  planpb.ArithOpType_Shl,
	parser.PlanParserSHR:  planpb.ArithOpType_Shr,
}

var arithNameMap = map[int]string{
	parser.PlanParserADD:  "add",
	parser.PlanParserSUB:  "subtract",
	parser.PlanParserMUL:  "multiply",
	parser.PlanParserDIV:  "divide",
	parser.PlanParserMOD:  "modulo",
	parser.PlanParserBAND: "bitand",
	parser.PlanParserBOR:  "bitor",
	parser.PlanParserBXOR: "bitxor",
	parser.PlanParserSHL:  "shiftleft",
	parser.PlanParserSHR:  "shiftright",
}

var cmpOpMap = map[int]planpb.OpType{
	parser.PlanParserLT: planpb.OpType_LessThan,
	parser.PlanParserLE: planpb.OpType_LessEqual,
	parser.PlanParserGT: planpb.OpType_GreaterThan,
	parser.PlanParserGE: planpb.OpType_GreaterEqual,
	parser.PlanParserEQ: planpb.OpType_Equal,
	parser.PlanParserNE: planpb.OpType_NotEqual,
}

var cmpNameMap = map[int]string{
	parser.PlanParserLT: "less",
	parser.PlanParserLE: "lessequal",
	parser.PlanParserGT: "greater",
	parser.PlanParserGE: "greaterequal",
	parser.PlanParserEQ: "equal",
	parser.PlanParserNE: "notequal",
}

var unaryLogicalOpMap = map[int]planpb.UnaryExpr_UnaryOp{
	parser.PlanParserNOT: planpb.UnaryExpr_Not,
}

var unaryLogicalNameMap = map[int]string{
	parser.PlanParserNOT: "not",
}

var binaryLogicalOpMap = map[int]planpb.BinaryExpr_BinaryOp{
	parser.PlanParserAND: planpb.BinaryExpr_LogicalAnd,
	parser.PlanParserOR:  planpb.BinaryExpr_LogicalOr,
}

var binaryLogicalNameMap = map[int]string{
	parser.PlanParserAND: "and",
	parser.PlanParserOR:  "or",
}

func newNonNaNFloat(v float64) (*planpb.GenericValue, error) {
	if math.IsNaN(v) {
		return nil, nanInFilterExprError()
	}
	return NewFloat(v), nil
}

func Add(a, b *planpb.GenericValue) (*ExprWithType, error) {
	ret := &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}

	if IsBool(a) || IsBool(b) {
		return nil, merr.WrapErrQueryPlanMsg("add cannot apply on bool field")
	}

	if IsString(a) || IsString(b) {
		return nil, merr.WrapErrQueryPlanMsg("add cannot apply on string field")
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)

	if aFloat && bFloat {
		val, err := newNonNaNFloat(a.GetFloatVal() + b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aFloat && bInt {
		val, err := newNonNaNFloat(a.GetFloatVal() + float64(b.GetInt64Val()))
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aInt && bFloat {
		val, err := newNonNaNFloat(float64(a.GetInt64Val()) + b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else {
		// aInt && bInt
		ret.dataType = schemapb.DataType_Int64
		ret.expr.GetValueExpr().Value = NewInt(a.GetInt64Val() + b.GetInt64Val())
	}

	return ret, nil
}

func Subtract(a, b *planpb.GenericValue) (*ExprWithType, error) {
	ret := &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}

	if IsBool(a) || IsBool(b) {
		return nil, merr.WrapErrQueryPlanMsg("subtract cannot apply on bool field")
	}

	if IsString(a) || IsString(b) {
		return nil, merr.WrapErrQueryPlanMsg("subtract cannot apply on string field")
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)

	if aFloat && bFloat {
		val, err := newNonNaNFloat(a.GetFloatVal() - b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aFloat && bInt {
		val, err := newNonNaNFloat(a.GetFloatVal() - float64(b.GetInt64Val()))
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aInt && bFloat {
		val, err := newNonNaNFloat(float64(a.GetInt64Val()) - b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else {
		// aInt && bInt
		ret.dataType = schemapb.DataType_Int64
		ret.expr.GetValueExpr().Value = NewInt(a.GetInt64Val() - b.GetInt64Val())
	}

	return ret, nil
}

func Multiply(a, b *planpb.GenericValue) (*ExprWithType, error) {
	ret := &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}

	if IsBool(a) || IsBool(b) {
		return nil, merr.WrapErrQueryPlanMsg("multiply cannot apply on bool field")
	}

	if IsString(a) || IsString(b) {
		return nil, merr.WrapErrQueryPlanMsg("multiply cannot apply on string field")
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)

	if aFloat && bFloat {
		val, err := newNonNaNFloat(a.GetFloatVal() * b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aFloat && bInt {
		val, err := newNonNaNFloat(a.GetFloatVal() * float64(b.GetInt64Val()))
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aInt && bFloat {
		val, err := newNonNaNFloat(float64(a.GetInt64Val()) * b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else {
		// aInt && bInt
		ret.dataType = schemapb.DataType_Int64
		ret.expr.GetValueExpr().Value = NewInt(a.GetInt64Val() * b.GetInt64Val())
	}

	return ret, nil
}

func Divide(a, b *planpb.GenericValue) (*ExprWithType, error) {
	ret := &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}

	if IsBool(a) || IsBool(b) {
		return nil, merr.WrapErrQueryPlanMsg("divide cannot apply on bool field")
	}

	if IsString(a) || IsString(b) {
		return nil, merr.WrapErrQueryPlanMsg("divide cannot apply on string field")
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)

	if bFloat && b.GetFloatVal() == 0 {
		return nil, merr.WrapErrQueryPlanMsg("cannot divide by zero")
	}

	if bInt && b.GetInt64Val() == 0 {
		return nil, merr.WrapErrQueryPlanMsg("cannot divide by zero")
	}

	if aFloat && bFloat {
		val, err := newNonNaNFloat(a.GetFloatVal() / b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aFloat && bInt {
		val, err := newNonNaNFloat(a.GetFloatVal() / float64(b.GetInt64Val()))
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aInt && bFloat {
		val, err := newNonNaNFloat(float64(a.GetInt64Val()) / b.GetFloatVal())
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else {
		// aInt && bInt
		// Go wraps MinInt64 / -1 back to MinInt64; reject it like the
		// QueryNode does instead of folding a wrong constant.
		if a.GetInt64Val() == math.MinInt64 && b.GetInt64Val() == -1 {
			return nil, merr.WrapErrQueryPlanMsg("integer overflow: %d / -1", a.GetInt64Val())
		}
		ret.dataType = schemapb.DataType_Int64
		ret.expr.GetValueExpr().Value = NewInt(a.GetInt64Val() / b.GetInt64Val())
	}

	return ret, nil
}

func Modulo(a, b *planpb.GenericValue) (*ExprWithType, error) {
	ret := &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}

	aInt, bInt := IsInteger(a), IsInteger(b)
	if !aInt || !bInt {
		return nil, merr.WrapErrQueryPlanMsg("modulo can only apply on integer")
	}

	// aInt && bInt
	if b.GetInt64Val() == 0 {
		return nil, merr.WrapErrQueryPlanMsg("cannot modulo by zero")
	}

	ret.dataType = schemapb.DataType_Int64
	ret.expr.GetValueExpr().Value = NewInt(a.GetInt64Val() % b.GetInt64Val())

	return ret, nil
}

// intPow returns a**b exactly when b is non-negative and the result fits in
// int64. It reports ok=false otherwise; callers fall back to Double for those
// powers, matching how an out-of-range integer power already behaved. The
// exponent bound keeps the big.Int computation from growing a value that would
// be discarded: for |a| >= 2, a**b leaves int64 range once b > 63.
func intPow(a, b int64) (int64, bool) {
	if b < 0 {
		return 0, false
	}
	if b == 0 {
		return 1, true
	}
	switch a {
	case 0:
		return 0, true
	case 1:
		return 1, true
	case -1:
		if b%2 == 0 {
			return 1, true
		}
		return -1, true
	}
	if b > 63 {
		return 0, false
	}
	result := new(big.Int).Exp(big.NewInt(a), big.NewInt(b), nil)
	if !result.IsInt64() {
		return 0, false
	}
	return result.Int64(), true
}

func Power(a, b *planpb.GenericValue) (*ExprWithType, error) {
	ret := &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}

	if IsBool(a) || IsBool(b) {
		return nil, merr.WrapErrQueryPlanMsg("power cannot apply on bool field")
	}

	if IsString(a) || IsString(b) {
		return nil, merr.WrapErrQueryPlanMsg("power cannot apply on string field")
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)

	if aFloat && bFloat {
		val, err := newNonNaNFloat(math.Pow(a.GetFloatVal(), b.GetFloatVal()))
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aFloat && bInt {
		val, err := newNonNaNFloat(math.Pow(a.GetFloatVal(), float64(b.GetInt64Val())))
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else if aInt && bFloat {
		val, err := newNonNaNFloat(math.Pow(float64(a.GetInt64Val()), b.GetFloatVal()))
		if err != nil {
			return nil, err
		}
		ret.dataType = schemapb.DataType_Double
		ret.expr.GetValueExpr().Value = val
	} else {
		// aInt && bInt
		// 2 ** (-1) = 0.5. Compute a non-negative integer power exactly while
		// it fits in int64: math.Pow rounds representable int64 results above
		// 2^53 (3 ** 39) and converting an out-of-range float to int64 is
		// implementation-defined, which turned 2 ** 63 into MinInt64.
		if exact, ok := intPow(a.GetInt64Val(), b.GetInt64Val()); ok {
			ret.dataType = schemapb.DataType_Int64
			ret.expr.GetValueExpr().Value = NewInt(exact)
		} else {
			target := math.Pow(float64(a.GetInt64Val()), float64(b.GetInt64Val()))
			if math.IsNaN(target) {
				return nil, nanInFilterExprError()
			}
			ret.dataType = schemapb.DataType_Double
			ret.expr.GetValueExpr().Value = NewFloat(target)
		}
	}

	return ret, nil
}

func BitAnd(a, b *planpb.GenericValue) (*ExprWithType, error) {
	if !IsInteger(a) || !IsInteger(b) {
		return nil, merr.WrapErrQueryPlanMsg("bitand can only apply on integer fields")
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Int64,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(a.GetInt64Val() & b.GetInt64Val()),
				},
			},
		},
	}, nil
}

func BitOr(a, b *planpb.GenericValue) (*ExprWithType, error) {
	if !IsInteger(a) || !IsInteger(b) {
		return nil, merr.WrapErrQueryPlanMsg("bitor can only apply on integer fields")
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Int64,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(a.GetInt64Val() | b.GetInt64Val()),
				},
			},
		},
	}, nil
}

func BitXor(a, b *planpb.GenericValue) (*ExprWithType, error) {
	if !IsInteger(a) || !IsInteger(b) {
		return nil, merr.WrapErrQueryPlanMsg("bitxor can only apply on integer fields")
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Int64,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(a.GetInt64Val() ^ b.GetInt64Val()),
				},
			},
		},
	}, nil
}

// shiftBitWidth bounds the shift amount. Shifting a 64-bit value by a negative
// amount or by >= 64 is undefined behavior in both Go and the C++ executor, so
// the amount is validated here (and again for the field path in
// combineBinaryArithExpr) to keep constant-folding and execution consistent.
const shiftBitWidth = 64

func validateShiftAmount(b *planpb.GenericValue) error {
	amount := b.GetInt64Val()
	if amount < 0 || amount >= shiftBitWidth {
		return merr.WrapErrQueryPlanMsg("shift amount must be in range [0, %d), got %d", shiftBitWidth, amount)
	}
	return nil
}

func ShiftLeft(a, b *planpb.GenericValue) (*ExprWithType, error) {
	if !IsInteger(a) || !IsInteger(b) {
		return nil, merr.WrapErrQueryPlanMsg("shiftleft can only apply on integer fields")
	}
	if err := validateShiftAmount(b); err != nil {
		return nil, err
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Int64,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(a.GetInt64Val() << b.GetInt64Val()),
				},
			},
		},
	}, nil
}

func ShiftRight(a, b *planpb.GenericValue) (*ExprWithType, error) {
	if !IsInteger(a) || !IsInteger(b) {
		return nil, merr.WrapErrQueryPlanMsg("shiftright can only apply on integer fields")
	}
	if err := validateShiftAmount(b); err != nil {
		return nil, err
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Int64,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(a.GetInt64Val() >> b.GetInt64Val()),
				},
			},
		},
	}, nil
}

func And(a, b *planpb.GenericValue) (*ExprWithType, error) {
	aBool, bBool := IsBool(a), IsBool(b)
	if !aBool || !bBool {
		return nil, merr.WrapErrQueryPlanMsg("and can only apply on boolean")
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewBool(a.GetBoolVal() && b.GetBoolVal()),
				},
			},
		},
	}, nil
}

func Or(a, b *planpb.GenericValue) (*ExprWithType, error) {
	aBool, bBool := IsBool(a), IsBool(b)
	if !aBool || !bBool {
		return nil, merr.WrapErrQueryPlanMsg("or can only apply on boolean")
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewBool(a.GetBoolVal() || b.GetBoolVal()),
				},
			},
		},
	}, nil
}

// BitNot constant-folds ~a for an integer literal. For a non-const (field)
// operand, VisitUnary rewrites ~x into (x ^ -1) instead, which reuses the
// BitXor execution path (in two's complement ~x == x ^ -1).
func BitNot(a *planpb.GenericValue) (*ExprWithType, error) {
	if !IsInteger(a) {
		return nil, merr.WrapErrQueryPlanMsg("bitnot can only apply on integer fields")
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Int64,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(^a.GetInt64Val()),
				},
			},
		},
	}, nil
}

func Negative(a *planpb.GenericValue) *ExprWithType {
	if IsFloating(a) {
		return &ExprWithType{
			dataType: schemapb.DataType_Double,
			expr: &planpb.Expr{
				Expr: &planpb.Expr_ValueExpr{
					ValueExpr: &planpb.ValueExpr{
						Value: NewFloat(-a.GetFloatVal()),
					},
				},
			},
		}
	}
	if IsInteger(a) {
		return &ExprWithType{
			dataType: schemapb.DataType_Int64,
			expr: &planpb.Expr{
				Expr: &planpb.Expr_ValueExpr{
					ValueExpr: &planpb.ValueExpr{
						Value: NewInt(-a.GetInt64Val()),
					},
				},
			},
		}
	}
	return nil
}

func Not(a *planpb.GenericValue) (*ExprWithType, error) {
	if !IsBool(a) {
		return nil, merr.WrapErrQueryPlanMsg("not can only apply on boolean")
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewBool(!a.GetBoolVal()),
				},
			},
		},
	}, nil
}

/*
type relationalFn func(a, b *planpb.GenericValue) (bool, error)

func applyRelational(a, b *planpb.GenericValue, relational relationalFn) *ExprWithType {
	ret, err := relational(a, b)
	if err != nil {
		return nil
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewBool(ret),
				},
			},
		},
	}
}

func less() relationalFn {
	return func(a, b *planpb.GenericValue) (bool, error) {
		if IsString(a) && IsString(b) {
			return a.GetStringVal() < b.GetStringVal(), nil
		}

		aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)
		if aFloat && bFloat {
			return a.GetFloatVal() < b.GetFloatVal(), nil
		} else if aFloat && bInt {
			return a.GetFloatVal() < float64(b.GetInt64Val()), nil
		} else if aInt && bFloat {
			return float64(a.GetInt64Val()) < b.GetFloatVal(), nil
		} else if aInt && bInt {
			return a.GetInt64Val() < b.GetInt64Val(), nil
		}

		return false, merr.WrapErrQueryPlanMsg("incompatible data type")
	}
}

func Less(a, b *planpb.GenericValue) *ExprWithType {
	return applyRelational(a, b, less())
}

// TODO: Can we abstract these relational function?
*/

func Less(a, b *planpb.GenericValue) *ExprWithType {
	ret := &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}
	if IsString(a) && IsString(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetStringVal() < b.GetStringVal())
		return ret
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)
	if aFloat && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() < b.GetFloatVal())
		return ret
	} else if aFloat && bInt {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() < float64(b.GetInt64Val()))
		return ret
	} else if aInt && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(float64(a.GetInt64Val()) < b.GetFloatVal())
		return ret
	} else if aInt && bInt {
		// aInt && bInt
		ret.expr.GetValueExpr().Value = NewBool(a.GetInt64Val() < b.GetInt64Val())
		return ret
	}
	return nil
}

func LessEqual(a, b *planpb.GenericValue) *ExprWithType {
	ret := &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}
	if IsString(a) && IsString(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetStringVal() <= b.GetStringVal())
		return ret
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)
	if aFloat && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() <= b.GetFloatVal())
		return ret
	} else if aFloat && bInt {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() <= float64(b.GetInt64Val()))
		return ret
	} else if aInt && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(float64(a.GetInt64Val()) <= b.GetFloatVal())
		return ret
	} else if aInt && bInt {
		// aInt && bInt
		ret.expr.GetValueExpr().Value = NewBool(a.GetInt64Val() <= b.GetInt64Val())
		return ret
	}
	return nil
}

func Greater(a, b *planpb.GenericValue) *ExprWithType {
	ret := &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}
	if IsString(a) && IsString(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetStringVal() > b.GetStringVal())
		return ret
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)
	if aFloat && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() > b.GetFloatVal())
		return ret
	} else if aFloat && bInt {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() > float64(b.GetInt64Val()))
		return ret
	} else if aInt && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(float64(a.GetInt64Val()) > b.GetFloatVal())
		return ret
	} else if aInt && bInt {
		// aInt && bInt
		ret.expr.GetValueExpr().Value = NewBool(a.GetInt64Val() > b.GetInt64Val())
		return ret
	}
	return nil
}

func GreaterEqual(a, b *planpb.GenericValue) *ExprWithType {
	ret := &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}
	if IsString(a) && IsString(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetStringVal() >= b.GetStringVal())
		return ret
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)
	if aFloat && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() >= b.GetFloatVal())
		return ret
	} else if aFloat && bInt {
		ret.expr.GetValueExpr().Value = NewBool(a.GetFloatVal() >= float64(b.GetInt64Val()))
		return ret
	} else if aInt && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(float64(a.GetInt64Val()) >= b.GetFloatVal())
		return ret
	} else if aInt && bInt {
		// aInt && bInt
		ret.expr.GetValueExpr().Value = NewBool(a.GetInt64Val() >= b.GetInt64Val())
		return ret
	}
	return nil
}

func Equal(a, b *planpb.GenericValue) *ExprWithType {
	ret := &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}
	if IsBool(a) && IsBool(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetBoolVal() == b.GetBoolVal())
		return ret
	}

	if IsString(a) && IsString(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetStringVal() == b.GetStringVal())
		return ret
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)
	if aFloat && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(floatingEqual(a.GetFloatVal(), b.GetFloatVal()))
		return ret
	} else if aFloat && bInt {
		ret.expr.GetValueExpr().Value = NewBool(floatingEqual(a.GetFloatVal(), float64(b.GetInt64Val())))
		return ret
	} else if aInt && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(floatingEqual(float64(a.GetInt64Val()), b.GetFloatVal()))
		return ret
	} else if aInt && bInt {
		// aInt && bInt
		ret.expr.GetValueExpr().Value = NewBool(a.GetInt64Val() == b.GetInt64Val())
		return ret
	}
	return nil
}

func NotEqual(a, b *planpb.GenericValue) *ExprWithType {
	ret := &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{},
			},
		},
	}
	if IsBool(a) && IsBool(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetBoolVal() != b.GetBoolVal())
		return ret
	}

	if IsString(a) && IsString(b) {
		ret.expr.GetValueExpr().Value = NewBool(a.GetStringVal() != b.GetStringVal())
		return ret
	}

	aFloat, bFloat, aInt, bInt := IsFloating(a), IsFloating(b), IsInteger(a), IsInteger(b)
	if aFloat && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(!floatingEqual(a.GetFloatVal(), b.GetFloatVal()))
		return ret
	} else if aFloat && bInt {
		ret.expr.GetValueExpr().Value = NewBool(!floatingEqual(a.GetFloatVal(), float64(b.GetInt64Val())))
		return ret
	} else if aInt && bFloat {
		ret.expr.GetValueExpr().Value = NewBool(!floatingEqual(float64(a.GetInt64Val()), b.GetFloatVal()))
		return ret
	} else if aInt && bInt {
		// aInt && bInt
		ret.expr.GetValueExpr().Value = NewBool(a.GetInt64Val() != b.GetInt64Val())
		return ret
	}
	return nil
}
