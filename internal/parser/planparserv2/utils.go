package planparserv2

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/twpayne/go-geom"
	"github.com/twpayne/go-geom/encoding/wkt"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	BoostRandomScoreKey    = "random_score"
	BoostModeKey           = "boost_mode"
	BoostFunctionModeKey   = "function_mode"
	RandomScoreSeedKey     = "seed"
	RandomScoreFileNameKey = "field"
	RandomScoreFileIdKey   = "field_id"
)

// Precompiled regex patterns for performance optimization
var (
	unicodeEscapeRegex   = regexp.MustCompile(`\\u[0-9a-fA-F]{4}`)
	iso8601DurationRegex = regexp.MustCompile(
		`^P` + // P at the start
			`(?:(\d+)Y)?` + // Years (optional)
			`(?:(\d+)M)?` + // Months (optional)
			`(?:(\d+)D)?` + // Days (optional)
			`(?:T` + // T separator (optional, but required for time parts)
			`(?:(\d+)H)?` + // Hours (optional)
			`(?:(\d+)M)?` + // Minutes (optional)
			`(?:(\d+)S)?` + // Seconds (optional)
			`)?$`,
	)
)

func IsBool(n *planpb.GenericValue) bool {
	switch n.GetVal().(type) {
	case *planpb.GenericValue_BoolVal:
		return true
	}
	return false
}

func IsInteger(n *planpb.GenericValue) bool {
	switch n.GetVal().(type) {
	case *planpb.GenericValue_Int64Val:
		return true
	}
	return false
}

func IsFloating(n *planpb.GenericValue) bool {
	switch n.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		return true
	}
	return false
}

func IsNumber(n *planpb.GenericValue) bool {
	return IsInteger(n) || IsFloating(n)
}

func IsString(n *planpb.GenericValue) bool {
	switch n.GetVal().(type) {
	case *planpb.GenericValue_StringVal:
		return true
	}
	return false
}

func IsBytes(n *planpb.GenericValue) bool {
	switch n.GetVal().(type) {
	case *planpb.GenericValue_BytesVal:
		return true
	default:
		return false
	}
}

func IsArray(n *planpb.GenericValue) bool {
	switch n.GetVal().(type) {
	case *planpb.GenericValue_ArrayVal:
		return true
	}
	return false
}

func NewBool(value bool) *planpb.GenericValue {
	return &planpb.GenericValue{
		Val: &planpb.GenericValue_BoolVal{
			BoolVal: value,
		},
	}
}

func NewInt(value int64) *planpb.GenericValue {
	return &planpb.GenericValue{
		Val: &planpb.GenericValue_Int64Val{
			Int64Val: value,
		},
	}
}

func NewFloat(value float64) *planpb.GenericValue {
	return &planpb.GenericValue{
		Val: &planpb.GenericValue_FloatVal{
			FloatVal: value,
		},
	}
}

func NewString(value string) *planpb.GenericValue {
	return &planpb.GenericValue{
		Val: &planpb.GenericValue_StringVal{
			StringVal: value,
		},
	}
}

func toColumnExpr(info *planpb.ColumnInfo) *ExprWithType {
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ColumnExpr{
				ColumnExpr: &planpb.ColumnExpr{
					Info: info,
				},
			},
		},
		dataType: info.GetDataType(),
	}
}

func toValueExpr(n *planpb.GenericValue) *ExprWithType {
	expr := &planpb.Expr{
		Expr: &planpb.Expr_ValueExpr{
			ValueExpr: &planpb.ValueExpr{
				Value: n,
			},
		},
	}

	switch n.GetVal().(type) {
	case *planpb.GenericValue_BoolVal:
		return &ExprWithType{
			expr:     expr,
			dataType: schemapb.DataType_Bool,
		}
	case *planpb.GenericValue_Int64Val:
		return &ExprWithType{
			expr:     expr,
			dataType: schemapb.DataType_Int64,
		}
	case *planpb.GenericValue_FloatVal:
		return &ExprWithType{
			expr:     expr,
			dataType: schemapb.DataType_Double,
		}
	case *planpb.GenericValue_StringVal:
		return &ExprWithType{
			expr:     expr,
			dataType: schemapb.DataType_VarChar,
		}
	case *planpb.GenericValue_ArrayVal:
		return &ExprWithType{
			expr:     expr,
			dataType: schemapb.DataType_Array,
		}
	default:
		return nil
	}
}

func getTargetType(lDataType, rDataType schemapb.DataType) (schemapb.DataType, error) {
	if typeutil.IsJSONType(lDataType) {
		if typeutil.IsJSONType(rDataType) {
			return schemapb.DataType_JSON, nil
		}
		if typeutil.IsFloatingType(rDataType) {
			return schemapb.DataType_Double, nil
		}
		if typeutil.IsIntegerType(rDataType) {
			return schemapb.DataType_Int64, nil
		}
	}
	if typeutil.IsGeometryType(lDataType) {
		if typeutil.IsGeometryType(rDataType) {
			return schemapb.DataType_Geometry, nil
		}
	}
	if typeutil.IsTimestamptzType(lDataType) {
		if typeutil.IsTimestamptzType(rDataType) {
			return schemapb.DataType_Timestamptz, nil
		}
	}
	if typeutil.IsFloatingType(lDataType) {
		if typeutil.IsJSONType(rDataType) || typeutil.IsArithmetic(rDataType) {
			return schemapb.DataType_Double, nil
		}
	}
	if typeutil.IsIntegerType(lDataType) {
		if typeutil.IsFloatingType(rDataType) {
			return schemapb.DataType_Double, nil
		}
		if typeutil.IsIntegerType(rDataType) || typeutil.IsJSONType(rDataType) {
			return schemapb.DataType_Int64, nil
		}
	}

	return schemapb.DataType_None, merr.WrapErrQueryPlanMsg("incompatible data type, %s, %s", lDataType.String(), rDataType.String())
}

func getSameType(left, right *ExprWithType) (schemapb.DataType, error) {
	lDataType, rDataType := left.dataType, right.dataType
	if typeutil.IsArrayType(lDataType) {
		lDataType = toColumnInfo(left).GetElementType()
	}
	if typeutil.IsArrayType(rDataType) {
		rDataType = toColumnInfo(right).GetElementType()
	}
	return getTargetType(lDataType, rDataType)
}

func calcDataType(left, right *ExprWithType, reverse bool) (schemapb.DataType, error) {
	if reverse {
		return getSameType(right, left)
	}
	return getSameType(left, right)
}

func reverseOrder(op planpb.OpType) (planpb.OpType, error) {
	switch op {
	case planpb.OpType_LessThan:
		return planpb.OpType_GreaterThan, nil
	case planpb.OpType_LessEqual:
		return planpb.OpType_GreaterEqual, nil
	case planpb.OpType_GreaterThan:
		return planpb.OpType_LessThan, nil
	case planpb.OpType_GreaterEqual:
		return planpb.OpType_LessEqual, nil
	case planpb.OpType_Equal:
		return planpb.OpType_Equal, nil
	case planpb.OpType_NotEqual:
		return planpb.OpType_NotEqual, nil
	default:
		return planpb.OpType_Invalid, merr.WrapErrQueryPlanMsg("cannot reverse order: %s", op)
	}
}

func toColumnInfo(left *ExprWithType) *planpb.ColumnInfo {
	return left.expr.GetColumnExpr().GetInfo()
}

func nanInFilterExprError() error {
	return merr.WrapErrQueryPlanMsg("cannot use NaN in filter expression")
}

func genericValueHasNaN(val *planpb.GenericValue) bool {
	if val == nil {
		return false
	}
	switch v := val.GetVal().(type) {
	case *planpb.GenericValue_FloatVal:
		return math.IsNaN(v.FloatVal)
	case *planpb.GenericValue_ArrayVal:
		for _, elem := range v.ArrayVal.GetArray() {
			if genericValueHasNaN(elem) {
				return true
			}
		}
	}
	return false
}

func validateNoNaNInExpr(expr *planpb.Expr) error {
	hasNaN := walkExpr(expr, func(node *planpb.Expr) bool {
		switch e := node.GetExpr().(type) {
		case *planpb.Expr_TermExpr:
			for _, v := range e.TermExpr.GetValues() {
				if genericValueHasNaN(v) {
					return true
				}
			}
		case *planpb.Expr_UnaryRangeExpr:
			if genericValueHasNaN(e.UnaryRangeExpr.GetValue()) {
				return true
			}
			for _, v := range e.UnaryRangeExpr.GetExtraValues() {
				if genericValueHasNaN(v) {
					return true
				}
			}
		case *planpb.Expr_BinaryRangeExpr:
			return genericValueHasNaN(e.BinaryRangeExpr.GetLowerValue()) ||
				genericValueHasNaN(e.BinaryRangeExpr.GetUpperValue())
		case *planpb.Expr_BinaryArithOpEvalRangeExpr:
			return genericValueHasNaN(e.BinaryArithOpEvalRangeExpr.GetRightOperand()) ||
				genericValueHasNaN(e.BinaryArithOpEvalRangeExpr.GetValue())
		case *planpb.Expr_ValueExpr:
			return genericValueHasNaN(e.ValueExpr.GetValue())
		case *planpb.Expr_JsonContainsExpr:
			for _, v := range e.JsonContainsExpr.GetElements() {
				if genericValueHasNaN(v) {
					return true
				}
			}
		case *planpb.Expr_RandomSampleExpr:
			return math.IsNaN(float64(e.RandomSampleExpr.GetSampleFactor()))
		case *planpb.Expr_GisfunctionFilterExpr:
			return math.IsNaN(e.GisfunctionFilterExpr.GetDistance())
		case *planpb.Expr_TimestamptzArithCompareExpr:
			return genericValueHasNaN(e.TimestamptzArithCompareExpr.GetCompareValue())
		}
		return false
	})
	if hasNaN {
		return nanInFilterExprError()
	}
	return nil
}

func castValue(dataType schemapb.DataType, value *planpb.GenericValue) (*planpb.GenericValue, error) {
	if genericValueHasNaN(value) {
		return nil, nanInFilterExprError()
	}
	// A raw-bytes value has exactly one consumer family — the membership filter
	// blob argument of membership_match — each
	// validated and embedded by the unified fill path without passing through
	// castValue. Reject it in every typed/JSON comparison context here, at the
	// proxy, instead of fanning out a GenericValue kBytesVal that segcore's plan
	// parser cannot evaluate.
	if IsBytes(value) {
		return nil, bytesTemplateValueError()
	}
	if typeutil.IsJSONType(dataType) {
		return value, nil
	}
	if typeutil.IsArrayType(dataType) && IsArray(value) {
		return value, nil
	}
	if typeutil.IsStringType(dataType) && IsString(value) {
		return value, nil
	}
	// Timestamptz is int64 unix microseconds in the plan; ISO literals are
	// converted by the dedicated grammar path and never reach castValue.
	if typeutil.IsTimestamptzType(dataType) && IsInteger(value) {
		return value, nil
	}

	if typeutil.IsBoolType(dataType) && IsBool(value) {
		return value, nil
	}

	if typeutil.IsFloatingType(dataType) {
		if IsFloating(value) {
			return value, nil
		}
		if IsInteger(value) {
			return NewFloat(float64(value.GetInt64Val())), nil
		}
	}

	if typeutil.IsIntegerType(dataType) && IsInteger(value) {
		return value, nil
	}

	// The value is not echoed. castValue is reached from fill_expression_value
	// after template substitution, so it can hold a value the caller supplied
	// out of band; the design doc forbids rendering one. The declared type and
	// the value's own type are what identify the mismatch anyway.
	return nil, merr.WrapErrQueryPlanMsg(
		"cannot cast value to %s: incompatible source type", dataType.String())
}

func bytesTemplateValueError() error {
	return merr.WrapErrParameterInvalidMsg(
		"a bytes template value can only be used as the membership filter argument " +
			"of membership_match")
}

func combineBinaryArithExpr(op planpb.OpType, arithOp planpb.ArithOpType, arithExprDataType schemapb.DataType, columnInfo *planpb.ColumnInfo, operandExpr, valueExpr *planpb.ValueExpr) (*planpb.Expr, error) {
	var err error
	operand := operandExpr.GetValue()
	if !isTemplateExpr(operandExpr) {
		operand, err = castValue(arithExprDataType, operand)
		if err != nil {
			return nil, err
		}
	}

	if arithOp == planpb.ArithOpType_Div || arithOp == planpb.ArithOpType_Mod {
		if (IsInteger(operand) && operand.GetInt64Val() == 0) || (IsFloating(operand) && operand.GetFloatVal() == 0) {
			return nil, merr.WrapErrQueryPlanMsg("division or modulus by zero")
		}
	}

	// A negative or too-large shift amount is undefined behavior in the C++
	// executor, so reject it at plan time (constant-const folding is guarded
	// separately in ShiftLeft/ShiftRight). Templated operands are validated when
	// the placeholder value is filled in.
	if (arithOp == planpb.ArithOpType_Shl || arithOp == planpb.ArithOpType_Shr) && !isTemplateExpr(operandExpr) {
		if !IsInteger(operand) || operand.GetInt64Val() < 0 || operand.GetInt64Val() >= 64 {
			return nil, merr.WrapErrQueryPlanMsg("shift amount must be in range [0, 64), got %s", operand.String())
		}
	}

	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{
			BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
				ColumnInfo:                  columnInfo,
				ArithOp:                     arithOp,
				RightOperand:                operand,
				Op:                          op,
				Value:                       valueExpr.GetValue(),
				OperandTemplateVariableName: operandExpr.GetTemplateVariableName(),
				ValueTemplateVariableName:   valueExpr.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(operandExpr) || isTemplateExpr(valueExpr),
	}, nil
}

func combineArrayLengthExpr(op planpb.OpType, arithOp planpb.ArithOpType, columnInfo *planpb.ColumnInfo, valueExpr *planpb.ValueExpr) (*planpb.Expr, error) {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{
			BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
				ColumnInfo:                columnInfo,
				ArithOp:                   arithOp,
				Op:                        op,
				Value:                     valueExpr.GetValue(),
				ValueTemplateVariableName: valueExpr.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(valueExpr),
	}, nil
}

func handleBinaryArithExpr(op planpb.OpType, arithExpr *planpb.BinaryArithExpr, arithExprDataType schemapb.DataType, valueExpr *planpb.ValueExpr) (*planpb.Expr, error) {
	leftExpr, leftValue := arithExpr.Left.GetColumnExpr(), arithExpr.Left.GetValueExpr()
	rightExpr, rightValue := arithExpr.Right.GetColumnExpr(), arithExpr.Right.GetValueExpr()
	arithOp := arithExpr.GetOp()
	if arithOp == planpb.ArithOpType_ArrayLength {
		return combineArrayLengthExpr(op, arithOp, leftExpr.GetInfo(), valueExpr)
	}

	if leftExpr != nil && rightExpr != nil {
		// a + b == 3
		return nil, merr.WrapErrQueryPlanMsg("not supported to do arithmetic operations between multiple fields")
	}

	if leftValue != nil && rightValue != nil {
		// 2 + 1 == 3
		return nil, merr.WrapErrQueryPlanMsg("unexpected, should be optimized already")
	}

	if leftExpr != nil && rightValue != nil {
		// a + 2 == 3
		// a - 2 == 3
		// a * 2 == 3
		// a / 2 == 3
		// a % 2 == 3
		return combineBinaryArithExpr(op, arithOp, arithExprDataType, leftExpr.GetInfo(), rightValue, valueExpr)
	} else if rightExpr != nil && leftValue != nil {
		// 2 + a == 3
		// 2 - a == 3
		// 2 * a == 3
		// 2 / a == 3
		// 2 % a == 3

		switch arithExpr.GetOp() {
		case planpb.ArithOpType_Add, planpb.ArithOpType_Mul:
			return combineBinaryArithExpr(op, arithOp, arithExprDataType, rightExpr.GetInfo(), leftValue, valueExpr)
		default:
			return nil, merr.WrapErrQueryPlanMsg("module field is not yet supported")
		}
	} else {
		// (a + b) / 2 == 3
		return nil, merr.WrapErrQueryPlanMsg("complicated arithmetic operations are not supported")
	}
}

func handleCompareRightValue(op planpb.OpType, left *ExprWithType, right *planpb.ValueExpr) (*planpb.Expr, error) {
	dataType := left.dataType
	columnInfo := toColumnInfo(left)

	// Use element type for casting in two cases:
	// 1. Array with nested path (e.g., arr[0])
	// 2. Array with element level flag (e.g., $[intField] in MATCH_ALL/ElementFilter)
	if typeutil.IsArrayType(dataType) && columnInfo != nil &&
		(len(columnInfo.GetNestedPath()) != 0 || columnInfo.GetIsElementLevel()) {
		dataType = columnInfo.GetElementType()
	}

	if !left.expr.GetIsTemplate() && !isTemplateExpr(right) {
		castedValue, err := castValue(dataType, right.GetValue())
		if err != nil {
			return nil, err
		}
		right = &planpb.ValueExpr{Value: castedValue}
	}

	if leftArithExpr := left.expr.GetBinaryArithExpr(); leftArithExpr != nil {
		return handleBinaryArithExpr(op, leftArithExpr, left.dataType, right)
	}

	if columnInfo == nil {
		return nil, merr.WrapErrQueryPlanMsg("not supported to combine multiple fields")
	}
	expr := &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo:           columnInfo,
				Op:                   op,
				Value:                right.GetValue(),
				TemplateVariableName: right.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(right),
	}

	switch op {
	case planpb.OpType_Invalid:
		return nil, merr.WrapErrQueryPlanMsg("unsupported op type: %s", op)
	default:
		return expr, nil
	}
}

func handleCompare(op planpb.OpType, left *ExprWithType, right *ExprWithType) (*planpb.Expr, error) {
	leftColumnInfo := toColumnInfo(left)
	rightColumnInfo := toColumnInfo(right)

	if (left.expr.GetIsTemplate() && left.expr.GetValueExpr() == nil) ||
		(right.expr.GetIsTemplate() && right.expr.GetValueExpr() == nil) {
		return nil, merr.WrapErrQueryPlanMsg("template variables in composite expressions cannot be compared with fields")
	}

	if left.expr.GetIsTemplate() {
		return &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo:           rightColumnInfo,
					Op:                   op,
					Value:                left.expr.GetValueExpr().GetValue(),
					TemplateVariableName: left.expr.GetValueExpr().GetTemplateVariableName(),
				},
			},
		}, nil
	}

	if leftColumnInfo == nil || rightColumnInfo == nil {
		return nil, merr.WrapErrQueryPlanMsg("only comparison between two fields is supported")
	}

	// CompareExpr only carries field IDs and storage data types. It cannot
	// represent an element path for an ARRAY-backed column, and the executor
	// does not support ARRAY as an operand type.
	if typeutil.IsArrayType(leftColumnInfo.GetDataType()) || typeutil.IsArrayType(rightColumnInfo.GetDataType()) {
		return nil, merr.WrapErrQueryPlanMsg("field-to-field comparison involving ARRAY fields is not supported")
	}

	// Check if both left and right are non-JSON types
	if typeutil.IsJSONType(leftColumnInfo.GetDataType()) || typeutil.IsJSONType(rightColumnInfo.GetDataType()) {
		return nil, merr.WrapErrQueryPlanMsg("two column comparison with JSON type is not supported")
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_CompareExpr{
			CompareExpr: &planpb.CompareExpr{
				LeftColumnInfo:  leftColumnInfo,
				RightColumnInfo: rightColumnInfo,
				Op:              op,
			},
		},
	}

	switch op {
	case planpb.OpType_Invalid:
		return nil, merr.WrapErrQueryPlanMsg("unsupported op type: %s", op)
	default:
		return expr, nil
	}
}

func relationalCompatible(t1, t2 schemapb.DataType) bool {
	both := (typeutil.IsStringType(t1) || typeutil.IsJSONType(t1)) && (typeutil.IsStringType(t2) || typeutil.IsJSONType(t2))
	neither := !typeutil.IsStringType(t1) && !typeutil.IsStringType(t2)
	return both || neither
}

func canBeComparedDataType(left, right schemapb.DataType) bool {
	switch left {
	case schemapb.DataType_Bool:
		return typeutil.IsBoolType(right) || typeutil.IsJSONType(right)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64,
		schemapb.DataType_Float, schemapb.DataType_Double:
		return typeutil.IsArithmetic(right) || typeutil.IsJSONType(right)
	case schemapb.DataType_String, schemapb.DataType_VarChar:
		return typeutil.IsStringType(right) || typeutil.IsJSONType(right)
	case schemapb.DataType_JSON:
		return true
	case schemapb.DataType_Timestamptz:
		// Same type only. Mixed TIMESTAMPTZ vs INT64 stays unsupported even
		// though both dispatch to int64_t in the C++ compare path.
		return typeutil.IsTimestamptzType(right)
	default:
		return false
	}
}

func getArrayElementType(expr *ExprWithType) schemapb.DataType {
	if columnInfo := toColumnInfo(expr); columnInfo != nil {
		return columnInfo.GetElementType()
	}
	if valueExpr := expr.expr.GetValueExpr(); valueExpr != nil {
		return valueExpr.GetValue().GetArrayVal().GetElementType()
	}
	return schemapb.DataType_None
}

func canBeCompared(left, right *ExprWithType) bool {
	if !typeutil.IsArrayType(left.dataType) && !typeutil.IsArrayType(right.dataType) {
		return canBeComparedDataType(left.dataType, right.dataType)
	}
	if typeutil.IsArrayType(left.dataType) && typeutil.IsArrayType(right.dataType) {
		return canBeComparedDataType(getArrayElementType(left), getArrayElementType(right))
	}
	if typeutil.IsArrayType(left.dataType) {
		return canBeComparedDataType(getArrayElementType(left), right.dataType)
	}
	return canBeComparedDataType(left.dataType, getArrayElementType(right))
}

func getDataType(expr *ExprWithType) string {
	if typeutil.IsArrayType(expr.dataType) {
		return fmt.Sprintf("%s[%s]", expr.dataType, getArrayElementType(expr))
	}
	return expr.dataType.String()
}

func HandleCompare(op int, left, right *ExprWithType) (*planpb.Expr, error) {
	if !left.expr.GetIsTemplate() && !right.expr.GetIsTemplate() {
		if !canBeCompared(left, right) {
			return nil, merr.WrapErrQueryPlanMsg("comparisons between %s and %s are not supported",
				getDataType(left), getDataType(right))
		}
	}

	cmpOp := cmpOpMap[op]
	if valueExpr := left.expr.GetValueExpr(); valueExpr != nil {
		op, err := reverseOrder(cmpOp)
		if err != nil {
			return nil, err
		}
		return handleCompareRightValue(op, right, valueExpr)
	} else if valueExpr := right.expr.GetValueExpr(); valueExpr != nil {
		return handleCompareRightValue(cmpOp, left, valueExpr)
	}
	return handleCompare(cmpOp, left, right)
}

func isEmptyExpression(s string) bool {
	return len(strings.TrimSpace(s)) == 0
}

func isAlwaysTrueExpr(e *planpb.Expr) bool {
	return e.GetAlwaysTrueExpr() != nil
}

func alwaysTrueExpr() *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_AlwaysTrueExpr{
			AlwaysTrueExpr: &planpb.AlwaysTrueExpr{},
		},
	}
}

func alwaysFalseExpr() *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryExpr{
			UnaryExpr: &planpb.UnaryExpr{
				Op:    planpb.UnaryExpr_Not,
				Child: alwaysTrueExpr(),
			},
		},
	}
}

func IsAlwaysTruePlan(plan *planpb.PlanNode) bool {
	switch realPlan := plan.GetNode().(type) {
	case *planpb.PlanNode_VectorAnns:
		return isAlwaysTrueExpr(realPlan.VectorAnns.GetPredicates())
	case *planpb.PlanNode_Predicates:
		return isAlwaysTrueExpr(realPlan.Predicates)
	case *planpb.PlanNode_Query:
		return !realPlan.Query.GetIsCount() && isAlwaysTrueExpr(realPlan.Query.GetPredicates())
	}
	return false
}

// ReferencedColumn identifies a column or nested JSON pointer path referenced
// by a compiled planpb.Expr predicate.
type ReferencedColumn struct {
	FieldID  int64
	JSONPath string
}

// CollectExprColumns appends every column reference inside expr into cols.
func CollectExprColumns(expr *planpb.Expr, cols *[]ReferencedColumn) {
	if expr == nil || cols == nil {
		return
	}
	addCol := func(info *planpb.ColumnInfo) {
		if info == nil {
			return
		}
		*cols = append(*cols, ReferencedColumn{
			FieldID:  info.GetFieldId(),
			JSONPath: typeutil.EncodeJSONPointer(info.GetNestedPath()),
		})
	}
	switch node := expr.GetExpr().(type) {
	case *planpb.Expr_TermExpr:
		addCol(node.TermExpr.GetColumnInfo())
	case *planpb.Expr_UnaryExpr:
		CollectExprColumns(node.UnaryExpr.GetChild(), cols)
	case *planpb.Expr_BinaryExpr:
		CollectExprColumns(node.BinaryExpr.GetLeft(), cols)
		CollectExprColumns(node.BinaryExpr.GetRight(), cols)
	case *planpb.Expr_CompareExpr:
		addCol(node.CompareExpr.GetLeftColumnInfo())
		addCol(node.CompareExpr.GetRightColumnInfo())
	case *planpb.Expr_UnaryRangeExpr:
		addCol(node.UnaryRangeExpr.GetColumnInfo())
	case *planpb.Expr_BinaryRangeExpr:
		addCol(node.BinaryRangeExpr.GetColumnInfo())
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		addCol(node.BinaryArithOpEvalRangeExpr.GetColumnInfo())
	case *planpb.Expr_BinaryArithExpr:
		CollectExprColumns(node.BinaryArithExpr.GetLeft(), cols)
		CollectExprColumns(node.BinaryArithExpr.GetRight(), cols)
	case *planpb.Expr_ColumnExpr:
		addCol(node.ColumnExpr.GetInfo())
	case *planpb.Expr_ExistsExpr:
		addCol(node.ExistsExpr.GetInfo())
	case *planpb.Expr_JsonContainsExpr:
		addCol(node.JsonContainsExpr.GetColumnInfo())
	case *planpb.Expr_CallExpr:
		for _, arg := range node.CallExpr.GetFunctionParameters() {
			CollectExprColumns(arg, cols)
		}
	case *planpb.Expr_NullExpr:
		addCol(node.NullExpr.GetColumnInfo())
	case *planpb.Expr_RandomSampleExpr:
		CollectExprColumns(node.RandomSampleExpr.GetPredicate(), cols)
	case *planpb.Expr_GisfunctionFilterExpr:
		addCol(node.GisfunctionFilterExpr.GetColumnInfo())
	case *planpb.Expr_TimestamptzArithCompareExpr:
		addCol(node.TimestamptzArithCompareExpr.GetTimestamptzColumn())
	case *planpb.Expr_ElementFilterExpr:
		CollectExprColumns(node.ElementFilterExpr.GetElementExpr(), cols)
		CollectExprColumns(node.ElementFilterExpr.GetPredicate(), cols)
	case *planpb.Expr_MatchExpr:
		CollectExprColumns(node.MatchExpr.GetPredicate(), cols)
	case *planpb.Expr_BloomFilterExpr:
		addCol(node.BloomFilterExpr.GetColumnInfo())
	case *planpb.Expr_RoaringFilterExpr:
		addCol(node.RoaringFilterExpr.GetColumnInfo())
	case *planpb.Expr_ValueSetExpr:
		addCol(node.ValueSetExpr.GetColumnInfo())
	}
}

// CollectPlanFilterColumns returns all columns referenced by plan's filter predicate.
func CollectPlanFilterColumns(plan *planpb.PlanNode) []ReferencedColumn {
	if plan == nil {
		return nil
	}
	var cols []ReferencedColumn
	switch n := plan.GetNode().(type) {
	case *planpb.PlanNode_VectorAnns:
		CollectExprColumns(n.VectorAnns.GetPredicates(), &cols)
	case *planpb.PlanNode_Query:
		CollectExprColumns(n.Query.GetPredicates(), &cols)
	case *planpb.PlanNode_Predicates:
		CollectExprColumns(n.Predicates, &cols)
	}
	return cols
}

func canBeExecuted(e *ExprWithType) bool {
	return typeutil.IsBoolType(e.dataType) && !e.nodeDependent
}

func convertEscapeSingle(literal string) (string, error) {
	needReplaceIndex := make([]int, 0)
	escapeChCount := 0
	stringLength := len(literal)
	newStringLength := 2
	for i := 1; i < stringLength-1; i++ {
		newStringLength++
		if literal[i] == '\\' {
			escapeChCount++
			continue
		}
		if literal[i] == '"' && escapeChCount%2 == 0 {
			needReplaceIndex = append(needReplaceIndex, i)
			newStringLength++
		}
		if literal[i] == '\'' && escapeChCount%2 != 0 {
			needReplaceIndex = append(needReplaceIndex, i)
			newStringLength--
		}
		escapeChCount = 0
	}
	var b strings.Builder
	b.Grow(newStringLength)
	b.WriteString(`"`)
	needReplaceIndexLength := len(needReplaceIndex)
	start, end := 1, 0
	for i := 0; i < needReplaceIndexLength; i++ {
		end = needReplaceIndex[i]
		if literal[end] == '"' {
			b.WriteString(literal[start:end])
			b.WriteString(`\"`)
		} else {
			b.WriteString(literal[start : end-1])
			b.WriteString(`'`)
		}
		start = end + 1
	}
	b.WriteString(literal[end+1 : len(literal)-1])
	b.WriteString(`"`)
	return strconv.Unquote(b.String())
}

func canArithmeticDataType(left, right schemapb.DataType) bool {
	switch left {
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64:
		return typeutil.IsIntegerType(right) || typeutil.IsJSONType(right)
	case schemapb.DataType_Float, schemapb.DataType_Double:
		return typeutil.IsArithmetic(right) || typeutil.IsJSONType(right)
	case schemapb.DataType_JSON:
		return typeutil.IsArithmetic(right)
	default:
		return false
	}
}

//func canArithmetic(left *ExprWithType, right *ExprWithType) bool {
//	if !typeutil.IsArrayType(left.dataType) && !typeutil.IsArrayType(right.dataType) {
//		return canArithmeticDataType(left.dataType, right.dataType)
//	}
//	if typeutil.IsArrayType(left.dataType) && typeutil.IsArrayType(right.dataType) {
//		return canArithmeticDataType(getArrayElementType(left), getArrayElementType(right))
//	}
//	if typeutil.IsArrayType(left.dataType) {
//		return canArithmeticDataType(getArrayElementType(left), right.dataType)
//	}
//	return canArithmeticDataType(left.dataType, getArrayElementType(right))
//}

func canArithmetic(left, leftElement, right, rightElement schemapb.DataType, reverse bool) error {
	if typeutil.IsArrayType(left) {
		left = leftElement
	}
	if typeutil.IsArrayType(right) {
		right = rightElement
	}
	if reverse {
		left, right = right, left
	}
	if !canArithmeticDataType(left, right) {
		return merr.WrapErrQueryPlanMsg("cannot perform arithmetic between %s field and %s", left.String(), right.String())
	}
	return nil
}

func canConvertToIntegerType(dataType, elementType schemapb.DataType) bool {
	return typeutil.IsIntegerType(dataType) || typeutil.IsJSONType(dataType) ||
		(typeutil.IsArrayType(dataType) && typeutil.IsIntegerType(elementType)) ||
		typeutil.IsTimestamptzType(dataType)
}

func isIntegerColumn(col *planpb.ColumnInfo) bool {
	return canConvertToIntegerType(col.GetDataType(), col.GetElementType())
}

func isEscapeCh(ch uint8) bool {
	return ch == '\\' || ch == 'n' || ch == 't' || ch == 'r' || ch == 'f' || ch == '"' || ch == '\''
}

func formatUnicode(r uint32) string {
	return string([]byte{
		'\\', 'u',
		hexDigit(r >> 12),
		hexDigit(r >> 8),
		hexDigit(r >> 4),
		hexDigit(r),
	})
}

func hexDigit(n uint32) byte {
	n &= 0xf
	if n < 10 {
		return byte(n) + '0'
	}
	return byte(n-10) + 'a'
}

// checkValidModArith validates that both operands of a modulo/bitwise operator
// can convert to an integer type. leftName/rightName are the schema field name
// backing each operand when it is a direct column reference, or "" when the
// operand is a literal or a nested expression with no single backing field;
// the error message includes the name when known.
func checkValidModArith(tokenType planpb.ArithOpType, leftType, leftElementType, rightType, rightElementType schemapb.DataType, leftName, rightName string) error {
	switch tokenType {
	case planpb.ArithOpType_Mod:
		if !canConvertToIntegerType(leftType, leftElementType) {
			return newArithTypeMismatchErr("modulo", leftName, leftType, leftElementType)
		}
		if !canConvertToIntegerType(rightType, rightElementType) {
			return newArithTypeMismatchErr("modulo", rightName, rightType, rightElementType)
		}
	case planpb.ArithOpType_BitAnd, planpb.ArithOpType_BitOr, planpb.ArithOpType_BitXor,
		planpb.ArithOpType_Shl, planpb.ArithOpType_Shr:
		if !canConvertToIntegerType(leftType, leftElementType) {
			return newArithTypeMismatchErr("bitwise operations", leftName, leftType, leftElementType)
		}
		if !canConvertToIntegerType(rightType, rightElementType) {
			return newArithTypeMismatchErr("bitwise operations", rightName, rightType, rightElementType)
		}
	default:
	}
	return nil
}

// newArithTypeMismatchErr reports the offending operand of an integer-only
// arithmetic operator. When name is known it names the field so the caller
// does not have to guess which side of the expression is wrong.
func newArithTypeMismatchErr(opDesc, name string, dataType, elementType schemapb.DataType) error {
	typeName := formatDataTypeWithElement(dataType, elementType)
	if name == "" {
		return merr.WrapErrQueryPlanMsg("%s can only apply on integer types, got %s", opDesc, typeName)
	}
	return merr.WrapErrQueryPlanMsg("%s can only apply on integer types, but field '%s' is %s", opDesc, name, typeName)
}

// formatDataTypeWithElement renders an array type as "Array[ElementType]",
// matching getDataType's display for ExprWithType, so an array-typed field in
// an error message reads the same way whether it started as one or not.
func formatDataTypeWithElement(dataType, elementType schemapb.DataType) string {
	if typeutil.IsArrayType(dataType) {
		return fmt.Sprintf("%s[%s]", dataType, elementType)
	}
	return dataType.String()
}

// columnDisplayName returns the schema field name backing expr, or "" when
// expr is not a direct column reference (a literal, or a nested expression
// with no single backing field) or schema is unavailable.
func columnDisplayName(schema *typeutil.SchemaHelper, expr *ExprWithType) string {
	if schema == nil || expr == nil {
		return ""
	}
	info := toColumnInfo(expr)
	if info == nil {
		return ""
	}
	field, err := schema.GetFieldFromID(info.GetFieldId())
	if err != nil {
		return ""
	}
	return field.GetName()
}

func castRangeValue(dataType schemapb.DataType, value *planpb.GenericValue) (*planpb.GenericValue, error) {
	switch dataType {
	case schemapb.DataType_String, schemapb.DataType_VarChar:
		if !IsString(value) {
			return nil, merr.WrapErrQueryPlanMsg("invalid range operations")
		}
	case schemapb.DataType_Bool:
		return nil, merr.WrapErrQueryPlanMsg("invalid range operations on boolean expr")
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64,
		schemapb.DataType_Timestamptz:
		if !IsInteger(value) {
			return nil, merr.WrapErrQueryPlanMsg("invalid range operations")
		}
	case schemapb.DataType_Float, schemapb.DataType_Double:
		if !IsNumber(value) {
			return nil, merr.WrapErrQueryPlanMsg("invalid range operations")
		}
		if IsInteger(value) {
			return NewFloat(float64(value.GetInt64Val())), nil
		}
	}
	return value, nil
}

func validateBinaryRangeBounds(lower, upper *planpb.GenericValue, lowerInclusive, upperInclusive bool) error {
	cmp, ok := rewriter.CompareRangeValues(lower, upper)
	if !ok {
		return merr.WrapErrQueryPlanMsg("invalid range: bounds are not comparable")
	}
	if cmp > 0 || (cmp == 0 && (!lowerInclusive || !upperInclusive)) {
		return merr.WrapErrQueryPlanMsg("invalid range: lowerbound is greater than upperbound")
	}
	return nil
}

func checkContainsElement(columnExpr *ExprWithType, op planpb.JSONContainsExpr_JSONOp, elementValue *planpb.GenericValue) error {
	if op != planpb.JSONContainsExpr_Contains && elementValue.GetArrayVal() == nil {
		return merr.WrapErrQueryPlanMsg("%s operation element must be an array", op.String())
	}

	if typeutil.IsArrayType(columnExpr.expr.GetColumnExpr().GetInfo().GetDataType()) {
		var elements []*planpb.GenericValue
		if op == planpb.JSONContainsExpr_Contains {
			castedValue, err := castValue(columnExpr.expr.GetColumnExpr().GetInfo().GetElementType(), elementValue)
			if err != nil {
				return err
			}
			elements = []*planpb.GenericValue{castedValue}
		} else {
			elements = elementValue.GetArrayVal().GetArray()
		}
		arrayElementType := columnExpr.expr.GetColumnExpr().GetInfo().GetElementType()
		for _, value := range elements {
			valExpr := toValueExpr(value)
			if !canBeComparedDataType(arrayElementType, valExpr.dataType) {
				return merr.WrapErrQueryPlanMsg("%s operation can't compare between array element type: %s and %s",
					op.String(),
					arrayElementType,
					valExpr.dataType)
			}
		}
	}
	return nil
}

func parseJSONValue(value interface{}) (*planpb.GenericValue, schemapb.DataType, error) {
	switch v := value.(type) {
	case json.Number:
		if intValue, err := v.Int64(); err == nil {
			return NewInt(intValue), schemapb.DataType_Int64, nil
		} else if floatValue, err := v.Float64(); err == nil {
			return NewFloat(floatValue), schemapb.DataType_Double, nil
		} else {
			return nil, schemapb.DataType_None, merr.WrapErrQueryPlanMsg("%v is a number, but couldn't convert it", value)
		}
	case string:
		return NewString(v), schemapb.DataType_String, nil
	case bool:
		return NewBool(v), schemapb.DataType_Bool, nil
	case []interface{}:
		arrayElements := make([]*planpb.GenericValue, len(v))
		dataType := schemapb.DataType_None
		sameType := true
		for i, elem := range v {
			ev, dt, err := parseJSONValue(elem)
			if err != nil {
				return nil, schemapb.DataType_None, err
			}
			if dataType == schemapb.DataType_None {
				dataType = dt
			} else if dataType != dt {
				sameType = false
			}
			arrayElements[i] = ev
		}
		return &planpb.GenericValue{
			Val: &planpb.GenericValue_ArrayVal{
				ArrayVal: &planpb.Array{
					Array:       arrayElements,
					SameType:    sameType,
					ElementType: dataType,
				},
			},
		}, schemapb.DataType_Array, nil
	default:
		return nil, schemapb.DataType_None, merr.WrapErrQueryPlanMsg("%v is of unknown type: %T", value, v)
	}
}

func convertHanToASCII(s string) string {
	// Fast path: check if any Han characters exist first
	// This avoids allocation for the common case (ASCII-only strings)
	hasHan := false
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			hasHan = true
			break
		}
	}
	if !hasHan {
		return s // Zero allocation for ASCII-only strings
	}

	// Slow path: process string with Han characters
	var builder strings.Builder
	builder.Grow(len(s) * 6)
	skipCur := false
	// Raw-string context. A raw string (r"..." / R'...') is taken verbatim by the
	// parser (no Unquote / decodeUnicode pass downstream), so its CJK content must
	// NOT be rewritten to \uXXXX here — otherwise the escape leaks all the way to
	// the matcher and `LIKE r"中%"` / `=~ r"中"` silently fail (issue #43864).
	// The operand of =~ / !~ is copied verbatim for the same reason, raw or not:
	// extractRegexPattern keeps escapes as they are, and RE2 has no \u escape.
	// Normal strings and bare identifiers keep the Han->\uXXXX rewrite, which the
	// parser reverses via Unquote (strings) or decodeUnicode (identifiers/keys).
	var quote rune        // current string delimiter; 0 when outside any string
	rawString := false    // whether the current string is a raw string or a regex pattern
	rawSkip := false      // a backslash inside such a string escapes the next byte
	var prev1, prev2 rune // previous two input runes, for raw-prefix detection
	n := len(s)
	for i, r := range s {
		// Inside such a string: copy verbatim, no Han rewrite, no escape bail.
		if rawString {
			builder.WriteRune(r)
			switch {
			case rawSkip:
				rawSkip = false
			case r == '\\':
				rawSkip = true // backslash prevents the next byte from closing
			case r == quote:
				rawString = false
				quote = 0
			}
			prev2, prev1 = prev1, r
			continue
		}

		if skipCur {
			builder.WriteRune(r)
			skipCur = false
			prev2, prev1 = prev1, r
			continue
		}
		if r == '\\' {
			if i+1 < n && !isEscapeCh(s[i+1]) {
				return s
			}
			skipCur = true
			builder.WriteRune(r)
			prev2, prev1 = prev1, r
			continue
		}
		if r == '"' || r == '\'' {
			if quote == 0 {
				// Opening a string. It is raw iff preceded by an r/R prefix that is
				// itself at a token boundary (not the tail of an identifier). A regex
				// pattern is copied the same way.
				quote = r
				rawString = ((prev1 == 'r' || prev1 == 'R') && !isIdentContinue(prev2)) ||
					endsWithRegexOp(s[:i])
			} else if r == quote {
				quote = 0 // closing a normal string
			}
			builder.WriteRune(r)
			prev2, prev1 = prev1, r
			continue
		}

		// \uXXXX holds four hex digits. Characters above that, such as 𠮷 (U+20BB7),
		// are valid in a string as they are.
		if unicode.Is(unicode.Han, r) && r <= 0xFFFF {
			builder.WriteString(formatUnicode(uint32(r)))
		} else {
			builder.WriteRune(r)
		}
		prev2, prev1 = prev1, r
	}

	return builder.String()
}

// endsWithRegexOp reports whether the last token of s is =~ or !~, i.e. whether
// a string that starts right after s is a regex pattern.
func endsWithRegexOp(s string) bool {
	s = strings.TrimRight(s, " \t\r\n")
	return strings.HasSuffix(s, "=~") || strings.HasSuffix(s, "!~")
}

// isIdentContinue reports whether r can appear inside an identifier token
// (Identifier: [a-zA-Z_][a-zA-Z0-9_]*). Used to tell an r/R raw-string prefix
// apart from an r/R that is merely the tail of an identifier (e.g. `myr"x"`).
func isIdentContinue(r rune) bool {
	return r == '_' ||
		(r >= 'a' && r <= 'z') ||
		(r >= 'A' && r <= 'Z') ||
		(r >= '0' && r <= '9')
}

func decodeUnicode(input string) string {
	return unicodeEscapeRegex.ReplaceAllStringFunc(input, func(match string) string {
		code, _ := strconv.ParseInt(match[2:], 16, 32)
		return string(rune(code))
	})
}

func checkValidWKT(wktStr string) error {
	_, err := wkt.Unmarshal(wktStr)
	return err
}

func checkValidPoint(wktStr string) error {
	g, err := wkt.Unmarshal(wktStr)
	if err != nil {
		return err
	}
	if _, ok := g.(*geom.Point); !ok {
		return merr.WrapErrQueryPlanMsg("only supports POINT geometry: %s", wktStr)
	}
	return nil
}

func parseISODuration(durationStr string) (*planpb.Interval, error) {
	matches := iso8601DurationRegex.FindStringSubmatch(durationStr)
	if matches == nil {
		return nil, merr.WrapErrQueryPlanMsg("invalid ISO 8601 duration: %s", durationStr)
	}

	interval := &planpb.Interval{}
	targets := []struct {
		fieldPtr *int64
		unitName string
	}{
		{fieldPtr: &interval.Years, unitName: "year"},
		{fieldPtr: &interval.Months, unitName: "month"},
		{fieldPtr: &interval.Days, unitName: "day"},
		{fieldPtr: &interval.Hours, unitName: "hour"},
		{fieldPtr: &interval.Minutes, unitName: "minute"},
		{fieldPtr: &interval.Seconds, unitName: "second"},
	}

	for i, target := range targets {
		matchIndex := i + 1
		if matches[matchIndex] != "" {
			value, err := strconv.ParseInt(matches[matchIndex], 10, 64)
			if err != nil {
				return nil, merr.WrapErrQueryPlan(err, "invalid %s value '%s' in duration", target.unitName, matches[matchIndex])
			}
			*target.fieldPtr = value
		}
	}

	return interval, nil
}
