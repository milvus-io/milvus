package planparserv2

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/antlr4-go/antlr/v4"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2/generated"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ParserVisitorArgs struct {
	Timezone string
	// MembershipBudget is request-scoped when set: the main predicate, every
	// hybrid sub-request and every scorer filter share one preflight budget and
	// one validation cache. Nil means single-expression scope.
	MembershipBudget *MembershipPreflightBudget
	// OnParsedExpr, when set, sees every expression this parse produces --
	// the main predicate and each scorer filter -- after template values are
	// filled in and before the rewriter runs. The rewriter changes the
	// operators (a one-value IN becomes ==, an OR of equalities becomes IN,
	// "arr == []" becomes array_length), so a feature count taken from the
	// final plan would describe the rewriter's choices, not the user's.
	OnParsedExpr func(*planpb.Expr)
}

// int64OverflowError is a special error type used to handle the case where
// 9223372036854775808 (which exceeds int64 max) is used with unary minus
// to represent -9223372036854775808 (int64 minimum value).
// This happens because ANTLR parses -9223372036854775808 as Unary(SUB, Integer(9223372036854775808)),
// causing the integer literal to exceed int64 range before the unary minus is applied.
type int64OverflowError struct {
	literal string
}

func (e *int64OverflowError) Error() string {
	return fmt.Sprintf("int64 overflow: %s", e.literal)
}

func isInt64OverflowError(err error) bool {
	_, ok := err.(*int64OverflowError)
	return ok
}

type ParserVisitor struct {
	parser.BasePlanVisitor
	schema *typeutil.SchemaHelper
	args   *ParserVisitorArgs
	// currentStructArrayField stores the struct array field name while processing
	// ElementFilter or MATCH_* predicates.
	currentStructArrayField string
}

func NewParserVisitor(schema *typeutil.SchemaHelper, args *ParserVisitorArgs) *ParserVisitor {
	return &ParserVisitor{schema: schema, args: args}
}

// VisitParens unpack the parentheses.
func (v *ParserVisitor) VisitParens(ctx *parser.ParensContext) interface{} {
	return ctx.Expr().Accept(v)
}

// errNullLiteral rejects a bare `null`/`NULL` used as an identifier. `NULL` is
// lexed as an ordinary identifier (it is not a grammar token), so a literal NULL
// where a column is expected — inside an `in [...]` list, a comparison/range
// operand, a function argument (`array_length(NULL)`), an `is null` target, a
// JSON/array subscript base (`NULL["x"]`), etc. — reaches a field lookup. Without
// a dynamic field it fails an opaque "field NULL not exist"; with a dynamic field
// it is silently mistaken for a JSON key named NULL. Treat bare `null`/`NULL` as a
// reserved word (issue #50882).
//
// The guard is schema-aware for backward compatibility: "null" only became a
// create-time keyword in this change, so a legacy collection may own a field
// literally named "null", and the bare identifier is the only syntax that can
// reference a top-level scalar field. A strict GetFieldFromName (NOT the
// DefaultJSON variant, whose dynamic-field fallback is exactly what produced
// the original misparse) decides: a real declared field resolves as before,
// anything else is rejected. A JSON key literally named "null" additionally
// stays reachable via quoting, e.g. `field["null"]` / `$meta["null"]`, whose
// base identifier is the field name, not "null".
func errNullLiteral() error {
	return merr.WrapErrParameterInvalidMsg(
		"NULL literal is not supported in expressions; use '<field> is null' or '<field> is not null' instead")
}

func (v *ParserVisitor) translateIdentifier(identifier string) (*ExprWithType, error) {
	return v.translateIdentifierWithText(identifier, false)
}

func (v *ParserVisitor) translateIdentifierWithText(identifier string, allowText bool) (*ExprWithType, error) {
	identifier = decodeUnicode(identifier)
	if strings.EqualFold(identifier, "null") {
		// Schema-aware: honor a legacy declared field literally named "null";
		// strict lookup so a dynamic-field collection still rejects
		// bare-null-as-JSON-key. See errNullLiteral.
		if _, err := v.schema.GetFieldFromName(identifier); err != nil {
			return nil, errNullLiteral()
		}
	}
	field, err := v.schema.GetFieldFromNameDefaultJSON(identifier)
	if err != nil {
		return nil, err
	}
	var nestedPath []string
	if identifier != field.Name {
		nestedPath = append(nestedPath, identifier)
	}

	if field.DataType == schemapb.DataType_Text && !allowText {
		return nil, merr.WrapErrParameterInvalidMsg("filter on text field (%s) is not supported yet", field.Name)
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ColumnExpr{
				ColumnExpr: &planpb.ColumnExpr{
					Info: &planpb.ColumnInfo{
						FieldId:         field.FieldID,
						DataType:        field.DataType,
						IsPrimaryKey:    field.IsPrimaryKey,
						IsAutoID:        field.AutoID,
						NestedPath:      nestedPath,
						IsPartitionKey:  field.IsPartitionKey,
						IsClusteringKey: field.IsClusteringKey,
						ElementType:     field.GetElementType(),
						Nullable:        field.GetNullable(),
					},
				},
			},
		},
		dataType:      field.DataType,
		nodeDependent: true,
	}, nil
}

// VisitIdentifier translates expr to column plan.
func (v *ParserVisitor) VisitIdentifier(ctx *parser.IdentifierContext) interface{} {
	identifier := ctx.GetText()
	expr, err := v.translateIdentifier(identifier)
	if err != nil {
		return err
	}
	return expr
}

// VisitBoolean translates expr to GenericValue.
func (v *ParserVisitor) VisitBoolean(ctx *parser.BooleanContext) interface{} {
	literal := ctx.BooleanConstant().GetText()
	b, err := strconv.ParseBool(literal)
	if err != nil {
		return err
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Bool,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewBool(b),
				},
			},
		},
		nodeDependent: true,
	}
}

// VisitInteger translates expr to GenericValue.
func (v *ParserVisitor) VisitInteger(ctx *parser.IntegerContext) interface{} {
	literal := ctx.IntegerConstant().GetText()
	i, err := strconv.ParseInt(literal, 0, 64)
	if err != nil {
		// Special case: 9223372036854775808 is out of int64 range,
		// but -9223372036854775808 is valid (int64 minimum value).
		// This happens because ANTLR parses -9223372036854775808 as:
		//   Unary(SUB, Integer(9223372036854775808))
		// The integer literal 9223372036854775808 exceeds int64 max (9223372036854775807)
		// before the unary minus is applied. We handle this in VisitUnary.
		if literal == "9223372036854775808" {
			return &int64OverflowError{literal: literal}
		}
		return err
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Int64,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(i),
				},
			},
		},
		nodeDependent: true,
	}
}

// VisitFloating translates expr to GenericValue.
func (v *ParserVisitor) VisitFloating(ctx *parser.FloatingContext) interface{} {
	literal := ctx.FloatingConstant().GetText()
	f, err := strconv.ParseFloat(literal, 64)
	if err != nil {
		return err
	}
	return &ExprWithType{
		dataType: schemapb.DataType_Double,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewFloat(f),
				},
			},
		},
		nodeDependent: true,
	}
}

// VisitString translates expr to GenericValue.
func (v *ParserVisitor) VisitString(ctx *parser.StringContext) interface{} {
	pattern, err := convertEscapeSingle(ctx.GetText())
	if err != nil {
		return err
	}
	return &ExprWithType{
		dataType: schemapb.DataType_VarChar,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewString(pattern),
				},
			},
		},
		nodeDependent: true,
	}
}

// VisitRawString handles raw string literals (r"..." / R'...'). Unlike
// VisitString, a backslash is NOT an escape character here: the content between
// the quotes is taken verbatim, so no convertEscapeSingle/strconv.Unquote pass
// runs. This removes one layer of backslash halving — e.g. matching a literal
// '\' in a LIKE pattern is r"\\" instead of "\\\\", aligning with the raw
// string literals of BigQuery / Spark SQL. The LIKE/regex escape layer still
// applies on the resulting value (r"\%" -> literal %, same as BigQuery r'\%').
func (v *ParserVisitor) VisitRawString(ctx *parser.RawStringContext) interface{} {
	text := ctx.GetText()
	// text is r"..." or R'...'; drop the one-byte prefix + the surrounding quotes.
	content := text[2 : len(text)-1]
	return &ExprWithType{
		dataType: schemapb.DataType_VarChar,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewString(content),
				},
			},
		},
		nodeDependent: true,
	}
}

func (v *ParserVisitor) parseStringLiteralOrTemplate(ctx parser.IExprContext, argName string) (string, string, bool, error) {
	if ctx == nil {
		return "", "", false, merr.WrapErrParameterInvalidMsg("%s is missing", argName)
	}
	parsed := ctx.Accept(v)
	if err := getError(parsed); err != nil {
		return "", "", false, err
	}
	valueExpr := getValueExpr(parsed)
	if valueExpr == nil {
		return "", "", false, merr.WrapErrParameterInvalidMsg("%s should be a string literal or template variable, got: %s", argName, ctx.GetText())
	}
	if isTemplateExpr(valueExpr) {
		return "", valueExpr.GetTemplateVariableName(), true, nil
	}
	value := valueExpr.GetValue()
	if value == nil || !IsString(value) {
		return "", "", false, merr.WrapErrParameterInvalidMsg("%s should be a string literal or template variable, got: %s", argName, ctx.GetText())
	}
	return value.GetStringVal(), "", false, nil
}

func (v *ParserVisitor) parseRegexPatternOrTemplate(ctx parser.IExprContext, argName string) (string, string, bool, error) {
	if ctx == nil {
		return "", "", false, merr.WrapErrParameterInvalidMsg("%s is missing", argName)
	}
	if _, ok := ctx.(*parser.StringContext); ok {
		pattern, err := extractRegexPattern(ctx.GetText())
		return pattern, "", false, err
	}
	if raw, ok := ctx.(*parser.RawStringContext); ok {
		// Raw string: the regex pattern is the content verbatim, no escape
		// processing — backslashes (\d, \., \\) reach the engine as written.
		text := raw.GetText()
		return text[2 : len(text)-1], "", false, nil
	}

	parsed := ctx.Accept(v)
	if err := getError(parsed); err != nil {
		return "", "", false, err
	}
	valueExpr := getValueExpr(parsed)
	if valueExpr == nil || !isTemplateExpr(valueExpr) {
		return "", "", false, merr.WrapErrParameterInvalidMsg("%s should be a string literal or template variable, got: %s", argName, ctx.GetText())
	}
	return "", valueExpr.GetTemplateVariableName(), true, nil
}

func checkDirectComparisonBinaryField(columnInfo *planpb.ColumnInfo) error {
	if typeutil.IsArrayType(columnInfo.GetDataType()) && len(columnInfo.GetNestedPath()) == 0 && !columnInfo.GetIsElementLevel() {
		return merr.WrapErrQueryPlanMsg("can not comparisons array fields directly")
	}
	if isNestedArrayElement(columnInfo) {
		return errScalarOpOnNestedArrayElement()
	}
	return nil
}

// isNestedArrayElement reports whether columnInfo addresses one element of a
// nested Array column, such as struct_array[0][sub] or $[sub] on an Array<T>
// struct sub-field. That element is an Array<T>, not a scalar.
func isNestedArrayElement(columnInfo *planpb.ColumnInfo) bool {
	return typeutil.IsArrayType(columnInfo.GetDataType()) &&
		columnInfo.GetElementType() == schemapb.DataType_Array &&
		(len(columnInfo.GetNestedPath()) != 0 || columnInfo.GetIsElementLevel())
}

func errScalarOpOnNestedArrayElement() error {
	return merr.WrapErrQueryPlanMsg(
		"scalar operations are not supported on an element of a nested array field because the element is itself an array")
}

// isScalarArrayElement reports whether columnInfo addresses one element of a
// single-level Array column, such as ArrayField[0] or struct_array[0][sub] on
// a scalar struct sub-field. That element is a scalar, not an array.
func isScalarArrayElement(columnInfo *planpb.ColumnInfo) bool {
	return typeutil.IsArrayType(columnInfo.GetDataType()) &&
		columnInfo.GetElementType() != schemapb.DataType_Array &&
		len(columnInfo.GetNestedPath()) != 0 && !columnInfo.GetIsElementLevel()
}

func errArrayFuncOnScalarArrayElement(funcName, operand string) error {
	return merr.WrapErrQueryPlanMsg(
		"%s requires an array operand, but %s is a single array element, not an array",
		funcName, operand)
}

// contextualizeEmptyArrayLiteral assigns the element type of a whole ARRAY
// column to an inline empty array literal. Unlike a non-empty literal, [] has
// no element from which the parser can infer a type. The field provides that
// missing context for equality comparisons without relaxing comparisons on
// ARRAY elements or JSON paths.
func contextualizeEmptyArrayLiteral(literal, field *ExprWithType) {
	if literal == nil || field == nil || literal.dataType != schemapb.DataType_Array {
		return
	}
	valueExpr := literal.expr.GetValueExpr()
	if valueExpr == nil || isTemplateExpr(valueExpr) {
		return
	}
	array := valueExpr.GetValue().GetArrayVal()
	if array == nil || len(array.GetArray()) != 0 || array.GetElementType() != schemapb.DataType_None {
		return
	}
	columnInfo := toColumnInfo(field)
	if columnInfo == nil || columnInfo.GetDataType() != schemapb.DataType_Array ||
		len(columnInfo.GetNestedPath()) != 0 || columnInfo.GetIsElementLevel() {
		return
	}
	array.ElementType = columnInfo.GetElementType()
}

// VisitAddSub translates expr to arithmetic plan.
func (v *ParserVisitor) VisitAddSub(ctx *parser.AddSubContext) interface{} {
	var err error
	left := ctx.Expr(0).Accept(v)
	if err = getError(left); err != nil {
		return err
	}

	right := ctx.Expr(1).Accept(v)
	if err = getError(right); err != nil {
		return err
	}

	leftValueExpr, rightValueExpr := getValueExpr(left), getValueExpr(right)
	if leftValueExpr != nil && rightValueExpr != nil {
		if isTemplateExpr(leftValueExpr) || isTemplateExpr(rightValueExpr) {
			return merr.WrapErrParameterInvalidMsg("placeholder was not supported between two constants with operator: %s", ctx.GetOp().GetText())
		}
		leftValue, rightValue := leftValueExpr.GetValue(), rightValueExpr.GetValue()
		switch ctx.GetOp().GetTokenType() {
		case parser.PlanParserADD:
			n, err := Add(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		case parser.PlanParserSUB:
			n, err := Subtract(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		default:
			return merr.WrapErrParameterInvalidMsg("unexpected op: %s", ctx.GetOp().GetText())
		}
	}

	leftExpr, rightExpr := getExpr(left), getExpr(right)
	reverse := leftValueExpr != nil

	if leftExpr == nil || rightExpr == nil {
		return merr.WrapErrParameterInvalidMsg("invalid arithmetic expression, left: %s, op: %s, right: %s", ctx.Expr(0).GetText(), ctx.GetOp(), ctx.Expr(1).GetText())
	}

	if err = checkDirectComparisonBinaryField(toColumnInfo(leftExpr)); err != nil {
		return err
	}
	if err = checkDirectComparisonBinaryField(toColumnInfo(rightExpr)); err != nil {
		return err
	}
	var dataType schemapb.DataType
	if leftExpr.expr.GetIsTemplate() {
		dataType = rightExpr.dataType
	} else if rightExpr.expr.GetIsTemplate() {
		dataType = leftExpr.dataType
	} else {
		if err := canArithmetic(leftExpr.dataType, getArrayElementType(leftExpr), rightExpr.dataType, getArrayElementType(rightExpr), reverse); err != nil {
			return merr.WrapErrParameterInvalidMsg("'%s' %s", arithNameMap[ctx.GetOp().GetTokenType()], err.Error())
		}

		dataType, err = calcDataType(leftExpr, rightExpr, reverse)
		if err != nil {
			return err
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_BinaryArithExpr{
			BinaryArithExpr: &planpb.BinaryArithExpr{
				Left:  leftExpr.expr,
				Right: rightExpr.expr,
				Op:    arithExprMap[ctx.GetOp().GetTokenType()],
			},
		},
		IsTemplate: leftExpr.expr.GetIsTemplate() || rightExpr.expr.GetIsTemplate(),
	}
	return &ExprWithType{
		expr:          expr,
		dataType:      dataType,
		nodeDependent: true,
	}
}

// VisitMulDivMod translates expr to arithmetic plan.
func (v *ParserVisitor) VisitMulDivMod(ctx *parser.MulDivModContext) interface{} {
	var err error
	left := ctx.Expr(0).Accept(v)
	if err := getError(left); err != nil {
		return err
	}

	right := ctx.Expr(1).Accept(v)
	if err := getError(right); err != nil {
		return err
	}

	leftValueExpr, rightValueExpr := getValueExpr(left), getValueExpr(right)
	if leftValueExpr != nil && rightValueExpr != nil {
		if isTemplateExpr(leftValueExpr) || isTemplateExpr(rightValueExpr) {
			return merr.WrapErrParameterInvalidMsg("placeholder was not supported between two constants with operator: %s", ctx.GetOp().GetText())
		}
		leftValue, rightValue := getGenericValue(left), getGenericValue(right)
		switch ctx.GetOp().GetTokenType() {
		case parser.PlanParserMUL:
			n, err := Multiply(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		case parser.PlanParserDIV:
			n, err := Divide(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		case parser.PlanParserMOD:
			n, err := Modulo(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		default:
			return merr.WrapErrParameterInvalidMsg("unexpected op: %s", ctx.GetOp().GetText())
		}
	}

	leftExpr, rightExpr := getExpr(left), getExpr(right)
	reverse := leftValueExpr != nil

	if leftExpr == nil || rightExpr == nil {
		return merr.WrapErrParameterInvalidMsg("invalid arithmetic expression, left: %s, op: %s, right: %s", ctx.Expr(0).GetText(), ctx.GetOp(), ctx.Expr(1).GetText())
	}

	if err := checkDirectComparisonBinaryField(toColumnInfo(leftExpr)); err != nil {
		return err
	}
	if err := checkDirectComparisonBinaryField(toColumnInfo(rightExpr)); err != nil {
		return err
	}

	var dataType schemapb.DataType
	if leftExpr.expr.GetIsTemplate() {
		dataType = rightExpr.dataType
	} else if rightExpr.expr.GetIsTemplate() {
		dataType = leftExpr.dataType
	} else {
		if err := canArithmetic(leftExpr.dataType, getArrayElementType(leftExpr), rightExpr.dataType, getArrayElementType(rightExpr), reverse); err != nil {
			return merr.WrapErrParameterInvalidMsg("'%s' %s", arithNameMap[ctx.GetOp().GetTokenType()], err.Error())
		}

		if err = checkValidModArith(arithExprMap[ctx.GetOp().GetTokenType()], leftExpr.dataType, getArrayElementType(leftExpr), rightExpr.dataType, getArrayElementType(rightExpr),
			columnDisplayName(v.schema, leftExpr), columnDisplayName(v.schema, rightExpr)); err != nil {
			return err
		}

		dataType, err = calcDataType(leftExpr, rightExpr, reverse)
		if err != nil {
			return err
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_BinaryArithExpr{
			BinaryArithExpr: &planpb.BinaryArithExpr{
				Left:  leftExpr.expr,
				Right: rightExpr.expr,
				Op:    arithExprMap[ctx.GetOp().GetTokenType()],
			},
		},
		IsTemplate: leftExpr.expr.GetIsTemplate() || rightExpr.expr.GetIsTemplate(),
	}

	return &ExprWithType{
		expr:          expr,
		dataType:      dataType,
		nodeDependent: true,
	}
}

// VisitEquality translates expr to compare/range plan.
func (v *ParserVisitor) VisitEquality(ctx *parser.EqualityContext) interface{} {
	left := ctx.Expr(0).Accept(v)
	if err := getError(left); err != nil {
		return err
	}

	right := ctx.Expr(1).Accept(v)
	if err := getError(right); err != nil {
		return err
	}

	leftExpr, rightExpr := getExpr(left), getExpr(right)
	if ret, handled := v.visitNestedArrayEquality(ctx, leftExpr, rightExpr); handled {
		return ret
	}
	contextualizeEmptyArrayLiteral(leftExpr, rightExpr)
	contextualizeEmptyArrayLiteral(rightExpr, leftExpr)

	leftValueExpr, rightValueExpr := getValueExpr(left), getValueExpr(right)
	if leftValueExpr != nil && rightValueExpr != nil {
		if isTemplateExpr(leftValueExpr) || isTemplateExpr(rightValueExpr) {
			return merr.WrapErrParameterInvalidMsg("placeholder was not supported between two constants with operator: %s", ctx.GetOp().GetText())
		}
		leftValue, rightValue := leftValueExpr.GetValue(), rightValueExpr.GetValue()
		var ret *ExprWithType
		switch ctx.GetOp().GetTokenType() {
		case parser.PlanParserEQ:
			ret = Equal(leftValue, rightValue)
		case parser.PlanParserNE:
			ret = NotEqual(leftValue, rightValue)
		default:
			return merr.WrapErrParameterInvalidMsg("unexpected op: %s", ctx.GetOp().GetText())
		}
		if ret == nil {
			return merr.WrapErrParameterInvalidMsg("comparison operations cannot be applied to two incompatible operands: %s", ctx.GetText())
		}
		return ret
	}

	expr, err := HandleCompare(ctx.GetOp().GetTokenType(), leftExpr, rightExpr)
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

// visitNestedArrayEquality handles ==/!= on a nested Array column. An element
// struct_array[i][sub] of an Array<T> struct sub-field is an Array<T> value and
// compares with an array literal like a single-level Array field. A whole
// nested Array column cannot be compared. Other operands are not handled.
func (v *ParserVisitor) visitNestedArrayEquality(ctx *parser.EqualityContext, leftExpr, rightExpr *ExprWithType) (interface{}, bool) {
	if leftExpr == nil || rightExpr == nil {
		return nil, false
	}
	columnExpr, otherExpr := leftExpr, rightExpr
	if columnInfo := toColumnInfo(columnExpr); columnInfo == nil || columnInfo.GetElementType() != schemapb.DataType_Array {
		columnExpr, otherExpr = rightExpr, leftExpr
	}
	columnInfo := toColumnInfo(columnExpr)
	if columnInfo == nil || !typeutil.IsArrayType(columnInfo.GetDataType()) ||
		columnInfo.GetElementType() != schemapb.DataType_Array || columnInfo.GetIsElementLevel() {
		return nil, false
	}
	if len(columnInfo.GetNestedPath()) == 0 {
		return merr.WrapErrQueryPlanMsg(
			"== and != are not supported on nested array field, only single-level array fields can be compared with an array literal: %s",
			ctx.GetText()), true
	}

	leafType, ok, err := v.structIndexArrayLeafType(columnInfo)
	if err != nil {
		return err, true
	}
	if !ok {
		return nil, false
	}
	valueExpr := otherExpr.expr.GetValueExpr()
	if isTemplateExpr(valueExpr) {
		return merr.WrapErrQueryPlanMsg(
			"template values are not supported when comparing an element of a nested array struct sub-field, use an array literal: %s",
			ctx.GetText()), true
	}
	if valueExpr == nil || !IsArray(valueExpr.GetValue()) {
		return merr.WrapErrQueryPlanMsg(
			"an element of a nested array struct sub-field can only be compared with an array literal: %s",
			ctx.GetText()), true
	}

	columnInfo.ElementType = leafType
	if array := valueExpr.GetValue().GetArrayVal(); len(array.GetArray()) == 0 && array.GetElementType() == schemapb.DataType_None {
		array.ElementType = leafType
	}
	if !canBeCompared(columnExpr, otherExpr) {
		return merr.WrapErrQueryPlanMsg("comparisons between %s and %s are not supported",
			getDataType(columnExpr), getDataType(otherExpr)), true
	}
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: columnInfo,
					Op:         cmpOpMap[ctx.GetOp().GetTokenType()],
					Value:      valueExpr.GetValue(),
				},
			},
		},
		dataType: schemapb.DataType_Bool,
	}, true
}

// VisitRelational translates expr to range/compare plan.
func (v *ParserVisitor) VisitRelational(ctx *parser.RelationalContext) interface{} {
	left := ctx.Expr(0).Accept(v)
	if err := getError(left); err != nil {
		return err
	}

	right := ctx.Expr(1).Accept(v)
	if err := getError(right); err != nil {
		return err
	}
	leftValueExpr, rightValueExpr := getValueExpr(left), getValueExpr(right)
	if leftValueExpr != nil && rightValueExpr != nil {
		if isTemplateExpr(leftValueExpr) || isTemplateExpr(rightValueExpr) {
			return merr.WrapErrParameterInvalidMsg("placeholder was not supported between two constants with operator: %s", ctx.GetOp().GetText())
		}
		leftValue, rightValue := getGenericValue(left), getGenericValue(right)
		var ret *ExprWithType
		switch ctx.GetOp().GetTokenType() {
		case parser.PlanParserLT:
			ret = Less(leftValue, rightValue)
		case parser.PlanParserLE:
			ret = LessEqual(leftValue, rightValue)
		case parser.PlanParserGT:
			ret = Greater(leftValue, rightValue)
		case parser.PlanParserGE:
			ret = GreaterEqual(leftValue, rightValue)
		default:
			return merr.WrapErrParameterInvalidMsg("unexpected op: %s", ctx.GetOp().GetText())
		}
		if ret == nil {
			return merr.WrapErrParameterInvalidMsg("comparison operations cannot be applied to two incompatible operands: %s", ctx.GetText())
		}
		return ret
	}

	leftExpr, rightExpr := getExpr(left), getExpr(right)
	if err := checkDirectComparisonBinaryField(toColumnInfo(leftExpr)); err != nil {
		return err
	}
	if err := checkDirectComparisonBinaryField(toColumnInfo(rightExpr)); err != nil {
		return err
	}

	expr, err := HandleCompare(ctx.GetOp().GetTokenType(), leftExpr, rightExpr)
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

// VisitLike handles match operations.
func (v *ParserVisitor) VisitLike(ctx *parser.LikeContext) interface{} {
	left := ctx.Expr(0).Accept(v)
	if err := getError(left); err != nil {
		return err
	}

	leftExpr := getExpr(left)
	if leftExpr == nil {
		return merr.WrapErrQueryPlanMsg("the left operand of like is invalid")
	}

	column := toColumnInfo(leftExpr)
	if column == nil {
		return merr.WrapErrQueryPlanMsg("like operation on complicated expr is unsupported")
	}
	if err := checkDirectComparisonBinaryField(column); err != nil {
		return err
	}

	if !typeutil.IsStringType(leftExpr.dataType) && !typeutil.IsJSONType(leftExpr.dataType) &&
		(!typeutil.IsArrayType(leftExpr.dataType) || !typeutil.IsStringType(column.GetElementType())) {
		return merr.WrapErrQueryPlanMsg("like operation on non-string or no-json field is unsupported")
	}

	pattern, placeholder, isTemplate, err := v.parseStringLiteralOrTemplate(ctx.Expr(1), "like pattern")
	if err != nil {
		return err
	}
	op := planpb.OpType_Match
	var value *planpb.GenericValue
	if isTemplate {
		value = nil
	} else {
		operand := ""
		op, operand, err = translatePatternMatch(pattern)
		if err != nil {
			return err
		}
		value = NewString(operand)
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo:           column,
					Op:                   op,
					Value:                value,
					TemplateVariableName: placeholder,
				},
			},
			IsTemplate: isTemplate,
		},
		dataType: schemapb.DataType_Bool,
	}
}

// extractRegexPattern extracts a regex pattern from an ANTLR string literal
// token. Unlike convertEscapeSingle which uses strconv.Unquote (which rejects
// regex escapes like \d, \., \p), this function preserves all backslash
// sequences as-is, only processing quote delimiters.
func extractRegexPattern(literal string) (string, error) {
	if len(literal) < 2 {
		return "", merr.WrapErrQueryPlanMsg("invalid string literal: %s", literal)
	}
	quote := literal[0]
	if (quote != '"' && quote != '\'') || literal[len(literal)-1] != quote {
		return "", merr.WrapErrQueryPlanMsg("invalid string literal: %s", literal)
	}
	// Strip surrounding quotes, preserve all escape sequences as-is
	inner := literal[1 : len(literal)-1]
	var result strings.Builder
	result.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			next := inner[i+1]
			switch next {
			case quote:
				// Escaped quote → literal quote character
				result.WriteByte(quote)
				i++
			case '\\':
				// Escaped backslash → single backslash
				result.WriteByte('\\')
				i++
			default:
				// All other escapes: pass through as-is (e.g. \d, \., \p, \n)
				result.WriteByte('\\')
				result.WriteByte(next)
				i++
			}
		} else {
			result.WriteByte(inner[i])
		}
	}
	return result.String(), nil
}

// tryOptimizeRegexToLike attempts to convert anchored simple regex patterns to
// more efficient LIKE operations. Returns (op, operand, true) if optimization is
// possible, or (_, _, false) if the pattern must remain as RegexMatch.
//
// Only patterns composed entirely of literal characters and ^/$ anchors are
// converted. Any regex metacharacter causes the function to return false.
func tryOptimizeRegexToLike(pattern string) (planpb.OpType, string, bool) {
	if len(pattern) == 0 {
		// Empty pattern matches everything in PartialMatch — cannot be
		// simplified to a single LIKE op.
		return 0, "", false
	}

	hasStart := false
	hasEnd := false
	inner := pattern

	if inner[0] == '^' {
		hasStart = true
		inner = inner[1:]
	}
	if len(inner) > 0 && inner[len(inner)-1] == '$' {
		// Make sure the $ is not escaped
		if len(inner) < 2 || inner[len(inner)-2] != '\\' {
			hasEnd = true
			inner = inner[:len(inner)-1]
		}
	}

	// Check that the remaining string is purely literal (no metacharacters).
	// Walk character by character, handling escape sequences.
	var literal []byte
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == '\\' && i+1 < len(inner) {
			next := inner[i+1]
			// Only escaped metacharacters produce a literal character.
			// Shorthand classes (\d, \w, \s, etc.) are not literal.
			switch next {
			case '.', '+', '*', '?', '^', '$', '{', '}', '(', ')', '|', '[', ']', '\\':
				literal = append(literal, next)
				i++ // skip next
			default:
				// \d, \w, \s, \b, etc. — not purely literal
				return 0, "", false
			}
		} else if c == '.' || c == '+' || c == '*' || c == '?' ||
			c == '{' || c == '}' || c == '(' || c == ')' ||
			c == '|' || c == '[' || c == ']' || c == '^' || c == '$' {
			// Unescaped metacharacter — cannot optimize
			return 0, "", false
		} else {
			literal = append(literal, c)
		}
	}

	lit := string(literal)
	if len(lit) == 0 {
		// After stripping anchors, nothing left (e.g., "^$" matches only "")
		if hasStart && hasEnd {
			return planpb.OpType_Equal, "", true
		}
		return 0, "", false
	}

	switch {
	case hasStart && hasEnd:
		return planpb.OpType_Equal, lit, true
	case hasStart:
		return planpb.OpType_PrefixMatch, lit, true
	case hasEnd:
		return planpb.OpType_PostfixMatch, lit, true
	default:
		// Keep unanchored literal regex as RegexMatch. RE2's literal
		// PartialMatch path is faster than Milvus InnerMatch in current
		// growing-segment benchmarks.
		return 0, "", false
	}
}

func validateAndOptimizeRegexPattern(pattern string) (planpb.OpType, string, error) {
	if _, err := regexp.Compile(pattern); err != nil {
		return 0, "", merr.WrapErrQueryPlan(err, "invalid regex pattern")
	}

	op := planpb.OpType_RegexMatch
	operand := pattern
	if optOp, optOperand, ok := tryOptimizeRegexToLike(pattern); ok {
		op = optOp
		operand = optOperand
	}
	return op, operand, nil
}

func isRegexMatchSupportedType(dataType schemapb.DataType, elementType schemapb.DataType) bool {
	return typeutil.IsStringType(dataType) ||
		typeutil.IsJSONType(dataType) ||
		(typeutil.IsArrayType(dataType) && typeutil.IsStringType(elementType))
}

// VisitRegexMatch handles =~ regex match operations.
func (v *ParserVisitor) VisitRegexMatch(ctx *parser.RegexMatchContext) interface{} {
	left := ctx.Expr(0).Accept(v)
	if err := getError(left); err != nil {
		return err
	}

	leftExpr := getExpr(left)
	if leftExpr == nil {
		return merr.WrapErrQueryPlanMsg("the left operand of =~ is invalid")
	}

	column := toColumnInfo(leftExpr)
	if column == nil {
		return merr.WrapErrQueryPlanMsg("regex match on complicated expr is unsupported")
	}
	if err := checkDirectComparisonBinaryField(column); err != nil {
		return err
	}

	if !isRegexMatchSupportedType(leftExpr.dataType, column.GetElementType()) {
		return merr.WrapErrQueryPlanMsg("regex match on non-string or non-json field is unsupported")
	}

	pattern, placeholder, isTemplate, err := v.parseRegexPatternOrTemplate(ctx.Expr(1), "regex pattern")
	if err != nil {
		return err
	}

	op := planpb.OpType_RegexMatch
	var value *planpb.GenericValue
	if !isTemplate {
		operand := ""
		op, operand, err = validateAndOptimizeRegexPattern(pattern)
		if err != nil {
			return err
		}
		value = NewString(operand)
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo:           column,
					Op:                   op,
					Value:                value,
					TemplateVariableName: placeholder,
				},
			},
			IsTemplate: isTemplate,
		},
		dataType: schemapb.DataType_Bool,
	}
}

// VisitRegexNotMatch handles !~ regex not match operations.
func (v *ParserVisitor) VisitRegexNotMatch(ctx *parser.RegexNotMatchContext) interface{} {
	left := ctx.Expr(0).Accept(v)
	if err := getError(left); err != nil {
		return err
	}

	leftExpr := getExpr(left)
	if leftExpr == nil {
		return merr.WrapErrQueryPlanMsg("the left operand of !~ is invalid")
	}

	column := toColumnInfo(leftExpr)
	if column == nil {
		return merr.WrapErrQueryPlanMsg("regex match on complicated expr is unsupported")
	}
	if err := checkDirectComparisonBinaryField(column); err != nil {
		return err
	}

	if !isRegexMatchSupportedType(leftExpr.dataType, column.GetElementType()) {
		return merr.WrapErrQueryPlanMsg("regex match on non-string or non-json field is unsupported")
	}

	pattern, placeholder, isTemplate, err := v.parseRegexPatternOrTemplate(ctx.Expr(1), "regex pattern")
	if err != nil {
		return err
	}

	op := planpb.OpType_RegexMatch
	var value *planpb.GenericValue
	if !isTemplate {
		operand := ""
		op, operand, err = validateAndOptimizeRegexPattern(pattern)
		if err != nil {
			return err
		}
		value = NewString(operand)
	}

	innerExpr := &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo:           column,
				Op:                   op,
				Value:                value,
				TemplateVariableName: placeholder,
			},
		},
		IsTemplate: isTemplate,
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_UnaryExpr{
				UnaryExpr: &planpb.UnaryExpr{
					Op:    planpb.UnaryExpr_Not,
					Child: innerExpr,
				},
			},
			IsTemplate: isTemplate,
		},
		dataType: schemapb.DataType_Bool,
	}
}

// parseTextMatchOperand runs the shared prologue of the text_match /
// text_match_fuzzy / phrase_match visitors: resolve the field, require a
// text-match-enabled string column, and parse the query literal or template.
func (v *ParserVisitor) parseTextMatchOperand(identifier string, queryExpr parser.IExprContext, opName string, argName string) (*planpb.ColumnInfo, *planpb.GenericValue, string, bool, error) {
	column, err := v.translateIdentifierWithText(identifier, true)
	if err != nil {
		return nil, nil, "", false, err
	}
	columnInfo := toColumnInfo(column)
	if !typeutil.IsStringType(column.dataType) {
		return nil, nil, "", false, merr.WrapErrQueryPlanMsg("%s operation on non-string is unsupported", opName)
	}
	if !v.schema.IsFieldTextMatchEnabled(columnInfo.FieldId) {
		return nil, nil, "", false, merr.WrapErrParameterInvalidMsg("field \"%s\" does not enable match", identifier)
	}
	queryText, placeholder, isTemplate, err := v.parseStringLiteralOrTemplate(queryExpr, argName)
	if err != nil {
		return nil, nil, "", false, err
	}
	var value *planpb.GenericValue
	if !isTemplate {
		value = NewString(queryText)
	}
	return columnInfo, value, placeholder, isTemplate, nil
}

func (v *ParserVisitor) VisitTextMatch(ctx *parser.TextMatchContext) interface{} {
	identifier := ctx.FieldName().GetText()
	columnInfo, value, placeholder, isTemplate, err := v.parseTextMatchOperand(
		identifier, ctx.Expr(), "text match", "text_match query")
	if err != nil {
		return err
	}

	// Handle optional min_should_match parameter
	var extraValues []*planpb.GenericValue
	if ctx.TextMatchOption() != nil {
		minShouldMatchExpr := ctx.TextMatchOption().Accept(v)
		if err, ok := minShouldMatchExpr.(error); ok {
			return err
		}
		extraVal, err := validateAndExtractMinShouldMatch(minShouldMatchExpr)
		if err != nil {
			return err
		}
		extraValues = extraVal
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo:           columnInfo,
					Op:                   planpb.OpType_TextMatch,
					Value:                value,
					TemplateVariableName: placeholder,
					ExtraValues:          extraValues,
				},
			},
			IsTemplate: isTemplate,
		},
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitTextMatchFuzzy(ctx *parser.TextMatchFuzzyContext) interface{} {
	identifier := ctx.FieldName().GetText()
	columnInfo, value, placeholder, isTemplate, err := v.parseTextMatchOperand(
		identifier, ctx.Expr(), "text match fuzzy", "text_match_fuzzy query")
	if err != nil {
		return err
	}

	extraValues, err := v.buildFuzzyExtraValues(ctx.AllFuzzyOption())
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo:           columnInfo,
					Op:                   planpb.OpType_TextMatchFuzzy,
					Value:                value,
					TemplateVariableName: placeholder,
					ExtraValues:          extraValues,
				},
			},
			IsTemplate: isTemplate,
		},
		dataType: schemapb.DataType_Bool,
	}
}

// buildFuzzyExtraValues converts the parsed fuzzy options into GenericValue
// entries for UnaryRangeExpr.ExtraValues.
//
// Legacy encoding (backward compatible): a single `max_edit_distance=K`
// (K in 0..2) produces [NewInt(K)].
//
// Extended encoding (when any new option is present, or max_edit_distance is
// "AUTO"): [NewInt(maxEditDistance), NewInt(prefixLength), NewInt(maxExpansions)]
// where maxEditDistance is -1 for "AUTO", prefixLength defaults to 0, and
// maxExpansions defaults to 0 (no cap).
func (v *ParserVisitor) buildFuzzyExtraValues(options []parser.IFuzzyOptionContext) ([]*planpb.GenericValue, error) {
	seen := make(map[string]bool)
	var maxEditDistance *int64
	var prefixLength *int64
	var maxExpansions *int64

	for _, opt := range options {
		optionName := ""
		switch {
		case opt.MAX_EDIT_DISTANCE() != nil:
			optionName = "max_edit_distance"
		case opt.PREFIX_LENGTH() != nil:
			optionName = "prefix_length"
		case opt.MAX_EXPANSIONS() != nil:
			optionName = "max_expansions"
		default:
			return nil, merr.WrapErrParameterInvalidMsg("unknown option for text_match_fuzzy")
		}

		if seen[optionName] {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate option %q for text_match_fuzzy", optionName)
		}
		seen[optionName] = true

		assign := opt.ASSIGN()
		if assign == nil {
			return nil, merr.WrapErrParameterInvalidMsg("missing '=' for option %q in text_match_fuzzy", optionName)
		}

		switch optionName {
		case "max_edit_distance":
			val, err := parseFuzzyDistance(opt)
			if err != nil {
				return nil, err
			}
			maxEditDistance = &val
		case "prefix_length":
			val, err := parseNonNegInt(opt.IntegerConstant(), "prefix_length")
			if err != nil {
				return nil, err
			}
			prefixLength = &val
		case "max_expansions":
			val, err := parsePositiveInt(opt.IntegerConstant(), "max_expansions")
			if err != nil {
				return nil, err
			}
			maxExpansions = &val
		}
	}

	// Legacy path: only max_edit_distance as a plain integer 0..2, nothing else.
	if len(options) == 1 && maxEditDistance != nil && *maxEditDistance >= 0 && prefixLength == nil && maxExpansions == nil {
		return []*planpb.GenericValue{NewInt(*maxEditDistance)}, nil
	}

	// Extended path: fill in defaults for unspecified options.
	maxEditDist := int64(0)
	if maxEditDistance != nil {
		maxEditDist = *maxEditDistance
	}
	prefixLen := int64(0)
	if prefixLength != nil {
		prefixLen = *prefixLength
	}
	maxExp := int64(0)
	if maxExpansions != nil {
		maxExp = *maxExpansions
	}

	return []*planpb.GenericValue{
		NewInt(maxEditDist),
		NewInt(prefixLen),
		NewInt(maxExp),
	}, nil
}

// parseFuzzyDistance parses the max_edit_distance option value, which can be
// an integer constant in [0, 2] or the string "AUTO". Returns -1 for "AUTO".
func parseFuzzyDistance(opt parser.IFuzzyOptionContext) (int64, error) {
	if opt.StringLiteral() != nil {
		strVal := opt.StringLiteral().GetText()
		// Strip surrounding quotes.
		strVal = strings.Trim(strVal, "\"'")
		if !strings.EqualFold(strVal, "AUTO") {
			return 0, merr.WrapErrParameterInvalidMsg("unsupported max_edit_distance value %q, expected integer in [0, 2] or \"AUTO\"", strVal)
		}
		return -1, nil
	}

	distText := opt.IntegerConstant().GetText()
	dist, err := strconv.ParseInt(distText, 0, 64)
	if err != nil {
		return 0, merr.WrapErrParameterInvalidMsg("invalid max_edit_distance value: %s", distText)
	}
	if dist < 0 || dist > 2 {
		return 0, merr.WrapErrParameterInvalidMsg("max_edit_distance should be in [0, 2], got %d", dist)
	}
	return dist, nil
}

func parseNonNegInt(constant antlr.TerminalNode, name string) (int64, error) {
	if constant == nil {
		return 0, merr.WrapErrParameterInvalidMsg("missing value for option %q", name)
	}
	val, err := strconv.ParseInt(constant.GetText(), 0, 64)
	if err != nil {
		return 0, merr.WrapErrParameterInvalidMsg("invalid %s value: %s", name, constant.GetText())
	}
	if val < 0 {
		return 0, merr.WrapErrParameterInvalidMsg("%s should not be negative, got %d", name, val)
	}
	return val, nil
}

func parsePositiveInt(constant antlr.TerminalNode, name string) (int64, error) {
	val, err := parseNonNegInt(constant, name)
	if err != nil {
		return 0, err
	}
	if val == 0 {
		return 0, merr.WrapErrParameterInvalidMsg("%s should be a positive integer, got 0", name)
	}
	return val, nil
}

func (v *ParserVisitor) VisitTextMatchOption(ctx *parser.TextMatchOptionContext) interface{} {
	// Parse the integer constant for minimum_should_match
	integerConstant := ctx.IntegerConstant().GetText()
	value, err := strconv.ParseInt(integerConstant, 0, 64)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid minimum_should_match value: %s", integerConstant)
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: NewInt(value),
				},
			},
		},
		dataType: schemapb.DataType_Int64,
	}
}

func (v *ParserVisitor) VisitPhraseMatch(ctx *parser.PhraseMatchContext) interface{} {
	identifier := ctx.FieldName().GetText()
	columnInfo, value, placeholder, isTemplate, err := v.parseTextMatchOperand(
		identifier, ctx.Expr(0), "phrase match", "phrase_match query")
	if err != nil {
		return err
	}
	var slop int64 = 0
	if ctx.Expr(1) != nil {
		slopExpr := ctx.Expr(1).Accept(v)
		slopValueExpr := getValueExpr(slopExpr)
		if slopValueExpr == nil || slopValueExpr.GetValue() == nil {
			return merr.WrapErrParameterInvalidMsg("\"slop\" should be a const integer expression with \"uint32\" value. \"slop\" expression passed: %s", ctx.Expr(1).GetText())
		}
		slop = slopValueExpr.GetValue().GetInt64Val()
		if slop < 0 {
			return merr.WrapErrParameterInvalidMsg("\"slop\" should not be a negative interger. \"slop\" passed: %s", ctx.Expr(1).GetText())
		}

		if slop > math.MaxUint32 {
			return merr.WrapErrParameterInvalidMsg("\"slop\" exceeds the range of \"uint32\". \"slop\" expression passed: %s", ctx.Expr(1).GetText())
		}
	}

	extraValues, err := v.buildPhraseExtraValues(slop, ctx.AllPhraseMatchOption())
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo:           columnInfo,
					Op:                   planpb.OpType_PhraseMatch,
					Value:                value,
					TemplateVariableName: placeholder,
					ExtraValues:          extraValues,
				},
			},
			IsTemplate: isTemplate,
		},
		dataType: schemapb.DataType_Bool,
	}
}

// buildPhraseExtraValues converts the parsed phrase options into GenericValue
// entries for UnaryRangeExpr.ExtraValues.
//
// Legacy encoding (backward compatible): no options produces [NewInt(slop)].
//
// Extended encoding (when any option is present):
// [NewInt(slop), NewBool(prefixLast), NewInt(maxExpansions)]
// where prefixLast defaults to false and maxExpansions defaults to 0 (no cap).
func (v *ParserVisitor) buildPhraseExtraValues(slop int64, options []parser.IPhraseMatchOptionContext) ([]*planpb.GenericValue, error) {
	seen := make(map[string]bool)
	var prefixLast *bool
	var maxExpansions *int64

	for _, opt := range options {
		optionName := ""
		switch {
		case opt.PREFIX_LAST() != nil:
			optionName = "prefix_last"
		case opt.MAX_EXPANSIONS() != nil:
			optionName = "max_expansions"
		default:
			return nil, merr.WrapErrParameterInvalidMsg("unknown option for phrase_match")
		}

		if seen[optionName] {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate option %q for phrase_match", optionName)
		}
		seen[optionName] = true

		switch optionName {
		case "prefix_last":
			val, err := parseBoolConstant(opt.BooleanConstant(), "prefix_last")
			if err != nil {
				return nil, err
			}
			prefixLast = &val
		case "max_expansions":
			val, err := parsePositiveInt(opt.IntegerConstant(), "max_expansions")
			if err != nil {
				return nil, err
			}
			maxExpansions = &val
		}
	}

	// Legacy path: no options, just slop.
	if len(options) == 0 {
		return []*planpb.GenericValue{NewInt(slop)}, nil
	}

	// Extended path.
	prefixLastVal := false
	if prefixLast != nil {
		prefixLastVal = *prefixLast
	}
	maxExpVal := int64(0)
	if maxExpansions != nil {
		maxExpVal = *maxExpansions
	}

	return []*planpb.GenericValue{
		NewInt(slop),
		NewBool(prefixLastVal),
		NewInt(maxExpVal),
	}, nil
}

func parseBoolConstant(constant antlr.TerminalNode, name string) (bool, error) {
	if constant == nil {
		return false, merr.WrapErrParameterInvalidMsg("missing value for option %q", name)
	}
	text := strings.ToLower(constant.GetText())
	switch text {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, merr.WrapErrParameterInvalidMsg("invalid %s value: %s, expected true or false", name, constant.GetText())
	}
}

func isRandomSampleExpr(expr *ExprWithType) bool {
	return expr.expr.GetRandomSampleExpr() != nil
}

func isElementFilterExpr(expr *ExprWithType) bool {
	return expr.expr.GetElementFilterExpr() != nil
}

const EPSILON = 1e-10

func (v *ParserVisitor) VisitRandomSample(ctx *parser.RandomSampleContext) interface{} {
	if ctx.Expr() == nil {
		return merr.WrapErrParameterInvalidMsg("sample factor missed: %s", ctx.GetText())
	}

	floatExpr := ctx.Expr().Accept(v)
	if err := getError(floatExpr); err != nil {
		return merr.WrapErrParameterInvalidMsg("cannot parse expression: %s, error: %s", ctx.Expr().GetText(), err)
	}
	floatValueExpr := getValueExpr(floatExpr)
	if floatValueExpr == nil || floatValueExpr.GetValue() == nil {
		return merr.WrapErrParameterInvalidMsg("\"float factor\" should be a const float expression: \"float factor\" passed: %s", ctx.Expr().GetText())
	}

	sampleFactor := floatValueExpr.GetValue().GetFloatVal()
	if sampleFactor <= 0+EPSILON || sampleFactor >= 1-EPSILON {
		return merr.WrapErrParameterInvalidMsg("the sample factor should be between 0 and 1 and not too close to 0 or 1(the difference should be larger than 1e-10), but got %s", ctx.Expr().GetText())
	}
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_RandomSampleExpr{
				RandomSampleExpr: &planpb.RandomSampleExpr{
					SampleFactor: float32(sampleFactor),
					Predicate:    nil,
				},
			},
		},
		dataType: schemapb.DataType_Bool,
	}
}

func isTermExprTargetSupported(dataType schemapb.DataType) bool {
	return typeutil.IsPrimitiveType(dataType) ||
		typeutil.IsJSONType(dataType) ||
		typeutil.IsArrayType(dataType)
}

// VisitTerm translates expr to term plan.
func (v *ParserVisitor) VisitTerm(ctx *parser.TermContext) interface{} {
	// A bracketed left-hand side of two or more plain fields, e.g.
	// `[a, b] in [[1,2],[3,4]]`, is a correlated multi-column tuple IN, not a
	// single-column term: dispatch to tuple_term_filter.go's builder instead
	// of falling into the single-column path below, whose generic Accept(v)
	// would route through VisitArray and reject every column reference as
	// "not a generic value". A non-identifier bracketed LHS (e.g. `[1, 2] in
	// [...]`) is intentionally left to fall through unchanged, so it still
	// hits today's existing error path.
	if lhsArray, ok := ctx.Expr(0).(*parser.ArrayContext); ok && isTupleTermLHS(lhsArray) {
		return v.buildTupleTermExpr(ctx, lhsArray)
	}

	child := ctx.Expr(0).Accept(v)
	if err := getError(child); err != nil {
		return err
	}

	if childValue := getGenericValue(child); childValue != nil {
		return merr.WrapErrParameterInvalidMsg("'term' can only be used on non-const expression, but got: %s", ctx.Expr(0).GetText())
	}

	childExpr := getExpr(child)
	columnInfo := toColumnInfo(childExpr)
	if columnInfo == nil {
		return merr.WrapErrParameterInvalidMsg("'term' can only be used on single field, but got: %s", ctx.Expr(0).GetText())
	}

	if isNestedArrayElement(columnInfo) {
		return errScalarOpOnNestedArrayElement()
	}
	dataType := columnInfo.GetDataType()
	// Use element type for IN operation in two cases:
	// 1. Array with nested path (e.g., arr[0] IN [1, 2, 3])
	// 2. Array with element level flag (e.g., $[intField] IN [1, 2] in MATCH_ALL/ElementFilter)
	if typeutil.IsArrayType(dataType) && (len(columnInfo.GetNestedPath()) != 0 || columnInfo.GetIsElementLevel()) {
		dataType = columnInfo.GetElementType()
	}
	if !isTermExprTargetSupported(dataType) {
		return merr.WrapErrParameterInvalidMsg("term expression is not supported for data type %s", dataType.String())
	}

	term := ctx.Expr(1).Accept(v)
	if getError(term) != nil {
		return term
	}

	valueExpr := getValueExpr(term)
	var placeholder string
	var isTemplate bool
	var values []*planpb.GenericValue
	if valueExpr.GetValue() == nil && valueExpr.GetTemplateVariableName() != "" {
		placeholder = valueExpr.GetTemplateVariableName()
		values = nil
		isTemplate = true
	} else {
		elementValue := valueExpr.GetValue()
		if elementValue == nil {
			return merr.WrapErrParameterInvalidMsg("value '%s' in list cannot be a non-const expression", ctx.Expr(1).GetText())
		}

		if !IsArray(elementValue) {
			return merr.WrapErrParameterInvalidMsg("the right-hand side of 'in' must be a list, but got: %s", ctx.Expr(1).GetText())
		}
		array := elementValue.GetArrayVal().GetArray()
		values = make([]*planpb.GenericValue, len(array))
		for i, e := range array {
			castedValue, err := castValue(dataType, e)
			if err != nil {
				return merr.WrapErrParameterInvalidMsg("value '%s' in list cannot be casted to %s", e.String(), dataType.String())
			}
			values[i] = castedValue
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_TermExpr{
			TermExpr: &planpb.TermExpr{
				ColumnInfo:           columnInfo,
				Values:               values,
				TemplateVariableName: placeholder,
			},
		},
		IsTemplate: isTemplate,
	}
	if ctx.GetOp() != nil {
		expr = &planpb.Expr{
			Expr: &planpb.Expr_UnaryExpr{
				UnaryExpr: &planpb.UnaryExpr{
					Op:    planpb.UnaryExpr_Not,
					Child: expr,
				},
			},
			IsTemplate: isTemplate,
		}
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func isValidStructSubField(tokenText string) bool {
	return len(tokenText) >= 4 && tokenText[:2] == "$[" && tokenText[len(tokenText)-1] == ']'
}

// elementPredicateScope names the construct whose predicate is validated by
// validateElementLevelPredicate, so a rejection names what the user wrote.
type elementPredicateScope struct {
	// name is used in the generic rejections, e.g. "MATCH predicate".
	name string
	// rowLevel is the rejection of a field that is not an element of the
	// current struct.
	rowLevel string
	// rawColumn is the rejection of a bare element column used as a value.
	rawColumn string
}

var matchPredicateScope = elementPredicateScope{
	name:      "MATCH predicate",
	rowLevel:  "MATCH predicate can only use element-level fields",
	rawColumn: "raw element columns are not supported inside MATCH predicate",
}

func elementFilterPredicateScope(structName string) elementPredicateScope {
	return elementPredicateScope{
		name: "element_filter predicate",
		rowLevel: fmt.Sprintf("element_filter predicate can only use $[sub_field] of struct %[1]s; "+
			"row-level fields (top-level fields, %[1]s[i][sub_field], fields of another struct) must be filtered outside element_filter "+
			"and combined with AND, e.g. top_level_field > 5 && element_filter(%[1]s, $[sub_field] > 1)", structName),
		rawColumn: "raw element columns are not supported inside element_filter predicate",
	}
}

func validateElementPredicateColumn(columnInfo *planpb.ColumnInfo, scope elementPredicateScope) (bool, error) {
	if columnInfo == nil {
		return false, merr.WrapErrParameterInvalidMsg("%s column info is missing", scope.name)
	}
	if !columnInfo.GetIsElementLevel() {
		return false, merr.WrapErrParameterInvalidMsg("%s", scope.rowLevel)
	}
	return true, nil
}

// validateElementLevelPredicate checks that the predicate of MATCH_* or
// element_filter only uses expressions segcore evaluates per element of the
// current struct. It reports whether every leaf references an element-level
// field; constant leaves such as true make it false without an error.
func validateElementLevelPredicate(expr *planpb.Expr, scope elementPredicateScope) (bool, error) {
	if expr == nil {
		return false, merr.WrapErrParameterInvalidMsg("%s is missing", scope.name)
	}

	switch realExpr := expr.GetExpr().(type) {
	case *planpb.Expr_ColumnExpr:
		if !realExpr.ColumnExpr.GetInfo().GetIsElementLevel() {
			return false, merr.WrapErrParameterInvalidMsg("%s", scope.rowLevel)
		}
		return false, merr.WrapErrParameterInvalidMsg("%s", scope.rawColumn)
	case *planpb.Expr_TermExpr:
		return validateElementPredicateColumn(realExpr.TermExpr.GetColumnInfo(), scope)
	case *planpb.Expr_UnaryRangeExpr:
		return validateElementPredicateColumn(realExpr.UnaryRangeExpr.GetColumnInfo(), scope)
	case *planpb.Expr_BinaryRangeExpr:
		return validateElementPredicateColumn(realExpr.BinaryRangeExpr.GetColumnInfo(), scope)
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		return validateElementPredicateColumn(realExpr.BinaryArithOpEvalRangeExpr.GetColumnInfo(), scope)
	case *planpb.Expr_CompareExpr:
		return false, merr.WrapErrParameterInvalidMsg("column-to-column comparison is not supported inside %s", scope.name)
	case *planpb.Expr_JsonContainsExpr:
		return validateElementPredicateColumn(realExpr.JsonContainsExpr.GetColumnInfo(), scope)
	case *planpb.Expr_NullExpr:
		return validateElementPredicateColumn(realExpr.NullExpr.GetColumnInfo(), scope)
	case *planpb.Expr_ExistsExpr:
		return validateElementPredicateColumn(realExpr.ExistsExpr.GetInfo(), scope)
	case *planpb.Expr_GisfunctionFilterExpr:
		return validateElementPredicateColumn(realExpr.GisfunctionFilterExpr.GetColumnInfo(), scope)
	case *planpb.Expr_TimestamptzArithCompareExpr:
		return validateElementPredicateColumn(realExpr.TimestamptzArithCompareExpr.GetTimestamptzColumn(), scope)
	case *planpb.Expr_UnaryExpr:
		return validateElementLevelPredicate(realExpr.UnaryExpr.GetChild(), scope)
	case *planpb.Expr_BinaryExpr:
		leftElementLevel, err := validateElementLevelPredicate(realExpr.BinaryExpr.GetLeft(), scope)
		if err != nil {
			return false, err
		}
		rightElementLevel, err := validateElementLevelPredicate(realExpr.BinaryExpr.GetRight(), scope)
		if err != nil {
			return false, err
		}
		return leftElementLevel && rightElementLevel, nil
	case *planpb.Expr_BinaryArithExpr:
		leftElementLevel, err := validateElementLevelPredicate(realExpr.BinaryArithExpr.GetLeft(), scope)
		if err != nil {
			return false, err
		}
		rightElementLevel, err := validateElementLevelPredicate(realExpr.BinaryArithExpr.GetRight(), scope)
		if err != nil {
			return false, err
		}
		return leftElementLevel && rightElementLevel, nil
	case *planpb.Expr_CallExpr:
		return false, merr.WrapErrParameterInvalidMsg("function calls are not supported inside %s", scope.name)
	case *planpb.Expr_ValueExpr, *planpb.Expr_AlwaysTrueExpr:
		return false, nil
	case *planpb.Expr_ElementFilterExpr:
		return false, merr.WrapErrParameterInvalidMsg("element_filter is not supported inside %s", scope.name)
	case *planpb.Expr_MatchExpr:
		return false, merr.WrapErrParameterInvalidMsg("MATCH_* is not supported inside %s", scope.name)
	case *planpb.Expr_RandomSampleExpr:
		return false, merr.WrapErrParameterInvalidMsg("random sample is not supported inside %s", scope.name)
	default:
		return false, merr.WrapErrParameterInvalidMsg("unsupported %s expression", scope.name)
	}
}

func (v *ParserVisitor) getColumnInfoFromStructSubField(tokenText string) (*planpb.ColumnInfo, error) {
	if !isValidStructSubField(tokenText) {
		return nil, merr.WrapErrParameterInvalidMsg("invalid struct sub-field syntax: %s", tokenText)
	}
	// Remove "$[" prefix and "]" suffix
	fieldName := tokenText[2 : len(tokenText)-1]

	// Check if we're inside an ElementFilter context
	if v.currentStructArrayField == "" {
		return nil, merr.WrapErrParameterInvalidMsg("$[%s] syntax can only be used inside ElementFilter or MATCH_*", fieldName)
	}

	// Construct full field name for struct array field
	fullFieldName := typeutil.ConcatStructFieldName(v.currentStructArrayField, fieldName)
	// Get the struct array field info
	field, err := v.schema.GetFieldFromName(fullFieldName)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("array field not found: %s, error: %s", fullFieldName, err)
	}

	// In element-level context, data_type should be the element type
	elementType := field.GetElementType()

	return &planpb.ColumnInfo{
		FieldId:         field.FieldID,
		DataType:        elementType, // Use element type, not storage type
		IsPrimaryKey:    field.IsPrimaryKey,
		IsAutoID:        field.AutoID,
		IsPartitionKey:  field.IsPartitionKey,
		IsClusteringKey: field.IsClusteringKey,
		ElementType:     elementType,
		Nullable:        v.structSubFieldElementNullable(field),
		IsElementLevel:  true, // Mark as element-level access
	}, nil
}

// structSubFieldElementNullable reports whether an element-level ColumnInfo on
// the struct sub-field field must keep null semantics: one element of an
// element_nullable sub-field can be null, and a nullable struct marks its
// sub-fields nullable. The rewriter folds predicates to constants only on
// non-nullable columns, and segcore skips the validity data of a non-nullable
// column in IS NULL.
func (v *ParserVisitor) structSubFieldElementNullable(field *schemapb.FieldSchema) bool {
	nullable := field.GetNullable() || field.GetElementNullable()
	if structField := v.schema.GetStructArrayFieldFromName(v.currentStructArrayField); structField != nil {
		nullable = nullable || structField.GetNullable()
	}
	return nullable
}

func (v *ParserVisitor) getColumnInfoFromStructIndexField(identifier string) (*planpb.ColumnInfo, error) {
	// Parse "struct_arr[0][sub_field]" -> fieldName="struct_arr", index="0", subField="sub_field"
	parts := strings.SplitN(identifier, "[", 3)
	if len(parts) != 3 {
		return nil, merr.WrapErrParameterInvalidMsg("invalid struct index field identifier: %s", identifier)
	}

	fieldName := parts[0]
	index := strings.TrimSuffix(parts[1], "]")
	subField := strings.TrimSuffix(parts[2], "]")

	structFieldName := fieldName + "[" + subField + "]"
	field, err := v.schema.GetFieldFromName(structFieldName)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("struct field not found: %s, error: %s", structFieldName, err)
	}

	nullable := field.GetNullable()
	if structField := v.schema.GetStructArrayFieldFromName(fieldName); structField != nil {
		nullable = nullable || structField.GetNullable()
	}

	return &planpb.ColumnInfo{
		FieldId:     field.FieldID,
		DataType:    field.DataType,
		NestedPath:  []string{index},
		ElementType: field.GetElementType(),
		Nullable:    nullable,
	}, nil
}

// structIndexArrayLeafType returns the leaf type T when columnInfo is
// struct_array[i][sub] on an Array<T> struct sub-field (stored as
// Array<Array<T>>). That element is used as an Array<T> value.
func (v *ParserVisitor) structIndexArrayLeafType(columnInfo *planpb.ColumnInfo) (schemapb.DataType, bool, error) {
	if columnInfo == nil || columnInfo.GetIsElementLevel() ||
		!typeutil.IsArrayType(columnInfo.GetDataType()) || len(columnInfo.GetNestedPath()) != 1 {
		return schemapb.DataType_None, false, nil
	}
	field, err := v.schema.GetFieldFromID(columnInfo.GetFieldId())
	if err != nil {
		return schemapb.DataType_None, false, err
	}
	if !typeutil.IsStructSubField(field.GetName()) || !typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		return schemapb.DataType_None, false, nil
	}
	leafType, _, depth, err := typeutil.GetArrayLeaf(field.GetTypeSchema())
	if err != nil {
		return schemapb.DataType_None, false, err
	}
	if depth != 2 || !typeutil.IsPrimitiveType(leafType) {
		return schemapb.DataType_None, false, merr.WrapErrParameterInvalidMsg(
			"only an element of an Array<scalar> struct sub-field can be used as an array, got: %s", field.GetName())
	}
	return leafType, true, nil
}

func (v *ParserVisitor) getChildColumnInfo(identifier parser.IFieldNameContext, child, structSubField, structIndexField antlr.TerminalNode) (*planpb.ColumnInfo, error) {
	if identifier != nil {
		childExpr, err := v.translateIdentifier(identifier.GetText())
		if err != nil {
			return nil, err
		}
		return toColumnInfo(childExpr), nil
	}

	if structSubField != nil {
		return v.getColumnInfoFromStructSubField(structSubField.GetText())
	}

	if structIndexField != nil {
		return v.getColumnInfoFromStructIndexField(structIndexField.GetText())
	}

	return v.getColumnInfoFromJSONIdentifier(child.GetText())
}

func (v *ParserVisitor) getStructArrayParentColumnInfo(fieldName string) (*planpb.ColumnInfo, bool, error) {
	fieldName = decodeUnicode(fieldName)
	if _, err := v.schema.GetFieldFromName(fieldName); err == nil {
		return nil, false, nil
	}

	structField := v.schema.GetStructArrayFieldFromName(fieldName)
	if structField == nil {
		return nil, false, nil
	}
	subFields := structField.GetFields()
	if len(subFields) == 0 {
		return nil, true, merr.WrapErrParameterInvalidMsg(
			"struct array field %s has no sub-fields", fieldName)
	}

	subField := subFields[0]
	return &planpb.ColumnInfo{
		FieldId:     subField.GetFieldID(),
		DataType:    subField.GetDataType(),
		ElementType: subField.GetElementType(),
		Nullable:    structField.GetNullable() || subField.GetNullable(),
	}, true, nil
}

func (v *ParserVisitor) getNullExprColumnInfo(identifier parser.IFieldNameContext, child antlr.TerminalNode) (*planpb.ColumnInfo, error) {
	if identifier != nil {
		// try struct first
		if columnInfo, ok, err := v.getStructArrayParentColumnInfo(identifier.GetText()); ok || err != nil {
			return columnInfo, err
		}
	}
	return v.getChildColumnInfo(identifier, child, nil, nil)
}

// VisitCall parses the expr to call plan.
func (v *ParserVisitor) VisitCall(ctx *parser.CallContext) interface{} {
	functionName := strings.ToLower(ctx.Identifier().GetText())
	if functionName == "bloom_match" || functionName == "roaring_match" {
		return merr.WrapErrParameterInvalidMsg(
			"%s is not supported; use %s(field, {blob}) with optional type=bloom|roaring",
			functionName, MembershipMatchFunctionName)
	}
	if isMembershipFunctionName(functionName) {
		// membership_match is compiled on the proxy into a deferred CallExpr that
		// carries the client pre-built blob; FillExpressionValue materializes it
		// into the matching plan node.
		return v.visitMembershipCall(ctx, functionName)
	}
	numParams := len(ctx.AllExpr())
	funcParameters := make([]*planpb.Expr, 0, numParams)
	for _, param := range ctx.AllExpr() {
		paramExpr := param.Accept(v)
		if err := getError(paramExpr); err != nil {
			return err
		}
		funcParameters = append(funcParameters, getExpr(param.Accept(v)).expr)
	}
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_CallExpr{
				CallExpr: &planpb.CallExpr{
					FunctionName:       functionName,
					FunctionParameters: funcParameters,
				},
			},
		},
		dataType: schemapb.DataType_Bool,
	}
}

// VisitMembershipMatchWithOption handles the soft-keyword form
// membership_match(field, {blob}, type=bloom|roaring). Both the function and
// option names remain ordinary identifiers outside this call shape.
func (v *ParserVisitor) VisitMembershipMatchWithOption(ctx *parser.MembershipMatchWithOptionContext) interface{} {
	functionName := strings.ToLower(ctx.GetFunction().GetText())
	if functionName != MembershipMatchFunctionName {
		return merr.WrapErrParameterInvalidMsg("named membership option is only supported by %s", MembershipMatchFunctionName)
	}
	optionName := ctx.GetOption().GetText()
	if !strings.EqualFold(optionName, "type") {
		return merr.WrapErrParameterInvalidMsg("invalid option %q for %s, expected type", optionName, MembershipMatchFunctionName)
	}
	typeName := strings.ToLower(ctx.GetKind().GetText())
	if typeName != "bloom" && typeName != "roaring" {
		return merr.WrapErrParameterInvalidMsg("%s type must be bloom or roaring, got %q", MembershipMatchFunctionName, typeName)
	}

	var fieldText string
	var fieldInfo *planpb.ColumnInfo
	var err error
	field := ctx.GetField()
	fieldText = field.GetText()
	switch {
	case field.FieldName() != nil || field.Meta() != nil:
		var fieldExpr *ExprWithType
		fieldExpr, err = v.translateIdentifier(fieldText)
		if err == nil {
			fieldInfo = toColumnInfo(fieldExpr)
		}
	case field.JSONIdentifier() != nil:
		fieldInfo, err = v.getColumnInfoFromJSONIdentifier(fieldText)
	case field.StructFieldIdentifier() != nil:
		fieldInfo, err = v.getColumnInfoFromStructField(fieldText)
	case field.StructIndexFieldIdentifier() != nil:
		fieldInfo, err = v.getColumnInfoFromStructIndexField(fieldText)
	case field.StructSubFieldIdentifier() != nil:
		fieldInfo, err = v.getColumnInfoFromStructSubField(fieldText)
	}
	if err != nil {
		return err
	}
	if fieldInfo == nil {
		return merr.WrapErrParameterInvalidMsg("the first argument of %s must be a scalar field name, got: %s", MembershipMatchFunctionName, fieldText)
	}
	fieldExpr := &ExprWithType{expr: &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: fieldInfo}}}, dataType: fieldInfo.GetDataType(), nodeDependent: true}
	blob := ctx.Expr().Accept(v)
	if err := getError(blob); err != nil {
		return err
	}
	valueExpr := getValueExpr(blob)
	if valueExpr == nil || !isTemplateExpr(valueExpr) {
		return merr.WrapErrParameterInvalidMsg("the second argument of %s must be a {template} placeholder carrying a client pre-built membership filter blob", MembershipMatchFunctionName)
	}
	args := []*planpb.Expr{fieldExpr.expr, {Expr: &planpb.Expr_ValueExpr{ValueExpr: valueExpr}, IsTemplate: true}}
	args = append(args, &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: NewString(typeName)}}})
	return &ExprWithType{expr: &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: MembershipMatchFunctionName, FunctionParameters: args}}, IsTemplate: true}, dataType: schemapb.DataType_Bool}
}

// VisitRange translates expr to range plan.
func (v *ParserVisitor) VisitRange(ctx *parser.RangeContext) interface{} {
	columnInfo, err := v.getChildColumnInfo(
		ctx.FieldName(),
		ctx.JSONIdentifier(),
		ctx.StructSubFieldIdentifier(),
		ctx.StructIndexFieldIdentifier(),
	)
	if err != nil {
		return err
	}
	if columnInfo == nil {
		return merr.WrapErrParameterInvalidMsg("range operations are only supported on single fields now, got: %s", ctx.Expr(1).GetText())
	}
	if err := checkDirectComparisonBinaryField(columnInfo); err != nil {
		return err
	}

	lower := ctx.Expr(0).Accept(v)
	upper := ctx.Expr(1).Accept(v)
	if err := getError(lower); err != nil {
		return err
	}
	if err := getError(upper); err != nil {
		return err
	}

	lowerValueExpr, upperValueExpr := getValueExpr(lower), getValueExpr(upper)
	if lowerValueExpr == nil {
		return merr.WrapErrParameterInvalidMsg("lowerbound cannot be a non-const expression: %s", ctx.Expr(0).GetText())
	}
	if upperValueExpr == nil {
		return merr.WrapErrParameterInvalidMsg("upperbound cannot be a non-const expression: %s", ctx.Expr(1).GetText())
	}

	fieldDataType := columnInfo.GetDataType()
	if typeutil.IsArrayType(columnInfo.GetDataType()) {
		fieldDataType = columnInfo.GetElementType()
	}

	lowerValue := lowerValueExpr.GetValue()
	upperValue := upperValueExpr.GetValue()
	if !isTemplateExpr(lowerValueExpr) {
		if lowerValue, err = castRangeValue(fieldDataType, lowerValue); err != nil {
			return err
		}
	}
	if !isTemplateExpr(upperValueExpr) {
		if upperValue, err = castRangeValue(fieldDataType, upperValue); err != nil {
			return err
		}
	}
	lowerInclusive := ctx.GetOp1().GetTokenType() == parser.PlanParserLE
	upperInclusive := ctx.GetOp2().GetTokenType() == parser.PlanParserLE
	if !isTemplateExpr(lowerValueExpr) && !isTemplateExpr(upperValueExpr) {
		if err := validateBinaryRangeBounds(lowerValue, upperValue, lowerInclusive, upperInclusive); err != nil {
			return err
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_BinaryRangeExpr{
			BinaryRangeExpr: &planpb.BinaryRangeExpr{
				ColumnInfo:                columnInfo,
				LowerInclusive:            lowerInclusive,
				UpperInclusive:            upperInclusive,
				LowerValue:                lowerValue,
				UpperValue:                upperValue,
				LowerTemplateVariableName: lowerValueExpr.GetTemplateVariableName(),
				UpperTemplateVariableName: upperValueExpr.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(lowerValueExpr) || isTemplateExpr(upperValueExpr),
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

// VisitReverseRange parses the expression like "1 > a > 0".
func (v *ParserVisitor) VisitReverseRange(ctx *parser.ReverseRangeContext) interface{} {
	columnInfo, err := v.getChildColumnInfo(
		ctx.FieldName(),
		ctx.JSONIdentifier(),
		ctx.StructSubFieldIdentifier(),
		ctx.StructIndexFieldIdentifier(),
	)
	if err != nil {
		return err
	}
	if columnInfo == nil {
		return merr.WrapErrParameterInvalidMsg("range operations are only supported on single fields now, got: %s", ctx.Expr(1).GetText())
	}

	if err := checkDirectComparisonBinaryField(columnInfo); err != nil {
		return err
	}

	lower := ctx.Expr(1).Accept(v)
	upper := ctx.Expr(0).Accept(v)
	if err := getError(lower); err != nil {
		return err
	}
	if err := getError(upper); err != nil {
		return err
	}

	lowerValueExpr, upperValueExpr := getValueExpr(lower), getValueExpr(upper)
	if lowerValueExpr == nil {
		return merr.WrapErrParameterInvalidMsg("lowerbound cannot be a non-const expression: %s", ctx.Expr(0).GetText())
	}
	if upperValueExpr == nil {
		return merr.WrapErrParameterInvalidMsg("upperbound cannot be a non-const expression: %s", ctx.Expr(1).GetText())
	}

	fieldDataType := columnInfo.GetDataType()
	if typeutil.IsArrayType(columnInfo.GetDataType()) {
		fieldDataType = columnInfo.GetElementType()
	}

	lowerValue := lowerValueExpr.GetValue()
	upperValue := upperValueExpr.GetValue()
	if !isTemplateExpr(lowerValueExpr) {
		if lowerValue, err = castRangeValue(fieldDataType, lowerValue); err != nil {
			return err
		}
	}
	if !isTemplateExpr(upperValueExpr) {
		if upperValue, err = castRangeValue(fieldDataType, upperValue); err != nil {
			return err
		}
	}
	lowerInclusive := ctx.GetOp2().GetTokenType() == parser.PlanParserGE
	upperInclusive := ctx.GetOp1().GetTokenType() == parser.PlanParserGE
	if !isTemplateExpr(lowerValueExpr) && !isTemplateExpr(upperValueExpr) {
		if err := validateBinaryRangeBounds(lowerValue, upperValue, lowerInclusive, upperInclusive); err != nil {
			return err
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_BinaryRangeExpr{
			BinaryRangeExpr: &planpb.BinaryRangeExpr{
				ColumnInfo:                columnInfo,
				LowerInclusive:            lowerInclusive,
				UpperInclusive:            upperInclusive,
				LowerValue:                lowerValue,
				UpperValue:                upperValue,
				LowerTemplateVariableName: lowerValueExpr.GetTemplateVariableName(),
				UpperTemplateVariableName: upperValueExpr.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(lowerValueExpr) || isTemplateExpr(upperValueExpr),
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

// VisitUnary unpack the +expr to expr.
func (v *ParserVisitor) VisitUnary(ctx *parser.UnaryContext) interface{} {
	childCtx := ctx.Expr()
	notCount := 1
	if ctx.GetOp().GetTokenType() == parser.PlanParserNOT {
		// Parentheses do not interrupt a NOT chain. Visit its operand once,
		// then apply parity after the usual validation (even parity must not
		// make NOT NOT <non-boolean or restricted predicate> valid).
		for {
			if parens, ok := childCtx.(*parser.ParensContext); ok {
				childCtx = parens.Expr()
				continue
			}
			unary, ok := childCtx.(*parser.UnaryContext)
			if !ok || unary.GetOp().GetTokenType() != parser.PlanParserNOT {
				break
			}
			notCount++
			childCtx = unary.Expr()
		}
	}
	child := childCtx.Accept(v)
	if err := getError(child); err != nil {
		// Special case: handle -9223372036854775808
		// ANTLR parses -9223372036854775808 as Unary(SUB, Integer(9223372036854775808)).
		// The integer literal 9223372036854775808 exceeds int64 max, but when combined
		// with unary minus, it represents the valid int64 minimum value.
		if isInt64OverflowError(err) && ctx.GetOp().GetTokenType() == parser.PlanParserSUB {
			return &ExprWithType{
				dataType: schemapb.DataType_Int64,
				expr: &planpb.Expr{
					Expr: &planpb.Expr_ValueExpr{
						ValueExpr: &planpb.ValueExpr{
							Value: NewInt(math.MinInt64),
						},
					},
				},
				nodeDependent: true,
			}
		}
		return err
	}

	childValue := getGenericValue(child)
	if childValue != nil {
		switch ctx.GetOp().GetTokenType() {
		case parser.PlanParserADD:
			return child
		case parser.PlanParserSUB:
			return Negative(childValue)
		case parser.PlanParserNOT:
			n, err := Not(childValue)
			if err != nil {
				return err
			}
			if notCount%2 == 0 {
				return child
			}
			return n
		case parser.PlanParserBNOT:
			n, err := BitNot(childValue)
			if err != nil {
				return err
			}
			return n
		default:
			return merr.WrapErrParameterInvalidMsg("unexpected op: %s", ctx.GetOp().GetText())
		}
	}

	childExpr := getExpr(child)
	if childExpr == nil {
		return merr.WrapErrQueryPlanMsg("failed to parse unary expressions")
	}
	if isRandomSampleExpr(childExpr) {
		return merr.WrapErrQueryPlanMsg("random sample expression cannot be used in unary expression")
	}
	if isElementFilterExpr(childExpr) {
		return merr.WrapErrQueryPlanMsg("element filter expression cannot be used in unary expression")
	}

	if err := checkDirectComparisonBinaryField(toColumnInfo(childExpr)); err != nil {
		return err
	}
	switch ctx.GetOp().GetTokenType() {
	case parser.PlanParserADD:
		return childExpr
	case parser.PlanParserNOT:
		if !canBeExecuted(childExpr) {
			return merr.WrapErrParameterInvalidMsg("%s op can only be applied on boolean expression", unaryLogicalNameMap[parser.PlanParserNOT])
		}
		if notCount%2 == 0 {
			return childExpr
		}
		return &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_UnaryExpr{
					UnaryExpr: &planpb.UnaryExpr{
						Op:    unaryLogicalOpMap[parser.PlanParserNOT],
						Child: childExpr.expr,
					},
				},
				IsTemplate: childExpr.expr.GetIsTemplate(),
			},
			dataType: schemapb.DataType_Bool,
		}
	case parser.PlanParserBNOT:
		// Rewrite ~x into (x ^ -1): identical in two's complement, and it reuses
		// the BitXor execution path (scalar / JSON / array-element) with no new
		// executor support. Nested arithmetic (e.g. (~x) & 3) is unsupported,
		// consistent with the other bitwise / arithmetic operators.
		if childExpr.expr.GetIsTemplate() {
			return merr.WrapErrParameterInvalidMsg("bitnot cannot be applied on placeholder: %s", ctx.GetText())
		}
		minusOne := &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_ValueExpr{
					ValueExpr: &planpb.ValueExpr{Value: NewInt(-1)},
				},
			},
			dataType:      schemapb.DataType_Int64,
			nodeDependent: true,
		}
		if err := canArithmetic(childExpr.dataType, getArrayElementType(childExpr), minusOne.dataType, getArrayElementType(minusOne), false); err != nil {
			return merr.WrapErrParameterInvalidMsg("'bitnot' %s", err.Error())
		}
		if err := checkValidModArith(planpb.ArithOpType_BitXor, childExpr.dataType, getArrayElementType(childExpr), minusOne.dataType, getArrayElementType(minusOne),
			columnDisplayName(v.schema, childExpr), ""); err != nil {
			return err
		}
		dataType, err := calcDataType(childExpr, minusOne, false)
		if err != nil {
			return err
		}
		return &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_BinaryArithExpr{
					BinaryArithExpr: &planpb.BinaryArithExpr{
						Left:  childExpr.expr,
						Right: minusOne.expr,
						Op:    planpb.ArithOpType_BitXor,
					},
				},
			},
			dataType:      dataType,
			nodeDependent: true,
		}
	default:
		return merr.WrapErrParameterInvalidMsg("unexpected op: %s", ctx.GetOp().GetText())
	}
}

// Logical operands must produce predicate bitmaps. Keep deferred constants
// executable even if balancing moves them into a non-template subtree, while
// retaining the other operand for template validation.
func normalizeLogicalOperand(expr *planpb.Expr) *planpb.Expr {
	value := expr.GetValueExpr().GetValue()
	if !IsBool(value) {
		return expr
	}
	if value.GetBoolVal() {
		return alwaysTrueExpr()
	}
	return alwaysFalseExpr()
}

func newLogicalBinaryExpr(leftExpr, rightExpr *ExprWithType, op planpb.BinaryExpr_BinaryOp) *ExprWithType {
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Left:  normalizeLogicalOperand(leftExpr.expr),
					Right: normalizeLogicalOperand(rightExpr.expr),
					Op:    op,
				},
			},
			IsTemplate: leftExpr.expr.GetIsTemplate() || rightExpr.expr.GetIsTemplate(),
		},
		dataType: schemapb.DataType_Bool,
	}
}

// andExistingPredicate attaches an outer document predicate without losing
// conditions already captured by a terminal wrapper (for example via OR false),
// and propagates the combined predicate's template state to that wrapper.
// Keep wrapperTemplate as well: element_filter may have a templated body, and
// FillExpressionValue must visit both that body and the document predicate.
func andExistingPredicate(leftExpr *ExprWithType, existing *planpb.Expr, wrapperTemplate bool) (*planpb.Expr, bool) {
	predicate := leftExpr.expr
	if existing != nil {
		predicate = newLogicalBinaryExpr(leftExpr, &ExprWithType{
			expr:     existing,
			dataType: schemapb.DataType_Bool,
		}, planpb.BinaryExpr_LogicalAnd).expr
	}
	return predicate, wrapperTemplate || predicate.GetIsTemplate()
}

// balanceLogicalResult keeps logical chains shallow before template filling,
// including predicates captured by the terminal random_sample/element_filter.
// Nested logical expressions have already been balanced by their own visitors.
// Semantic folding must finish first to preserve validation and wrapper rules.
func balanceLogicalResult(result interface{}) interface{} {
	expr := getExpr(result)
	if expr == nil {
		return result
	}
	switch e := expr.expr.GetExpr().(type) {
	case *planpb.Expr_RandomSampleExpr:
		e.RandomSampleExpr.Predicate = rewriter.BalanceLogicalExpr(e.RandomSampleExpr.GetPredicate())
	case *planpb.Expr_ElementFilterExpr:
		e.ElementFilterExpr.Predicate = rewriter.BalanceLogicalExpr(e.ElementFilterExpr.GetPredicate())
	default:
		expr.expr = rewriter.BalanceLogicalExpr(expr.expr)
	}
	return result
}

// validateLogicalOperands owns the type and wrapper-placement rules for both
// whole chains and pairwise folds. Validate a whole chain before folding can
// discard operands, and recheck accumulated results with the same rules.
// Boolean literals do not move a terminal wrapper before another predicate.
func validateLogicalOperands(operands []interface{}, op planpb.BinaryExpr_BinaryOp) error {
	name := "or"
	if op == planpb.BinaryExpr_LogicalAnd {
		name = "and"
	}
	lastPredicate := -1
	predicateCount := 0
	for i, operand := range operands {
		if err := getError(operand); err != nil {
			return err
		}
		if value := getGenericValue(operand); value != nil {
			if !IsBool(value) {
				return merr.WrapErrQueryPlanMsg("'%s' can only be used between boolean expressions", name)
			}
			continue
		}
		expr := getExpr(operand)
		if expr == nil || !canBeExecuted(expr) {
			return merr.WrapErrQueryPlanMsg("'%s' can only be used between boolean expressions", name)
		}
		lastPredicate = i
		predicateCount++
	}
	for i, operand := range operands {
		if getGenericValue(operand) != nil {
			continue
		}
		expr := getExpr(operand)
		if isRandomSampleExpr(expr) {
			// Boolean literals may fold an OR back to the sampler (or true).
			// A real predicate beside it still makes an unsupported OR plan.
			if op == planpb.BinaryExpr_LogicalOr && predicateCount != 1 {
				return merr.WrapErrQueryPlanMsg("random sample expression cannot be used in logical or expression")
			}
			if i != lastPredicate {
				return merr.WrapErrQueryPlanMsg("random sample expression can only be the last expression in the logical and expression")
			}
		}
		if isElementFilterExpr(expr) {
			// Only boolean literals may accompany element_filter under OR:
			// they can fold away without mixing document and element scopes.
			// Validate here so ParseExprTemplate callers enforce the same rule.
			if op == planpb.BinaryExpr_LogicalOr && predicateCount != 1 {
				return merr.WrapErrQueryPlanMsg("element filter expression cannot be used in logical or expression with other predicates; combine document-level predicates with AND")
			}
			if i != lastPredicate {
				return merr.WrapErrQueryPlanMsg("element filter expression can only be the last expression in the logical %s expression", name)
			}
		}
	}
	return nil
}

// foldOrOperands folds an OR chain of two or more already-visited operands
// into a single expression, preserving the original pairwise short-circuit
// semantics. Operands are folded left-to-right in source order so combined
// literals (e.g. text_match merges) keep their original relative order.
func (v *ParserVisitor) foldOrOperands(operands []interface{}) interface{} {
	if err := validateLogicalOperands(operands, planpb.BinaryExpr_LogicalOr); err != nil {
		return err
	}
	if len(operands) == 1 {
		return operands[0]
	}

	cur := operands[0]
	for i := 1; i < len(operands); i++ {
		cur = v.foldOr2(cur, operands[i])
	}
	return balanceLogicalResult(cur)
}

// foldAndOperands folds visited operands left-to-right, keeping a terminal
// random_sample/element_filter last and preserving its document predicate.
func (v *ParserVisitor) foldAndOperands(operands []interface{}) interface{} {
	if err := validateLogicalOperands(operands, planpb.BinaryExpr_LogicalAnd); err != nil {
		return err
	}
	if len(operands) == 1 {
		return operands[0]
	}

	cur := operands[0]
	for i := 1; i < len(operands); i++ {
		cur = v.foldAnd2(cur, operands[i])
	}
	return balanceLogicalResult(cur)
}

// foldOr2 folds two operands after checking them with the shared logical rules.
func (v *ParserVisitor) foldOr2(left, right interface{}) interface{} {
	if err := validateLogicalOperands([]interface{}{left, right}, planpb.BinaryExpr_LogicalOr); err != nil {
		return err
	}

	leftValue, rightValue := getGenericValue(left), getGenericValue(right)
	if leftValue != nil && rightValue != nil {
		n, err := Or(leftValue, rightValue)
		if err != nil {
			return err
		}
		return n
	}

	// One side is a boolean literal, the other is an expression: short-circuit fold.
	// true or expr → AlwaysTrueExpr; false or expr → expr (and symmetric cases).
	if leftValue != nil || rightValue != nil {
		boolLiteral := leftValue
		otherExpr := getExpr(right)
		if boolLiteral == nil {
			boolLiteral = rightValue
			otherExpr = getExpr(left)
		}
		if boolLiteral.GetBoolVal() {
			if otherExpr.expr.GetIsTemplate() {
				return newLogicalBinaryExpr(getExpr(left), getExpr(right), planpb.BinaryExpr_LogicalOr)
			}
			// true or expr → always true
			return &ExprWithType{
				expr:     alwaysTrueExpr(),
				dataType: schemapb.DataType_Bool,
			}
		}
		// false or expr → expr
		return otherExpr
	}

	leftExpr, rightExpr := getExpr(left), getExpr(right)
	return newLogicalBinaryExpr(leftExpr, rightExpr, planpb.BinaryExpr_LogicalOr)
}

// collectLogicalOperands iteratively flattens a same-operator chain, including
// parentheses, without crossing mixed AND/OR boundaries. Reverse stack pushes
// preserve source order and avoid recursion through long logical chains.
func (v *ParserVisitor) collectLogicalOperands(ctx antlr.ParseTree, op planpb.BinaryExpr_BinaryOp) []interface{} {
	var operands []interface{}
	stack := []antlr.ParseTree{ctx}
	for len(stack) > 0 {
		node := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		var exprs []parser.IExprContext
		switch n := node.(type) {
		case *parser.LogicalOrContext:
			if op == planpb.BinaryExpr_LogicalOr {
				exprs = n.AllExpr()
			}
		case *parser.LogicalAndContext:
			if op == planpb.BinaryExpr_LogicalAnd {
				exprs = n.AllExpr()
			}
		case *parser.ParensContext:
			stack = append(stack, n.Expr())
			continue
		}
		if exprs != nil {
			for i := len(exprs) - 1; i >= 0; i-- {
				stack = append(stack, exprs[i])
			}
			continue
		}
		operands = append(operands, node.Accept(v))
	}
	return operands
}

// VisitLogicalOr applies logical OR to operands collected in source order.
func (v *ParserVisitor) VisitLogicalOr(ctx *parser.LogicalOrContext) interface{} {
	return v.foldOrOperands(v.collectLogicalOperands(ctx, planpb.BinaryExpr_LogicalOr))
}

// VisitLogicalAnd applies logical AND to operands collected in source order.
func (v *ParserVisitor) VisitLogicalAnd(ctx *parser.LogicalAndContext) interface{} {
	return v.foldAndOperands(v.collectLogicalOperands(ctx, planpb.BinaryExpr_LogicalAnd))
}

// foldAnd2 folds two operands after checking them with the shared logical rules.
func (v *ParserVisitor) foldAnd2(left, right interface{}) interface{} {
	if err := validateLogicalOperands([]interface{}{left, right}, planpb.BinaryExpr_LogicalAnd); err != nil {
		return err
	}

	leftValue, rightValue := getGenericValue(left), getGenericValue(right)
	if leftValue != nil && rightValue != nil {
		n, err := And(leftValue, rightValue)
		if err != nil {
			return err
		}
		return n
	}

	// One side is a boolean literal, the other is an expression: short-circuit fold.
	// false and expr → AlwaysFalseExpr; true and expr → expr (and symmetric cases).
	if leftValue != nil || rightValue != nil {
		boolLiteral := leftValue
		otherExpr := getExpr(right)
		if boolLiteral == nil {
			boolLiteral = rightValue
			otherExpr = getExpr(left)
		}
		if !boolLiteral.GetBoolVal() {
			if otherExpr.expr.GetIsTemplate() {
				return newLogicalBinaryExpr(getExpr(left), getExpr(right), planpb.BinaryExpr_LogicalAnd)
			}
			// false and expr → always false
			return &ExprWithType{
				expr:     alwaysFalseExpr(),
				dataType: schemapb.DataType_Bool,
			}
		}
		// true and expr → expr
		return otherExpr
	}

	leftExpr, rightExpr := getExpr(left), getExpr(right)
	if isRandomSampleExpr(rightExpr) {
		randomSampleExpr := rightExpr.expr.GetRandomSampleExpr()
		predicate, isTemplate := andExistingPredicate(leftExpr, randomSampleExpr.GetPredicate(), rightExpr.expr.GetIsTemplate())
		randomSampleExpr.Predicate = predicate
		return &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_RandomSampleExpr{
					RandomSampleExpr: randomSampleExpr,
				},
				IsTemplate: isTemplate,
			},
			dataType: schemapb.DataType_Bool,
		}
	}
	if isElementFilterExpr(rightExpr) {
		// Similar to RandomSampleExpr, extract doc-level predicate
		elementFilterExpr := rightExpr.expr.GetElementFilterExpr()
		predicate, isTemplate := andExistingPredicate(leftExpr, elementFilterExpr.GetPredicate(), rightExpr.expr.GetIsTemplate())
		elementFilterExpr.Predicate = predicate
		return &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_ElementFilterExpr{
					ElementFilterExpr: elementFilterExpr,
				},
				IsTemplate: isTemplate,
			},
			dataType: schemapb.DataType_Bool,
		}
	}

	return newLogicalBinaryExpr(leftExpr, rightExpr, planpb.BinaryExpr_LogicalAnd)
}

// visitBitwiseBinaryOp is the shared implementation for VisitBitAnd/VisitBitOr/VisitBitXor.
func (v *ParserVisitor) visitBitwiseBinaryOp(leftCtx, rightCtx parser.IExprContext, tokenType int, text string) interface{} {
	var err error
	left := leftCtx.Accept(v)
	if err = getError(left); err != nil {
		return err
	}

	right := rightCtx.Accept(v)
	if err = getError(right); err != nil {
		return err
	}

	leftValueExpr, rightValueExpr := getValueExpr(left), getValueExpr(right)
	if leftValueExpr != nil && rightValueExpr != nil {
		if isTemplateExpr(leftValueExpr) || isTemplateExpr(rightValueExpr) {
			return merr.WrapErrParameterInvalidMsg("placeholder was not supported between two constants with operator: %s", text)
		}
		leftValue, rightValue := getGenericValue(left), getGenericValue(right)
		switch tokenType {
		case parser.PlanParserBAND:
			n, err := BitAnd(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		case parser.PlanParserBOR:
			n, err := BitOr(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		case parser.PlanParserBXOR:
			n, err := BitXor(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		case parser.PlanParserSHL:
			n, err := ShiftLeft(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		case parser.PlanParserSHR:
			n, err := ShiftRight(leftValue, rightValue)
			if err != nil {
				return err
			}
			return n
		default:
			return merr.WrapErrParameterInvalidMsg("unexpected bitwise op: %s", text)
		}
	}

	leftExpr, rightExpr := getExpr(left), getExpr(right)
	reverse := leftValueExpr != nil

	if leftExpr == nil || rightExpr == nil {
		return merr.WrapErrParameterInvalidMsg("invalid bitwise expression, left: %s, op: %s, right: %s", leftCtx.GetText(), text, rightCtx.GetText())
	}

	if err = checkDirectComparisonBinaryField(toColumnInfo(leftExpr)); err != nil {
		return err
	}
	if err = checkDirectComparisonBinaryField(toColumnInfo(rightExpr)); err != nil {
		return err
	}

	var dataType schemapb.DataType
	if leftExpr.expr.GetIsTemplate() {
		dataType = rightExpr.dataType
	} else if rightExpr.expr.GetIsTemplate() {
		dataType = leftExpr.dataType
	} else {
		if err = canArithmetic(leftExpr.dataType, getArrayElementType(leftExpr), rightExpr.dataType, getArrayElementType(rightExpr), reverse); err != nil {
			return merr.WrapErrParameterInvalidMsg("'%s' %s", arithNameMap[tokenType], err.Error())
		}
		if err = checkValidModArith(arithExprMap[tokenType], leftExpr.dataType, getArrayElementType(leftExpr), rightExpr.dataType, getArrayElementType(rightExpr),
			columnDisplayName(v.schema, leftExpr), columnDisplayName(v.schema, rightExpr)); err != nil {
			return err
		}
		dataType, err = calcDataType(leftExpr, rightExpr, reverse)
		if err != nil {
			return err
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_BinaryArithExpr{
			BinaryArithExpr: &planpb.BinaryArithExpr{
				Left:  leftExpr.expr,
				Right: rightExpr.expr,
				Op:    arithExprMap[tokenType],
			},
		},
		IsTemplate: leftExpr.expr.GetIsTemplate() || rightExpr.expr.GetIsTemplate(),
	}
	return &ExprWithType{
		expr:          expr,
		dataType:      dataType,
		nodeDependent: true,
	}
}

// VisitBitXor translates bitwise XOR expression to arithmetic plan.
func (v *ParserVisitor) VisitBitXor(ctx *parser.BitXorContext) interface{} {
	return v.visitBitwiseBinaryOp(ctx.Expr(0), ctx.Expr(1), parser.PlanParserBXOR, ctx.GetText())
}

// VisitBitAnd translates bitwise AND expression to arithmetic plan.
func (v *ParserVisitor) VisitBitAnd(ctx *parser.BitAndContext) interface{} {
	return v.visitBitwiseBinaryOp(ctx.Expr(0), ctx.Expr(1), parser.PlanParserBAND, ctx.GetText())
}

// VisitPower parses power expression.
func (v *ParserVisitor) VisitPower(ctx *parser.PowerContext) interface{} {
	left := ctx.Expr(0).Accept(v)
	if err := getError(left); err != nil {
		return err
	}

	right := ctx.Expr(1).Accept(v)
	if err := getError(right); err != nil {
		return err
	}

	leftValue, rightValue := getGenericValue(left), getGenericValue(right)
	if leftValue != nil && rightValue != nil {
		return Power(leftValue, rightValue)
	}

	return merr.WrapErrParameterInvalidMsg("power can only apply on constants: %s", ctx.GetText())
}

// VisitShift translates a shift expression (<< / >>) to an arithmetic plan.
// Shifts share the binary bitwise machinery; the concrete operator is carried
// by ctx.GetOp() since both live under the same grammar rule.
func (v *ParserVisitor) VisitShift(ctx *parser.ShiftContext) interface{} {
	return v.visitBitwiseBinaryOp(ctx.Expr(0), ctx.Expr(1), ctx.GetOp().GetTokenType(), ctx.GetText())
}

// VisitBitOr translates bitwise OR expression to arithmetic plan.
func (v *ParserVisitor) VisitBitOr(ctx *parser.BitOrContext) interface{} {
	return v.visitBitwiseBinaryOp(ctx.Expr(0), ctx.Expr(1), parser.PlanParserBOR, ctx.GetText())
}

// getColumnInfoFromJSONIdentifier parse JSON field name and JSON nested path.
// input: user["name"]["first"],
// output: if user is JSON field name, and fieldID is 102
/*
&planpb.ColumnInfo{
	FieldId:    102,
	DataType:   JSON,
	NestedPath: []string{"name", "first"},
}, nil
*/
// if user is not JSON field name, and $SYS_META fieldID is 102:
/*
&planpb.ColumnInfo{
	FieldId:    102,
	DataType:   JSON,
	NestedPath: []string{"user", "name", "first"},
}, nil
*/
// input: user,
// output: if user is JSON field name, return error.
// if user is not JSON field name, and $SYS_META fieldID is 102:
/*
&planpb.ColumnInfo{
	FieldId:    102,
	DataType:   JSON,
	NestedPath: []string{"user"},
}, nil
*/
// More tests refer to plan_parser_v2_test.go::Test_JSONExpr
func (v *ParserVisitor) getColumnInfoFromJSONIdentifier(identifier string) (*planpb.ColumnInfo, error) {
	// Do NOT decodeUnicode the whole identifier up front: a raw-string key
	// (r"..." / R'...') is verbatim, so its \uXXXX must survive untouched. Decode
	// the field name and normal (non-raw) keys individually below instead.
	rawFieldName := strings.Split(identifier, "[")[0]
	fieldName := decodeUnicode(rawFieldName)
	// Reject a bare `null`/`NULL` base (e.g. `NULL["x"]`, `NULL[0]`) here too —
	// this lookup bypasses translateIdentifierWithText. Schema-aware like the
	// guard there: a legacy field literally named "null" resolves. See
	// errNullLiteral.
	if strings.EqualFold(fieldName, "null") {
		if _, err := v.schema.GetFieldFromName(fieldName); err != nil {
			return nil, errNullLiteral()
		}
	}
	nestedPath := make([]string, 0)
	field, err := v.schema.GetFieldFromNameDefaultJSON(fieldName)
	if err != nil {
		return nil, err
	}
	if field.GetDataType() != schemapb.DataType_JSON &&
		field.GetDataType() != schemapb.DataType_Array {
		errMsg := fmt.Sprintf("%s data type not supported accessed with []", field.GetDataType())
		return nil, merr.WrapErrParameterInvalidMsg("%s", errMsg)
	}
	if fieldName != field.Name {
		nestedPath = append(nestedPath, fieldName)
	}
	jsonKeyStr := identifier[len(rawFieldName):]
	ss := strings.Split(jsonKeyStr, "][")
	for i := 0; i < len(ss); i++ {
		path := strings.Trim(ss[i], "[]")
		if path == "" {
			return nil, merr.WrapErrParameterInvalidMsg("invalid identifier: %s", identifier)
		}
		// A raw-string key (r"..." / R'...'): drop the r/R prefix and take the
		// content verbatim — no decodeUnicode, so a literal \uXXXX in the key is
		// the key, not its decoded rune (issue #43864).
		isRaw := len(path) >= 2 && (path[0] == 'r' || path[0] == 'R') &&
			(path[1] == '"' || path[1] == '\'')
		if isRaw {
			path = path[1:]
		}
		if (strings.HasPrefix(path, "\"") && strings.HasSuffix(path, "\"")) ||
			(strings.HasPrefix(path, "'") && strings.HasSuffix(path, "'")) {
			path = path[1 : len(path)-1]
			if path == "" {
				return nil, merr.WrapErrParameterInvalidMsg("invalid identifier: %s", identifier)
			}
			if typeutil.IsArrayType(field.DataType) {
				return nil, merr.WrapErrQueryPlanMsg("can only access array field with integer index")
			}
			if !isRaw {
				// Normal keys keep the historical \uXXXX decoding behavior.
				path = decodeUnicode(path)
			}
		} else if _, err := strconv.ParseInt(path, 10, 64); err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("json key must be enclosed in double quotes or single quotes: \"%s\"", path)
		}
		nestedPath = append(nestedPath, path)
	}

	return &planpb.ColumnInfo{
		FieldId:     field.FieldID,
		DataType:    field.DataType,
		NestedPath:  nestedPath,
		ElementType: field.GetElementType(),
		Nullable:    field.GetNullable(),
	}, nil
}

func (v *ParserVisitor) VisitJSONIdentifier(ctx *parser.JSONIdentifierContext) interface{} {
	field, err := v.getColumnInfoFromJSONIdentifier(ctx.JSONIdentifier().GetText())
	if err != nil {
		return err
	}
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ColumnExpr{
				ColumnExpr: &planpb.ColumnExpr{
					Info: &planpb.ColumnInfo{
						FieldId:     field.GetFieldId(),
						DataType:    field.GetDataType(),
						NestedPath:  field.GetNestedPath(),
						ElementType: field.GetElementType(),
						Nullable:    field.GetNullable(),
					},
				},
			},
		},
		dataType:      field.GetDataType(),
		nodeDependent: true,
	}
}

// VisitStructField handles struct_array[sub_field] syntax for struct sub-field access.
func (v *ParserVisitor) getColumnInfoFromStructField(identifier string) (*planpb.ColumnInfo, error) {
	field, err := v.schema.GetFieldFromName(identifier)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("struct field not found: %s, error: %s", identifier, err)
	}
	return &planpb.ColumnInfo{
		FieldId:     field.FieldID,
		DataType:    field.DataType,
		ElementType: field.GetElementType(),
		Nullable:    field.GetNullable(),
	}, nil
}

func (v *ParserVisitor) VisitStructField(ctx *parser.StructFieldContext) interface{} {
	columnInfo, err := v.getColumnInfoFromStructField(ctx.StructFieldIdentifier().GetText())
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ColumnExpr{
				ColumnExpr: &planpb.ColumnExpr{
					Info: columnInfo,
				},
			},
		},
		dataType:      columnInfo.GetDataType(),
		nodeDependent: true,
	}
}

// VisitStructIndexField handles struct_arr[index][sub_field] syntax for accessing
// a specific element's sub-field in a struct array.
func (v *ParserVisitor) VisitStructIndexField(ctx *parser.StructIndexFieldContext) interface{} {
	identifier := ctx.StructIndexFieldIdentifier().GetText()
	columnInfo, err := v.getColumnInfoFromStructIndexField(identifier)
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ColumnExpr{
				ColumnExpr: &planpb.ColumnExpr{
					Info: columnInfo,
				},
			},
		},
		dataType:      columnInfo.GetDataType(),
		nodeDependent: true,
	}
}

func (v *ParserVisitor) VisitExists(ctx *parser.ExistsContext) interface{} {
	child := ctx.Expr().Accept(v)
	if err := getError(child); err != nil {
		return err
	}
	columnInfo := toColumnInfo(child.(*ExprWithType))
	if columnInfo == nil {
		return merr.WrapErrParameterInvalidMsg(
			"exists operations are only supported on single fields now, got: %s", ctx.Expr().GetText())
	}

	if columnInfo.GetDataType() != schemapb.DataType_JSON {
		return merr.WrapErrParameterInvalidMsg(
			"exists operations are only supportted on json field, got:%s", columnInfo.GetDataType())
	}

	if len(columnInfo.GetNestedPath()) == 0 {
		return merr.WrapErrParameterInvalidMsg(
			"exists operations are only supportted on json key")
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ExistsExpr{
				ExistsExpr: &planpb.ExistsExpr{
					Info: &planpb.ColumnInfo{
						FieldId:    columnInfo.GetFieldId(),
						DataType:   columnInfo.GetDataType(),
						NestedPath: columnInfo.GetNestedPath(),
					},
				},
			},
		},
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitArray(ctx *parser.ArrayContext) interface{} {
	allExpr := ctx.AllExpr()
	array := make([]*planpb.GenericValue, len(allExpr))
	dType := schemapb.DataType_None
	sameType := true
	for i := 0; i < len(allExpr); i++ {
		element := allExpr[i].Accept(v)
		if err := getError(element); err != nil {
			return err
		}
		elementValue := getGenericValue(element)
		if elementValue == nil {
			return merr.WrapErrParameterInvalidMsg("array element type must be generic value, but got: %s", allExpr[i].GetText())
		}
		array[i] = elementValue

		if dType == schemapb.DataType_None {
			dType = element.(*ExprWithType).dataType
		} else if dType != element.(*ExprWithType).dataType {
			sameType = false
		}
	}
	if !sameType {
		dType = schemapb.DataType_None
	}

	return &ExprWithType{
		dataType: schemapb.DataType_Array,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: &planpb.GenericValue{
						Val: &planpb.GenericValue_ArrayVal{
							ArrayVal: &planpb.Array{
								Array:       array,
								SameType:    sameType,
								ElementType: dType,
							},
						},
					},
				},
			},
		},
		nodeDependent: true,
	}
}

func (v *ParserVisitor) VisitEmptyArray(ctx *parser.EmptyArrayContext) interface{} {
	return &ExprWithType{
		dataType: schemapb.DataType_Array,
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value: &planpb.GenericValue{
						Val: &planpb.GenericValue_ArrayVal{
							ArrayVal: &planpb.Array{
								Array:       nil,
								SameType:    true,
								ElementType: schemapb.DataType_None,
							},
						},
					},
				},
			},
		},
		nodeDependent: true,
	}
}

// checkStructSubFieldNullExpr rejects IS NULL / IS NOT NULL on a struct
// sub-field (struct_array[sub] or struct_array[i][sub]).
func checkStructSubFieldNullExpr(structField, structIndexField antlr.TerminalNode) error {
	var identifier string
	switch {
	case structField != nil:
		identifier = structField.GetText()
	case structIndexField != nil:
		identifier = structIndexField.GetText()
	default:
		return nil
	}
	structName, _, _ := strings.Cut(identifier, "[")
	return merr.WrapErrParameterInvalidMsg(
		"IS NULL / IS NOT NULL is not supported on struct sub-field %s; it can only be applied to the struct array field %s",
		identifier, structName)
}

// visitElementNullExpr builds the element-level NullExpr for $[sub] IS NULL /
// IS NOT NULL inside MATCH_* or element_filter. It accepts scalar, vector and
// Array<T> sub-fields; outside an element context $[sub] is rejected.
func (v *ParserVisitor) visitElementNullExpr(structSubField antlr.TerminalNode, op planpb.NullExpr_NullOp) interface{} {
	column, err := v.getColumnInfoFromStructSubField(structSubField.GetText())
	if err != nil {
		return err
	}
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_NullExpr{
				NullExpr: &planpb.NullExpr{
					ColumnInfo: column,
					Op:         op,
				},
			},
		},
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitIsNotNull(ctx *parser.IsNotNullContext) interface{} {
	if err := checkStructSubFieldNullExpr(ctx.StructFieldIdentifier(), ctx.StructIndexFieldIdentifier()); err != nil {
		return err
	}
	if structSubField := ctx.StructSubFieldIdentifier(); structSubField != nil {
		return v.visitElementNullExpr(structSubField, planpb.NullExpr_IsNotNull)
	}
	column, err := v.getNullExprColumnInfo(ctx.FieldName(), ctx.JSONIdentifier())
	if err != nil {
		return err
	}

	if len(column.NestedPath) != 0 {
		if typeutil.IsArrayType(column.GetDataType()) {
			return merr.WrapErrParameterInvalidMsg("IsNull/IsNotNull operations are not supported on array element access, got: %s", ctx.GetText())
		}
		// convert json not null expr to exists expr, eg: json['a'] is not null -> exists json['a']
		expr := &planpb.Expr{
			Expr: &planpb.Expr_ExistsExpr{
				ExistsExpr: &planpb.ExistsExpr{
					Info: &planpb.ColumnInfo{
						FieldId:    column.FieldId,
						DataType:   column.DataType,
						NestedPath: column.NestedPath,
					},
				},
			},
		}

		return &ExprWithType{
			expr:     expr,
			dataType: schemapb.DataType_Bool,
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{
			NullExpr: &planpb.NullExpr{
				ColumnInfo: column,
				Op:         planpb.NullExpr_IsNotNull,
			},
		},
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitIsNull(ctx *parser.IsNullContext) interface{} {
	if err := checkStructSubFieldNullExpr(ctx.StructFieldIdentifier(), ctx.StructIndexFieldIdentifier()); err != nil {
		return err
	}
	if structSubField := ctx.StructSubFieldIdentifier(); structSubField != nil {
		return v.visitElementNullExpr(structSubField, planpb.NullExpr_IsNull)
	}
	column, err := v.getNullExprColumnInfo(ctx.FieldName(), ctx.JSONIdentifier())
	if err != nil {
		return err
	}

	if len(column.NestedPath) != 0 {
		if typeutil.IsArrayType(column.GetDataType()) {
			return merr.WrapErrParameterInvalidMsg("IsNull/IsNotNull operations are not supported on array element access, got: %s", ctx.GetText())
		}
		// convert json is null expr to not exists expr, eg: json['a'] is null -> not exists json['a']
		expr := &planpb.Expr{
			Expr: &planpb.Expr_ExistsExpr{
				ExistsExpr: &planpb.ExistsExpr{
					Info: &planpb.ColumnInfo{
						FieldId:    column.FieldId,
						DataType:   column.DataType,
						NestedPath: column.NestedPath,
					},
				},
			},
		}
		return &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_UnaryExpr{
					UnaryExpr: &planpb.UnaryExpr{
						Op:    unaryLogicalOpMap[parser.PlanParserNOT],
						Child: expr,
					},
				},
			},
			dataType: schemapb.DataType_Bool,
		}
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_NullExpr{
			NullExpr: &planpb.NullExpr{
				ColumnInfo: column,
				Op:         planpb.NullExpr_IsNull,
			},
		},
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) resolveContainsField(
	field *ExprWithType,
	funcName string,
	operand string,
) (*planpb.ColumnInfo, error) {
	columnInfo := toColumnInfo(field)
	if columnInfo == nil {
		return columnInfo, nil
	}
	if !columnInfo.GetIsElementLevel() {
		if !typeutil.IsArrayType(columnInfo.GetDataType()) {
			return columnInfo, nil
		}
		// struct_array[i][sub] on an Array<T> sub-field is one Array<T> value.
		leafType, ok, err := v.structIndexArrayLeafType(columnInfo)
		if err != nil {
			return nil, err
		}
		if ok {
			columnInfo.ElementType = leafType
			return columnInfo, nil
		}
		fieldSchema, err := v.schema.GetFieldFromID(columnInfo.GetFieldId())
		if err != nil {
			return nil, err
		}
		if typeutil.IsNestedArrayTypeSchema(fieldSchema.GetTypeSchema()) {
			if structName, subField, isSub := strings.Cut(fieldSchema.GetName(), "["); isSub && len(columnInfo.GetNestedPath()) == 0 {
				subField = strings.TrimSuffix(subField, "]")
				return nil, merr.WrapErrQueryPlanMsg(
					"%s is not supported on the whole nested array struct sub-field %s; rewrite it as MATCH_ANY(%s, %s($[%s], ...))",
					funcName, fieldSchema.GetName(), structName, funcName, subField)
			}
			return nil, merr.WrapErrQueryPlanMsg(
				"contains operation is not supported on nested array field: %s",
				fieldSchema.GetName())
		}
		if isScalarArrayElement(columnInfo) {
			return nil, errArrayFuncOnScalarArrayElement(funcName, operand)
		}
		return columnInfo, nil
	}

	// A recursive StructArray sub-field is stored as Array<Array<T>> across
	// rows, but $[sub_field] addresses one struct element and therefore has the
	// logical type Array<T> inside MATCH_*. Keep this reinterpretation local to
	// contains expressions so scalar comparison operators remain unsupported.
	fieldSchema, err := v.schema.GetFieldFromID(columnInfo.GetFieldId())
	if err != nil {
		return nil, err
	}
	typeSchema := fieldSchema.GetTypeSchema()
	if fieldSchema.GetDataType() != schemapb.DataType_Array || typeSchema == nil {
		return nil, merr.WrapErrQueryPlanMsg(
			"element-level contains requires an Array<scalar> struct sub-field, got: %s",
			fieldSchema.GetName())
	}
	elementSchema := typeSchema.GetArrayElement()
	if elementSchema == nil {
		return nil, merr.WrapErrQueryPlanMsg(
			"element-level contains requires an Array<scalar> struct sub-field, got: %s",
			fieldSchema.GetName())
	}

	logicalElement := elementSchema.GetArrayElement()
	if logicalElement == nil ||
		logicalElement.GetArrayElement() != nil ||
		!typeutil.IsPrimitiveType(logicalElement.GetLeafType()) {
		return nil, merr.WrapErrQueryPlanMsg(
			"element-level contains only supports Array<scalar> struct sub-fields, got: %s",
			fieldSchema.GetName())
	}

	columnInfo.DataType = schemapb.DataType_Array
	columnInfo.ElementType = logicalElement.GetLeafType()
	return columnInfo, nil
}

func (v *ParserVisitor) VisitJSONContains(ctx *parser.JSONContainsContext) interface{} {
	field := ctx.Expr(0).Accept(v)
	if err := getError(field); err != nil {
		return err
	}

	fieldExpr := field.(*ExprWithType)
	columnInfo, err := v.resolveContainsField(fieldExpr, ctx.GetStart().GetText(), ctx.Expr(0).GetText())
	if err != nil {
		return err
	}
	if columnInfo == nil ||
		(!typeutil.IsJSONType(columnInfo.GetDataType()) && !typeutil.IsArrayType(columnInfo.GetDataType())) {
		return merr.WrapErrParameterInvalidMsg(
			"contains operation are only supported on json or array fields now, got: %s", ctx.Expr(0).GetText())
	}

	element := ctx.Expr(1).Accept(v)
	if err := getError(element); err != nil {
		return err
	}
	elementExpr := getValueExpr(element)
	if elementExpr == nil {
		return merr.WrapErrParameterInvalidMsg(
			"contains operation are only supported explicitly specified element, got: %s", ctx.Expr(1).GetText())
	}
	var elements []*planpb.GenericValue

	if !isTemplateExpr(elementExpr) {
		elements = make([]*planpb.GenericValue, 1)
		elementValue := elementExpr.GetValue()
		if err := checkContainsElement(fieldExpr, planpb.JSONContainsExpr_Contains, elementValue); err != nil {
			return err
		}
		elements[0] = elementValue
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_JsonContainsExpr{
			JsonContainsExpr: &planpb.JSONContainsExpr{
				ColumnInfo:           columnInfo,
				Elements:             elements,
				Op:                   planpb.JSONContainsExpr_Contains,
				ElementsSameType:     true,
				TemplateVariableName: elementExpr.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(elementExpr),
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitJSONContainsAll(ctx *parser.JSONContainsAllContext) interface{} {
	field := ctx.Expr(0).Accept(v)
	if err := getError(field); err != nil {
		return err
	}

	fieldExpr := field.(*ExprWithType)
	columnInfo, err := v.resolveContainsField(fieldExpr, ctx.GetStart().GetText(), ctx.Expr(0).GetText())
	if err != nil {
		return err
	}
	if columnInfo == nil ||
		(!typeutil.IsJSONType(columnInfo.GetDataType()) && !typeutil.IsArrayType(columnInfo.GetDataType())) {
		return merr.WrapErrParameterInvalidMsg(
			"contains_all operation are only supported on json or array fields now, got: %s", ctx.Expr(0).GetText())
	}

	element := ctx.Expr(1).Accept(v)
	if err := getError(element); err != nil {
		return err
	}

	elementExpr := getValueExpr(element)
	if elementExpr == nil {
		return merr.WrapErrParameterInvalidMsg(
			"contains_all operation are only supported explicitly specified element, got: %s", ctx.Expr(1).GetText())
	}

	var elements []*planpb.GenericValue
	var sameType bool
	if !isTemplateExpr(elementExpr) {
		elementValue := elementExpr.GetValue()
		if err := checkContainsElement(fieldExpr, planpb.JSONContainsExpr_ContainsAll, elementValue); err != nil {
			return err
		}
		elements = elementValue.GetArrayVal().GetArray()
		sameType = elementValue.GetArrayVal().GetSameType()
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_JsonContainsExpr{
			JsonContainsExpr: &planpb.JSONContainsExpr{
				ColumnInfo:           columnInfo,
				Elements:             elements,
				Op:                   planpb.JSONContainsExpr_ContainsAll,
				ElementsSameType:     sameType,
				TemplateVariableName: elementExpr.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(elementExpr),
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitJSONContainsAny(ctx *parser.JSONContainsAnyContext) interface{} {
	field := ctx.Expr(0).Accept(v)
	if err := getError(field); err != nil {
		return err
	}

	fieldExpr := field.(*ExprWithType)
	columnInfo, err := v.resolveContainsField(fieldExpr, ctx.GetStart().GetText(), ctx.Expr(0).GetText())
	if err != nil {
		return err
	}
	if columnInfo == nil ||
		(!typeutil.IsJSONType(columnInfo.GetDataType()) && !typeutil.IsArrayType(columnInfo.GetDataType())) {
		return merr.WrapErrParameterInvalidMsg(
			"contains_any operation are only supported on json or array fields now, got: %s", ctx.Expr(0).GetText())
	}

	element := ctx.Expr(1).Accept(v)
	if err := getError(element); err != nil {
		return err
	}
	valueExpr := getValueExpr(element)

	if valueExpr == nil {
		return merr.WrapErrParameterInvalidMsg(
			"contains_any operation are only supported explicitly specified element, got: %s", ctx.Expr(1).GetText())
	}

	var elements []*planpb.GenericValue
	var sameType bool
	if !isTemplateExpr(valueExpr) {
		elementValue := valueExpr.GetValue()
		if err := checkContainsElement(fieldExpr, planpb.JSONContainsExpr_ContainsAny, elementValue); err != nil {
			return err
		}
		elements = elementValue.GetArrayVal().GetArray()
		sameType = elementValue.GetArrayVal().GetSameType()
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_JsonContainsExpr{
			JsonContainsExpr: &planpb.JSONContainsExpr{
				ColumnInfo:           columnInfo,
				Elements:             elements,
				Op:                   planpb.JSONContainsExpr_ContainsAny,
				ElementsSameType:     sameType,
				TemplateVariableName: valueExpr.GetTemplateVariableName(),
			},
		},
		IsTemplate: isTemplateExpr(valueExpr),
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitArrayLength(ctx *parser.ArrayLengthContext) interface{} {
	var columnInfo *planpb.ColumnInfo
	var err error
	if ctx.StructFieldIdentifier() != nil {
		// Handle struct_arr[sub_field] syntax: look up the full field name directly
		identifier := ctx.StructFieldIdentifier().GetText()
		field, fieldErr := v.schema.GetFieldFromName(identifier)
		if fieldErr != nil {
			return merr.WrapErrParameterInvalidMsg("struct field not found: %s, error: %s", identifier, fieldErr)
		}
		columnInfo = &planpb.ColumnInfo{
			FieldId:     field.FieldID,
			DataType:    field.DataType,
			ElementType: field.GetElementType(),
			Nullable:    field.GetNullable(),
		}
	} else if ctx.StructIndexFieldIdentifier() != nil {
		// struct_array[i][sub]: only an Array<T> element has a length.
		columnInfo, err = v.getColumnInfoFromStructIndexField(ctx.StructIndexFieldIdentifier().GetText())
		if err != nil {
			return err
		}
		leafType, ok, leafErr := v.structIndexArrayLeafType(columnInfo)
		if leafErr != nil {
			return leafErr
		}
		if !ok {
			return merr.WrapErrParameterInvalidMsg(
				"array_length on struct_array[index][sub_field] requires an Array<scalar> struct sub-field, got: %s", ctx.GetText())
		}
		columnInfo.ElementType = leafType
	} else {
		if ctx.FieldName() != nil {
			if parentColumnInfo, ok, parentErr := v.getStructArrayParentColumnInfo(ctx.FieldName().GetText()); ok || parentErr != nil {
				columnInfo = parentColumnInfo
				err = parentErr
			}
		}
		if columnInfo == nil && err == nil {
			columnInfo, err = v.getChildColumnInfo(
				ctx.FieldName(),
				ctx.JSONIdentifier(),
				ctx.StructSubFieldIdentifier(),
				nil,
			)
		}
		if err != nil {
			return err
		}
		if ctx.JSONIdentifier() != nil && isScalarArrayElement(columnInfo) {
			return errArrayFuncOnScalarArrayElement(ctx.GetStart().GetText(), ctx.JSONIdentifier().GetText())
		}
	}
	if columnInfo == nil ||
		(!typeutil.IsJSONType(columnInfo.GetDataType()) &&
			!typeutil.IsArrayType(columnInfo.GetDataType()) &&
			!typeutil.IsVectorArrayType(columnInfo.GetDataType())) {
		return merr.WrapErrParameterInvalidMsg(
			"array_length operation are only supported on json, array or array-of-vector fields now, got: %s", ctx.GetText())
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_BinaryArithExpr{
			BinaryArithExpr: &planpb.BinaryArithExpr{
				Left: &planpb.Expr{
					Expr: &planpb.Expr_ColumnExpr{
						ColumnExpr: &planpb.ColumnExpr{
							Info: columnInfo,
						},
					},
				},
				Right: nil,
				Op:    planpb.ArithOpType_ArrayLength,
			},
		},
	}
	return &ExprWithType{
		expr:          expr,
		dataType:      schemapb.DataType_Int64,
		nodeDependent: true,
	}
}

func (v *ParserVisitor) VisitTemplateVariable(ctx *parser.TemplateVariableContext) interface{} {
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ValueExpr{
				ValueExpr: &planpb.ValueExpr{
					Value:                nil,
					TemplateVariableName: ctx.FieldName().GetText(),
				},
			},
			IsTemplate: true,
		},
	}
}

func (v *ParserVisitor) VisitSpatialBinary(ctx *parser.SpatialBinaryContext) interface{} {
	childExpr, err := v.translateIdentifier(ctx.FieldName().GetText())
	if err != nil {
		return err
	}
	columnInfo := toColumnInfo(childExpr)
	if columnInfo == nil ||
		(!typeutil.IsGeometryType(columnInfo.GetDataType())) {
		return merr.WrapErrParameterInvalidMsg(
			"spatial operation are only supported on geometry fields now, got: %s", ctx.GetText())
	}
	wktString, placeholder, isTemplate, err := v.parseStringLiteralOrTemplate(ctx.Expr(), "WKT string")
	if err != nil {
		return err
	}
	if isTemplate {
		wktString = placeholder
	} else {
		if err := checkValidWKT(wktString); err != nil {
			return err
		}
	}

	// Map token type to GIS operation
	var op planpb.GISFunctionFilterExpr_GISOp
	switch ctx.GetOp().GetTokenType() {
	case parser.PlanParserSTEuqals:
		op = planpb.GISFunctionFilterExpr_Equals
	case parser.PlanParserSTTouches:
		op = planpb.GISFunctionFilterExpr_Touches
	case parser.PlanParserSTOverlaps:
		op = planpb.GISFunctionFilterExpr_Overlaps
	case parser.PlanParserSTCrosses:
		op = planpb.GISFunctionFilterExpr_Crosses
	case parser.PlanParserSTContains:
		op = planpb.GISFunctionFilterExpr_Contains
	case parser.PlanParserSTIntersects:
		op = planpb.GISFunctionFilterExpr_Intersects
	case parser.PlanParserSTWithin:
		op = planpb.GISFunctionFilterExpr_Within
	default:
		return merr.WrapErrParameterInvalidMsg("unhandled spatial operator: %s", ctx.GetOp().GetText())
	}

	expr := &planpb.Expr{
		Expr: &planpb.Expr_GisfunctionFilterExpr{
			GisfunctionFilterExpr: &planpb.GISFunctionFilterExpr{
				ColumnInfo: columnInfo,
				WktString:  wktString,
				Op:         op,
			},
		},
		IsTemplate: isTemplate,
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitSTIsValid(ctx *parser.STIsValidContext) interface{} {
	childExpr, err := v.translateIdentifier(ctx.FieldName().GetText())
	if err != nil {
		return err
	}
	columnInfo := toColumnInfo(childExpr)
	if columnInfo == nil ||
		(!typeutil.IsGeometryType(columnInfo.GetDataType())) {
		return merr.WrapErrParameterInvalidMsg(
			"STIsValid operation are only supported on geometry fields now, got: %s", ctx.GetText())
	}
	expr := &planpb.Expr{
		Expr: &planpb.Expr_GisfunctionFilterExpr{
			GisfunctionFilterExpr: &planpb.GISFunctionFilterExpr{
				ColumnInfo: columnInfo,
				Op:         planpb.GISFunctionFilterExpr_STIsValid,
			},
		},
	}
	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

func (v *ParserVisitor) VisitSTDWithin(ctx *parser.STDWithinContext) interface{} {
	// Process the geometry field identifier
	childExpr, err := v.translateIdentifier(ctx.FieldName().GetText())
	if err != nil {
		return err
	}
	columnInfo := toColumnInfo(childExpr)
	if columnInfo == nil ||
		(!typeutil.IsGeometryType(columnInfo.GetDataType())) {
		return merr.WrapErrParameterInvalidMsg(
			"ST_DWITHIN operation are only supported on geometry fields now, got: %s", ctx.GetText())
	}

	wktString, placeholder, isTemplate, err := v.parseStringLiteralOrTemplate(ctx.Expr(0), "WKT string")
	if err != nil {
		return err
	}
	if isTemplate {
		wktString = placeholder
	} else {
		if err = checkValidPoint(wktString); err != nil {
			return err
		}
	}

	// Process the distance expression (can be int or float)
	distanceExpr := ctx.Expr(1).Accept(v)
	if err := getError(distanceExpr); err != nil {
		return err
	}

	// Extract distance value - must be a constant expression
	distanceValueExpr := getValueExpr(distanceExpr)
	if distanceValueExpr == nil {
		return merr.WrapErrParameterInvalidMsg("distance parameter must be a constant numeric value, got: %s", ctx.Expr(1).GetText())
	}

	var distance float64
	genericValue := distanceValueExpr.GetValue()
	if genericValue == nil {
		return merr.WrapErrParameterInvalidMsg("invalid distance value: %s", ctx.Expr(1).GetText())
	}

	// Handle both integer and floating point values using type assertion
	switch val := genericValue.GetVal().(type) {
	case *planpb.GenericValue_Int64Val:
		distance = float64(val.Int64Val)
	case *planpb.GenericValue_FloatVal:
		distance = val.FloatVal
	default:
		return merr.WrapErrParameterInvalidMsg("distance parameter must be a numeric value (int or float), got: %s", ctx.Expr(1).GetText())
	}

	if distance < 0 {
		return merr.WrapErrParameterInvalidMsg("distance parameter must be non-negative, got: %f", distance)
	}

	// Create the GIS function expression using the bounding box
	expr := &planpb.Expr{
		Expr: &planpb.Expr_GisfunctionFilterExpr{
			GisfunctionFilterExpr: &planpb.GISFunctionFilterExpr{
				ColumnInfo: columnInfo,
				WktString:  wktString, // Use bounding box instead of original point
				Op:         planpb.GISFunctionFilterExpr_DWithin,
				Distance:   distance, // Keep distance for reference
			},
		},
		IsTemplate: isTemplate,
	}

	return &ExprWithType{
		expr:     expr,
		dataType: schemapb.DataType_Bool,
	}
}

// VisitTimestamptzCompareForward handles comparison expressions where the column
// is on the left side of the operator.
// Syntax example: column > '2025-01-01' [ + INTERVAL 'P1D' ]
//
// Optimization Logic:
//  1. Quick Path: If no INTERVAL is provided, it generates a UnaryRangeExpr
//     to enable index-based scan performance in Milvus.
//  2. Slow Path: If an INTERVAL exists, it generates a TimestamptzArithCompareExpr
//     for specialized arithmetic evaluation.
func (v *ParserVisitor) VisitTimestamptzCompareForward(ctx *parser.TimestamptzCompareForwardContext) interface{} {
	colExpr, err := v.translateIdentifier(ctx.FieldName().GetText())
	identifier := ctx.FieldName().GetText()
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("can not translate identifier: %s", identifier)
	}
	if colExpr.dataType != schemapb.DataType_Timestamptz {
		return merr.WrapErrParameterInvalidMsg("field '%s' is not a timestamptz datatype", identifier)
	}

	compareOp := cmpOpMap[ctx.GetOp2().GetTokenType()]
	rawCompareStr := ctx.GetCompare_string().GetText()
	unquotedCompareStr, err := convertEscapeSingle(rawCompareStr)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("can not convert compare string: %s", rawCompareStr)
	}
	timestamptzInt64, err := timestamptz.ValidateAndReturnUnixMicroTz(unquotedCompareStr, v.args.Timezone)
	if err != nil {
		return err
	}

	if ctx.GetOp1() == nil {
		return &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_UnaryRangeExpr{
					UnaryRangeExpr: &planpb.UnaryRangeExpr{
						ColumnInfo: toColumnInfo(colExpr),
						Op:         compareOp,
						Value:      &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: timestamptzInt64}},
					},
				},
			},
			dataType: schemapb.DataType_Bool,
		}
	}

	arithOp := arithExprMap[ctx.GetOp1().GetTokenType()]
	rawIntervalStr := ctx.GetInterval_string().GetText()
	unquotedIntervalStr, err := convertEscapeSingle(rawIntervalStr)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("can not convert interval string: %s", rawIntervalStr)
	}
	interval, err := parseISODuration(unquotedIntervalStr)
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_TimestamptzArithCompareExpr{
				TimestamptzArithCompareExpr: &planpb.TimestamptzArithCompareExpr{
					TimestamptzColumn: toColumnInfo(colExpr),
					ArithOp:           arithOp,
					Interval:          interval,
					CompareOp:         compareOp,
					CompareValue:      &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: timestamptzInt64}},
				},
			},
		},
		dataType: schemapb.DataType_Bool,
	}
}

// VisitTimestamptzCompareReverse handles comparison expressions where the column
// is on the right side of the operator.
// Syntax example: '2025-01-01' [ + INTERVAL 'P1D' ] > column
//
// Optimization and Normalization Logic:
//  1. Operator Reversal: The comparison operator is flipped (e.g., '>' to '<')
//     to normalize the expression into a column-centric format.
//  2. Quick Path: For simple comparisons without INTERVAL, it generates a
//     UnaryRangeExpr with the reversed operator to leverage indexing.
//  3. Slow Path: For complex expressions involving INTERVAL, it produces a
//     TimestamptzArithCompareExpr with the reversed operator.
func (v *ParserVisitor) VisitTimestamptzCompareReverse(ctx *parser.TimestamptzCompareReverseContext) interface{} {
	colExpr, err := v.translateIdentifier(ctx.FieldName().GetText())
	identifier := ctx.FieldName().GetText()
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("can not translate identifier: %s", identifier)
	}
	if colExpr.dataType != schemapb.DataType_Timestamptz {
		return merr.WrapErrParameterInvalidMsg("field '%s' is not a timestamptz datatype", identifier)
	}

	rawCompareStr := ctx.GetCompare_string().GetText()
	unquotedCompareStr, err := convertEscapeSingle(rawCompareStr)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("can not convert compare string: %s", rawCompareStr)
	}

	originalCompareOp := cmpOpMap[ctx.GetOp2().GetTokenType()]
	compareOp := reverseCompareOp(originalCompareOp)
	if compareOp == planpb.OpType_Invalid && originalCompareOp != planpb.OpType_Invalid {
		return merr.WrapErrParameterInvalidMsg("unsupported comparison operator for reverse Timestamptz: %s", ctx.GetOp2().GetText())
	}

	timestamptzInt64, err := timestamptz.ValidateAndReturnUnixMicroTz(unquotedCompareStr, v.args.Timezone)
	if err != nil {
		return err
	}

	// Quick Path: No arithmetic operation. Use UnaryRangeExpr for index optimization.
	if ctx.GetOp1() == nil {
		return &ExprWithType{
			expr: &planpb.Expr{
				Expr: &planpb.Expr_UnaryRangeExpr{
					UnaryRangeExpr: &planpb.UnaryRangeExpr{
						ColumnInfo: toColumnInfo(colExpr),
						Op:         compareOp,
						Value:      &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: timestamptzInt64}},
					},
				},
			},
			dataType: schemapb.DataType_Bool,
		}
	}

	// Slow Path: Handle arithmetic with TimestamptzArithCompareExpr.
	arithOp := arithExprMap[ctx.GetOp1().GetTokenType()]
	rawIntervalStr := ctx.GetInterval_string().GetText()
	unquotedIntervalStr, err := convertEscapeSingle(rawIntervalStr)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("can not convert interval string: %s", rawIntervalStr)
	}
	interval, err := parseISODuration(unquotedIntervalStr)
	if err != nil {
		return err
	}

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_TimestamptzArithCompareExpr{
				TimestamptzArithCompareExpr: &planpb.TimestamptzArithCompareExpr{
					TimestamptzColumn: toColumnInfo(colExpr),
					ArithOp:           arithOp,
					Interval:          interval,
					CompareOp:         compareOp,
					CompareValue: &planpb.GenericValue{
						Val: &planpb.GenericValue_Int64Val{Int64Val: timestamptzInt64},
					},
				},
			},
		},
		dataType: schemapb.DataType_Bool,
	}
}

func reverseCompareOp(op planpb.OpType) planpb.OpType {
	switch op {
	case planpb.OpType_LessThan:
		return planpb.OpType_GreaterThan
	case planpb.OpType_LessEqual:
		return planpb.OpType_GreaterEqual
	case planpb.OpType_GreaterThan:
		return planpb.OpType_LessThan
	case planpb.OpType_GreaterEqual:
		return planpb.OpType_LessEqual
	case planpb.OpType_Equal:
		return planpb.OpType_Equal
	case planpb.OpType_NotEqual:
		return planpb.OpType_NotEqual
	default:
		return planpb.OpType_Invalid
	}
}

func validateAndExtractMinShouldMatch(minShouldMatchExpr interface{}) ([]*planpb.GenericValue, error) {
	if minShouldMatchValue, ok := minShouldMatchExpr.(*ExprWithType); ok {
		valueExpr := getValueExpr(minShouldMatchValue)
		if valueExpr == nil || valueExpr.GetValue() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("minimum_should_match should be a const integer expression")
		}
		minShouldMatch := valueExpr.GetValue().GetInt64Val()
		if minShouldMatch < 1 {
			return nil, merr.WrapErrParameterInvalidMsg("minimum_should_match should be >= 1, got %d", minShouldMatch)
		}
		if minShouldMatch > 1000 {
			return nil, merr.WrapErrParameterInvalidMsg("minimum_should_match should be <= 1000, got %d", minShouldMatch)
		}
		return []*planpb.GenericValue{NewInt(minShouldMatch)}, nil
	}
	return nil, nil
}

// VisitElementFilter handles ElementFilter(structArrayField, elementExpr) syntax.
func (v *ParserVisitor) VisitElementFilter(ctx *parser.ElementFilterContext) interface{} {
	// Check for nested ElementFilter - not allowed
	if v.currentStructArrayField != "" {
		return merr.WrapErrParameterInvalidMsg("nested ElementFilter is not supported, already inside ElementFilter for field: %s", v.currentStructArrayField)
	}

	// Get struct array field name (first parameter)
	arrayFieldName := ctx.FieldName().GetText()

	// Set current context for element expression parsing
	v.currentStructArrayField = arrayFieldName
	defer func() { v.currentStructArrayField = "" }()

	elementExpr := ctx.Expr().Accept(v)
	if err := getError(elementExpr); err != nil {
		return merr.WrapErrParameterInvalidMsg("cannot parse element expression: %s, error: %s", ctx.Expr().GetText(), err)
	}

	exprWithType := getExpr(elementExpr)
	if exprWithType == nil {
		return merr.WrapErrParameterInvalidMsg("invalid element expression: %s", ctx.Expr().GetText())
	}

	// No membership filter may appear inside an element_filter element
	// expression, regardless of kind: element_filter evaluates the sub-expression
	// per ELEMENT, feeding global element IDs where the membership executors
	// expect scalar-field row offsets — which would read the wrong row, go out
	// of bounds, or assert. Approximate kinds would additionally break MATCH_*
	// style upper bounds; exactness (roaring) does not fix the offset mismatch.
	// The legal doc-level combination membership(field, {bf}) && element_filter(...)
	// is unaffected: that call is a sibling of element_filter, not inside its
	// element expression. Mirrors the guard in parseMatchExpr.
	if hasMembershipFilterExpr(exprWithType.expr) {
		return merr.WrapErrParameterInvalidMsg(
			"membership_match filters are not supported inside element_filter element expressions")
	}

	// segcore evaluates the element expression on batches of struct elements
	// and combines the result as an element bitmap. A non-boolean expression
	// fails the segcore type check, and a row-level field there is read with
	// element offsets, so both are rejected here with the rules of MATCH_*.
	// The check runs before template values are filled; filling replaces values
	// only and cannot change which columns or node kinds the expression uses.
	if column := exprWithType.expr.GetColumnExpr(); column != nil && column.GetInfo().GetIsElementLevel() &&
		typeutil.IsBoolType(exprWithType.dataType) {
		return merr.WrapErrParameterInvalidMsg(
			"element_filter predicate %s is a bare Bool sub-field; write it as a comparison, e.g. %s == true",
			ctx.Expr().GetText(), ctx.Expr().GetText())
	}
	if column := exprWithType.expr.GetColumnExpr(); (column == nil || column.GetInfo().GetIsElementLevel()) &&
		!canBeExecuted(exprWithType) {
		return merr.WrapErrParameterInvalidMsg(
			"element_filter predicate must be a boolean expression, got %s of type %s",
			ctx.Expr().GetText(), exprWithType.dataType.String())
	}
	if _, err := validateElementLevelPredicate(exprWithType.expr, elementFilterPredicateScope(arrayFieldName)); err != nil {
		return err
	}

	// Build ElementFilterExpr proto
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ElementFilterExpr{
				ElementFilterExpr: &planpb.ElementFilterExpr{
					ElementExpr: exprWithType.expr,
					StructName:  arrayFieldName,
				},
			},
			IsTemplate: exprWithType.expr.GetIsTemplate(),
		},
		dataType: schemapb.DataType_Bool,
	}
}

// VisitStructSubField handles $[fieldName] syntax within ElementFilter.
func (v *ParserVisitor) VisitStructSubField(ctx *parser.StructSubFieldContext) interface{} {
	// Extract the field name from $[fieldName]
	tokenText := ctx.StructSubFieldIdentifier().GetText()
	if !isValidStructSubField(tokenText) {
		return merr.WrapErrParameterInvalidMsg("invalid struct sub-field syntax: %s", tokenText)
	}
	// Remove "$[" prefix and "]" suffix
	fieldName := tokenText[2 : len(tokenText)-1]

	// Check if we're inside an ElementFilter or MATCH_* context
	if v.currentStructArrayField == "" {
		return merr.WrapErrParameterInvalidMsg("$[%s] syntax can only be used inside ElementFilter or MATCH_*", fieldName)
	}

	// Construct full field name for struct array field
	fullFieldName := typeutil.ConcatStructFieldName(v.currentStructArrayField, fieldName)
	// Get the struct array field info
	field, err := v.schema.GetFieldFromName(fullFieldName)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("array field not found: %s, error: %s", fullFieldName, err)
	}

	// In element-level context, use Array as storage type, element type for operations
	elementType := field.GetElementType()

	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_ColumnExpr{
				ColumnExpr: &planpb.ColumnExpr{
					Info: &planpb.ColumnInfo{
						FieldId:         field.FieldID,
						DataType:        schemapb.DataType_Array, // Storage type is Array
						IsPrimaryKey:    field.IsPrimaryKey,
						IsAutoID:        field.AutoID,
						IsPartitionKey:  field.IsPartitionKey,
						IsClusteringKey: field.IsClusteringKey,
						ElementType:     elementType, // Element type for operations
						Nullable:        v.structSubFieldElementNullable(field),
						IsElementLevel:  true, // Mark as element-level access
					},
				},
			},
		},
		dataType:      elementType, // Expression evaluates to element type
		nodeDependent: true,
	}
}

// parseMatchExpr is a helper function for parsing match expressions
// matchType: the type of match operation (MatchAll, MatchAny, MatchLeast, MatchMost)
// count: for MatchLeast/MatchMost, the count parameter (N); for MatchAll/MatchAny, this is ignored (0)
func (v *ParserVisitor) parseMatchExpr(structArrayFieldName string, exprCtx parser.IExprContext, matchType planpb.MatchType, count int64, funcName string) interface{} {
	// Check for nested match expression - not allowed
	if v.currentStructArrayField != "" {
		return merr.WrapErrParameterInvalidMsg("nested %s is not supported, already inside match expression for field: %s", funcName, v.currentStructArrayField)
	}

	// Set current context for element expression parsing
	v.currentStructArrayField = structArrayFieldName
	defer func() { v.currentStructArrayField = "" }()

	// Parse the predicate expression
	predicate := exprCtx.Accept(v)
	if err := getError(predicate); err != nil {
		return merr.WrapErrParameterInvalidMsg("cannot parse predicate expression: %s, error: %s", exprCtx.GetText(), err)
	}

	predicateExpr := getExpr(predicate)
	if predicateExpr == nil {
		return merr.WrapErrParameterInvalidMsg("invalid predicate expression in %s: %s", funcName, exprCtx.GetText())
	}
	isElementLevel, err := validateElementLevelPredicate(predicateExpr.expr, matchPredicateScope)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid predicate expression in %s: %s", funcName, err)
	}
	if !isElementLevel {
		return merr.WrapErrParameterInvalidMsg("predicate expression in %s must use element-level fields", funcName)
	}

	// No membership filter may appear inside a MATCH_* element predicate.
	// bloom_match's one-sided error (false positives) is only safe for monotonic
	// aggregations; MATCH_MOST / MATCH_EXACT bound the hit count from above, so
	// a false positive would wrongly drop a true row (row-level false
	// negative), breaking the never-miss-a-member guarantee. roaring_match is
	// exact, but its executor is row-offset based while every MATCH_*
	// predicate field is element-level, so it is rejected for the same reason
	// element_filter rejects it. Reject rather than ship a per-kind,
	// per-MatchType error-semantics matrix.
	if hasMembershipFilterExpr(predicateExpr.expr) {
		return merr.WrapErrParameterInvalidMsg(
			"membership_match filters are not supported inside %s element predicates", funcName)
	}

	// Build MatchExpr proto
	return &ExprWithType{
		expr: &planpb.Expr{
			Expr: &planpb.Expr_MatchExpr{
				MatchExpr: &planpb.MatchExpr{
					StructName: structArrayFieldName,
					Predicate:  predicateExpr.expr,
					MatchType:  matchType,
					Count:      count,
				},
			},
			IsTemplate: predicateExpr.expr.GetIsTemplate(),
		},
		dataType: schemapb.DataType_Bool,
	}
}

// VisitMatchSimple handles MATCH_ALL and MATCH_ANY expressions
// Syntax: MATCH_ALL/MATCH_ANY(structArrayField, $[intField] == 1 && $[strField] == "aaa")
func (v *ParserVisitor) VisitMatchSimple(ctx *parser.MatchSimpleContext) interface{} {
	structArrayFieldName := ctx.FieldName().GetText()
	var matchType planpb.MatchType
	var opName string
	switch ctx.GetOp().GetTokenType() {
	case parser.PlanParserMATCH_ALL:
		matchType = planpb.MatchType_MatchAll
		opName = "MATCH_ALL"
	case parser.PlanParserMATCH_ANY:
		matchType = planpb.MatchType_MatchAny
		opName = "MATCH_ANY"
	default:
		return merr.WrapErrParameterInvalidMsg("unhandled match operator: %s", ctx.GetOp().GetText())
	}
	return v.parseMatchExpr(structArrayFieldName, ctx.Expr(), matchType, 0, opName)
}

// VisitMatchThreshold handles MATCH_LEAST, MATCH_MOST, and MATCH_EXACT expressions
// Syntax: MATCH_LEAST/MATCH_MOST/MATCH_EXACT(structArrayField, $[intField] == 1, threshold=N)
func (v *ParserVisitor) VisitMatchThreshold(ctx *parser.MatchThresholdContext) interface{} {
	structArrayFieldName := ctx.FieldName().GetText()

	countStr := ctx.IntegerConstant().GetText()
	count, err := strconv.ParseInt(countStr, 10, 64)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid count: %s", countStr)
	}

	var matchType planpb.MatchType
	var opName string
	switch ctx.GetOp().GetTokenType() {
	case parser.PlanParserMATCH_LEAST:
		matchType = planpb.MatchType_MatchLeast
		opName = "MATCH_LEAST"
		if count <= 0 {
			return merr.WrapErrParameterInvalidMsg("count in MATCH_LEAST must be positive, got: %d", count)
		}
	case parser.PlanParserMATCH_MOST:
		matchType = planpb.MatchType_MatchMost
		opName = "MATCH_MOST"
		if count < 0 {
			return merr.WrapErrParameterInvalidMsg("count in MATCH_MOST cannot be negative, got: %d", count)
		}
	case parser.PlanParserMATCH_EXACT:
		matchType = planpb.MatchType_MatchExact
		opName = "MATCH_EXACT"
		if count < 0 {
			return merr.WrapErrParameterInvalidMsg("count in MATCH_EXACT cannot be negative, got: %d", count)
		}
	default:
		return merr.WrapErrParameterInvalidMsg("unhandled match threshold operator: %s", ctx.GetOp().GetText())
	}

	return v.parseMatchExpr(structArrayFieldName, ctx.Expr(), matchType, count, opName)
}
