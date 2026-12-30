package expressions

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Chooses inline comparison carriers without changing semantic operand order.
func (e *CallExpression) exportComparison(operator functionutils.OperatorType) (*planpb.Expr, error) {
	assertions.True(len(e.arguments) == 2, "expected two comparison operands")
	left, right := e.arguments[0], e.arguments[1]
	typ := left.Type()
	if assertions.Enabled {
		assertions.True(typ.EqualIgnoringOuterNullability(right.Type()) || functions.IsUnionNumericComparison(operator, typ, right.Type()), "expected compatible comparison domains")
		assertions.True(e.typ.Equal(semantics.BoolType.WithNullability(left.Type().Nullable() || right.Type().Nullable())), "expected native comparison result Type")
	}
	switch typ.Kind() {
	case semantics.UnionKind:
		if !functions.IsUnionNumericComparison(operator, typ, right.Type()) {
			return nil, unsupportedCall("unsupported union comparison")
		}
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz, schemapb.DataType_Float, schemapb.DataType_Double:
	case schemapb.DataType_Bool:
		if operator != functionutils.Equal && operator != functionutils.NotEqual {
			return nil, unsupportedCall("ordered Bool comparison is unsupported")
		}
	case schemapb.DataType_VarChar:
	default:
		return nil, unsupportedCall("comparison domain has no native mapping")
	}
	left, right, operator = normalizeComparisonOperands(left, right, operator)
	op := map[functionutils.OperatorType]planpb.OpType{
		functionutils.Equal: planpb.OpType_Equal, functionutils.NotEqual: planpb.OpType_NotEqual,
		functionutils.LessThan: planpb.OpType_LessThan, functionutils.LessThanOrEqual: planpb.OpType_LessEqual,
		functionutils.GreaterThan: planpb.OpType_GreaterThan, functionutils.GreaterThanOrEqual: planpb.OpType_GreaterEqual,
	}[operator]
	switch operand := left.(type) {
	case *CallExpression:
		literal, ok := right.(*LiteralExpression)
		if !ok {
			return nil, unsupportedCall("computed comparison requires a literal")
		}
		return operand.exportArithmeticComparison(op, literal)
	case *ReferenceExpression:
		switch other := right.(type) {
		case *ReferenceExpression:
			return exportReferenceComparison(operand, other, op)
		case *LiteralExpression:
			return exportReferenceLiteralComparison(operand, other, operator, op)
		default:
			return nil, unsupportedCall("comparison operand has no supported native shape")
		}
	default:
		return nil, unsupportedCall("comparison requires a plain reference")
	}
}

// Moves a left literal to the right and reverses the operator without changing the source operands.
func normalizeComparisonOperands(left, right Expression, operator functionutils.OperatorType) (Expression, Expression, functionutils.OperatorType) {
	if _, ok := left.(*LiteralExpression); !ok {
		return left, right, operator
	}
	switch operator {
	case functionutils.LessThan:
		operator = functionutils.GreaterThan
	case functionutils.LessThanOrEqual:
		operator = functionutils.GreaterThanOrEqual
	case functionutils.GreaterThan:
		operator = functionutils.LessThan
	case functionutils.GreaterThanOrEqual:
		operator = functionutils.LessThanOrEqual
	}
	return right, left, operator
}

// Encodes comparisons between two plain scalar columns.
func exportReferenceComparison(left, right *ReferenceExpression, op planpb.OpType) (*planpb.Expr, error) {
	for _, reference := range []*ReferenceExpression{left, right} {
		column := reference.GetExpr().GetColumnExpr().Info
		if len(column.NestedPath) != 0 || column.IsElementLevel {
			return nil, unsupportedCall("path and element-level comparisons are unsupported")
		}
		if reference.Type().IsUnion() {
			return nil, unsupportedCall("union comparison requires a JSON path")
		}
	}
	return &planpb.Expr{Expr: &planpb.Expr_CompareExpr{CompareExpr: &planpb.CompareExpr{LeftColumnInfo: left.ColumnInfo(), RightColumnInfo: right.ColumnInfo(), Op: op}}}, nil
}

// Encodes a literal bound on a scalar column or a supported contextual JSON path.
func exportReferenceLiteralComparison(reference *ReferenceExpression, literal *LiteralExpression, operator functionutils.OperatorType, op planpb.OpType) (*planpb.Expr, error) {
	column := reference.GetExpr().GetColumnExpr().Info
	jsonPath := column.DataType == schemapb.DataType_JSON && len(column.NestedPath) != 0 && !column.IsElementLevel
	if column.IsElementLevel && !reference.isScopedScalarElement() || (len(column.NestedPath) != 0 && !jsonPath && !reference.isIndexedArrayElement()) {
		return nil, unsupportedCall("path and element-level comparisons are unsupported")
	}
	if jsonPath {
		domain := reference.Type()
		supported := domain.IsJSONNumeric() && functions.IsUnionNumericComparison(operator, domain, literal.Type()) ||
			(domain.Kind() == schemapb.DataType_Bool || domain.Kind() == schemapb.DataType_VarChar) && functions.IsScalarComparison(operator, domain, literal.Type())
		if !supported {
			return nil, unsupportedCall("unsupported contextual JSON comparison domain")
		}
	} else if reference.Type().IsUnion() {
		return nil, unsupportedCall("union comparison requires a JSON path")
	}
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: reference.ColumnInfo(), Op: op, Value: literal.Value().GetGenericValue(), TemplateVariableName: literal.TemplateVariableName()}}}, nil
}

// Reports a valid call outside the native encoding subset.
func unsupportedCall(reason string) error {
	return &ExpressionError{category: UnsupportedExpression, cause: merr.Wrap(merr.ErrServiceUnimplemented, "predicate_opt: "+reason)}
}

// checkArithmeticComparisonSupported returns a refusal when a field arithmetic
// comparison cannot be encoded natively for the column; nil means supported.
// Add per-domain rules here as the type system grows.
func checkArithmeticComparisonSupported(columnType schemapb.DataType, hasOperator bool, resultType schemapb.DataType) error {
	if columnType == schemapb.DataType_Float && hasOperator {
		return unsupportedCall("promoted arithmetic cannot execute at FLOAT precision")
	}
	if hasOperator && typeutil.IsIntegerType(columnType) && resultType == schemapb.DataType_Double {
		return unsupportedCall("promoted arithmetic cannot execute at integer precision")
	}
	return nil
}

// Maps binary arithmetic while preserving numeric promotion and rejecting unsupported domains.
func (e *CallExpression) nativeArithmetic(operator functionutils.OperatorType) (planpb.ArithOpType, error) {
	op, ok := map[functionutils.OperatorType]planpb.ArithOpType{
		functionutils.Add: planpb.ArithOpType_Add, functionutils.Subtract: planpb.ArithOpType_Sub,
		functionutils.Multiply: planpb.ArithOpType_Mul, functionutils.Divide: planpb.ArithOpType_Div,
		functionutils.Modulus: planpb.ArithOpType_Mod,
	}[operator]
	if !ok {
		return 0, unsupportedCall("arithmetic operator has no native mapping")
	}
	assertions.True(len(e.arguments) == 2, "expected binary arithmetic operands")
	floating, nullable := false, false
	for _, argument := range e.arguments {
		_, integer := argument.Type().IntegerWidth()
		_, real := argument.Type().FloatWidth()
		if !integer && !real || operator == functionutils.Modulus && !integer {
			return 0, unsupportedCall("arithmetic operand domain is unsupported")
		}
		floating = floating || real
		nullable = nullable || argument.Type().Nullable()
		if literal, ok := argument.(*LiteralExpression); ok && real && math.IsNaN(literal.Value().Float()) {
			return 0, unsupportedCall("NaN arithmetic literal is unsupported")
		}
	}
	if assertions.Enabled {
		typ := semantics.Int64Type
		if floating {
			typ = semantics.Float64Type
		}
		assertions.True(e.typ.Equal(typ.WithNullability(nullable)), "expected promoted native arithmetic result Type")
	}
	if operator == functionutils.Divide || operator == functionutils.Modulus {
		if literal, ok := e.arguments[1].(*LiteralExpression); ok {
			value := literal.Value()
			_, integer := value.Type().IntegerWidth()
			if integer && value.Integer() == 0 || !integer && value.Float() == 0 {
				return 0, unsupportedCall("literal division or modulus by zero")
			}
		}
	}
	return op, nil
}

// Builds a scalar carrier in operand order; parent predicates decide whether its shape is executable.
func (e *CallExpression) exportArithmetic(operator functionutils.OperatorType) (*planpb.Expr, error) {
	op, err := e.nativeArithmetic(operator)
	if err != nil {
		return nil, err
	}
	left, err := e.arguments[0].ToExpr()
	if err != nil {
		return nil, err
	}
	right, err := e.arguments[1].ToExpr()
	if err != nil {
		return nil, err
	}
	return &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{Op: op, Left: left, Right: right}}}, nil
}

// Only specialized comparisons execute these operations at single precision.
func (e *CallExpression) nativeFloat32Arithmetic(name functionutils.BuiltInFunctionName, bound *LiteralExpression) (planpb.ArithOpType, error) {
	op, ok := map[functionutils.BuiltInFunctionName]planpb.ArithOpType{
		functionutils.BuiltInFloat32Add:      planpb.ArithOpType_Add,
		functionutils.BuiltInFloat32Subtract: planpb.ArithOpType_Sub,
		functionutils.BuiltInFloat32Multiply: planpb.ArithOpType_Mul,
		functionutils.BuiltInFloat32Divide:   planpb.ArithOpType_Div,
	}[name]
	if !ok || len(e.arguments) != 2 || e.typ.Kind() != schemapb.DataType_Float {
		return 0, unsupportedCall("computed comparison has no supported built-in mapping")
	}
	field, isField := e.arguments[0].(*ReferenceExpression)
	operand, isLiteral := e.arguments[1].(*LiteralExpression)
	if !isField || !isLiteral || field.ColumnInfo().DataType != schemapb.DataType_Float ||
		operand.Type().Kind() != schemapb.DataType_Float || bound.Type().Kind() != schemapb.DataType_Float {
		return 0, unsupportedCall("native FLOAT arithmetic requires FLOAT operands and bound")
	}
	value := operand.Value().Float()
	if math.IsNaN(value) || op == planpb.ArithOpType_Div && value == 0 {
		return 0, unsupportedCall("unsupported FLOAT arithmetic operand")
	}
	return op, nil
}

// Specializes field arithmetic comparisons directly from semantic operands and inline values.
func (e *CallExpression) exportArithmeticComparison(comparison planpb.OpType, literal *LiteralExpression) (*planpb.Expr, error) {
	metadata, err := e.context.Metadata(e.handle)
	if err != nil {
		return nil, err
	}
	operator, hasOperator := metadata.Operator().Get()
	name, _ := metadata.BuiltInName().Get()
	if !hasOperator && name == functionutils.BuiltInArrayLength {
		column, err := e.arrayLengthColumn()
		if err != nil {
			return nil, err
		}
		return &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
			ColumnInfo: column, ArithOp: planpb.ArithOpType_ArrayLength, Op: comparison, Value: literal.Value().GetGenericValue(),
			ValueTemplateVariableName: literal.TemplateVariableName(),
		}}}, nil
	}
	var op planpb.ArithOpType
	if hasOperator {
		op, err = e.nativeArithmetic(operator)
	} else {
		op, err = e.nativeFloat32Arithmetic(name, literal)
	}
	if err != nil {
		return nil, err
	}
	left, right := e.arguments[0], e.arguments[1]
	if _, ok := left.(*LiteralExpression); ok && (operator == functionutils.Add || operator == functionutils.Multiply) {
		left, right = right, left
	}
	reference, isReference := left.(*ReferenceExpression)
	operand, isLiteral := right.(*LiteralExpression)
	if !isReference || !isLiteral {
		return nil, unsupportedCall("arithmetic comparison requires field-first literal arithmetic")
	}
	column := reference.ColumnInfo()
	if len(column.NestedPath) != 0 || column.IsElementLevel {
		return nil, unsupportedCall("scoped arithmetic comparison is unsupported")
	}
	if err := checkArithmeticComparisonSupported(column.DataType, hasOperator, e.typ.Kind()); err != nil {
		return nil, err
	}
	value := operand.Value().GetGenericValue()
	if _, integer := operand.Type().IntegerWidth(); integer && e.typ.Kind() == schemapb.DataType_Double {
		value = &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: float64(operand.Value().Integer())}}
	}
	return &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
		ColumnInfo: column, ArithOp: op, RightOperand: value, Op: comparison, Value: literal.Value().GetGenericValue(),
		OperandTemplateVariableName: operand.TemplateVariableName(), ValueTemplateVariableName: literal.TemplateVariableName(),
	}}}, nil
}

// Uses dedicated native carriers for recognized built-ins, never their display spelling.
func (e *CallExpression) exportBuiltIn(name functionutils.BuiltInFunctionName) (*planpb.Expr, error) {
	switch name {
	case functionutils.BuiltInArrayLength:
		column, err := e.arrayLengthColumn()
		if err != nil {
			return nil, err
		}
		return &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{
			Op: planpb.ArithOpType_ArrayLength, Left: &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: column}}},
		}}}, nil
	case functionutils.BuiltInArrayContains, functionutils.BuiltInArrayContainsAny, functionutils.BuiltInArrayContainsAll:
		return e.exportArrayContains(name)
	default:
		return nil, unsupportedCall("function has no supported native mapping")
	}
}

// Requires a plain physical array without exposing paths or element scopes.
func plainArrayColumn(argument Expression) (*planpb.ColumnInfo, error) {
	reference, ok := argument.(*ReferenceExpression)
	if !ok || reference.Type().Kind() != schemapb.DataType_Array {
		return nil, unsupportedCall("expected a plain array reference")
	}
	column := reference.ColumnInfo()
	if column.DataType != schemapb.DataType_Array || len(column.NestedPath) != 0 || column.IsElementLevel {
		return nil, unsupportedCall("scoped array reference is unsupported")
	}
	return column, nil
}

// Supplies the same array descriptor for scalar and specialized comparison encodings.
func (e *CallExpression) arrayLengthColumn() (*planpb.ColumnInfo, error) {
	assertions.True(len(e.arguments) == 1, "expected one array length operand")
	if assertions.Enabled {
		assertions.True(e.typ.Equal(semantics.Int64Type.WithNullability(e.arguments[0].Type().Nullable())), "expected native array length result Type")
	}
	return plainArrayColumn(e.arguments[0])
}

// Exports homogeneous scalar candidates, preserving their order and duplicates.
func (e *CallExpression) exportArrayContains(name functionutils.BuiltInFunctionName) (*planpb.Expr, error) {
	assertions.True(len(e.arguments) == 2, "expected two containment operands")
	column, err := plainArrayColumn(e.arguments[0])
	if err != nil {
		return nil, err
	}
	element, _ := e.arguments[0].Type().Element()
	if element.Nullable() {
		return nil, unsupportedCall("nullable containment elements are unsupported")
	}
	switch element.Kind() {
	case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar:
	default:
		return nil, unsupportedCall("containment element domain is unsupported")
	}
	literal, ok := e.arguments[1].(*LiteralExpression)
	if !ok || literal.Type().Nullable() {
		return nil, unsupportedCall("containment requires nonnullable literal candidates")
	}
	if assertions.Enabled {
		assertions.True(e.typ.Equal(semantics.BoolType.WithNullability(e.arguments[0].Type().Nullable())), "expected native containment result Type")
	}
	node := &planpb.JSONContainsExpr{ColumnInfo: column, ElementsSameType: true, TemplateVariableName: literal.TemplateVariableName()}
	values := []*semantics.Value{literal.Value()}
	if name == functionutils.BuiltInArrayContains {
		if !literal.Type().Equal(element) {
			return nil, unsupportedCall("containment candidate domain differs")
		}
		node.Op = planpb.JSONContainsExpr_Contains
	} else {
		if !literal.Type().EqualIgnoringOuterNullability(e.arguments[0].Type()) {
			return nil, unsupportedCall("containment candidate array domain differs")
		}
		values = literal.Value().Elements()
		node.Op = planpb.JSONContainsExpr_ContainsAny
		if name == functionutils.BuiltInArrayContainsAll {
			node.Op = planpb.JSONContainsExpr_ContainsAll
		}
	}
	node.Elements = make([]*planpb.GenericValue, len(values))
	for i, value := range values {
		if _, real := value.Type().FloatWidth(); real && math.IsNaN(value.Float()) {
			return nil, unsupportedCall("NaN containment candidate is unsupported")
		}
		node.Elements[i] = value.GetGenericValue()
	}
	return &planpb.Expr{Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: node}}, nil
}
