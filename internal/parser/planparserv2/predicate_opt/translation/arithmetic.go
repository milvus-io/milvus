package translation

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Translates ordered numeric arithmetic, preserving the whole region when its compatible overload is unavailable.
func (t *Translator) translateArithmetic(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr
	node := source.GetBinaryArithExpr()
	assertions.True(node != nil, "expected a binary arithmetic payload")
	operator, err := arithmeticOperator(node.Op)
	if err != nil {
		return nil, err
	}
	left, err := t.fromExpr(node.Left, nil, context)
	if err != nil {
		return nil, err
	}
	right, err := t.fromExpr(node.Right, nil, context)
	if err != nil {
		return nil, err
	}
	resultType := arithmeticResultType(operator, left.Type(), right.Type())
	if assertions.Enabled {
		assertions.True(expectedType == nil || resultType.Equal(expectedType), "expected native arithmetic result Type")
	}

	if operator == 0 {
		return expressions.NewOpaqueExpression(source, resultType, "integer bitwise arithmetic"), nil
	}
	call, err := t.bindArithmetic(operator, left, right, resultType)
	if missingOverload(err) {
		return expressions.NewOpaqueExpression(source, resultType, "arithmetic without overload"), nil
	}
	return call, err
}

// Constructs a field arithmetic call followed by comparison, preserving the whole predicate on lookup gaps.
func (t *Translator) translateArithmeticComparison(context translatorContext, expectedType *semantics.Type) (expressions.Expression, error) {
	source := context.expr
	node := source.GetBinaryArithOpEvalRangeExpr()
	assertions.True(node != nil, "expected an arithmetic comparison payload")
	comparison, err := comparisonOperator(node.Op)
	if err != nil {
		return nil, err
	}
	if node.ArithOp == planpb.ArithOpType_ArrayLength {
		return t.preserveArrayLengthComparison(source, expectedType)
	}
	operator, err := arithmeticOperator(node.ArithOp)
	if err != nil {
		return nil, err
	}
	reference, err := t.translateReference(node.ColumnInfo, nil, context)
	if err != nil {
		return nil, err
	}
	operandType, err := numericLiteralType(node.RightOperand)
	if err != nil {
		return nil, err
	}
	predicateType := semantics.BoolType.WithNullability(reference.Type().Nullable())
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected arithmetic comparison result Type")
	}
	if operator == 0 {
		return expressions.NewOpaqueExpression(source, predicateType, "bitwise comparison"), nil
	}
	// An integer operand does not rule out fractional JSON values in other rows.
	if node.ColumnInfo.DataType == schemapb.DataType_JSON {
		return expressions.NewOpaqueExpression(source, predicateType, "JSON arithmetic comparison"), nil
	}
	if node.ColumnInfo.DataType == schemapb.DataType_Float {
		// The parser casts integer constants to floating-point payloads before translation.
		if _, ok := node.Value.GetVal().(*planpb.GenericValue_FloatVal); !ok || operandType != semantics.Float64Type {
			return nil, unavailableType("expected FLOAT arithmetic literals")
		}
		// Keep native division errors when a nonzero divisor underflows to zero.
		if operator == functionutils.Divide && float32(node.RightOperand.GetFloatVal()) == 0 {
			return expressions.NewOpaqueExpression(source, predicateType, "zero FLOAT divisor"), nil
		}
	}
	arithmetic, err := t.bindFieldArithmetic(operator, reference, node, operandType)
	if missingOverload(err) {
		return expressions.NewOpaqueExpression(source, predicateType, "arithmetic comparison without overload"), nil
	}
	if err != nil {
		return nil, err
	}
	value, err := translateFieldLiteral(node.Value, arithmetic.Type(), node.ValueTemplateVariableName)
	if err != nil {
		return nil, err
	}
	return t.bindComparison(comparison, arithmetic, value, expectedType, source)
}

// Selects the execution precision before applying general numeric promotion.
func (t *Translator) bindFieldArithmetic(operator functionutils.OperatorType, reference expressions.Expression, node *planpb.BinaryArithOpEvalRangeExpr, operandType *semantics.Type) (expressions.Expression, error) {
	if node.ColumnInfo.DataType == schemapb.DataType_Float {
		return t.bindFloat32Arithmetic(operator, reference, node)
	}
	operand, err := translateLiteral(node.RightOperand, operandType, node.OperandTemplateVariableName)
	if err != nil {
		return nil, err
	}
	return t.bindArithmetic(operator, reference, operand, arithmeticResultType(operator, reference.Type(), operand.Type()))
}

// Keeps the operand and intermediate result at the field's execution width.
func (t *Translator) bindFloat32Arithmetic(operator functionutils.OperatorType, reference expressions.Expression, node *planpb.BinaryArithOpEvalRangeExpr) (expressions.Expression, error) {
	name, ok := map[functionutils.OperatorType]functionutils.BuiltInFunctionName{
		functionutils.Add:      functionutils.BuiltInFloat32Add,
		functionutils.Subtract: functionutils.BuiltInFloat32Subtract,
		functionutils.Multiply: functionutils.BuiltInFloat32Multiply,
		functionutils.Divide:   functionutils.BuiltInFloat32Divide,
	}[operator]
	if !ok {
		return nil, unavailableType("unsupported FLOAT arithmetic operator")
	}
	operand, err := translateFieldLiteral(node.RightOperand, reference.Type(), node.OperandTemplateVariableName)
	if err != nil {
		return nil, err
	}
	handle, err := t.functions.LookupBuiltInFunction(name, []*semantics.Type{reference.Type(), operand.Type()})
	if err != nil {
		return nil, err
	}
	return expressions.NewCallExpression(t.functions, handle, []expressions.Expression{reference, operand})
}

// Derives general numeric promotion while leaving operand Types unchanged.
func arithmeticResultType(operator functionutils.OperatorType, left, right *semantics.Type) *semantics.Type {
	_, leftFloat := left.FloatWidth()
	_, rightFloat := right.FloatWidth()
	if assertions.Enabled {
		_, leftInteger := left.IntegerWidth()
		_, rightInteger := right.IntegerWidth()
		assertions.True((leftInteger || leftFloat) && (rightInteger || rightFloat), "expected numeric arithmetic operands")
		assertions.True((operator != 0 && operator != functionutils.Modulus) || (leftInteger && rightInteger), "expected integer operands for modulo or bitwise arithmetic")
	}
	resultType := semantics.Int64Type
	if leftFloat || rightFloat {
		resultType = semantics.Float64Type
	}
	resultType = resultType.WithNullability(left.Nullable() || right.Nullable())
	return resultType
}

// Binds exact arithmetic operands without deciding the caller's native fallback boundary.
func (t *Translator) bindArithmetic(operator functionutils.OperatorType, left, right expressions.Expression, resultType *semantics.Type) (expressions.Expression, error) {
	handle, err := t.functions.ArithmeticFunction(operator, []*semantics.Type{left.Type(), right.Type()})
	if err != nil {
		return nil, err
	}
	if assertions.Enabled {
		assertions.True(handle.Signature().ResultType().Equal(resultType.WithNullability(false)), "expected a native-compatible arithmetic result signature")
	}
	call, err := expressions.NewCallExpression(t.functions, handle, []expressions.Expression{left, right})
	if err != nil {
		return nil, err
	}
	return call, nil
}

// Maps scalar arithmetic; zero denotes known integer operations retained as opaque pending dedicated operators.
func arithmeticOperator(operator planpb.ArithOpType) (functionutils.OperatorType, error) {
	switch operator {
	case planpb.ArithOpType_Add:
		return functionutils.Add, nil
	case planpb.ArithOpType_Sub:
		return functionutils.Subtract, nil
	case planpb.ArithOpType_Mul:
		return functionutils.Multiply, nil
	case planpb.ArithOpType_Div:
		return functionutils.Divide, nil
	case planpb.ArithOpType_Mod:
		return functionutils.Modulus, nil
	case planpb.ArithOpType_BitAnd, planpb.ArithOpType_BitOr, planpb.ArithOpType_BitXor, planpb.ArithOpType_Shl, planpb.ArithOpType_Shr:
		return 0, nil
	default:
		return 0, merr.Wrapf(merr.ErrServiceUnimplemented, "predicate translation: unsupported arithmetic operator %s", operator)
	}
}
