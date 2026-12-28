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

// Derives native numeric promotion while leaving operand Types unchanged.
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
	operand, err := translateLiteral(node.RightOperand, operandType, node.OperandTemplateVariableName)
	if err != nil {
		return nil, err
	}
	arithmeticType := arithmeticResultType(operator, reference.Type(), operand.Type())
	predicateType := semantics.BoolType.WithNullability(arithmeticType.Nullable())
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
	arithmetic, err := t.bindArithmetic(operator, reference, operand, arithmeticType)
	if err != nil {
		if missingOverload(err) {
			return expressions.NewOpaqueExpression(source, predicateType, "arithmetic comparison without overload"), nil
		}
		return nil, err
	}
	value, err := translateInlineLiteral(node.Value, arithmeticType, node.ValueTemplateVariableName)
	if err != nil {
		return nil, err
	}
	return t.bindComparison(comparison, arithmetic, value, expectedType, source)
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
