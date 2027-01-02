package type_analysis

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Collects and resolves contextual types without mutating the native input.
// Any failure discards the attempt's state.
func (t *TypeInference) Infer(source *planpb.Expr) error {
	if err := t.Collect(source); err != nil {
		return err
	}
	if err := t.Resolve(); err != nil {
		clear(t.constraints)
		clear(t.knownTypes)
		return err
	}
	return nil
}

// Resolves each distinct consuming context and publishes results only after all succeed.
func (t *TypeInference) Resolve() error {
	clear(t.resolvedTypes)
	result := make(map[*planpb.ColumnInfo][]resolvedType, len(t.constraints))
	for column, constraints := range t.constraints {
		if len(constraints) == 0 {
			return unresolvedContext(nil)
		}
		for _, constraint := range constraints {
			duplicate := false
			for _, previous := range result[column] {
				if previous.context == constraint.Context {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			typ := t.resolveContext(column, constraint.Context)
			if typ == nil {
				return unresolvedContext(constraint.Context)
			}
			result[column] = append(result[column], resolvedType{context: constraint.Context, typ: typ.WithNullability(true)})
		}
	}
	t.resolvedTypes = result
	return nil
}

// Reports an optimizer typing gap rather than rejecting the user's query.
func unresolvedContext(context *planpb.Expr) error {
	return merr.Wrapf(merr.ErrServiceUnimplemented, "type analysis: unresolved or conflicting JSON operand context %T", context.GetExpr())
}

// Uses operation-specific rules; a result describes a contextual domain, not native operator support.
func (t *TypeInference) resolveContext(column *planpb.ColumnInfo, context *planpb.Expr) *semantics.Type {
	assertions.True(column != nil && column.GetDataType() == schemapb.DataType_JSON && len(column.GetNestedPath()) != 0, "expected a collected JSON path")
	assertions.True(context != nil, "expected a collected context")
	switch node := context.GetExpr().(type) {
	case *planpb.Expr_UnaryRangeExpr:
		expr := node.UnaryRangeExpr
		assertions.True(expr.GetColumnInfo() == column, "context must contain the collected column")
		if len(expr.GetExtraValues()) != 0 {
			return nil
		}
		switch expr.GetOp() {
		case planpb.OpType_Equal, planpb.OpType_NotEqual:
			return comparisonDomain(literalType(expr.GetValue()), false)
		case planpb.OpType_GreaterThan, planpb.OpType_GreaterEqual, planpb.OpType_LessThan, planpb.OpType_LessEqual:
			if isNaN(expr.GetValue()) {
				return nil
			}
			return comparisonDomain(literalType(expr.GetValue()), true)
		case planpb.OpType_PrefixMatch, planpb.OpType_PostfixMatch, planpb.OpType_Match, planpb.OpType_InnerMatch, planpb.OpType_RegexMatch:
			typ := literalType(expr.GetValue())
			if typ != nil && typ.Kind() == schemapb.DataType_VarChar {
				return typ
			}
		}
	case *planpb.Expr_BinaryRangeExpr:
		expr := node.BinaryRangeExpr
		assertions.True(expr.GetColumnInfo() == column, "context must contain the collected column")
		if isNaN(expr.GetLowerValue()) || isNaN(expr.GetUpperValue()) {
			return nil
		}
		lower := comparisonDomain(literalType(expr.GetLowerValue()), true)
		upper := comparisonDomain(literalType(expr.GetUpperValue()), true)
		if lower != nil && upper != nil && lower.EqualIgnoringOuterNullability(upper) {
			return lower
		}
	case *planpb.Expr_TermExpr:
		expr := node.TermExpr
		assertions.True(expr.GetColumnInfo() == column, "context must contain the collected column")
		if expr.GetIsInField() || len(expr.GetValues()) == 0 {
			return nil
		}
		return jsonMembershipDomain(expr.GetValues())
	case *planpb.Expr_CompareExpr:
		// The parser currently rejects JSON field-to-field comparisons.
		return nil
	case *planpb.Expr_BinaryArithExpr:
		expr := node.BinaryArithExpr
		left := expr.GetLeft().GetColumnExpr().GetInfo() == column
		right := expr.GetRight().GetColumnExpr().GetInfo() == column
		assertions.True(left || right, "arithmetic context must contain the collected column")
		if expr.GetOp() == planpb.ArithOpType_ArrayLength {
			assertions.True(left && expr.GetRight() == nil, "array length requires only a left column operand")
			return semantics.NewScalarType(schemapb.DataType_JSON, true)
		}
		var other *semantics.Type
		if left {
			other = t.knownTypes[expr.GetRight()]
		}
		if right {
			candidate := t.knownTypes[expr.GetLeft()]
			if other != nil && (candidate == nil || !other.EqualIgnoringOuterNullability(candidate)) {
				return nil
			}
			other = candidate
		}
		return arithmeticDomain(expr.GetOp(), other)
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		expr := node.BinaryArithOpEvalRangeExpr
		assertions.True(expr.GetColumnInfo() == column, "context must contain the collected column")
		switch expr.GetOp() {
		case planpb.OpType_Equal, planpb.OpType_NotEqual, planpb.OpType_GreaterThan,
			planpb.OpType_GreaterEqual, planpb.OpType_LessThan, planpb.OpType_LessEqual:
		default:
			return nil
		}
		valueType := literalType(expr.GetValue())
		if valueType == nil {
			return nil
		}
		_, integer := valueType.IntegerWidth()
		_, floating := valueType.FloatWidth()
		if !integer && !floating {
			return nil
		}
		if expr.GetArithOp() == planpb.ArithOpType_ArrayLength {
			return semantics.NewScalarType(schemapb.DataType_JSON, true)
		}
		return arithmeticDomain(expr.GetArithOp(), literalType(expr.GetRightOperand()))
	case *planpb.Expr_ExistsExpr:
		assertions.True(node.ExistsExpr.GetInfo() == column, "context must contain the collected column")
		return semantics.NewScalarType(schemapb.DataType_JSON, true)
	case *planpb.Expr_NullExpr:
		assertions.True(node.NullExpr.GetColumnInfo() == column, "context must contain the collected column")
		return semantics.NewScalarType(schemapb.DataType_JSON, true)
	case *planpb.Expr_JsonContainsExpr:
		assertions.True(node.JsonContainsExpr.GetColumnInfo() == column, "context must contain the collected column")
		return semantics.NewScalarType(schemapb.DataType_JSON, true)
	}
	return nil
}

// Collects distinct domains in first-seen order while validating every candidate.
func jsonMembershipDomain(values []*planpb.GenericValue) *semantics.Type {
	alternatives := make([]*semantics.Type, 0, 3)
	var seenNumber, seenBool, seenString bool
	for _, value := range values {
		switch value.GetVal().(type) {
		case *planpb.GenericValue_Int64Val, *planpb.GenericValue_FloatVal:
			if !seenNumber {
				alternatives = append(alternatives, semantics.JSONNumericDomain)
				seenNumber = true
			}
		case *planpb.GenericValue_BoolVal:
			if !seenBool {
				alternatives = append(alternatives, semantics.BoolType)
				seenBool = true
			}
		case *planpb.GenericValue_StringVal:
			if !seenString {
				alternatives = append(alternatives, literalType(value))
				seenString = true
			}
		default:
			return nil
		}
	}
	return semantics.NewUnionType(alternatives, false)
}

// Keeps numeric comparisons in an exact mixed domain instead of narrowing JSON to a literal's kind.
func comparisonDomain(typ *semantics.Type, ordered bool) *semantics.Type {
	if typ == nil {
		return nil
	}
	if _, integer := typ.IntegerWidth(); integer {
		return semantics.JSONNumericDomain
	}
	if _, floating := typ.FloatWidth(); floating {
		return semantics.JSONNumericDomain
	}
	switch typ.Kind() {
	case schemapb.DataType_VarChar:
		return semantics.NewVarCharType(nil, false)
	case schemapb.DataType_Bool:
		if !ordered {
			return semantics.BoolType
		}
	}
	return nil
}

// Follows legacy arithmetic operand selection, separately from comparison range grouping.
func arithmeticDomain(operator planpb.ArithOpType, other *semantics.Type) *semantics.Type {
	if other == nil {
		return nil
	}
	_, integer := other.IntegerWidth()
	_, floating := other.FloatWidth()
	switch operator {
	case planpb.ArithOpType_Add, planpb.ArithOpType_Sub, planpb.ArithOpType_Mul, planpb.ArithOpType_Div:
		if floating {
			return semantics.Float64Type
		}
		if integer {
			return semantics.Int64Type
		}
	case planpb.ArithOpType_Mod, planpb.ArithOpType_BitAnd, planpb.ArithOpType_BitOr,
		planpb.ArithOpType_BitXor, planpb.ArithOpType_Shl, planpb.ArithOpType_Shr:
		if integer {
			return semantics.Int64Type
		}
	}
	return nil
}

// Excludes unordered bounds without conflating integer zero with a floating payload.
func isNaN(value *planpb.GenericValue) bool {
	payload, ok := value.GetVal().(*planpb.GenericValue_FloatVal)
	return ok && math.IsNaN(payload.FloatVal)
}
