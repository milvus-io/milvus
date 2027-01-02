package type_analysis

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Derives result types from native metadata and already visited children.
// Nil leaves incomplete or unsupported types unresolved rather than guessing a domain.
func (t *TypeInference) knownType(source *planpb.Expr) *semantics.Type {
	switch node := source.GetExpr().(type) {
	case *planpb.Expr_ValueExpr:
		return literalType(node.ValueExpr.GetValue())
	case *planpb.Expr_ColumnExpr:
		return columnType(node.ColumnExpr.GetInfo())
	case *planpb.Expr_AlwaysTrueExpr:
		return semantics.BoolType
	case *planpb.Expr_UnaryExpr:
		if node.UnaryExpr.GetOp() == planpb.UnaryExpr_Not {
			return t.logicalType(node.UnaryExpr.GetChild())
		}
	case *planpb.Expr_BinaryExpr:
		switch node.BinaryExpr.GetOp() {
		case planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr:
			return t.logicalType(node.BinaryExpr.GetLeft(), node.BinaryExpr.GetRight())
		}
	case *planpb.Expr_BinaryArithExpr:
		return t.arithmeticType(node.BinaryArithExpr)
	case *planpb.Expr_UnaryRangeExpr:
		return predicateType(node.UnaryRangeExpr.GetColumnInfo())
	case *planpb.Expr_BinaryRangeExpr:
		return predicateType(node.BinaryRangeExpr.GetColumnInfo())
	case *planpb.Expr_TermExpr:
		return predicateType(node.TermExpr.GetColumnInfo())
	case *planpb.Expr_CompareExpr:
		return predicateType(node.CompareExpr.GetLeftColumnInfo(), node.CompareExpr.GetRightColumnInfo())
	case *planpb.Expr_BinaryArithOpEvalRangeExpr:
		return predicateType(node.BinaryArithOpEvalRangeExpr.GetColumnInfo())
	case *planpb.Expr_NullExpr:
		column := node.NullExpr.GetColumnInfo()
		switch node.NullExpr.GetOp() {
		case planpb.NullExpr_IsNull, planpb.NullExpr_IsNotNull:
			if column != nil && len(column.GetNestedPath()) == 0 && !column.GetIsElementLevel() {
				return semantics.BoolType
			}
		}
		return semantics.BoolTypeNullable
	case *planpb.Expr_ExistsExpr, *planpb.Expr_JsonContainsExpr,
		*planpb.Expr_RandomSampleExpr, *planpb.Expr_GisfunctionFilterExpr,
		*planpb.Expr_TimestamptzArithCompareExpr, *planpb.Expr_ElementFilterExpr,
		*planpb.Expr_MatchExpr, *planpb.Expr_BloomFilterExpr, *planpb.Expr_RoaringFilterExpr,
		*planpb.Expr_ValueSetExpr:
		// Match the translator's conservative opaque predicate result.
		return semantics.BoolTypeNullable
	case *planpb.Expr_CallExpr:
		// Native calls carry no return type; signature resolution is still required.
		return nil
	}
	return nil
}

// Reads intrinsic scalar literal domains without applying contextual conversions.
func literalType(value *planpb.GenericValue) *semantics.Type {
	switch value.GetVal().(type) {
	case *planpb.GenericValue_BoolVal:
		return semantics.BoolType
	case *planpb.GenericValue_Int64Val:
		return semantics.Int64Type
	case *planpb.GenericValue_FloatVal:
		return semantics.Float64Type
	case *planpb.GenericValue_StringVal:
		return semantics.NewVarCharType(nil, false)
	default:
		return nil
	}
}

// Uses complete plain-column metadata; paths and parameterized domains need further resolution.
func columnType(column *planpb.ColumnInfo) *semantics.Type {
	if column == nil || len(column.GetNestedPath()) != 0 || column.GetIsElementLevel() {
		return nil
	}
	if typ := semantics.PredefinedScalarType(column.GetDataType(), column.GetNullable()); typ != nil {
		return typ
	}
	switch column.GetDataType() {
	case schemapb.DataType_String:
		return semantics.NewVarCharType(nil, column.GetNullable())
	case schemapb.DataType_JSON:
		return semantics.NewScalarType(schemapb.DataType_JSON, column.GetNullable())
	default:
		return nil // VARCHAR bounds and complete array types require schema information.
	}
}

// Preserves field nullability and conservatively admits UNKNOWN for dynamic or nested operands.
func predicateType(columns ...*planpb.ColumnInfo) *semantics.Type {
	nullable := false
	for _, column := range columns {
		if column == nil {
			return nil
		}
		nullable = nullable || column.GetNullable() || column.GetDataType() == schemapb.DataType_JSON ||
			column.GetDataType() == schemapb.DataType_Array || len(column.GetNestedPath()) != 0 || column.GetIsElementLevel()
	}
	return semantics.BoolType.WithNullability(nullable)
}

// Combines complete Boolean child types without folding their values.
func (t *TypeInference) logicalType(children ...*planpb.Expr) *semantics.Type {
	nullable := false
	for _, child := range children {
		typ := t.knownTypes[child]
		if typ == nil || typ.Kind() != schemapb.DataType_Bool {
			return nil
		}
		nullable = nullable || typ.Nullable()
	}
	return semantics.BoolType.WithNullability(nullable)
}

// Applies native scalar promotion without changing operand types or resolving JSON values.
func (t *TypeInference) arithmeticType(node *planpb.BinaryArithExpr) *semantics.Type {
	if node.GetOp() == planpb.ArithOpType_ArrayLength {
		column := node.GetLeft().GetColumnExpr().GetInfo()
		if column == nil {
			return nil
		}
		switch column.GetDataType() {
		case schemapb.DataType_Array, schemapb.DataType_JSON:
			nullable := column.GetNullable() || column.GetDataType() == schemapb.DataType_JSON ||
				len(column.GetNestedPath()) != 0 || column.GetIsElementLevel()
			return semantics.Int64Type.WithNullability(nullable)
		default:
			return nil
		}
	}
	left, right := t.knownTypes[node.GetLeft()], t.knownTypes[node.GetRight()]
	if left == nil || right == nil {
		return nil
	}
	_, leftInteger := left.IntegerWidth()
	_, rightInteger := right.IntegerWidth()
	_, leftFloat := left.FloatWidth()
	_, rightFloat := right.FloatWidth()
	if (!leftInteger && !leftFloat) || (!rightInteger && !rightFloat) {
		return nil
	}
	switch node.GetOp() {
	case planpb.ArithOpType_Add, planpb.ArithOpType_Sub, planpb.ArithOpType_Mul, planpb.ArithOpType_Div:
	case planpb.ArithOpType_Mod, planpb.ArithOpType_BitAnd, planpb.ArithOpType_BitOr,
		planpb.ArithOpType_BitXor, planpb.ArithOpType_Shl, planpb.ArithOpType_Shr:
		if !leftInteger || !rightInteger {
			return nil
		}
	default:
		return nil
	}
	typ := semantics.Int64Type
	if leftFloat || rightFloat {
		typ = semantics.Float64Type
	}
	return typ.WithNullability(left.Nullable() || right.Nullable())
}
