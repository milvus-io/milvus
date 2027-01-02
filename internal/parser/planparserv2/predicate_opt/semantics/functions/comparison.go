package functions

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Recognizes the fixed scalar comparison contract of already bound arguments without lookup or evaluation.
// Classification trusts implementation semantics and does not authorize omission or rewriting.
func RecognizeScalarComparison(metadata *FunctionMetadata, left, right *semantics.Type) (fu.OperatorType, bool) {
	operator, present := metadata.Operator().Get()
	if !present || metadata.Signature().ArgumentCount() != 2 || !IsScalarComparison(operator, left, right) {
		return 0, false
	}
	if !metadata.Signature().ResultType().Equal(semantics.BoolType) || metadata.NullPolicyAt(0) != fu.PropagateNull || metadata.NullPolicyAt(1) != fu.PropagateNull {
		return 0, false
	}
	return operator, true
}

// Admits equal scalar domains, restricting Boolean comparisons to equality and inequality.
func IsScalarComparison(operator fu.OperatorType, left, right *semantics.Type) bool {
	if !operator.IsComparisonOperator() || !left.EqualIgnoringOuterNullability(right) {
		return false
	}
	switch left.Kind() {
	case schemapb.DataType_Bool:
		return operator == fu.Equal || operator == fu.NotEqual
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar:
		return true
	default:
		return false
	}
}

// Admits a mixed numeric reference domain against an exact Int64 or Double bound.
func IsUnionNumericComparison(operator fu.OperatorType, left, right *semantics.Type) bool {
	if !operator.IsComparisonOperator() {
		return false
	}
	numericLiteral := func(t *semantics.Type) bool {
		return t.Kind() == schemapb.DataType_Int64 || t.Kind() == schemapb.DataType_Double
	}
	return left.IsJSONNumeric() && numericLiteral(right) || right.IsJSONNumeric() && numericLiteral(left)
}
