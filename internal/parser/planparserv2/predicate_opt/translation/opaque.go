package translation

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Recognizes only missing compatible overloads, not ambiguity or contract failures sharing the same code.
func missingOverload(err error) bool {
	var lookup *functioncontext.CatalogError
	return errors.As(err, &lookup) && lookup.Category() == functioncontext.UnsupportedLookup
}

// Retains array length predicates without interpreting their paths or arithmetic operands.
func (t *Translator) preserveArrayLengthComparison(source *planpb.Expr, expectedType *semantics.Type) (expressions.Expression, error) {
	node := source.GetBinaryArithOpEvalRangeExpr()
	field, err := t.resolveColumn(node.ColumnInfo)
	if err != nil {
		return nil, err
	}
	if field.DataType != schemapb.DataType_Array {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "predicate translation: array length fallback requires an array field")
	}
	assertions.True(node.Value != nil, "expected an array length comparison value")
	typ := semantics.BoolType.WithNullability(field.Nullable || len(node.ColumnInfo.NestedPath) != 0)
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected array length comparison result Type")
	}
	return expressions.NewOpaqueExpression(source, typ, "array length comparison"), nil
}

// Preserves a native predicate with conservative nullability without interpreting its operands.
func preserveOpaquePredicate(source *planpb.Expr, expectedType *semantics.Type, label string) *expressions.OpaqueExpression {
	if assertions.Enabled {
		assertions.True(expectedType == nil || semantics.BoolType.EqualIgnoringOuterNullability(expectedType), "expected a conservative nullable Bool predicate Type")
	}
	return expressions.NewOpaqueExpression(source, semantics.BoolTypeNullable, label)
}
