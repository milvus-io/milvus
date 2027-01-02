package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Check provenance in the imported graph, before export or rewrites can lose it.
func TestImportTemplateNames(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	var entries []declarations.FunctionDeclaration
	for _, op := range []fu.OperatorType{fu.Equal, fu.GreaterThan, fu.LessThan, fu.Add} {
		result := semantics.BoolType
		if op == fu.Add {
			result = semantics.Int64Type
		}
		entries = append(entries, arithmeticDeclaration(string(op), op, semantics.Int64Type, semantics.Int64Type, result))
	}
	translator.functions = fc.NewFunctionContext(fc.NewFunctionCatalog(entries), nil)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}
	value := func(v int64) *planpb.GenericValue {
		return semantics.NewInteger(semantics.Int64Type, v).GetGenericValue()
	}
	cases := map[string]*planpb.Expr{
		"unary":   {Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: value(7), TemplateVariableName: "x"}}},
		"lower":   {Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: value(1), UpperValue: value(9), LowerTemplateVariableName: "lo"}}},
		"upper":   {Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: value(1), UpperValue: value(9), UpperTemplateVariableName: "hi"}}},
		"operand": {Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: value(1), Op: planpb.OpType_Equal, Value: value(7), OperandTemplateVariableName: "operand"}}},
		"value":   {Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: value(1), Op: planpb.OpType_Equal, Value: value(7), ValueTemplateVariableName: "value"}}},
		"literal": {Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}, TemplateVariableName: "literal"}}},
		"term":    {Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{value(1), value(7)}, TemplateVariableName: "ids"}}},
	}

	expected := map[string][]string{
		"unary": {"x"}, "lower": {"lo", ""}, "upper": {"", "hi"},
		"operand": {"operand", ""}, "value": {"", "value"}, "literal": {"literal"}, "term": {"ids", "ids"},
	}
	for name, source := range cases {
		t.Run(name, func(t *testing.T) {
			for _, flagged := range []bool{false, true} {
				source := proto.Clone(source).(*planpb.Expr)
				source.IsTemplate = flagged
				before := proto.Clone(source)
				root, err := translator.FromExpr(source, semantics.BoolType)
				require.NoError(t, err)
				var names []string
				var visit func(expressions.Expression)
				visit = func(e expressions.Expression) {
					require.NotEqual(t, expressions.OpaqueKind, e.Kind(), "must exercise typed import")
					if literal, ok := e.(*expressions.LiteralExpression); ok {
						names = append(names, literal.TemplateVariableName())
					}
					for _, child := range e.Children() {
						visit(child)
					}
				}
				visit(root)
				require.Equal(t, expected[name], names)
				require.True(t, proto.Equal(before, source))
			}
		})
	}
}
