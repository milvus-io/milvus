package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Bound template annotations do not prevent ordinary scalar optimization.
func TestOptimizeBoundTemplateMetadata(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64},
	}})
	require.NoError(t, err)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}
	value := func(v int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
	}
	cases := map[string]*planpb.Expr{
		"unary":    {Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: value(7), TemplateVariableName: "x"}}},
		"lower":    {Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: value(1), UpperValue: value(9), LowerTemplateVariableName: "lo"}}},
		"upper":    {Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: value(1), UpperValue: value(9), UpperTemplateVariableName: "hi"}}},
		"operand":  {Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: value(1), Op: planpb.OpType_Equal, Value: value(7), OperandTemplateVariableName: "operand"}}},
		"value":    {Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: value(1), Op: planpb.OpType_Equal, Value: value(7), ValueTemplateVariableName: "value"}}},
		"literal":  {Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}, TemplateVariableName: "literal"}}},
		"envelope": {IsTemplate: true, Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}},
	}
	for name, source := range cases {
		t.Run(name, func(t *testing.T) {
			for _, flagged := range []bool{false, true} {
				input := proto.Clone(source).(*planpb.Expr)
				input.IsTemplate = flagged
				for _, input := range []*planpb.Expr{input, {IsTemplate: flagged, Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: input, Right: &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}}}}} {
					before := proto.Clone(input)
					validated := false
					candidate, err := orchestration.Optimize(input, helper, func(*planpb.Expr) error { validated = true; return nil })
					require.NoError(t, err)
					require.True(t, validated)
					plain := proto.Clone(input).(*planpb.Expr)
					clearTemplateMetadata(plain.ProtoReflect())
					expected, err := orchestration.Optimize(plain, helper, func(*planpb.Expr) error { return nil })
					require.NoError(t, err)
					withoutNames := proto.Clone(candidate).(*planpb.Expr)
					clearTemplateMetadata(withoutNames.ProtoReflect())
					require.True(t, proto.Equal(expected, withoutNames), "flagged=%v", flagged)
					require.True(t, proto.Equal(before, input))
				}
			}
		})
	}
}

// Bound IN predicates optimize identically to their literal-only controls.
func TestOptimizeBoundTemplateInPredicate(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64}}})
	require.NoError(t, err)
	term := func(name string, values ...int64) *planpb.Expr {
		node := &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, TemplateVariableName: name}
		for _, v := range values {
			node.Values = append(node.Values, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}})
		}
		return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: node}}
	}
	for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
		for _, rightName := range []string{"a", "b", ""} {
			for _, singleton := range []bool{false, true} {
				left := term("a", 1, 2)
				if singleton {
					left = term("a", 1)
				}
				source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: left, Right: term(rightName, 2, 3)}}}
				before := proto.Clone(source)
				validated := false
				candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { validated = true; return nil })
				require.NoError(t, err)
				require.True(t, validated)
				require.True(t, proto.Equal(before, source))
				plain := proto.Clone(source).(*planpb.Expr)
				clearTemplateMetadata(plain.ProtoReflect())
				expected, err := orchestration.Optimize(plain, helper, func(*planpb.Expr) error { return nil })
				require.NoError(t, err)
				withoutNames := proto.Clone(candidate).(*planpb.Expr)
				clearTemplateMetadata(withoutNames.ProtoReflect())
				require.True(t, proto.Equal(expected, withoutNames), "%s, right=%q, singleton=%v", op, rightName, singleton)
				require.False(t, proto.Equal(source, candidate), "bound atoms must participate in domain merging")
			}
		}
	}
}

// Remove only binding annotations to construct an equivalent literal-input control.
func clearTemplateMetadata(message protoreflect.Message) {
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch field.Name() {
		case "is_template", "template_variable_name", "lower_template_variable_name", "upper_template_variable_name", "operand_template_variable_name", "value_template_variable_name":
			message.Clear(field)
		default:
			if field.Kind() == protoreflect.MessageKind {
				if field.IsList() {
					for n := 0; n < value.List().Len(); n++ {
						clearTemplateMetadata(value.List().Get(n).Message())
					}
				} else {
					clearTemplateMetadata(value.Message())
				}
			}
		}
		return true
	})
}
