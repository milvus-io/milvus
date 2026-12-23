package type_analysis

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func jsonPath() *planpb.ColumnInfo {
	return &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_JSON, NestedPath: []string{"p"}}
}

func columnExpr(column *planpb.ColumnInfo) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: column}}}
}

func comparison(column *planpb.ColumnInfo) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: column, Op: planpb.OpType_GreaterThan,
		Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 23}},
	}}}
}

// Derives fixtures from the protobuf schema so new variants and child fields require coverage.
func TestCollectEveryNativeVariant(t *testing.T) {
	descriptor := (&planpb.Expr{}).ProtoReflect().Descriptor()
	variants := descriptor.Oneofs().ByName("expr").Fields()
	for i := 0; i < variants.Len(); i++ {
		variant := variants.Get(i)
		t.Run(string(variant.Name()), func(t *testing.T) {
			root := &planpb.Expr{}
			message := root.ProtoReflect()
			payload := message.NewField(variant).Message()
			message.Set(variant, protoreflect.ValueOfMessage(payload))
			expected := make(map[*planpb.ColumnInfo][]*planpb.Expr)
			fields := payload.Descriptor().Fields()
			for j := 0; j < fields.Len(); j++ {
				field := fields.Get(j)
				if field.Message() == nil {
					continue
				}
				switch field.Message().FullName() {
				case (&planpb.ColumnInfo{}).ProtoReflect().Descriptor().FullName():
					column := jsonPath()
					payload.Set(field, protoreflect.ValueOfMessage(column.ProtoReflect()))
					if variant.Name() == "column_expr" {
						expected[column] = nil // A bare reference has no consuming context.
					} else {
						expected[column] = []*planpb.Expr{root}
					}
				case descriptor.FullName():
					column := jsonPath()
					nested := comparison(column)
					expected[column] = []*planpb.Expr{nested}
					if field.IsList() {
						list := payload.Mutable(field).List()
						list.Append(protoreflect.ValueOfMessage(nested.ProtoReflect()))
						direct := jsonPath()
						list.Append(protoreflect.ValueOfMessage(columnExpr(direct).ProtoReflect()))
						expected[direct] = []*planpb.Expr{root}
					} else {
						payload.Set(field, protoreflect.ValueOfMessage(nested.ProtoReflect()))
					}
				}
			}
			before := proto.Clone(root)
			var inference TypeInference
			require.NoError(t, inference.Collect(root))
			require.Len(t, inference.constraints, len(expected))
			for column, contexts := range expected {
				constraints, found := inference.constraints[column]
				require.True(t, found)
				require.Len(t, constraints, len(contexts))
				for i, context := range contexts {
					require.Same(t, context, constraints[i].Context)
				}
			}
			require.True(t, proto.Equal(before, root), "collection must not mutate native input")
		})
	}
}

func TestCollectPostorderAndPointerIdentity(t *testing.T) {
	shared := jsonPath()
	distinct := proto.Clone(shared).(*planpb.ColumnInfo)
	inner := comparison(shared)
	outer := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{
		FunctionName: "test", FunctionParameters: []*planpb.Expr{
			columnExpr(shared), inner, columnExpr(distinct), columnExpr(shared),
		},
	}}}
	var inference TypeInference
	require.NoError(t, inference.Collect(outer))
	require.Len(t, inference.constraints, 2)
	contexts := inference.constraints[shared]
	require.Len(t, contexts, 3)
	require.Same(t, inner, contexts[0].Context)
	require.Same(t, outer, contexts[1].Context)
	require.Same(t, outer, contexts[2].Context)
	require.Len(t, inference.constraints[distinct], 1)
	require.Same(t, outer, inference.constraints[distinct][0].Context)
}

func TestCollectSharedMembershipContexts(t *testing.T) {
	shared := jsonPath()
	numeric := comparison(shared)
	numeric.GetUnaryRangeExpr().Op = planpb.OpType_Equal
	text := comparison(shared)
	text.GetUnaryRangeExpr().Op = planpb.OpType_Equal
	text.GetUnaryRangeExpr().Value = &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "a"}}
	root := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op: planpb.BinaryExpr_LogicalOr, Left: numeric, Right: text,
	}}}
	var inference TypeInference
	require.NoError(t, inference.Collect(root))
	require.Len(t, inference.constraints, 1)
	require.Len(t, inference.constraints[shared], 2)
	require.Same(t, numeric, inference.constraints[shared][0].Context)
	require.Same(t, text, inference.constraints[shared][1].Context)
}

func TestCollectEligibilityOptionalChildrenAndReset(t *testing.T) {
	path := jsonPath()
	rootJSON := &planpb.ColumnInfo{DataType: schemapb.DataType_JSON}
	scalar := &planpb.ColumnInfo{DataType: schemapb.DataType_Int64, NestedPath: []string{"0"}}
	array := &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, NestedPath: []string{"0"}}
	length := &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{
		Op: planpb.ArithOpType_ArrayLength, Left: columnExpr(path),
	}}}
	root := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{
		FunctionParameters: []*planpb.Expr{length, columnExpr(rootJSON), columnExpr(scalar), columnExpr(array)},
	}}}
	var inference TypeInference
	require.NoError(t, inference.Collect(root))
	require.Len(t, inference.constraints, 1)
	require.Same(t, length, inference.constraints[path][0].Context)
	inference.knownTypes[root] = semantics.BoolType
	fresh := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	require.NoError(t, inference.Collect(fresh))
	require.Empty(t, inference.constraints)
	require.Len(t, inference.knownTypes, 1)
	require.Same(t, semantics.BoolType, inference.knownTypes[fresh])
}

func TestCollectFailureDiscardsPartialState(t *testing.T) {
	root := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Left: comparison(jsonPath()), Right: &planpb.Expr{},
	}}}
	var inference TypeInference
	require.ErrorIs(t, inference.Collect(root), merr.ErrServiceUnimplemented)
	require.Empty(t, inference.constraints)
	require.Empty(t, inference.knownTypes)
	require.ErrorIs(t, inference.Collect(nil), merr.ErrServiceInternal)
	require.Empty(t, inference.constraints)
}
