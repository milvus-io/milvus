package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Text operators retain the entire native occurrence, including execution options,
// so no rewrite can interpret their query strings as ordinary scalar comparisons.
func TestExtraValuesOpaqueTextPredicates(t *testing.T) {
	translator := referenceTranslator(t)
	for _, op := range []planpb.OpType{planpb.OpType_TextMatch, planpb.OpType_PhraseMatch, planpb.OpType_TextMatchFuzzy} {
		t.Run(op.String(), func(t *testing.T) {
			source := &planpb.Expr{IsTemplate: true, Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_VarChar},
				Op:         op, Value: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "alpha beta"}},
				TemplateVariableName: "q", ExtraValues: []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 2}}},
			}}}
			source.GetUnaryRangeExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
			before := proto.Clone(source)
			for _, expected := range []*semantics.Type{nil, semantics.BoolType, semantics.BoolTypeNullable} {
				result, err := translator.FromExpr(source, expected)
				require.NoError(t, err)
				require.Equal(t, expressions.OpaqueKind, result.Kind())
				require.Empty(t, result.Children())
				require.True(t, semantics.BoolTypeNullable.Equal(result.Type()))
				exported, err := result.ToExpr()
				require.NoError(t, err)
				require.Same(t, source, exported)
				require.True(t, proto.Equal(before, source))
			}
			// Opaque admission also preserves unknown envelope fields.
			source.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
			result, err := translator.FromExpr(source, nil)
			require.NoError(t, err)
			exported, err := result.ToExpr()
			require.NoError(t, err)
			require.Same(t, source, exported)
		})
	}
}

// Ordinary comparison + extras is not produced by the parser and violates the
// trusted-input precondition. Characterize both builds without making this a
// supported input shape or adding a runtime rejection for synthetic data alone.
func TestUnaryRangeExtraValuesPrecondition(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	translator.functions = runtime.SharedFunctionContext()
	for _, op := range []planpb.OpType{planpb.OpType_Equal, planpb.OpType_NotEqual, planpb.OpType_LessThan, planpb.OpType_LessEqual, planpb.OpType_GreaterThan, planpb.OpType_GreaterEqual} {
		t.Run(op.String(), func(t *testing.T) {
			source := &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, Op: op, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 7}}, ExtraValues: []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 91}}}}
			before := proto.Clone(source)
			if assertions.Enabled {
				require.Panics(t, func() {
					_, _ = translator.translateUnaryRange(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: source}}}, nil)
				})
			} else {
				result, err := translator.translateUnaryRange(translatorContext{expr: &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: source}}}, nil)
				require.NoError(t, err)
				exported, err := result.ToExpr()
				require.NoError(t, err)
				expected := proto.Clone(source).(*planpb.UnaryRangeExpr)
				expected.ExtraValues = nil
				require.True(t, proto.Equal(expected, exported.GetUnaryRangeExpr()))
			}
			require.True(t, proto.Equal(before, source))
		})
	}
}
