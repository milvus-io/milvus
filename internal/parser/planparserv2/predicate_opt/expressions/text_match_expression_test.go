package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func textMatchReference(t *testing.T, fieldID int64, nullable bool) *ReferenceExpression {
	t.Helper()
	column := &planpb.ColumnInfo{FieldId: fieldID, DataType: schemapb.DataType_VarChar, Nullable: nullable}
	return NewReferenceExpression(column, semantics.NewVarCharType(nil, nullable), "text")
}

func textMatchOption(value string) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: value}}
}

// Verify leaf identity, export round-trip and option retention.
func TestTextMatchExpression(t *testing.T) {
	reference := textMatchReference(t, 101, true)
	node := NewTextMatchExpression(planpb.OpType_TextMatch, reference, "A C", []*planpb.GenericValue{textMatchOption("minimum_should_match")})
	require.Equal(t, TextMatchKind, node.Kind())
	require.Same(t, semantics.BoolTypeNullable, node.Type())
	require.Same(t, reference, node.Reference())
	require.Equal(t, planpb.OpType_TextMatch, node.Op())
	require.Equal(t, "A C", node.Literal())
	require.Len(t, node.ExtraValues(), 1)
	require.Empty(t, node.Children())
	rebuilt, err := node.WithChildren(nil)
	require.NoError(t, err)
	require.Same(t, node, rebuilt)
	require.True(t, node.Equal(rebuilt))
	require.True(t, node.Equal(NewTextMatchExpression(planpb.OpType_TextMatch, reference, "A C", []*planpb.GenericValue{textMatchOption("minimum_should_match")})))
	require.False(t, node.Equal(NewTextMatchExpression(planpb.OpType_PhraseMatch, reference, "A C", nil)))
	require.False(t, node.Equal(NewTextMatchExpression(planpb.OpType_TextMatch, reference, "A D", nil)))
	require.False(t, node.Equal(NewTextMatchExpression(planpb.OpType_TextMatch, reference, "A C", nil)))
	require.False(t, node.Equal(reference))
	require.Contains(t, node.String(), "text_match")
	if assertions.Enabled {
		require.Panics(t, func() { node.ChildAt(0) })
		require.Panics(t, func() { NewTextMatchExpression(planpb.OpType_Equal, reference, "x", nil) })
		require.Panics(t, func() { NewTextMatchExpression(planpb.OpType_TextMatch, nil, "x", nil) })
	}
	rejected, err := node.WithChildren([]Expression{NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))})
	require.Nil(t, rejected)
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, IncompatibleChildren, failure.Category())
}

// Diagnostics identify the operation without printing query text or option values.
func TestTextMatchDiagnostics(t *testing.T) {
	node := NewTextMatchExpression(planpb.OpType_TextMatch, textMatchReference(t, 101, true),
		"private-query", []*planpb.GenericValue{textMatchOption("private-option")})
	for _, output := range []string{node.String(), PrettyPrint(node)} {
		require.Contains(t, output, "op=TextMatch")
		require.Contains(t, output, "field_id=101")
		require.Contains(t, output, "options=1")
		require.NotContains(t, output, "private-query")
		require.NotContains(t, output, "private-option")
	}
}

// Verify export shares the retained options and reproduces the reference column under the immutability contract.
func TestTextMatchExport(t *testing.T) {
	reference := textMatchReference(t, 101, true)
	options := []*planpb.GenericValue{textMatchOption("1"), textMatchOption("2")}
	node := NewTextMatchExpression(planpb.OpType_TextMatch, reference, "A B", options)
	exported, err := node.ToExpr()
	require.NoError(t, err)
	native := exported.GetUnaryRangeExpr()
	require.NotNil(t, native)
	require.Equal(t, planpb.OpType_TextMatch, native.GetOp())
	require.Equal(t, "A B", native.GetValue().GetStringVal())
	require.True(t, proto.Equal(reference.ColumnInfo(), native.GetColumnInfo()))
	require.Len(t, native.GetExtraValues(), 2)
	require.Same(t, options[0], native.GetExtraValues()[0])
	require.Same(t, options[1], native.GetExtraValues()[1])
	// Repeated export reuses the same borrowed option elements.
	again, err := node.ToExpr()
	require.NoError(t, err)
	require.Same(t, native.GetExtraValues()[0], again.GetUnaryRangeExpr().GetExtraValues()[0])
}

// Verify Phrase and Fuzzy share the same shape without merging into TextMatch identity.
func TestTextMatchOperatorVariants(t *testing.T) {
	reference := textMatchReference(t, 101, false)
	for _, op := range []planpb.OpType{planpb.OpType_PhraseMatch, planpb.OpType_TextMatchFuzzy} {
		node := NewTextMatchExpression(op, reference, "exact phrase", nil)
		require.Equal(t, op, node.Op())
		require.Equal(t, TextMatchKind, node.Kind())
		exported, err := node.ToExpr()
		require.NoError(t, err)
		require.Equal(t, op, exported.GetUnaryRangeExpr().GetOp())
		require.False(t, node.Equal(NewTextMatchExpression(planpb.OpType_TextMatch, reference, "exact phrase", nil)))
	}
}
