package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestMatchExpressionRoundTripAndRebuild(t *testing.T) {
	for _, mode := range []planpb.MatchType{planpb.MatchType_MatchAll, planpb.MatchType_MatchAny, planpb.MatchType_MatchLeast, planpb.MatchType_MatchMost, planpb.MatchType_MatchExact} {
		t.Run(mode.String(), func(t *testing.T) {
			body := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
			nativeBody, err := body.ToExpr()
			require.NoError(t, err)
			source := &planpb.Expr{IsTemplate: true, Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: mode, Count: 3, Predicate: nativeBody}}}
			source.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
			source.GetMatchExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x02})
			snapshot := proto.Clone(source)
			scope := new(FieldScopeId)
			match := NewMatchExpression(source, body, scope)
			require.Same(t, source, match.carrier)
			require.Equal(t, MatchKind, match.Kind())
			require.Same(t, semantics.BoolTypeNullable, match.Type())
			require.Same(t, scope, match.FieldScopeId())
			require.Equal(t, "items", match.StructName())
			require.Equal(t, mode, match.MatchType())
			require.Equal(t, int64(3), match.Count())
			require.Equal(t, 1, match.ChildCount())
			require.Same(t, body, match.ChildAt(0))
			children := match.Children()
			children[0] = nil
			require.Same(t, body, match.Predicate())
			unchanged, err := match.WithChildren([]Expression{body})
			require.NoError(t, err)
			require.Same(t, match, unchanged)
			exported, err := match.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, exported))
			require.True(t, proto.Equal(snapshot, source))
			require.Contains(t, match.String(), mode.String())
			require.Contains(t, PrettyPrint(match), "mode="+mode.String()+" count=3")
			require.Contains(t, PrettyPrint(match), "predicate: LiteralExpression")

			flag := NewScopedReferenceExpression(&planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Bool, ElementType: schemapb.DataType_Bool, IsElementLevel: true, Nullable: true}, semantics.BoolTypeNullable, "items[flag]", scope)
			for _, replacement := range []Expression{
				NewLiteralExpression(semantics.NewBool(semantics.BoolType, false)),
				flag,
				NewSpecialFormExpression(IsNull, []Expression{flag}),
			} {
				rebuilt, err := match.WithChildren([]Expression{replacement})
				require.NoError(t, err)
				require.NotSame(t, match, rebuilt)
				require.Same(t, scope, rebuilt.(*MatchExpression).FieldScopeId())
				require.Same(t, semantics.BoolTypeNullable, rebuilt.Type())
				got, err := rebuilt.ToExpr()
				require.NoError(t, err)
				expected := proto.Clone(snapshot).(*planpb.Expr)
				expected.GetMatchExpr().Predicate, err = replacement.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(expected, got))
				require.NotNil(t, got.GetMatchExpr())
			}
			// An empty IN still has no native encoding.
			unsupported := NewSpecialFormExpression(In, []Expression{flag})
			failed, err := match.WithChildren([]Expression{unsupported})
			require.NoError(t, err)
			_, bodyErr := unsupported.ToExpr()
			require.ErrorIs(t, bodyErr, merr.ErrServiceUnimplemented)
			_, wrapperErr := failed.ToExpr()
			require.ErrorIs(t, wrapperErr, merr.ErrServiceUnimplemented)
			require.EqualError(t, wrapperErr, bodyErr.Error())
			// Exported wrapper metadata is independent of the borrowed source.
			exported.GetMatchExpr().Count = 99
			again, err := match.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, again))
			for _, invalid := range [][]Expression{nil, {body, body}, {NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))}} {
				_, err := match.WithChildren(invalid)
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			}
			if assertions.Enabled {
				require.Panics(t, func() { match.ChildAt(1) })
			}
		})
	}
}

func TestMatchExpressionIdentity(t *testing.T) {
	yes := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	no := NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	body := NewLogicalExpression(And, []Expression{yes, no})
	reversed := NewLogicalExpression(And, []Expression{no, yes})
	source := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", MatchType: planpb.MatchType_MatchLeast, Count: 2}}}
	scope := new(FieldScopeId)
	match := NewMatchExpression(source, body, scope)
	require.Same(t, source, match.carrier)
	same := NewMatchExpression(proto.Clone(source).(*planpb.Expr), body, scope)
	require.True(t, match.Equal(same))
	require.True(t, match.EquivalentConservatively(same))
	differentNativeBody := proto.Clone(source).(*planpb.Expr)
	differentNativeBody.GetMatchExpr().Predicate, _ = yes.ToExpr()
	require.True(t, match.Equal(NewMatchExpression(differentNativeBody, body, scope)))
	reordered := NewMatchExpression(source, reversed, scope)
	require.False(t, match.Equal(reordered))
	require.False(t, match.EquivalentConservatively(reordered))
	distinct := NewMatchExpression(source, body, new(FieldScopeId))
	require.False(t, match.Equal(distinct))
	require.False(t, match.EquivalentConservatively(distinct))
	require.False(t, match.Equal(body))
	for _, change := range []func(*planpb.Expr){
		func(e *planpb.Expr) { e.GetMatchExpr().StructName = "other" },
		func(e *planpb.Expr) { e.GetMatchExpr().MatchType = planpb.MatchType_MatchMost },
		func(e *planpb.Expr) { e.GetMatchExpr().Count++ },
		func(e *planpb.Expr) { e.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01}) },
		func(e *planpb.Expr) { e.GetMatchExpr().ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01}) },
	} {
		copy := proto.Clone(source).(*planpb.Expr)
		change(copy)
		other := NewMatchExpression(copy, body, scope)
		require.False(t, match.Equal(other))
		require.False(t, match.EquivalentConservatively(other))
	}
}
