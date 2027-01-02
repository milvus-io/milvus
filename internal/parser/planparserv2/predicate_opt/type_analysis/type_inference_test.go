package type_analysis

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestResolvedTypeContextsAndReset(t *testing.T) {
	column := jsonPath()
	first, second := comparison(column), comparison(column)
	text := semantics.NewVarCharType(nil, true)
	inference := TypeInference{
		resolvedTypes: map[*planpb.ColumnInfo][]resolvedType{
			column: {{context: first, typ: semantics.Int64TypeNullable}, {context: second, typ: text}},
		},
	}
	for context, expected := range map[*planpb.Expr]*semantics.Type{first: semantics.Int64TypeNullable, second: text} {
		actual, found := inference.ResolvedType(column, context)
		require.True(t, found)
		require.Same(t, expected, actual)
	}
	_, found := inference.ResolvedType(column, proto.Clone(first).(*planpb.Expr))
	require.False(t, found)
	_, found = inference.ResolvedType(proto.Clone(column).(*planpb.ColumnInfo), first)
	require.False(t, found)

	require.NoError(t, inference.Collect(first))
	_, found = inference.ResolvedType(column, first)
	require.False(t, found, "collection must not retain previous inference results")
	inference.resolvedTypes[column] = []resolvedType{{context: first, typ: text}}
	require.Error(t, inference.Collect(nil))
	actual, found := inference.ResolvedType(column, first)
	require.False(t, found)
	require.Nil(t, actual)
}
