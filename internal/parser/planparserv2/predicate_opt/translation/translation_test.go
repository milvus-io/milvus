package translation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Refuse deferred capabilities and assert trusted source/service preconditions in debug builds.
func TestFromExprFailureBoundary(t *testing.T) {
	schema := &typeutil.SchemaHelper{}
	functions := functioncontext.NewFunctionContext(functioncontext.NewFunctionCatalog(nil), nil)
	translator := NewTranslator(schema, functions)
	require.Same(t, schema, translator.schema)
	require.Same(t, functions, translator.functions)
	result, err := translator.FromExpr(&planpb.Expr{}, nil)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	if assertions.Enabled {
		require.Panics(t, func() { _, _ = translator.FromExpr(nil, nil) })
		require.Panics(t, func() { NewTranslator(nil, functions) })
		require.Panics(t, func() { NewTranslator(schema, nil) })
	}
}
