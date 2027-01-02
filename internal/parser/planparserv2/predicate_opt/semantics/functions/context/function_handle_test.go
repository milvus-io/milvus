package context

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Verify accessors expose declaration identity and equality compares complete resolved signatures, not pointers.
func TestFunctionHandle(t *testing.T) {
	definition := catalogDeclaration("n")
	other := catalogDeclaration("m")
	other.Name.Name = "other"
	catalog := NewFunctionCatalog([]declarations.FunctionDeclaration{definition, other})
	foreign := NewFunctionCatalog([]declarations.FunctionDeclaration{definition})
	metadata := func(arguments []*semantics.Type, result *semantics.Type, display string) *functions.FunctionMetadata {
		policies := make([]functionutils.NullPolicy, len(arguments))
		return functions.NewFunctionMetadata(functions.NewFunctionSignature(arguments, result), display, utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, policies)
	}
	bound := uint64(32)
	text := semantics.NewVarCharType(&bound, false)
	arguments := []*semantics.Type{text, text}
	handle := &FunctionHandle{catalog: catalog, index: 0, metadata: metadata(arguments, semantics.BoolType, "first")}
	require.Equal(t, "test", handle.Namespace())
	require.Equal(t, "equal", handle.Name())
	require.Same(t, handle.metadata.Signature(), handle.Signature())
	equal := &FunctionHandle{catalog: catalog, index: 0, metadata: metadata([]*semantics.Type{semantics.NewVarCharType(&bound, false), text}, semantics.BoolType, "other display")}
	require.True(t, handle.Equal(equal))
	require.True(t, equal.Equal(handle))
	for _, candidate := range []*FunctionHandle{handle, equal} {
		matched := false
		allocations := testing.AllocsPerRun(100, func() { matched = handle.Equal(candidate) })
		require.True(t, matched)
		require.Zero(t, allocations)
	}
	bound = 64
	for _, different := range []*FunctionHandle{
		{catalog: foreign, index: 0, metadata: handle.metadata},
		{catalog: catalog, index: 1, metadata: handle.metadata},
		{catalog: catalog, index: 0, metadata: metadata([]*semantics.Type{semantics.NewVarCharType(&bound, false), text}, semantics.BoolType, "")},
		{catalog: catalog, index: 0, metadata: metadata(arguments, semantics.BoolTypeNullable, "")},
		{catalog: catalog, index: 0, metadata: metadata([]*semantics.Type{text.WithNullability(true), text}, semantics.BoolType, "")},
		{catalog: catalog, index: 0, metadata: metadata([]*semantics.Type{text, text.WithNullability(true)}, semantics.BoolType, "")},
		{catalog: catalog, index: 0, metadata: metadata([]*semantics.Type{text}, semantics.BoolType, "")},
	} {
		require.False(t, handle.Equal(different))
		require.False(t, different.Equal(handle))
	}
}
