package functions

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Verify metadata shares the implementation signature but owns both input and returned policy storage.
func TestFunctionMetadataOwnership(t *testing.T) {
	signature := NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType)
	policies := []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull}
	metadata := NewFunctionMetadata(signature, "integer equality", utils.Some(functionutils.BuiltInInt64Equal), utils.Some(functionutils.Equal), policies)
	policies[0] = functionutils.NullPolicyUnspecified
	view := metadata.NullPolicies()
	require.Equal(t, []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull}, view)
	view[1] = functionutils.NullPolicyUnspecified
	require.Equal(t, functionutils.PropagateNull, metadata.NullPolicyAt(0))
	require.Equal(t, functionutils.PropagateNull, metadata.NullPolicyAt(1))
	require.Same(t, signature, metadata.Signature())
	require.Equal(t, "integer equality", metadata.DisplayName())
	name, present := metadata.BuiltInName().Get()
	require.True(t, present)
	require.Equal(t, functionutils.BuiltInInt64Equal, name)
	op, present := metadata.Operator().Get()
	require.True(t, present)
	require.Equal(t, functionutils.Equal, op)
}

// Verify absent classifications, zero arity and PassNull with an intrinsically nonnullable result.
func TestFunctionMetadataDomains(t *testing.T) {
	for _, policies := range [][]functionutils.NullPolicy{nil, {}} {
		metadata := NewFunctionMetadata(NewFunctionSignature(nil, semantics.BoolType), "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, policies)
		require.Empty(t, metadata.DisplayName())
		require.Empty(t, metadata.NullPolicies())
		name, present := metadata.BuiltInName().Get()
		require.False(t, present)
		require.Empty(t, name)
		op, present := metadata.Operator().Get()
		require.False(t, present)
		require.Zero(t, op)
	}
	signature := NewFunctionSignature([]*semantics.Type{semantics.Int64TypeNullable}, semantics.Int64Type)
	metadata := NewFunctionMetadata(signature, "", utils.Some(functionutils.BuiltInFunctionName("custom")), utils.Optional[functionutils.OperatorType]{}, []functionutils.NullPolicy{functionutils.PassNull})
	require.Equal(t, functionutils.PassNull, metadata.NullPolicyAt(0))
	require.Same(t, semantics.Int64Type, metadata.Signature().ResultType())
}

// Verify debug assertions reject structural registration mistakes and invalid signatures.
func TestFunctionMetadataValidation(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	signature := NewFunctionSignature([]*semantics.Type{semantics.Int64Type}, semantics.Int64Type)
	for _, tc := range []struct {
		name     utils.Optional[functionutils.BuiltInFunctionName]
		op       utils.Optional[functionutils.OperatorType]
		policies []functionutils.NullPolicy
	}{
		{name: utils.Some(functionutils.BuiltInFunctionName("")), policies: []functionutils.NullPolicy{functionutils.PropagateNull}},
		{op: utils.Some(functionutils.OperatorType(0)), policies: []functionutils.NullPolicy{functionutils.PropagateNull}},
		{op: utils.Some(functionutils.OperatorType(255)), policies: []functionutils.NullPolicy{functionutils.PropagateNull}},
		{},
		{policies: []functionutils.NullPolicy{functionutils.PassNull}},
	} {
		require.Panics(t, func() {
			NewFunctionMetadata(signature, "", tc.name, tc.op, tc.policies)
		})
	}
	for _, invalid := range []*FunctionSignature{nil} {
		require.Panics(t, func() {
			NewFunctionMetadata(invalid, "", utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Optional[functionutils.OperatorType]{}, nil)
		})
	}
}

// Verify conversion preserves identity and implementation semantics while isolating mutable policies.
func TestDeclarationFromMetadata(t *testing.T) {
	name := functionutils.NewFunctionName("milvus.scalar.v1", "equal")
	signature := NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, semantics.BoolType)
	metadata := NewFunctionMetadata(signature, "integer equality", utils.Some(functionutils.BuiltInInt64Equal), utils.Some(functionutils.Equal), []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull})
	declaration := DeclarationFromMetadata(name, metadata)
	require.Equal(t, name, declaration.Name)
	require.Equal(t, metadata.DisplayName(), declaration.DisplayName)
	require.Equal(t, metadata.BuiltInName(), declaration.BuiltInName)
	require.Equal(t, metadata.Operator(), declaration.Operator)
	require.Equal(t, metadata.NullPolicies(), declaration.NullPolicies)
	require.Equal(t, signature.ArgumentCount(), declaration.Signature.ArgumentCount())
	for i, typ := range signature.ArgumentTypes() {
		require.Same(t, typ, declaration.Signature.ArgumentAt(i).Type())
	}
	require.Same(t, signature.ResultType(), declaration.Signature.Result().Type())
	declaration.NullPolicies[0] = functionutils.NullPolicyUnspecified
	require.Equal(t, functionutils.PropagateNull, metadata.NullPolicyAt(0))
}
