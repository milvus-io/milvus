package functions

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Recognition requires the standard scalar, Boolean-result and strict NULL-policy contract.
func TestRecognizeScalarComparison(t *testing.T) {
	for _, tc := range []struct {
		op          fu.OperatorType
		typ, result *semantics.Type
		policy      fu.NullPolicy
		want        bool
	}{
		{fu.Equal, semantics.BoolType, semantics.BoolType, fu.PropagateNull, true},
		{fu.LessThan, semantics.BoolType, semantics.BoolType, fu.PropagateNull, false},
		{fu.Equal, semantics.Int64Type, semantics.BoolTypeNullable, fu.PropagateNull, false},
		{fu.Equal, semantics.Int64Type, semantics.BoolType, fu.NullPolicyUnspecified, false},
		{fu.Add, semantics.Int64Type, semantics.BoolType, fu.PropagateNull, false},
		{fu.Equal, semantics.NewArrayType(semantics.Int64Type, false), semantics.BoolType, fu.PropagateNull, false},
	} {
		m := NewFunctionMetadata(NewFunctionSignature([]*semantics.Type{tc.typ, tc.typ}, tc.result), "test", utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(tc.op), []fu.NullPolicy{tc.policy, tc.policy})
		op, ok := RecognizeScalarComparison(m, tc.typ.WithNullability(true), tc.typ)
		require.Equal(t, tc.want, ok)
		if ok {
			require.Equal(t, tc.op, op)
		}
	}
	require.False(t, IsScalarComparison(fu.Equal, semantics.Int32Type, semantics.Int64Type))
}
