package declarations_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// The shared catalog resolves promoted arithmetic across numeric domain pairs.
func TestScalarArithmeticDeclarations(t *testing.T) {
	context := runtime.SharedFunctionContext()
	for _, test := range []struct {
		operator functionutils.OperatorType
		left     *semantics.Type
		right    *semantics.Type
		result   *semantics.Type
	}{
		{functionutils.Add, semantics.Int64Type, semantics.Int64Type, semantics.Int64Type},
		{functionutils.Add, semantics.Int8Type, semantics.Int64Type, semantics.Int64Type},
		{functionutils.Add, semantics.Int64Type, semantics.Float64Type, semantics.Float64Type},
		{functionutils.Multiply, semantics.Float32Type, semantics.Float64Type, semantics.Float64Type},
		{functionutils.Divide, semantics.Int16Type, semantics.Int32Type, semantics.Int64Type},
		{functionutils.Subtract, semantics.Int64Type, semantics.Float64Type, semantics.Float64Type},
	} {
		handle, err := context.ArithmeticFunction(test.operator, []*semantics.Type{test.left, test.right})
		require.NoError(t, err)
		require.True(t, handle.Signature().ResultType().Equal(test.result))
		require.True(t, context.IsArithmeticFunction(handle))
	}
}

// Modulus remains integer-only; unknown families still fail as unsupported lookups.
func TestScalarArithmeticDeclarationsBoundaries(t *testing.T) {
	context := runtime.SharedFunctionContext()
	for _, test := range []struct {
		operator functionutils.OperatorType
		left     *semantics.Type
		right    *semantics.Type
	}{
		{functionutils.Modulus, semantics.Float64Type, semantics.Float64Type},
		{functionutils.Add, semantics.NewVarCharType(nil, false), semantics.Int64Type},
		{functionutils.Add, semantics.Int64Type, semantics.BoolType},
	} {
		_, err := context.ArithmeticFunction(test.operator, []*semantics.Type{test.left, test.right})
		require.Error(t, err)
	}
}
