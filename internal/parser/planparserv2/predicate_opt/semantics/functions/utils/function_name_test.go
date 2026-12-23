package utils

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

func TestNewFunctionName(t *testing.T) {
	name := NewFunctionName("test", "equal")
	require.Equal(t, FunctionName{Namespace: "test", Name: "equal"}, name)
	if !assertions.Enabled {
		return
	}
	for _, invalid := range []FunctionName{{}, {Namespace: "test"}, {Name: "equal"}} {
		require.PanicsWithValue(t, "predicate_opt: expected a qualified function name", func() {
			NewFunctionName(invalid.Namespace, invalid.Name)
		})
	}
}
