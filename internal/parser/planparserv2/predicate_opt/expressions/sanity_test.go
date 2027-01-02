package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCheckSanity(t *testing.T) {
	yes := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	integer := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
	shared := NewLogicalExpression(And, []Expression{yes, yes})
	require.NoError(t, CheckSanity(NewLogicalExpression(Or, []Expression{shared, shared})))
	require.NoError(t, CheckSanity(NewSpecialFormExpression(In, []Expression{integer, integer})))
	require.NoError(t, CheckSanity(NewSpecialFormExpression(IsNull, []Expression{integer})))
	for name, node := range map[string]Expression{
		"MATCH body":    &MatchExpression{predicate: integer},
		"arity":         &LogicalExpression{typ: semantics.BoolType, operator: Not, children: []Expression{yes, yes}},
		"operand type":  &LogicalExpression{typ: semantics.BoolType, operator: And, children: []Expression{yes, integer}},
		"empty IN":      &SpecialFormExpression{typ: semantics.BoolType, form: In},
		"IS NULL arity": &SpecialFormExpression{typ: semantics.BoolType, form: IsNull, arguments: []Expression{integer, integer}},
		"mixed IN":      &SpecialFormExpression{typ: semantics.BoolType, form: In, arguments: []Expression{integer, yes}},
	} {
		t.Run(name, func(t *testing.T) { require.ErrorIs(t, CheckSanity(node), merr.ErrServiceInternal) })
	}
}
