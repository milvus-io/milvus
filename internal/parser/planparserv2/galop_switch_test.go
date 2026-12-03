package planparserv2

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	gen "github.com/milvus-io/milvus/internal/parser/planparserv2/generated"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// TestExprParserSwitch checks proxy.exprParser.galopEnabled: both parsers give
// the same trees and accept the same expressions, and the switch takes effect
// without a restart.
func TestExprParserSwitch(t *testing.T) {
	key := paramtable.Get().ProxyCfg.ExprParserGalopEnabled.Key
	require.True(t, paramtable.Get().ProxyCfg.ExprParserGalopEnabled.GetAsBool())
	t.Cleanup(func() { _ = paramtable.Get().Reset(key) })

	names := gen.NewPlanParser(nil)
	parseAll := func(galop bool, suffix string) map[string]string {
		require.NoError(t, paramtable.Get().Save(key, fmt.Sprint(galop)))
		out := map[string]string{}
		for _, expr := range corpusList() {
			// A different suffix per parser keeps the expression cache from
			// answering for the other one.
			ast, err := handleInternal(expr + suffix)
			if err != nil {
				out[expr] = "error"
				continue
			}
			out[expr] = ast.ToStringTree(nil, names)
		}
		return out
	}
	require.Equal(t, parseAll(false, " "), parseAll(true, "  "))

	// Syntax errors are reported by both parsers.
	for i, galop := range []bool{false, true} {
		require.NoError(t, paramtable.Get().Save(key, fmt.Sprint(galop)))
		_, err := handleInternal(fmt.Sprintf("Int64Field == == %d", i))
		require.Error(t, err)
	}

	// The one known difference between the parsers shows which one ran: with a
	// syntax error followed by a lexical error, ANTLR's two-stage parse keeps the
	// syntax error and galop (like ANTLR's single LL pass) the lexical one.
	require.NoError(t, paramtable.Get().Save(key, "false"))
	_, err := handleInternal("> 1 # antlr")
	require.ErrorContains(t, err, "extraneous input '>'")
	require.NoError(t, paramtable.Get().Save(key, "true"))
	_, err = handleInternal("> 1 # galop")
	require.ErrorContains(t, err, "token recognition error at: '#'")
}
