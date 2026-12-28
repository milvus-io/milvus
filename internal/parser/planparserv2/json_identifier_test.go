package planparserv2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func nestedPathFromExpr(t *testing.T, expr *planpb.Expr) []string {
	t.Helper()
	require.NotNil(t, expr)
	switch {
	case expr.GetUnaryRangeExpr() != nil:
		return expr.GetUnaryRangeExpr().GetColumnInfo().GetNestedPath()
	case expr.GetExistsExpr() != nil:
		return expr.GetExistsExpr().GetInfo().GetNestedPath()
	case expr.GetUnaryExpr() != nil:
		return nestedPathFromExpr(t, expr.GetUnaryExpr().GetChild())
	case expr.GetBinaryExpr() != nil:
		if left := expr.GetBinaryExpr().GetLeft(); left.GetColumnExpr() != nil {
			return left.GetColumnExpr().GetInfo().GetNestedPath()
		}
		if right := expr.GetBinaryExpr().GetRight(); right.GetColumnExpr() != nil {
			return right.GetColumnExpr().GetInfo().GetNestedPath()
		}
	}
	t.Fatalf("expression has no JSON nested path: %v", expr)
	return nil
}

func TestJSONIdentifierKeyContainingBracketPair(t *testing.T) {
	helper := newTestSchemaHelper(t)

	cases := []struct {
		expr string
		want []string
	}{
		{`JSONField["a][b"] == 1`, []string{"a][b"}},
		{`JSONField['a][b'] == 1`, []string{"a][b"}},
		{`JSONField["a][b"]["c"] == 1`, []string{"a][b", "c"}},
		{`JSONField["pre"]["a][b"] == 1`, []string{"pre", "a][b"}},
		{`$meta["a][b"] == 1`, []string{"a][b"}},
		{`exists JSONField["a][b"]`, []string{"a][b"}},
		{`JSONField[r"a][b"] == 1`, []string{"a][b"}},
		{`JSONField["plain"] == 1`, []string{"plain"}},
		{`JSONField["a"]["b"] == 1`, []string{"a", "b"}},
	}

	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			expr, err := ParseExpr(helper, tc.expr, nil)
			require.NoError(t, err, tc.expr)
			require.Equal(t, tc.want, nestedPathFromExpr(t, expr), tc.expr)
		})
	}
}
