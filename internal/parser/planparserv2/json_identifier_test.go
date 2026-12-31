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
		{`JSONField["a\"][b"] == 1`, []string{`a\"][b`}},
		{`ArrayField[0] == 1`, []string{"0"}},
		{`JSONField["a\\"]["b"] == 1`, []string{`a\\`, "b"}},
		{`JSONField[r"a\\"]["b"] == 1`, []string{`a\\`, "b"}},
		{`JSONField["]["] == 1`, []string{"]["}},
		{`dyn["a][b"] == 1`, []string{"dyn", "a][b"}},
		{`JSONField['a\'][b'] == 1`, []string{`a\'][b`}},
		{`JSONField[R'a][b'] == 1`, []string{"a][b"}},
		{`JSONField["中文][b"] == 1`, []string{"中文][b"}},
		{`JSONField[r"\u0041][b"] == 1`, []string{`\u0041][b`}},
		{`JSONField["a][b"] is null`, []string{"a][b"}},
	}

	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			expr, err := ParseExpr(helper, tc.expr, nil)
			require.NoError(t, err, tc.expr)
			require.Equal(t, tc.want, nestedPathFromExpr(t, expr), tc.expr)
		})
	}
}

func TestSplitJSONIdentifierKeys(t *testing.T) {
	field, segments, err := splitJSONIdentifierKeys(`JSONField["a][b"]["c"]`)
	require.NoError(t, err)
	require.Equal(t, "JSONField", field)
	require.Equal(t, []string{`"a][b"`, `"c"`}, segments)

	field, segments, err = splitJSONIdentifierKeys(`JSONField[r"a][b"]`)
	require.NoError(t, err)
	require.Equal(t, "JSONField", field)
	require.Equal(t, []string{`r"a][b"`}, segments)

	field, segments, err = splitJSONIdentifierKeys(`ArrayField[0]`)
	require.NoError(t, err)
	require.Equal(t, "ArrayField", field)
	require.Equal(t, []string{"0"}, segments)

	invalid := []string{
		`JSONField`,
		`["a"]`,
		`JSONField[`,
		`JSONField["unterminated]`,
		`JSONField["a][b"`,
		`JSONField[]`,
		`JSONField["a"]x`,
		`JSONField["a"`,
		`JSONField["a"b]`,
		`JSONField["a\"]`,
		"JSONField[\"abc\\",
	}
	for _, identifier := range invalid {
		t.Run(identifier, func(t *testing.T) {
			_, _, err := splitJSONIdentifierKeys(identifier)
			require.Error(t, err, identifier)
		})
	}
}

func TestGetColumnInfoFromJSONIdentifierRejectsInvalidKeys(t *testing.T) {
	visitor := NewParserVisitor(newTestSchemaHelper(t), nil)

	_, err := visitor.getColumnInfoFromJSONIdentifier(`JSONField`)
	require.Error(t, err)

	_, err = visitor.getColumnInfoFromJSONIdentifier(`JSONField[foo]`)
	require.Error(t, err)
	require.Contains(t, err.Error(), "json key must be enclosed")

	_, err = visitor.getColumnInfoFromJSONIdentifier(`JSONField[""]`)
	require.Error(t, err)

	_, err = visitor.getColumnInfoFromJSONIdentifier(`ArrayField["a][b"]`)
	require.Error(t, err)
}
