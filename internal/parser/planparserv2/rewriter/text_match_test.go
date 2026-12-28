package rewriter_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// collectTextMatchLiterals walks the provided expr and collects all OpType_TextMatch literals (grouped by fieldId) into the returned map.
func collectTextMatchLiterals(t *testing.T, expr *planpb.Expr) map[int64][]string {
	t.Helper()
	colToLiterals := map[int64][]string{}
	var collect func(e *planpb.Expr)
	collect = func(e *planpb.Expr) {
		require.NotNil(t, e)
		if ue := e.GetUnaryRangeExpr(); ue != nil && ue.GetOp() == planpb.OpType_TextMatch {
			col := ue.GetColumnInfo()
			colToLiterals[col.GetFieldId()] = append(colToLiterals[col.GetFieldId()], ue.GetValue().GetStringVal())
			return
		}
		if be := e.GetBinaryExpr(); be != nil && be.GetOp() == planpb.BinaryExpr_LogicalOr {
			collect(be.GetLeft())
			collect(be.GetRight())
			return
		}
		t.Fatalf("unexpected expr node in text_match OR tree: %v", e)
	}
	collect(expr)
	return colToLiterals
}

func TestRewrite_TextMatch_OR_NoMerge(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	varCharField, err := helper.GetFieldFromName("VarCharField")
	require.NoError(t, err)
	expr, err := parser.ParseExpr(helper, `text_match(VarCharField, "A C") or text_match(VarCharField, "B D")`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "text_match OR-merge is disabled; branches must remain unmerged")
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
	colToLiterals := collectTextMatchLiterals(t, expr)
	require.Len(t, colToLiterals, 1)
	require.ElementsMatch(t, []string{"A C", "B D"}, colToLiterals[varCharField.GetFieldID()])
}

func TestRewrite_TextMatch_OR_DifferentField_NoMerge(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `text_match(VarCharField, "A") or text_match(StringField, "B")`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be)
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
	require.NotNil(t, be.GetLeft().GetUnaryRangeExpr())
	require.NotNil(t, be.GetRight().GetUnaryRangeExpr())
}

func TestRewrite_TextMatch_OR_MultiFields_NoMerge(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	varCharField, err := helper.GetFieldFromName("VarCharField")
	require.NoError(t, err)
	stringField, err := helper.GetFieldFromName("StringField")
	require.NoError(t, err)
	expr, err := parser.ParseExpr(helper, `text_match(VarCharField, "A") or text_match(StringField, "A") or text_match(VarCharField, "B")`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be)
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())

	colToLiterals := collectTextMatchLiterals(t, expr)
	require.Len(t, colToLiterals, 2)
	require.ElementsMatch(t, []string{"A", "B"}, colToLiterals[varCharField.GetFieldID()])
	require.ElementsMatch(t, []string{"A"}, colToLiterals[stringField.GetFieldID()])
}

func TestRewrite_TextMatch_OR_MoreMultiFields_NoMerge(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	varCharField, err := helper.GetFieldFromName("VarCharField")
	require.NoError(t, err)
	stringField, err := helper.GetFieldFromName("StringField")
	require.NoError(t, err)
	expr, err := parser.ParseExpr(helper, `text_match(VarCharField, "A") or (text_match(StringField, "C") or text_match(VarCharField, "B")) or text_match(StringField, "D")`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be)
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())

	colToLiterals := collectTextMatchLiterals(t, expr)
	require.Len(t, colToLiterals, 2)
	require.ElementsMatch(t, []string{"A", "B"}, colToLiterals[varCharField.GetFieldID()])
	require.ElementsMatch(t, []string{"C", "D"}, colToLiterals[stringField.GetFieldID()])
}

func TestRewrite_TextMatch_OR_WithOption_NoMerge(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	expr, err := parser.ParseExpr(helper, `text_match(VarCharField, "A", minimum_should_match=1) or text_match(VarCharField, "B")`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be)
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
}
