package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// parseRaw parses an expression without running the rewriter, so the result
// is the unmodified tree used as the differential baseline.
func parseRaw(t testing.TB, helper *typeutil.SchemaHelper, expr string) *planpb.Expr {
	e, err := parser.ParseExprTemplate(helper, expr, nil)
	require.NoError(t, err, expr)
	return e
}

// Expected filters have no unbound templates. Never optimize the expected tree.
func preparedPlan(t *testing.T, helper *typeutil.SchemaHelper, filter string) *planpb.Expr {
	t.Helper()
	return normalization.Normalize(proto.CloneOf(parseRaw(t, helper, filter)))
}

func isPlanTrue(e *planpb.Expr) bool { return e.GetAlwaysTrueExpr() != nil }

func isPlanFalse(e *planpb.Expr) bool {
	return e.GetUnaryExpr() != nil && e.GetUnaryExpr().GetOp() == planpb.UnaryExpr_Not && isPlanTrue(e.GetUnaryExpr().GetChild())
}

func optimizeChecked(t *testing.T, source *planpb.Expr, schema *typeutil.SchemaHelper) *planpb.Expr {
	t.Helper()
	snapshot := proto.CloneOf(source)
	validations := 0
	candidate, err := builtin.Optimize(source, schema, func(*planpb.Expr) error { validations++; return nil })
	require.NoError(t, err)
	require.Equal(t, 1, validations)
	require.NotNil(t, candidate)
	require.True(t, proto.Equal(snapshot, source), "typed optimization mutated input")
	return candidate
}

func buildSchemaHelperForRewriteT(t *testing.T) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 101, Name: "Int64Field", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "VarCharField", DataType: schemapb.DataType_VarChar},
		{FieldID: 103, Name: "StringField", DataType: schemapb.DataType_String},
		{FieldID: 104, Name: "FloatField", DataType: schemapb.DataType_Double},
		{FieldID: 105, Name: "BoolField", DataType: schemapb.DataType_Bool},
	}
	schema := &schemapb.CollectionSchema{
		Name:   "rewrite_test",
		AutoID: false,
		Fields: fields,
	}
	// enable text_match on string-like fields
	for _, f := range schema.Fields {
		if typeutil.IsStringType(f.DataType) {
			f.TypeParams = append(f.TypeParams, &commonpb.KeyValuePair{
				Key:   "enable_match",
				Value: "True",
			})
		}
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func buildSchemaHelperForRewriteNullableT(t *testing.T) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 101, Name: "Int64Field", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "VarCharField", DataType: schemapb.DataType_VarChar},
		{FieldID: 106, Name: "NullableBoolField", DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: 107, Name: "NullableInt64Field", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 108, Name: "NullableVarCharField", DataType: schemapb.DataType_VarChar, Nullable: true},
	}
	schema := &schemapb.CollectionSchema{
		Name:   "rewrite_nullable_test",
		AutoID: false,
		Fields: fields,
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

// findTermExpr recursively checks if any node in the plan tree is a TermExpr.
func findTermExpr(expr *planpb.Expr) *planpb.TermExpr {
	if expr == nil {
		return nil
	}
	if te := expr.GetTermExpr(); te != nil {
		return te
	}
	if be := expr.GetBinaryExpr(); be != nil {
		if found := findTermExpr(be.GetLeft()); found != nil {
			return found
		}
		return findTermExpr(be.GetRight())
	}
	if ue := expr.GetUnaryExpr(); ue != nil {
		return findTermExpr(ue.GetChild())
	}
	return nil
}

func findUnaryRangeExpr(expr *planpb.Expr, op planpb.OpType) *planpb.UnaryRangeExpr {
	if expr == nil {
		return nil
	}
	if ure := expr.GetUnaryRangeExpr(); ure != nil && ure.GetOp() == op {
		return ure
	}
	if be := expr.GetBinaryExpr(); be != nil {
		if found := findUnaryRangeExpr(be.GetLeft(), op); found != nil {
			return found
		}
		return findUnaryRangeExpr(be.GetRight(), op)
	}
	if ue := expr.GetUnaryExpr(); ue != nil {
		return findUnaryRangeExpr(ue.GetChild(), op)
	}
	return nil
}

func requireRefusal(t *testing.T, source *planpb.Expr, schema *typeutil.SchemaHelper, stage string) {
	t.Helper()
	before := proto.CloneOf(source)
	validate := func(*planpb.Expr) error { t.Fatal("refused candidate reached validation"); return nil }
	candidate, err := builtin.Optimize(source, schema, validate)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	require.ErrorContains(t, err, "predicate orchestration: "+stage)
	require.Nil(t, candidate)
	require.Same(t, source, builtin.Apply(source, schema, validate))
	require.True(t, proto.Equal(before, source))
}
