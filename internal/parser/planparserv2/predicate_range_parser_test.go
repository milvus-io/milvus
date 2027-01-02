package planparserv2_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func buildFloat32SchemaHelperT(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	schema := &schemapb.CollectionSchema{
		Name: "float32_rewrite_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "Float32Field", DataType: schemapb.DataType_Float},
			{FieldID: 102, Name: "DoubleField", DataType: schemapb.DataType_Double},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func TestRewrite_Float32NarrowingSemantics(t *testing.T) {
	helper := buildFloat32SchemaHelperT(t)

	// 1.00000001 and 1.0 denote the same FLOAT. Require a real reduction,
	// not just equivalent execution of the unoptimized fallback.
	for _, tc := range []struct {
		query string
		want  string
	}{
		{"Float32Field > 1.0 && Float32Field < 1.00000001", "false"},
		{"Float32Field >= 1.0 && Float32Field <= 1.00000001", "Float32Field == 1.0"},
		{"Float32Field in [1.0, 2.0] && Float32Field == 1.00000001", "Float32Field == 1.0"},
		{"Float32Field in [1.0, 2.0] && Float32Field in [1.00000001, 3.0]", "Float32Field == 1.0"},
		{"Float32Field in [1.0, 2.0] && Float32Field > 1.00000001", "Float32Field == 2.0"},
		{"Float32Field in [1.0, 2.0] && Float32Field >= 1.00000001", "Float32Field in [1.0, 2.0]"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			configure := pt.Switches(t)
			configure(false, false)
			want, err := parser.ParseExpr(helper, tc.want, nil)
			require.NoError(t, err)
			observation := observeParserAttempt(t)
			configure(false, true)
			served, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, 1, observation.attempts)
			require.NoError(t, observation.err)
			require.Equal(t, 1, observation.validations)
			require.Same(t, observation.candidate, served)
			require.True(t, proto.Equal(observation.snapshot, observation.source))
			require.True(t, proto.Equal(want, served), "want %v, got %v", want, served)
		})
	}

	t.Run("DoubleField preserves the non-empty interval", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, "DoubleField > 1.0 && DoubleField < 1.00000001", nil)
		require.NoError(t, err)
		require.NotNil(t, expr.GetBinaryExpr())
	})
}

func TestRewriteFloatingRangeSyntax(t *testing.T) {
	helper := buildFloat32SchemaHelperT(t)
	for _, tc := range []struct{ lower, upper, reverseLower, wantFloat string }{
		{"<", "<", ">", "false"},
		{"<=", "<", ">=", "false"},
		{"<", "<=", ">", "false"},
		{"<=", "<=", ">=", "Float32Field == 1.0"},
	} {
		for _, field := range []string{"Float32Field", "DoubleField"} {
			chain := "1.0 " + tc.lower + " " + field + " " + tc.upper + " 1.00000001"
			and := field + " " + tc.reverseLower + " 1.0 && " + field + " " + tc.upper + " 1.00000001"
			for _, query := range []string{chain, and} {
				t.Run(query, func(t *testing.T) {
					configure := pt.Switches(t)
					configure(false, false)
					wantQuery := tc.wantFloat
					if field == "DoubleField" {
						wantQuery = and // The original DOUBLE interval remains non-empty.
					}
					want, err := parser.ParseExpr(helper, wantQuery, nil)
					require.NoError(t, err)
					observation := observeParserAttempt(t)
					configure(false, true)
					got, err := parser.ParseExpr(helper, query, nil)
					require.NoError(t, err)
					require.Equal(t, 1, observation.attempts)
					require.NoError(t, observation.err)
					require.Equal(t, 1, observation.validations)
					require.Same(t, observation.candidate, got)
					require.True(t, proto.Equal(observation.snapshot, observation.source))
					if query == chain {
						require.NotNil(t, observation.source.GetBinaryRangeExpr())
					}
					require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
				})
			}
		}
	}
}

func TestRewrite_ParserConstantsAndDomainCover(t *testing.T) {
	t.Run("root constant and NOT(constant) normalize when EnabledOptimizeExpr is false", func(t *testing.T) {
		params := paramtable.Get()
		previous := params.CommonCfg.EnabledOptimizeExpr.GetValue()
		require.NoError(t, params.Save(params.CommonCfg.EnabledOptimizeExpr.Key, "false"))
		t.Cleanup(func() {
			require.NoError(t, params.Save(params.CommonCfg.EnabledOptimizeExpr.Key, previous))
		})
		helper := integerRangeSchema(t)

		expr, err := parser.ParseExpr(helper, `1 == 1`, nil)
		require.NoError(t, err)
		require.NotNil(t, expr.GetAlwaysTrueExpr())

		expr, err = parser.ParseExpr(helper, `not (1 == 1)`, nil)
		require.NoError(t, err)
		require.Nil(t, expr.GetValueExpr())
		require.NotNil(t, expr.GetUnaryExpr())
		require.Equal(t, planpb.UnaryExpr_Not, expr.GetUnaryExpr().GetOp())
		require.NotNil(t, expr.GetUnaryExpr().GetChild().GetAlwaysTrueExpr())
	})

	t.Run("OR domain-covering float ranges do not fold to AlwaysTrue", func(t *testing.T) {
		floatHelper := buildFloat32SchemaHelperT(t)
		for _, exprStr := range []string{
			`Float32Field < 0.0 || Float32Field == 0.0 || Float32Field > 0.0`,
			`DoubleField < 0.0 || DoubleField == 0.0 || DoubleField > 0.0`,
		} {
			expr, err := parser.ParseExpr(floatHelper, exprStr, nil)
			require.NoError(t, err, exprStr)
			require.NotNil(t, expr, exprStr)
			require.Nil(t, expr.GetAlwaysTrueExpr(), exprStr)
		}

		// Non-nullable integer domain cover with equality point still folds to AlwaysTrue.
		intHelper := integerRangeSchema(t)
		intExpr, err := parser.ParseExpr(intHelper, `Int64Field < 0 || Int64Field == 0 || Int64Field > 0`, nil)
		require.NoError(t, err)
		require.NotNil(t, intExpr.GetAlwaysTrueExpr())
	})
}

func integerRangeSchema(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "Int64Field", DataType: schemapb.DataType_Int64}}})
	require.NoError(t, err)
	return helper
}
