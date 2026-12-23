package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Only the typed optimizer may lower NOT(==) and singleton NOT IN to !=.
func TestParsedNotSimplification(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "j", DataType: schemapb.DataType_JSON},
		{FieldID: 103, Name: "arr", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name         string
		query        string
		wantNotEqual bool
		keepNot      bool
	}{
		{name: "scalar_not_equal", query: `not (x == 5)`, wantNotEqual: true},
		{name: "json_scalar_not_equal", query: `not (j["age"] == 1)`, wantNotEqual: true},
		{name: "json_not_in_singleton", query: `j["age"] not in [1]`, wantNotEqual: true},
		{name: "indexed_array_not_equal_kept", query: `not (arr[0] == 1)`, keepNot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.NotNil(t, source.GetUnaryExpr())
			require.Equal(t, planpb.UnaryExpr_Not, source.GetUnaryExpr().GetOp())
			before := proto.Clone(source)
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.True(t, proto.Equal(before, source), "optimizer must not mutate its input")
			switch {
			case tc.wantNotEqual:
				require.NotNil(t, candidate.GetUnaryRangeExpr(), "want !=, got %s", candidate)
				require.Equal(t, planpb.OpType_NotEqual, candidate.GetUnaryRangeExpr().GetOp())
			case tc.keepNot:
				unary := candidate.GetUnaryExpr()
				require.NotNil(t, unary, "want NOT(...), got %s", candidate)
				require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
				require.NotNil(t, unary.GetChild().GetUnaryRangeExpr(), "want NOT(==), got %s", candidate)
				require.Equal(t, planpb.OpType_Equal, unary.GetChild().GetUnaryRangeExpr().GetOp())
			}
		})
	}
}
