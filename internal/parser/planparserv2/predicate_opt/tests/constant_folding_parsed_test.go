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

// The legacy visitor no longer folds Boolean ValueExpr constants; the built-in
// schedule must import, absorb, and export them through its Boolean cleanup.
func TestParsedConstantFolding(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64},
	}})
	require.NoError(t, err)
	for _, tc := range []struct {
		query       string
		alwaysTrue  bool
		alwaysFalse bool
		absorbed    *planpb.Expr
	}{
		{query: `1 == 1`, alwaysTrue: true},
		{query: `1 == 2`, alwaysFalse: true},
		{query: `1 == 1 or x > 3`, alwaysTrue: true},
		{query: `1 == 1 and x > 3`, absorbed: rangeGT(101, 3)},
		{query: `1 == 2 or x > 3`, absorbed: rangeGT(101, 3)},
		{query: `1 == 2 and x > 3`, alwaysFalse: true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.True(t, proto.Equal(before, source), "optimizer must not mutate its input")
			switch {
			case tc.alwaysTrue:
				require.NotNil(t, candidate.GetAlwaysTrueExpr())
			case tc.alwaysFalse:
				require.Equal(t, planpb.UnaryExpr_Not, candidate.GetUnaryExpr().GetOp())
				require.NotNil(t, candidate.GetUnaryExpr().GetChild().GetAlwaysTrueExpr())
			default:
				require.True(t, proto.Equal(tc.absorbed, candidate), "want %s, got %s", tc.absorbed, candidate)
			}
		})
	}
}

func rangeGT(field int64, value int64) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: field, DataType: schemapb.DataType_Int64},
		Op:         planpb.OpType_GreaterThan,
		Value:      &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: value}},
	}}}
}
