package tests

import (
	"fmt"
	"math/bits"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/exprutil"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Uses opaque leaves to prevent scalar merging from masking flatten/export behavior.
// Direct Optimize intentionally supplies an unbalanced input without prior balancing.
func TestLogicalExportDepthAndOrder(t *testing.T) {
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{})
	require.NoError(t, err)
	for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
		for _, n := range []int{3, 17, 129} {
			t.Run(fmt.Sprintf("%s/%d", op, n), func(t *testing.T) {
				leaves := make([]*planpb.Expr, n)
				for i := range leaves {
					leaves[i] = &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: &planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_JSON, NestedPath: []string{fmt.Sprint(i)}}}}}
				}
				chain := leaves[0]
				for _, leaf := range leaves[1:] {
					chain = &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: chain, Right: leaf}}}
				}
				snapshot := proto.Clone(chain)
				validations := 0
				candidate, err := builtin.Optimize(chain, schema, func(*planpb.Expr) error { validations++; return nil })
				require.NoError(t, err)
				require.Equal(t, 1, validations)
				require.True(t, proto.Equal(snapshot, chain))
				require.NotNil(t, candidate.GetBinaryExpr())
				require.Equal(t, op, candidate.GetBinaryExpr().GetOp())
				require.LessOrEqual(t, logicalExportDepth(candidate), bits.Len(uint(n-1))+1)
				actual := exprutil.FlattenLogicalExpr(candidate.GetBinaryExpr())
				require.Len(t, actual, n)
				for i, leaf := range leaves {
					require.True(t, proto.Equal(leaf, actual[i]), "operand %d", i)
				}
			})
		}
	}
}

func logicalExportDepth(e *planpb.Expr) int {
	if b := e.GetBinaryExpr(); b != nil {
		return 1 + max(logicalExportDepth(b.Left), logicalExportDepth(b.Right))
	}
	return 1
}
