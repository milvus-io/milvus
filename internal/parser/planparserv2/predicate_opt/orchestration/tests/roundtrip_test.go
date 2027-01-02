package tests

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRoundTripOwnershipAndRetry(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 101, Name: "doc", DataType: schemapb.DataType_JSON},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	comparison := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true},
		Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 3}},
	}}}
	opaque := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{
		Info: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"key"}},
	}}}
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op: planpb.BinaryExpr_LogicalAnd, Left: comparison, Right: opaque,
	}}}
	before, schemaBefore := proto.Clone(source), proto.Clone(schema)
	rejection := errors.New("validation failed")
	var retained *planpb.Expr
	failed, err := orchestration.RoundTrip(source, helper, func(candidate *planpb.Expr) error {
		retained = candidate
		return rejection
	})
	require.Nil(t, failed)
	require.ErrorIs(t, err, rejection)
	require.True(t, proto.Equal(before, source))
	require.True(t, proto.Equal(schemaBefore, schema))

	var validated *planpb.Expr
	candidate, err := orchestration.RoundTrip(source, helper, func(expr *planpb.Expr) error {
		validated = expr
		return nil
	})
	require.NoError(t, err)
	require.True(t, proto.Equal(before, candidate))
	require.NotSame(t, source, candidate)
	require.Same(t, validated, candidate)
	again, err := orchestration.RoundTrip(source, helper, func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.True(t, proto.Equal(before, source))
	require.True(t, proto.Equal(schemaBefore, schema))
	// The opaque occurrence shares its node with the immutable source, while the
	// comparison is rebuilt per export. Mutating the source's opaque node is
	// therefore visible in every previously returned candidate.
	source.GetBinaryExpr().Right.GetExistsExpr().Info.NestedPath[0] = "other"
	require.Same(t, source.GetBinaryExpr().Right, retained.GetBinaryExpr().Right)
	require.Same(t, source.GetBinaryExpr().Right, candidate.GetBinaryExpr().Right)
	require.Same(t, source.GetBinaryExpr().Right, again.GetBinaryExpr().Right)
	require.Equal(t, []string{"other"}, retained.GetBinaryExpr().Right.GetExistsExpr().Info.NestedPath)
	// A freshly rebuilt comparison keeps its original operand.
	source.GetBinaryExpr().Left.GetUnaryRangeExpr().Value.GetVal().(*planpb.GenericValue_Int64Val).Int64Val = 9
	require.Equal(t, int64(3), retained.GetBinaryExpr().Left.GetUnaryRangeExpr().Value.GetInt64Val())
	require.Equal(t, int64(3), candidate.GetBinaryExpr().Left.GetUnaryRangeExpr().Value.GetInt64Val())
	require.Equal(t, int64(3), again.GetBinaryExpr().Left.GetUnaryRangeExpr().Value.GetInt64Val())
}

// Random sampling round-trips as one opaque Boolean leaf: import succeeds and
// export returns the retained subtree, so the candidate is the source node.
func TestRoundTripRandomSample(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	inner := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true},
		Op:         planpb.OpType_GreaterThan, Value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 3}},
	}}}
	for _, test := range []struct {
		name   string
		source *planpb.Expr
	}{
		{"bare", &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5}}}},
		{"with predicate", &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.25, Predicate: inner}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := proto.Clone(test.source).(*planpb.Expr)
			before := proto.Clone(source)
			var validated *planpb.Expr
			candidate, err := orchestration.RoundTrip(source, helper, func(expr *planpb.Expr) error {
				validated = expr
				return nil
			})
			require.NoError(t, err)
			require.True(t, proto.Equal(before, candidate))
			require.Same(t, source, candidate)
			require.Same(t, validated, candidate)
		})
	}
}
