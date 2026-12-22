package rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func operandMergeMarker(id int64) *planpb.Expr {
	return newUnaryRangeExpr(&planpb.ColumnInfo{FieldId: id}, planpb.OpType_Equal,
		&planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: id}})
}

func TestApplyOperandMerges(t *testing.T) {
	parts := []*planpb.Expr{
		operandMergeMarker(0), operandMergeMarker(1), operandMergeMarker(2),
		operandMergeMarker(3), operandMergeMarker(4), operandMergeMarker(5),
	}
	a, b := operandMergeMarker(10), operandMergeMarker(11)

	require.Same(t, parts[0], applyOperandMerges(parts, nil)[0])
	require.Equal(t, parts, applyOperandMerges(parts, nil))

	// Each merge lands at its smallest member, whatever the member order and
	// the merge order; unmerged operands keep their relative order, and a
	// merge without an expression only removes its members.
	merges := []operandMerge{
		{members: []int{4, 1}, expr: a},
		{members: []int{5, 2, 3}, expr: b},
		{members: []int{0}},
	}
	want := []*planpb.Expr{a, b}
	require.Equal(t, want, applyOperandMerges(parts, merges))
	merges[0], merges[1], merges[2] = merges[2], merges[0], merges[1]
	require.Equal(t, want, applyOperandMerges(parts, merges))

	require.Equal(t, []*planpb.Expr{parts[0], a, parts[2], parts[4]},
		applyOperandMerges(parts, []operandMerge{{members: []int{5, 3, 1}, expr: a}}))
	// The input is not modified.
	require.Equal(t, int64(1), parts[1].GetUnaryRangeExpr().GetColumnInfo().GetFieldId())
}

// A JSON IN list split by value kind emits the kinds without an executor
// (nil and bytes values) in a fixed order.
func TestNormalizeJSONTermUnknownKindsDeterministic(t *testing.T) {
	build := func() *planpb.Expr {
		col := &planpb.ColumnInfo{FieldId: 1, DataType: schemapb.DataType_JSON, NestedPath: []string{"k"}}
		return newTermExpr(col, []*planpb.GenericValue{
			{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{1}}},
			{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}},
			{},
		})
	}
	first := normalizeTermExprs(build())
	var kinds []string
	for _, operand := range flattenLogicalExpr(first.GetBinaryExpr()) {
		if term := operand.GetTermExpr(); term != nil {
			kinds = append(kinds, valueCaseWithNil(term.GetValues()[0]))
		} else {
			kinds = append(kinds, valueCaseWithNil(operand.GetUnaryRangeExpr().GetValue()))
		}
	}
	require.Equal(t, []string{"int64", "nil", "other"}, kinds)
	for i := 0; i < 20; i++ {
		require.True(t, proto.Equal(first, normalizeTermExprs(build())), "run %d", i)
	}
}
