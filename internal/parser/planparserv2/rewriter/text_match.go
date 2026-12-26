package rewriter

import (
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func (v *visitor) combineOrTextMatchToMerged(parts []*planpb.Expr) []*planpb.Expr {
	type group struct {
		col         *planpb.ColumnInfo
		origIndices []int
		literals    []string
	}
	groups := make(map[string]*group)
	for idx, e := range parts {
		u := e.GetUnaryRangeExpr()
		if u == nil || u.GetOp() != planpb.OpType_TextMatch || u.GetValue() == nil {
			continue
		}
		if len(u.GetExtraValues()) > 0 {
			continue
		}
		col := u.GetColumnInfo()
		if col == nil {
			continue
		}
		key := columnKey(col)
		g, ok := groups[key]
		if !ok {
			g = &group{col: col}
			groups[key] = g
		}
		literal := u.GetValue().GetStringVal()
		g.literals = append(g.literals, literal)
		g.origIndices = append(g.origIndices, idx)
	}
	var merges []operandMerge
	for _, g := range groups {
		if len(g.origIndices) <= 1 {
			continue
		}
		merged := strings.Join(g.literals, " ")
		merges = append(merges, operandMerge{members: g.origIndices, expr: newTextMatchExpr(g.col, merged)})
	}
	return applyOperandMerges(parts, merges)
}

func newTextMatchExpr(col *planpb.ColumnInfo, literal string) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryRangeExpr{
			UnaryRangeExpr: &planpb.UnaryRangeExpr{
				ColumnInfo: col,
				Op:         planpb.OpType_TextMatch,
				Value: &planpb.GenericValue{
					Val: &planpb.GenericValue_StringVal{
						StringVal: literal,
					},
				},
			},
		},
	}
}
