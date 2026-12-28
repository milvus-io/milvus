package normalization

import (
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/exprutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestNormalizeJSONMembershipKindSequences(t *testing.T) {
	for _, path := range [][]string{nil, {"k"}} {
		col := &planpb.ColumnInfo{DataType: schemapb.DataType_JSON, NestedPath: path, Nullable: true}
		// Enumerate every sequence of one to five kinds. Position-specific
		// values expose reordering when a kind recurs after another kind.
		var input [5]*planpb.GenericValue
		var scalars [4][]*planpb.GenericValue
		var arrays []*planpb.Expr
		var visit func(int)
		visit = func(pos int) {
			if pos > 0 {
				var parts []*planpb.Expr
				for _, group := range scalars {
					if len(group) > 0 {
						parts = append(parts, term(col, group...))
					}
				}
				want := exprutil.BuildBalancedBinary(planpb.BinaryExpr_LogicalOr, append(parts, arrays...))
				requireNormalized(t, term(col, input[:pos]...), want)
			}
			if pos == len(input) {
				return
			}

			for i, value := range []*planpb.GenericValue{
				boolean(pos%2 == 0), integer(int64(pos)), floating(float64(pos)), text(string(rune('a' + pos))),
			} {
				input[pos] = value
				scalars[i] = append(scalars[i], value)
				visit(pos + 1)
				scalars[i] = scalars[i][:len(scalars[i])-1]
			}
			input[pos] = arrayLiteral(schemapb.DataType_Int64, integer(int64(pos)))
			arrays = append(arrays, comparison(col, planpb.OpType_Equal, input[pos]))
			visit(pos + 1)
			arrays = arrays[:len(arrays)-1]
		}
		visit(0)
	}
}

func TestNormalizeJSONMembership(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_JSON, NestedPath: []string{"v"}}
	eq := func(v *planpb.GenericValue) *planpb.Expr { return comparison(col, planpb.OpType_Equal, v) }
	or := planpb.BinaryExpr_LogicalOr
	mixed := logical(or, logical(or, term(col, boolean(true)), intTerm(col, 1, 2)), logical(or, term(col, floating(2.5)), term(col, text("3"), text("4"))))
	a := arrayLiteral(schemapb.DataType_Int64, integer(1), integer(2))
	b := arrayLiteral(schemapb.DataType_Int64, integer(3), integer(4))
	call := func(e *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "test", FunctionParameters: []*planpb.Expr{e}}}}
	}
	split := logical(or, term(col, integer(1)), term(col, text("1")))
	missing := &planpb.GenericValue{}
	unsupported := &planpb.GenericValue{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{1}}}
	for _, tc := range []struct {
		name        string
		input, want *planpb.Expr
	}{
		{"mixed", term(col, integer(1), integer(2), text("3"), text("4"), boolean(true), floating(2.5)), mixed},
		{"homogeneous", intTerm(col, 3, 1, 3), intTerm(col, 3, 1, 3)},
		{
			"preserve bucket order and duplicates", term(col, text("4"), integer(2), text("3"), integer(1), text("4"), integer(2)),
			logical(or, intTerm(col, 2, 1, 2), term(col, text("4"), text("3"), text("4"))),
		},
		{"not", negate(term(col, integer(1), integer(2), text("3"))), negate(logical(or, intTerm(col, 1, 2), term(col, text("3"))))},
		{"distinct kinds", term(col, integer(1), text("1")), split},
		{"call", call(term(col, integer(1), text("1"))), call(split)},
		{"large integer", term(col, integer(9007199254740993), floating(1.5)), logical(or, term(col, integer(9007199254740993)), term(col, floating(1.5)))},
		{"scalar and array", term(col, a, text("1"), integer(1)), logical(or, split, eq(a))},
		{"arrays", term(col, a, b), logical(or, eq(a), eq(b))},
		{
			"preserve missing and unsupported kinds", term(col, unsupported, missing, integer(1)),
			logical(or, logical(or, intTerm(col, 1), term(col, missing)), term(col, unsupported)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) { requireNormalized(t, tc.input, tc.want) })
	}
}

func TestNormalizeMixedConjunction(t *testing.T) {
	x := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64}
	j := &planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_JSON, NestedPath: []string{"k"}}
	a := &planpb.ColumnInfo{FieldId: 104, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	eq, or := planpb.OpType_Equal, planpb.BinaryExpr_LogicalOr
	conjunction := func(l, m, r *planpb.Expr) *planpb.Expr {
		return logical(planpb.BinaryExpr_LogicalAnd, logical(planpb.BinaryExpr_LogicalAnd, l, m), r)
	}
	jsonTerm := term(j, integer(1), text("v"))
	split := logical(or, intTerm(j, 1), term(j, text("v")))
	empty, one := arrayLiteral(a.ElementType), arrayLiteral(a.ElementType, integer(1))
	scalar := logical(or, comparison(x, eq, integer(1)), comparison(x, eq, integer(3)))
	requireNormalized(t, conjunction(scalar, jsonTerm, comparison(a, eq, empty)),
		conjunction(scalar, split, comparison(a, eq, empty)))
	requireNormalized(t, conjunction(intTerm(x, 3, 1, 3), jsonTerm, term(a, empty, one)),
		conjunction(intTerm(x, 1, 3), split, logical(or, comparison(a, eq, empty), comparison(a, eq, one))))
}

func TestHomogeneousJSONTermAllocations(t *testing.T) {
	col := &planpb.ColumnInfo{DataType: schemapb.DataType_JSON, NestedPath: []string{"v"}}
	values := make([]*planpb.GenericValue, 1024)
	for i := range values {
		values[i] = integer(int64(i))
	}
	expr := term(col, values...)
	if allocs := testing.AllocsPerRun(10, func() { Normalize(expr) }); allocs != 0 {
		t.Fatalf("unchanged JSON membership allocated %v times per call", allocs)
	}
}
