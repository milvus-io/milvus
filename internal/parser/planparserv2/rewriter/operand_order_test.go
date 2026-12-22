package rewriter_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The rewriter keeps the written operand order of AND/OR chains. Segcore runs a
// conjunct that it does not cost-reorder (for example one under NOT) in plan
// order, and each operand receives the candidate rows left by the operands
// before it.

func buildSchemaHelperForOperandOrder(t *testing.T) *typeutil.SchemaHelper {
	schema := &schemapb.CollectionSchema{
		Name: "operand_order",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "score", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "tag", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
				{Key: "enable_match", Value: "True"},
			}},
			{FieldID: 103, Name: "price", DataType: schemapb.DataType_Double},
			{FieldID: 104, Name: "meta", DataType: schemapb.DataType_JSON},
			{FieldID: 105, Name: "codes", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			{FieldID: 106, Name: "level", DataType: schemapb.DataType_Int32},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200, Name: "items", Fields: []*schemapb.FieldSchema{
				{FieldID: 201, Name: "items[label]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
				{FieldID: 202, Name: "items[qty]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			},
		}},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

// flattenRewritten returns the operands of the op chain rooted at e in
// left-to-right order, which is the order segcore flattens and runs them.
func flattenRewritten(e *planpb.Expr, op planpb.BinaryExpr_BinaryOp) []*planpb.Expr {
	if b := e.GetBinaryExpr(); b != nil && b.GetOp() == op {
		return append(flattenRewritten(b.GetLeft(), op), flattenRewritten(b.GetRight(), op)...)
	}
	return []*planpb.Expr{e}
}

func parseForOrder(t *testing.T, helper *typeutil.SchemaHelper, expr string) *planpb.Expr {
	t.Helper()
	parsed, err := parser.ParseExpr(helper, expr, nil)
	require.NoError(t, err, expr)
	return parsed
}

// requireOperands checks that the op chain of got consists of the rewritten
// forms of want, in this order. Each wanted operand is parsed on its own, so
// the comparison does not depend on how the rewriter orders a whole chain.
func requireOperands(t *testing.T, helper *typeutil.SchemaHelper, got *planpb.Expr, op planpb.BinaryExpr_BinaryOp, want []string, msg string) {
	t.Helper()
	operands := flattenRewritten(got, op)
	require.Len(t, operands, len(want), "%s: got %v", msg, got)
	for i, w := range want {
		require.True(t, proto.Equal(parseForOrder(t, helper, w), operands[i]),
			"%s: operand %d: want %s, got %v", msg, i, w, operands[i])
	}
}

func joinOperands(operands []string, op string) string {
	parts := make([]string, len(operands))
	for i, o := range operands {
		parts[i] = "(" + o + ")"
	}
	return strings.Join(parts, " "+op+" ")
}

// Operands that no rule merges with each other: a range comparison, an IN, an
// equality, a !=, MATCH_ANY, TEXT_MATCH, a NOT-wrapped comparison, a JSON
// comparison and an ARRAY contains, each on its own column.
var unmergedOperands = []string{
	`score > 10`,
	`tag in ["a", "b"]`,
	`level == 3`,
	`MATCH_ANY(items, $[qty] > 3)`,
	`price != 2.5`,
	`text_match(tag, "x")`,
	`not (price < 5)`,
	`meta["k"] > 1`,
	`array_contains(codes, 7)`,
}

func TestRewrite_OperandOrder_NoMergeKeepsWrittenOrder(t *testing.T) {
	helper := buildSchemaHelperForOperandOrder(t)
	for _, op := range []struct {
		name string
		op   planpb.BinaryExpr_BinaryOp
	}{{"and", planpb.BinaryExpr_LogicalAnd}, {"or", planpb.BinaryExpr_LogicalOr}} {
		// Every rotation of the list and of its reverse, so each operand kind
		// appears first, last and next to each other kind.
		lists := [][]string{unmergedOperands, slices.Clone(unmergedOperands)}
		slices.Reverse(lists[1])
		for _, base := range lists {
			for r := range base {
				operands := append(slices.Clone(base[r:]), base[:r]...)
				filter := joinOperands(operands, op.name)
				requireOperands(t, helper, parseForOrder(t, helper, filter), op.op, operands, filter)
			}
		}
		// Two operands, in both orders.
		for _, pair := range [][2]string{
			{`score > 10`, `MATCH_ANY(items, $[qty] > 3)`},
			{`MATCH_ANY(items, $[qty] > 3)`, `score > 10`},
			{`score == 4`, `MATCH_ANY(items, $[label] like "%x%")`},
			{`tag in ["a", "b"]`, `text_match(tag, "y")`},
			{`not (score > 1)`, `not MATCH_ANY(items, $[qty] > 3)`},
		} {
			filter := joinOperands(pair[:], op.name)
			requireOperands(t, helper, parseForOrder(t, helper, filter), op.op, pair[:], filter)
		}
	}
}

func TestRewrite_OperandOrder_MergedAtFirstMember(t *testing.T) {
	helper := buildSchemaHelperForOperandOrder(t)
	const m = `MATCH_ANY(items, $[qty] > 3)`
	for _, tc := range []struct {
		filter string
		op     planpb.BinaryExpr_BinaryOp
		want   []string
	}{
		// AND range tightening.
		{`score > 1 and ` + m + ` and score < 9`, planpb.BinaryExpr_LogicalAnd, []string{`1 < score < 9`, m}},
		{m + ` and score > 1 and level == 2 and score < 9`, planpb.BinaryExpr_LogicalAnd, []string{m, `1 < score < 9`, `level == 2`}},
		{m + ` and score > 1 and level == 2 and score > 5`, planpb.BinaryExpr_LogicalAnd, []string{m, `score > 5`, `level == 2`}},
		// AND interval with an equality point.
		{`score > 1 and ` + m + ` and score == 4`, planpb.BinaryExpr_LogicalAnd, []string{`score == 4`, m}},
		{`1 < score < 9 and ` + m + ` and score > 3`, planpb.BinaryExpr_LogicalAnd, []string{`3 < score < 9`, m}},
		// AND IN intersection, IN with range, IN with equality, IN with !=.
		{`tag in ["a", "b", "c"] and ` + m + ` and tag in ["b", "c", "d"]`, planpb.BinaryExpr_LogicalAnd, []string{`tag in ["b", "c"]`, m}},
		{`level in [1, 2, 3] and ` + m + ` and level > 1`, planpb.BinaryExpr_LogicalAnd, []string{`level in [2, 3]`, m}},
		{m + ` and score == 2 and price > 1 and score in [1, 2, 3]`, planpb.BinaryExpr_LogicalAnd, []string{m, `score == 2`, `price > 1`}},
		{m + ` and score != 2 and score in [1, 2, 3]`, planpb.BinaryExpr_LogicalAnd, []string{m, `score in [1, 3]`}},
		// AND != to NOT IN.
		{`score != 1 and ` + m + ` and score != 2`, planpb.BinaryExpr_LogicalAnd, []string{`not (score in [1, 2])`, m}},
		// AND ARRAY contains.
		{`array_contains(codes, 1) and ` + m + ` and array_contains(codes, 2)`, planpb.BinaryExpr_LogicalAnd, []string{`array_contains_all(codes, [1, 2])`, m}},
		// OR equality to IN.
		{m + ` or tag == "a" or price > 1 or tag == "b"`, planpb.BinaryExpr_LogicalOr, []string{m, `tag in ["a", "b"]`, `price > 1`}},
		// OR range weakening and interval union with a point.
		{m + ` or score > 5 or level == 1 or score > 3`, planpb.BinaryExpr_LogicalOr, []string{m, `score > 3`, `level == 1`}},
		{`score == 7 or ` + m + ` or score > 7`, planpb.BinaryExpr_LogicalOr, []string{`score >= 7`, m}},
		{`1 <= score <= 4 or ` + m + ` or 3 <= score <= 9`, planpb.BinaryExpr_LogicalOr, []string{`1 <= score <= 9`, m}},
		// OR IN union and IN with equality.
		{`level in [1, 2] or ` + m + ` or level in [5, 6]`, planpb.BinaryExpr_LogicalOr, []string{`level in [1, 2, 5, 6]`, m}},
		{`level in [1, 2] or ` + m + ` or level == 5`, planpb.BinaryExpr_LogicalOr, []string{`level in [1, 2, 5]`, m}},
		// OR NOT IN with IN.
		{m + ` or level not in [1, 2] or level in [1]`, planpb.BinaryExpr_LogicalOr, []string{m, `level != 2`}},
		// OR ARRAY contains.
		{`array_contains(codes, 1) or ` + m + ` or array_contains(codes, 2)`, planpb.BinaryExpr_LogicalOr, []string{`array_contains_any(codes, [1, 2])`, m}},
		// Two groups merge independently, each at its first member.
		{
			`level > 1 and score < 9 and ` + m + ` and score > 1 and level < 5`, planpb.BinaryExpr_LogicalAnd,
			[]string{`1 < level < 5`, `1 < score < 9`, m},
		},
		{
			`score < 9 and level > 1 and ` + m + ` and level < 5 and score > 1`, planpb.BinaryExpr_LogicalAnd,
			[]string{`1 < score < 9`, `1 < level < 5`, m},
		},
	} {
		requireOperands(t, helper, parseForOrder(t, helper, tc.filter), tc.op, tc.want, tc.filter)
	}
}

func TestRewrite_OperandOrder_ElementPredicate(t *testing.T) {
	helper := buildSchemaHelperForOperandOrder(t)
	predicate := func(t *testing.T, filter string) *planpb.Expr {
		match := parseForOrder(t, helper, filter).GetMatchExpr()
		require.NotNil(t, match, filter)
		return match.GetPredicate()
	}
	for _, tc := range []struct {
		body string
		op   planpb.BinaryExpr_BinaryOp
		want []string
	}{
		// Nothing merges: the element operands keep their order.
		{`$[label] == "a" || $[qty] > 1`, planpb.BinaryExpr_LogicalOr, []string{`$[label] == "a"`, `$[qty] > 1`}},
		{`$[qty] > 1 || $[label] == "a"`, planpb.BinaryExpr_LogicalOr, []string{`$[qty] > 1`, `$[label] == "a"`}},
		{`$[label] like "a%" && $[qty] > 1`, planpb.BinaryExpr_LogicalAnd, []string{`$[label] like "a%"`, `$[qty] > 1`}},
		// Merged comparisons take the position of their first member. A wanted
		// range is spelled as two bounds: a merged range keeps the operands'
		// ColumnInfo, which differs from that of a parsed `1 < $[qty] < 9`.
		{`$[qty] > 1 || $[label] == "a" || $[label] == "b"`, planpb.BinaryExpr_LogicalOr, []string{`$[qty] > 1`, `$[label] in ["a", "b"]`}},
		{`$[label] == "a" || $[qty] > 1 || $[label] == "b"`, planpb.BinaryExpr_LogicalOr, []string{`$[label] in ["a", "b"]`, `$[qty] > 1`}},
		{`$[label] like "a%" && $[qty] > 1 && $[qty] < 9`, planpb.BinaryExpr_LogicalAnd, []string{`$[label] like "a%"`, `$[qty] > 1 && $[qty] < 9`}},
		{`$[qty] > 1 && $[label] like "a%" && $[qty] < 9`, planpb.BinaryExpr_LogicalAnd, []string{`$[qty] > 1 && $[qty] < 9`, `$[label] like "a%"`}},
	} {
		filter := fmt.Sprintf("MATCH_ANY(items, %s)", tc.body)
		operands := flattenRewritten(predicate(t, filter), tc.op)
		require.Len(t, operands, len(tc.want), filter)
		for i, w := range tc.want {
			want := predicate(t, fmt.Sprintf("MATCH_ANY(items, %s)", w))
			require.True(t, proto.Equal(want, operands[i]), "%s: operand %d: want %s (%v), got %v", filter, i, w, want, operands[i])
		}
	}

	// element_filter rewrites its element expression with the same rule.
	filter := `element_filter(items, $[qty] > 1 && $[label] like "a%" && $[qty] < 9)`
	ef := parseForOrder(t, helper, filter).GetElementFilterExpr()
	require.NotNil(t, ef, filter)
	operands := flattenRewritten(ef.GetElementExpr(), planpb.BinaryExpr_LogicalAnd)
	require.Len(t, operands, 2, filter)
	require.NotNil(t, operands[0].GetBinaryRangeExpr(), filter)
	require.Equal(t, planpb.OpType_PrefixMatch, operands[1].GetUnaryRangeExpr().GetOp(), filter)
}

func TestRewrite_OperandOrder_CommonFactor(t *testing.T) {
	helper := buildSchemaHelperForOperandOrder(t)
	const (
		m1 = `MATCH_ANY(items, $[qty] > 3)`
		m2 = `MATCH_ANY(items, $[label] == "z")`
	)
	for _, tc := range []struct {
		filter string
		op     planpb.BinaryExpr_BinaryOp
		want   []string
	}{
		// OR of AND branches: the residual OR takes the position of the first
		// non-factor conjunct of the first branch.
		{`(score == 7 and ` + m1 + `) or (score == 7 and ` + m2 + `)`, planpb.BinaryExpr_LogicalAnd, []string{`score == 7`, m1 + ` or ` + m2}},
		{`(` + m1 + ` and score == 7) or (` + m2 + ` and score == 7)`, planpb.BinaryExpr_LogicalAnd, []string{m1 + ` or ` + m2, `score == 7`}},
		{`(level == 1 and ` + m1 + ` and score == 7) or (score == 7 and level == 1 and ` + m2 + `)`, planpb.BinaryExpr_LogicalAnd, []string{`level == 1`, m1 + ` or ` + m2, `score == 7`}},
		// AND of OR clauses: the group takes the position of its first clause,
		// and inside it the residual AND keeps the first clause's order.
		{`tag == "q" and (score == 7 or ` + m1 + `) and (score == 7 or ` + m2 + `)`, planpb.BinaryExpr_LogicalAnd, []string{`tag == "q"`, `score == 7 or (` + m1 + ` and ` + m2 + `)`}},
		{`(` + m1 + ` or score == 7) and tag == "q" and (` + m2 + ` or score == 7)`, planpb.BinaryExpr_LogicalAnd, []string{`(` + m1 + ` and ` + m2 + `) or score == 7`, `tag == "q"`}},
	} {
		got := parseForOrder(t, helper, tc.filter)
		requireOperands(t, helper, got, tc.op, tc.want, tc.filter)
	}
	// The inner chains of the factored result keep their order too.
	got := parseForOrder(t, helper, `(`+m1+` or score == 7) and tag == "q" and (`+m2+` or score == 7)`)
	group := flattenRewritten(got, planpb.BinaryExpr_LogicalAnd)[0]
	requireOperands(t, helper, group, planpb.BinaryExpr_LogicalOr, []string{m1 + ` and ` + m2, `score == 7`}, "group")
	requireOperands(t, helper, flattenRewritten(group, planpb.BinaryExpr_LogicalOr)[0], planpb.BinaryExpr_LogicalAnd, []string{m1, m2}, "residual")
}

func TestRewrite_OperandOrder_Nested(t *testing.T) {
	helper := buildSchemaHelperForOperandOrder(t)
	const m = `MATCH_ANY(items, $[qty] > 3)`

	// NOT over OR over AND.
	got := parseForOrder(t, helper, `not (score > 10 or (`+m+` and tag == "a") or level in [1, 2])`)
	not := got.GetUnaryExpr()
	require.NotNil(t, not)
	or := flattenRewritten(not.GetChild(), planpb.BinaryExpr_LogicalOr)
	requireOperands(t, helper, not.GetChild(), planpb.BinaryExpr_LogicalOr,
		[]string{`score > 10`, m + ` and tag == "a"`, `level in [1, 2]`}, "not or")
	requireOperands(t, helper, or[1], planpb.BinaryExpr_LogicalAnd, []string{m, `tag == "a"`}, "inner and")

	// AND over OR with merges at both levels.
	got = parseForOrder(t, helper, `price > 1 and (`+m+` or level == 1 or level == 2) and price < 9 and not (tag == "a" or score > 3 or score > 5)`)
	and := flattenRewritten(got, planpb.BinaryExpr_LogicalAnd)
	requireOperands(t, helper, got, planpb.BinaryExpr_LogicalAnd,
		[]string{`1 < price < 9`, m + ` or level in [1, 2]`, `not (tag == "a" or score > 3)`}, "outer and")
	requireOperands(t, helper, and[1], planpb.BinaryExpr_LogicalOr, []string{m, `level in [1, 2]`}, "middle or")
	requireOperands(t, helper, and[2].GetUnaryExpr().GetChild(), planpb.BinaryExpr_LogicalOr, []string{`tag == "a"`, `score > 3`}, "not or")

	// A parenthesized same-op chain is spliced into its parent at its position.
	got = parseForOrder(t, helper, m+` and (score > 1 and tag == "a") and level == 2`)
	requireOperands(t, helper, got, planpb.BinaryExpr_LogicalAnd, []string{m, `score > 1`, `tag == "a"`, `level == 2`}, "spliced")
}

func TestRewrite_OperandOrder_Deterministic(t *testing.T) {
	helper := buildSchemaHelperForOperandOrder(t)
	const m = `MATCH_ANY(items, $[qty] > 3)`
	// Many independent same-column groups, interleaved. Before the rewriter
	// kept the written order, the merged operands came out in map iteration
	// order.
	filters := []string{
		`score > 1 and level > 1 and price > 1 and meta["a"] > 1 and ` + m + ` and score < 9 and level < 9 and price < 9 and meta["a"] < 9`,
		`tag == "a" or level == 1 or score == 1 or ` + m + ` or tag == "b" or level == 2 or score == 2`,
		`score != 1 and level != 1 and tag != "a" and ` + m + ` and score != 2 and level != 2 and tag != "b"`,
		`level in [1, 2, 3] and score in [1, 2, 3] and tag in ["a", "b", "c"] and ` + m + ` and level in [2, 3, 4] and score in [2, 3, 4] and tag in ["b", "c", "d"]`,
		`score > 5 or level > 5 or price > 5 or ` + m + ` or score > 3 or level > 3 or price > 3`,
	}
	for _, filter := range filters {
		first := parseForOrder(t, helper, filter)
		firstBytes, err := proto.MarshalOptions{Deterministic: true}.Marshal(first)
		require.NoError(t, err)
		for i := 0; i < 50; i++ {
			got := parseForOrder(t, helper, filter)
			gotBytes, err := proto.MarshalOptions{Deterministic: true}.Marshal(got)
			require.NoError(t, err)
			require.Equal(t, firstBytes, gotBytes, "%s: run %d differs", filter, i)
		}
	}
	requireOperands(t, helper, parseForOrder(t, helper, filters[0]), planpb.BinaryExpr_LogicalAnd,
		[]string{`1 < score < 9`, `1 < level < 9`, `1 < price < 9`, `1 < meta["a"] < 9`, m}, filters[0])
	requireOperands(t, helper, parseForOrder(t, helper, filters[1]), planpb.BinaryExpr_LogicalOr,
		[]string{`tag in ["a", "b"]`, `level in [1, 2]`, `score in [1, 2]`, m}, filters[1])
	requireOperands(t, helper, parseForOrder(t, helper, filters[2]), planpb.BinaryExpr_LogicalAnd,
		[]string{`score not in [1, 2]`, `level not in [1, 2]`, `tag not in ["a", "b"]`, m}, filters[2])
	requireOperands(t, helper, parseForOrder(t, helper, filters[3]), planpb.BinaryExpr_LogicalAnd,
		[]string{`level in [2, 3]`, `score in [2, 3]`, `tag in ["b", "c"]`, m}, filters[3])
	requireOperands(t, helper, parseForOrder(t, helper, filters[4]), planpb.BinaryExpr_LogicalOr,
		[]string{`score > 3`, `level > 3`, `price > 3`, m}, filters[4])
}
