package tests

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Build schema metadata for the valid synthetic fixtures used by the migrated tests.
func factoringFixtureSchema(t testing.TB, source *planpb.Expr) *typeutil.SchemaHelper {
	t.Helper()
	columns := map[int64]*planpb.ColumnInfo{}
	var visit func(protoreflect.Message)
	visit = func(m protoreflect.Message) {
		if c, ok := m.Interface().(*planpb.ColumnInfo); ok {
			columns[c.FieldId] = c
			return
		}
		m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			if f.Message() == nil {
				return true
			}
			if f.IsList() {
				for i := 0; i < v.List().Len(); i++ {
					visit(v.List().Get(i).Message())
				}
			} else {
				visit(v.Message())
			}
			return true
		})
	}
	visit(source.ProtoReflect())
	ids := make([]int64, 0, len(columns))
	for id := range columns {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	schema := &schemapb.CollectionSchema{}
	for _, id := range ids {
		c := columns[id]
		field := &schemapb.FieldSchema{FieldID: id, Name: fmt.Sprintf("field_%d", id), DataType: c.DataType, Nullable: c.Nullable, ElementType: c.ElementType, IsPrimaryKey: c.IsPrimaryKey, AutoID: c.IsAutoID, IsPartitionKey: c.IsPartitionKey, IsClusteringKey: c.IsClusteringKey}
		if c.DataType == schemapb.DataType_VarChar {
			field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "65535"}}
		}
		schema.Fields = append(schema.Fields, field)
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func prepareFactoring(e *planpb.Expr) *planpb.Expr {
	return normalization.Normalize(proto.CloneOf(e))
}

func optimizeFactoring(t testing.TB, e *planpb.Expr, refused bool) *planpb.Expr {
	t.Helper()
	before := proto.CloneOf(e)
	prefix := prepareFactoring(e)
	require.True(t, proto.Equal(before, e))
	snapshot := proto.Clone(prefix)
	validated := 0
	schema := factoringFixtureSchema(t, prefix)
	candidate, err := builtin.Optimize(prefix, schema, func(*planpb.Expr) error { validated++; return nil })
	if refused {
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		require.Nil(t, candidate)
		require.Zero(t, validated)
		require.True(t, proto.Equal(snapshot, prefix))
		require.Same(t, prefix, builtin.Apply(prefix, schema, func(*planpb.Expr) error { t.Fatal("refused fixture reached validation"); return nil }))
		require.True(t, proto.Equal(snapshot, prefix))
		return prefix
	}
	require.NoError(t, err)
	require.Equal(t, 1, validated)
	require.NotNil(t, candidate)
	require.True(t, proto.Equal(snapshot, prefix))
	require.True(t, proto.Equal(before, e))
	return candidate
}

func i64Val(v int64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
}

func f64Val(v float64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: v}}
}

func unaryRange(col *planpb.ColumnInfo, op planpb.OpType, v *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: col, Op: op, Value: v,
	}}}
}

func eqI64(col *planpb.ColumnInfo, v int64) *planpb.Expr {
	return unaryRange(col, planpb.OpType_Equal, i64Val(v))
}

func gtI64(col *planpb.ColumnInfo, v int64) *planpb.Expr {
	return unaryRange(col, planpb.OpType_GreaterThan, i64Val(v))
}

func termI64(col *planpb.ColumnInfo, vs ...int64) *planpb.Expr {
	values := make([]*planpb.GenericValue, 0, len(vs))
	for _, v := range vs {
		values = append(values, i64Val(v))
	}
	return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: col, Values: values}}}
}

func binaryRangeI64(col *planpb.ColumnInfo, lo, hi int64, loInc, hiInc bool) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{
		ColumnInfo: col, LowerValue: i64Val(lo), UpperValue: i64Val(hi), LowerInclusive: loInc, UpperInclusive: hiInc,
	}}}
}

func logical(op planpb.BinaryExpr_BinaryOp, parts ...*planpb.Expr) *planpb.Expr {
	out := parts[0]
	for _, p := range parts[1:] {
		out = &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Left: out, Right: p, Op: op}}}
	}
	return out
}

func andExpr(parts ...*planpb.Expr) *planpb.Expr {
	return logical(planpb.BinaryExpr_LogicalAnd, parts...)
}

func orExpr(parts ...*planpb.Expr) *planpb.Expr {
	return logical(planpb.BinaryExpr_LogicalOr, parts...)
}

func nullableInt64Col(id int64) *planpb.ColumnInfo {
	return &planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Int64, Nullable: true}
}

// ---------------------------------------------------------------------------
// Exhaustive three-valued differential over random trees
// ---------------------------------------------------------------------------

// The atoms are on nullable int64 fields 1..4 with the domain {NULL, 0, 1, 2},
// so every leaf takes each of TRUE/FALSE/UNKNOWN on some row. For the "> 0"
// atoms alone the 4^4 rows cover all 3^4 truth assignments.
var randomFields = []int64{1, 2, 3, 4}

func randomRows() []pt.Row {
	domains := map[int64][]any{}
	for _, f := range randomFields {
		domains[f] = []any{nil, int64(0), int64(1), int64(2)}
	}
	return pt.EnumerateRows(randomFields, domains)
}

// treeGen generates random predicates over randomFields from a pool of atom
// shapes.
type treeGen struct {
	r        *rand.Rand
	atoms    []func(col *planpb.ColumnInfo) *planpb.Expr
	allowNot bool
}

var (
	atomGt0   = func(col *planpb.ColumnInfo) *planpb.Expr { return gtI64(col, 0) }
	atomGt1   = func(col *planpb.ColumnInfo) *planpb.Expr { return gtI64(col, 1) }
	atomEq1   = func(col *planpb.ColumnInfo) *planpb.Expr { return eqI64(col, 1) }
	atomNe1   = func(col *planpb.ColumnInfo) *planpb.Expr { return unaryRange(col, planpb.OpType_NotEqual, i64Val(1)) }
	atomIn21  = func(col *planpb.ColumnInfo) *planpb.Expr { return termI64(col, 2, 1) }
	atomRange = func(col *planpb.ColumnInfo) *planpb.Expr { return binaryRangeI64(col, 0, 2, false, true) }
)

func (g *treeGen) atom() *planpb.Expr {
	col := nullableInt64Col(randomFields[g.r.Intn(len(randomFields))])
	return g.atoms[g.r.Intn(len(g.atoms))](col)
}

func (g *treeGen) tree(depth int) *planpb.Expr {
	if depth == 0 || g.r.Intn(4) == 0 {
		return g.atom()
	}
	switch g.r.Intn(5) {
	case 0:
		if g.allowNot {
			return pt.Negate(g.tree(depth - 1))
		}
		return g.atom()
	case 1, 2:
		parts := make([]*planpb.Expr, 2+g.r.Intn(3))
		for i := range parts {
			parts[i] = g.tree(depth - 1)
		}
		return andExpr(parts...)
	default:
		return g.factorable(depth - 1)
	}
}

// factorable builds an OR of AND branches that share a common set of atoms
// (with optional repeats, absorption branches, nested subtrees and a branch
// that blocks factoring).
func (g *treeGen) factorable(depth int) *planpb.Expr {
	r := g.r
	common := make([]*planpb.Expr, 1+r.Intn(2))
	for i := range common {
		common[i] = g.atom()
	}
	branches := make([]*planpb.Expr, 2+r.Intn(3))
	for i := range branches {
		var conj []*planpb.Expr
		for _, c := range common {
			conj = append(conj, proto.Clone(c).(*planpb.Expr))
			if r.Intn(5) == 0 {
				conj = append(conj, proto.Clone(c).(*planpb.Expr))
			}
		}
		extra := r.Intn(3)
		if r.Intn(6) == 0 {
			extra = 0
		}
		for j := 0; j < extra; j++ {
			if depth > 0 && r.Intn(3) == 0 {
				conj = append(conj, g.tree(depth-1))
			} else {
				conj = append(conj, g.atom())
			}
		}
		r.Shuffle(len(conj), func(a, b int) { conj[a], conj[b] = conj[b], conj[a] })
		branches[i] = andExpr(conj...)
	}
	if r.Intn(5) == 0 {
		branches = append(branches, g.atom())
	}
	return orExpr(branches...)
}

// buildSchemaHelperForIssue54692 mirrors the collection of issue #54692.
func buildSchemaHelperForIssue54692(t testing.TB) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "tenant", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "level", DataType: schemapb.DataType_Int64},
		{FieldID: 103, Name: "category", DataType: schemapb.DataType_Int64},
		{FieldID: 104, Name: "category5", DataType: schemapb.DataType_Int64},
		{FieldID: 105, Name: "age", DataType: schemapb.DataType_Int64},
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Name: "issue_54692", Fields: fields})
	require.NoError(t, err)
	return helper
}

// cnfFactorable builds an AND of OR clauses, most of which share a common set
// of atoms (with repeats, absorbing atoms, nested subtrees and conjuncts that
// share nothing).
func (g *treeGen) cnfFactorable(depth int) *planpb.Expr {
	r := g.r
	common := make([]*planpb.Expr, 1+r.Intn(2))
	for i := range common {
		common[i] = g.atom()
	}
	clauses := make([]*planpb.Expr, 2+r.Intn(3))
	for i := range clauses {
		var disj []*planpb.Expr
		for _, c := range common {
			disj = append(disj, proto.Clone(c).(*planpb.Expr))
			if r.Intn(5) == 0 {
				disj = append(disj, proto.Clone(c).(*planpb.Expr))
			}
		}
		extra := r.Intn(3)
		if r.Intn(6) == 0 {
			extra = 0
		}
		for j := 0; j < extra; j++ {
			if depth > 0 && r.Intn(3) == 0 {
				disj = append(disj, g.tree(depth-1))
			} else {
				disj = append(disj, g.atom())
			}
		}
		r.Shuffle(len(disj), func(a, b int) { disj[a], disj[b] = disj[b], disj[a] })
		clauses[i] = orExpr(disj...)
	}
	for r.Intn(3) == 0 {
		// A conjunct that may share nothing with the group.
		clauses = append(clauses, orExpr(g.atom(), g.atom()))
	}
	if r.Intn(5) == 0 {
		clauses = append(clauses, g.atom())
	}
	r.Shuffle(len(clauses), func(a, b int) { clauses[a], clauses[b] = clauses[b], clauses[a] })
	return andExpr(clauses...)
}

// Compare Boolean structure modulo associativity and commutativity only. This
// independent canonicalization performs no factoring, domain merging or folding.
func factoringShape(t testing.TB, e *planpb.Expr) string {
	t.Helper()
	if b := e.GetBinaryExpr(); b != nil && (b.Op == planpb.BinaryExpr_LogicalAnd || b.Op == planpb.BinaryExpr_LogicalOr) {
		var keys []string
		var collect func(*planpb.Expr)
		collect = func(child *planpb.Expr) {
			if nested := child.GetBinaryExpr(); nested != nil && nested.Op == b.Op {
				collect(nested.Left)
				collect(nested.Right)
			} else {
				keys = append(keys, factoringShape(t, child))
			}
		}
		collect(b.Left)
		collect(b.Right)
		sort.Strings(keys)
		return fmt.Sprintf("%s%q", b.Op, keys)
	}
	if u := e.GetUnaryExpr(); u != nil {
		return fmt.Sprintf("%s(%s)", u.Op, factoringShape(t, u.Child))
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(e)
	require.NoError(t, err)
	return string(data)
}
