package tests

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestFactoringOr_Cases(t *testing.T) {
	helper := pt.FactorSchema(t)
	rows := pt.FactorRows()

	cases := []struct {
		name string
		expr string
		// want is the expected built-in shape, compared modulo AND/OR
		// association and operand order. Truth is checked independently.
		want string
		// atom/atomCount, when set, is the number of times the rewritten atom
		// must appear in the rewritten input.
		atom      string
		atomCount int
		refused   bool
	}{
		{
			name: "partial sharing with a plain disjunct",
			expr: `(tenant == 7 and price > 100) or (tenant == 7 and rating > 4) or flag == true`,
			want: `(tenant == 7 and (price > 100 or rating > 4)) or flag == true`,
		},
		{
			name: "residual equalities merge to IN",
			expr: `(tenant == 7 and rating == 3) or (tenant == 7 and rating == 5)`,
			want: `tenant == 7 and rating in [3, 5]`,
		},
		{
			name: "issue example",
			expr: `(tenant == 7 and price > 100) or (tenant == 7 and rating > 4)`,
			want: `tenant == 7 and (price > 100 or rating > 4)`,
		},
		{
			name: "absorption single factor",
			expr: `tenant == 7 or (tenant == 7 and price > 100)`,
			want: `tenant == 7`,
		},
		{
			name: "absorption factor branch last",
			expr: `(tenant == 7 and price > 100) or (rating > 4 and tenant == 7) or tenant == 7`,
			want: `tenant == 7`,
		},
		{
			name: "identical branches",
			expr: `(tenant == 7 and price > 100) or (tenant == 7 and price > 100)`,
			want: `tenant == 7 and price > 100`,
		},
		{
			name:      "nonmatching branches",
			expr:      `(tenant == 7 and price > 100) or (tenant == 8 and rating > 4)`,
			atom:      `price > 100`,
			atomCount: 1,
			want:      `(tenant == 7 and price > 100) or (tenant == 8 and rating > 4)`,
		},
		{
			name:      "factor missing from one branch",
			expr:      `(tenant == 7 and price > 100) or (tenant == 7 and rating > 4) or (price > 100 and rating > 4)`,
			atom:      `tenant == 7`,
			atomCount: 1,
			want:      `(tenant == 7 and (price > 100 or rating > 4)) or (price > 100 and rating > 4)`,
		},
		{
			name: "multiple factors in different order with absorption",
			expr: `(tenant == 7 and name == "a" and price > 100) or (name == "a" and tenant == 7 and rating > 4) or (tenant == 7 and name == "a")`,
			want: `tenant == 7 and name == "a"`,
		},
		{
			name: "multiple factors residual or",
			expr: `(tenant == 7 and name == "a" and price > 100) or (name == "a" and tenant == 7 and rating > 4)`,
			want: `tenant == 7 and name == "a" and (price > 100 or rating > 4)`,
		},
		{
			name: "repeated factor within a branch",
			expr: `(tenant == 7 and price > 100 and tenant == 7) or (tenant == 7 and rating > 4)`,
			want: `tenant == 7 and (price > 100 or rating > 4)`,
		},
		{
			name: "in factor with differently ordered values",
			expr: `(tenant in [8, 7] and price > 100) or (tenant in [7, 8, 7] and rating > 4)`,
			want: `tenant in [7, 8] and (price > 100 or rating > 4)`,
		},
		{
			name: "binary range factor",
			expr: `(50 < price < 200 and rating > 4) or (50 < price < 200 and tenant == 8)`,
			want: `(price > 50 and price < 200) and (rating > 4 or tenant == 8)`,
		},
		{
			name:      "binary range inclusivity differs",
			expr:      `(50 < price < 200 and rating > 4) or (50 <= price < 200 and tenant == 8)`,
			atom:      `price < 200`,
			atomCount: 1,
		},
		{
			name:      "operator differs",
			expr:      `(rating > 4 and price > 100) or (rating >= 4 and tenant == 8)`,
			atom:      `rating > 4`,
			atomCount: 1,
		},
		{
			name:      "different columns same literal",
			expr:      `(tenant == 7 and price > 100) or (rating == 7 and price > 200)`,
			atom:      `tenant == 7`,
			atomCount: 1,
		},
		{
			name: "not equal factor on nullable field",
			expr: `(tenant != 7 and price > 100) or (tenant != 7 and rating > 4)`,
			want: `tenant != 7 and (price > 100 or rating > 4)`,
		},
		{
			name: "bool factor",
			expr: `(flag == true and tenant == 7) or (flag == true and price > 100)`,
			want: `flag == true and (tenant == 7 or price > 100)`,
		},
		{
			name: "string factor",
			expr: `(name == "a" and tenant == 7) or (name == "a" and price > 100)`,
			want: `name == "a" and (tenant == 7 or price > 100)`,
		},
		{
			name: "outer not",
			expr: `not ((tenant == 7 and price > 100) or (tenant == 7 and rating > 4))`,
			want: `not (tenant == 7 and (price > 100 or rating > 4))`,
		},
		{
			name: "nested inner factoring then outer factoring",
			expr: `(plain == 1 and ((tenant == 7 and price > 100) or (tenant == 7 and rating > 4))) or (plain == 1 and flag == true)`,
			want: `plain == 1 and ((tenant == 7 and (price > 100 or rating > 4)) or flag == true)`,
		},
		{
			name: "factor inside a nested residual",
			expr: `(tenant == 7 and (price > 100 or rating > 4)) or (tenant == 7 and name == "a")`,
			want: `tenant == 7 and (price > 100 or rating > 4 or name == "a")`,
		},
		{
			name: "residual atoms merge after factoring",
			expr: `(tenant == 7 and rating > 4) or (tenant == 7 and rating > 3)`,
			want: `tenant == 7 and rating >= 4`,
		},
		{
			name: "factored result merges with parent and",
			expr: `rating > 1 and ((rating > 4 and tenant == 7) or (rating > 4 and price > 100))`,
			want: `rating >= 5 and (tenant == 7 or price > 100)`,
		},
		{
			name:      "single term branch without common factor",
			expr:      `(tenant == 7 and price > 100) or rating > 4`,
			atom:      `tenant == 7`,
			atomCount: 1,
			want:      `(tenant == 7 and price > 100) or rating > 4`,
		},
		{
			name:      "null check is not a factor",
			expr:      `(tenant is null and price > 100) or (tenant is null and rating > 4)`,
			atom:      `tenant is null`,
			atomCount: 2,
		},
		{
			name:      "not is not a factor",
			expr:      `(not (price > 100 or rating > 4) and tenant == 7) or (not (price > 100 or rating > 4) and tenant == 8)`,
			atom:      `not (price > 100 or rating > 4)`,
			atomCount: 2,
		},
		{
			name:      "like is not a factor",
			refused:   true,
			expr:      `(name like "a%" and tenant == 7) or (name like "a%" and rating > 4)`,
			atom:      `name like "a%"`,
			atomCount: 2,
		},
		{
			name:      "non nullable column factor",
			expr:      `(plain == 1 and price > 100) or (plain == 1 and rating > 4)`,
			want:      `plain == 1 and (price > 100 or rating > 4)`,
			atom:      `plain == 1`,
			atomCount: 1,
		},
		{
			// The parser already folds a literal `false or X` to X, so the
			// constant comes from a contradictory branch that the same-column
			// merge turns into AlwaysFalse. It shares no factor and must be
			// dropped before factoring, not block it.
			name:      "always false branch does not block a factor",
			expr:      `(plain > 200 and plain < 100) or (tenant == 7 and price > 100) or (tenant == 7 and rating > 4)`,
			want:      `tenant == 7 and (price > 100 or rating > 4)`,
			atom:      `tenant == 7`,
			atomCount: 1,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			original := pt.ParseRaw(t, helper, c.expr)
			got := optimizeFactoring(t, original, c.refused)
			pt.RequireSameThreeValued(t, original, got, rows, c.expr)

			again := optimizeFactoring(t, got, c.refused)
			pt.RequireSameThreeValued(t, original, again, rows, c.expr+" second pass")

			if c.want != "" {
				want := prepareFactoring(pt.ParseRaw(t, helper, c.want))
				require.True(t, factoringShape(t, want) == factoringShape(t, got), "want:\n%v\ngot:\n%v", want, got)
			}
			if c.atom != "" {
				atom := optimizeFactoring(t, pt.ParseRaw(t, helper, c.atom), c.refused)
				require.Equal(t, c.atomCount, pt.CountEqual(got, atom), "atom %q in %v", c.atom, got)
			}
		})
	}
}

func TestFactoringOr_UnsupportedColumnsAndExpressions(t *testing.T) {
	helper := pt.FactorSchema(t)
	cases := []struct {
		expr string
		atom string
	}{
		{`(JSONField["a"] == 7 and tenant == 7) or (JSONField["a"] == 7 and rating > 4)`, `JSONField["a"] == 7`},
		{`(dyn == 7 and tenant == 7) or (dyn == 7 and rating > 4)`, `dyn == 7`},
		{`(ArrayInt[0] == 7 and tenant == 7) or (ArrayInt[0] == 7 and rating > 4)`, `ArrayInt[0] == 7`},
		{`(array_contains(ArrayInt, 7) and tenant == 7) or (array_contains(ArrayInt, 7) and rating > 4)`, `array_contains(ArrayInt, 7)`},
		{`(text_match(name, "a") and tenant == 7) or (text_match(name, "a") and rating > 4)`, `text_match(name, "a")`},
		{`(tenant + 1 == 8 and price > 100) or (tenant + 1 == 8 and rating > 4)`, `tenant + 1 == 8`},
		{`(tenant == rating and price > 100) or (tenant == rating and name == "a")`, `tenant == rating`},
	}
	// JSON paths and indexed arrays import successfully but remain ineligible as common factors.
	for _, c := range cases {
		t.Run(c.expr, func(t *testing.T) {
			original := pt.ParseRaw(t, helper, c.expr)
			got := optimizeFactoring(t, original, false)
			atom := optimizeFactoring(t, pt.ParseRaw(t, helper, c.atom), false)
			require.Equal(t, 2, pt.CountEqual(got, atom), "unsupported predicate must stay in every branch: %v", got)
			require.Equal(t, planpb.BinaryExpr_LogicalOr, got.GetBinaryExpr().GetOp())
		})
	}
}

func TestFactoringOr_MatchExprScope(t *testing.T) {
	col := func(id int64) *planpb.ColumnInfo {
		c := &planpb.ColumnInfo{FieldId: id, DataType: schemapb.DataType_Int64, Nullable: true}
		if id >= 100 {
			c.DataType = schemapb.DataType_Array
			c.ElementType = schemapb.DataType_Int64
			c.IsElementLevel = true
		}
		return c
	}
	build := func(offset int64) *planpb.Expr {
		return orExpr(andExpr(eqI64(col(offset+1), 7), gtI64(col(offset+2), 1)), andExpr(eqI64(col(offset+1), 7), gtI64(col(offset+3), 1)))
	}
	schema := &schemapb.CollectionSchema{}
	for _, offset := range []int64{0, 100} {
		for i := int64(1); i <= 3; i++ {
			c := col(offset + i)
			name := fmt.Sprintf("field_%d", c.FieldId)
			if c.IsElementLevel {
				name = fmt.Sprintf("s[field_%d]", c.FieldId)
			}
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: c.FieldId, Name: name, DataType: c.DataType, ElementType: c.ElementType, Nullable: true})
		}
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	match := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "s", Predicate: build(100), MatchType: planpb.MatchType_MatchAll}}}
	input := andExpr(match, build(0))
	snapshot := proto.Clone(input)
	validated := 0
	got, err := builtin.Optimize(input, helper, func(*planpb.Expr) error { validated++; return nil })
	require.NoError(t, err)
	require.Equal(t, 1, validated)
	var gotMatch *planpb.MatchExpr
	for _, part := range []*planpb.Expr{got.GetBinaryExpr().GetLeft(), got.GetBinaryExpr().GetLeft().GetBinaryExpr().GetLeft()} {
		if m := part.GetMatchExpr(); m != nil {
			gotMatch = m
		}
	}
	require.NotNil(t, gotMatch, "%v", got)
	expectedBody := andExpr(eqI64(col(101), 7), orExpr(gtI64(col(102), 1), gtI64(col(103), 1)))
	require.True(t, proto.Equal(expectedBody, gotMatch.Predicate), "got %v", gotMatch.Predicate)
	require.Equal(t, "s", gotMatch.StructName)
	require.Equal(t, planpb.MatchType_MatchAll, gotMatch.MatchType)
	require.Equal(t, 1, pt.CountEqual(got, eqI64(col(1), 7)))
	require.Equal(t, 1, pt.CountEqual(gotMatch.Predicate, eqI64(col(101), 7)))
	require.True(t, proto.Equal(snapshot, input))
}

func TestFactoringOr_DoesNotMutateInput(t *testing.T) {
	a, b, c := nullableInt64Col(1), nullableInt64Col(2), nullableInt64Col(3)
	input := orExpr(
		andExpr(eqI64(a, 7), gtI64(b, 1)),
		andExpr(eqI64(a, 7), termI64(c, 1, 2)),
		andExpr(gtI64(c, 0), eqI64(a, 7)),
	)
	before := proto.Clone(input).(*planpb.Expr)
	validated := 0
	got, err := builtin.Optimize(input, factoringFixtureSchema(t, input), func(*planpb.Expr) error { validated++; return nil })
	require.NoError(t, err)
	require.Equal(t, 1, validated)
	require.True(t, proto.Equal(before, input), "input tree must not be modified")
	require.Equal(t, 1, pt.CountEqual(got, eqI64(a, 7)), "%v", got)
}

func TestFactoringOr_ThreeValuedDifferential(t *testing.T) {
	rows := randomRows()
	g := &treeGen{
		r:        rand.New(rand.NewSource(54388)),
		atoms:    []func(*planpb.ColumnInfo) *planpb.Expr{atomGt0, atomGt0, atomEq1, atomNe1, atomIn21, atomRange},
		allowNot: true,
	}
	const trials = 3000
	for i := 0; i < trials; i++ {
		var e *planpb.Expr
		switch i % 3 {
		case 0:
			e = g.factorable(2)
		case 1:
			e = pt.Negate(g.factorable(2))
		default:
			e = g.tree(4)
		}
		got := optimizeFactoring(t, e, false)
		pt.RequireSameThreeValued(t, e, got, rows, fmt.Sprintf("trial %d: %v", i, e))
		pt.RequireSameThreeValued(t, e, prepareFactoring(e), rows, fmt.Sprintf("trial %d disabled", i))
	}
}

func TestFactoringOr_RepeatedPassSemantics(t *testing.T) {
	g := &treeGen{
		r:     rand.New(rand.NewSource(20261019)),
		atoms: []func(*planpb.ColumnInfo) *planpb.Expr{atomGt0, atomGt1, atomRange},
	}
	for i := 0; i < 3000; i++ {
		e := g.tree(4)
		if i%2 == 0 {
			e = g.factorable(2)
		}
		got := optimizeFactoring(t, e, false)
		again := optimizeFactoring(t, got, false)
		pt.RequireSameThreeValued(t, e, again, randomRows(), fmt.Sprintf("trial %d second pass", i))
	}
}

func TestFactoringOr_FactoringHappens(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	factored := 0
	const trials = 500
	for i := 0; i < trials; i++ {
		// Distinct fields for the factor and residuals, so no same-column
		// merge can hide the result.
		factor := gtI64(nullableInt64Col(1), 0)
		branches := make([]*planpb.Expr, 2+r.Intn(4))
		for j := range branches {
			residual := gtI64(nullableInt64Col(int64(10+j)), int64(r.Intn(3)))
			if r.Intn(2) == 0 {
				branches[j] = andExpr(proto.Clone(factor).(*planpb.Expr), residual)
			} else {
				branches[j] = andExpr(residual, proto.Clone(factor).(*planpb.Expr))
			}
		}
		got := optimizeFactoring(t, orExpr(branches...), false)
		if pt.CountEqual(got, factor) == 1 {
			factored++
		}
	}
	require.Equal(t, trials, factored)
}

func TestFactoringAnd_Cases(t *testing.T) {
	helper := pt.FactorSchema(t)
	rows := pt.FactorRows()

	cases := []struct {
		name      string
		expr      string
		want      string
		atom      string
		atomCount int
		refused   bool
	}{
		{
			name: "two clauses",
			expr: `(tenant == 7 or price > 100) and (tenant == 7 or rating > 4)`,
			want: `tenant == 7 or (price > 100 and rating > 4)`,
		},
		{
			name: "issue shape with residuals on several columns",
			expr: `(tenant in [1, 2, 3] or rating == 1) and (tenant in [1, 2, 3] or price == 2) and (tenant in [1, 2, 3] or name == "a") and (tenant in [1, 2, 3] or flag == true)`,
			want: `tenant in [1, 2, 3] or (rating == 1 and price == 2 and name == "a" and flag == true)`,
		},
		{
			name: "absorption by an atom",
			expr: `tenant == 7 and (tenant == 7 or price > 100)`,
			want: `tenant == 7`,
		},
		{
			name: "absorption atom last",
			expr: `(tenant == 7 or price > 100) and (rating > 4 or tenant == 7) and tenant == 7`,
			want: `tenant == 7`,
		},
		{
			name: "absorption by a smaller clause",
			expr: `(tenant == 7 or rating > 4) and (rating > 4 or price > 100 or tenant == 7)`,
			want: `tenant == 7 or rating > 4`,
		},
		{
			name: "identical clauses",
			expr: `(tenant == 7 or price > 100) and (tenant == 7 or price > 100)`,
			want: `tenant == 7 or price > 100`,
		},
		{
			name:      "nonmatching clauses",
			expr:      `(tenant == 7 or price > 100) and (tenant == 8 or rating > 4)`,
			want:      `(tenant == 7 or price > 100) and (tenant == 8 or rating > 4)`,
			atom:      `price > 100`,
			atomCount: 1,
		},
		{
			name: "partial sharing keeps the other clause",
			expr: `(tenant == 7 or price > 100) and (name == "a" or plain > 1) and (tenant == 7 or rating > 4)`,
			want: `(tenant == 7 or (price > 100 and rating > 4)) and (name == "a" or plain > 1)`,
		},
		{
			name: "partial sharing with a plain conjunct",
			expr: `plain == 1 and (tenant == 7 or price > 100) and (tenant == 7 or rating > 4)`,
			want: `plain == 1 and (tenant == 7 or (price > 100 and rating > 4))`,
		},
		{
			name: "two independent groups",
			expr: `(tenant == 7 or price > 100) and (name == "a" or price > 200) and (tenant == 7 or rating > 4) and (name == "a" or rating > 1)`,
			want: `(tenant == 7 or (price > 100 and rating > 4)) and (name == "a" or (price > 200 and rating > 1))`,
		},
		{
			name:      "overlapping groups take the first factor",
			expr:      `(tenant == 7 or price > 100) and (tenant == 7 or rating > 1) and (rating > 1 or plain > 1)`,
			want:      `(tenant == 7 or (price > 100 and rating > 1)) and (rating > 1 or plain > 1)`,
			atom:      `tenant == 7`,
			atomCount: 1,
		},
		{
			name: "larger group wins",
			expr: `(rating > 1 or price > 100) and (tenant == 7 or rating > 1) and (tenant == 7 or name == "a") and (tenant == 7 or flag == true)`,
			want: `(rating > 1 or price > 100) and (tenant == 7 or (rating > 1 and name == "a" and flag == true))`,
		},
		{
			name: "multiple factors in different order",
			expr: `(tenant == 7 or rating > 1 or price > 100) and (rating > 1 or tenant == 7 or plain > 1)`,
			want: `tenant == 7 or rating > 1 or (price > 100 and plain > 1)`,
		},
		{
			name: "repeated factor within a clause",
			expr: `(tenant > 7 or price > 100 or tenant > 7) and (tenant > 7 or rating > 4)`,
			want: `tenant > 7 or (price > 100 and rating > 4)`,
		},
		{
			name: "in factor with differently ordered values",
			expr: `(tenant in [8, 7] or price > 100) and (tenant in [7, 8, 7] or rating > 4)`,
			want: `tenant in [7, 8] or (price > 100 and rating > 4)`,
		},
		{
			name: "binary range factor",
			expr: `(50 < price < 200 or rating > 4) and (50 < price < 200 or tenant == 8)`,
			// A range imports as AND, which is not an eligible factor inside OR clauses.
			want: `((price > 50 and price < 200) or rating > 4) and ((price > 50 and price < 200) or tenant == 8)`,
			atom: `price > 50`, atomCount: 2,
		},
		{
			name:      "operator differs",
			expr:      `(rating > 4 or price > 100) and (rating >= 4 or tenant == 8)`,
			atom:      `rating > 4`,
			atomCount: 1,
		},
		{
			name: "not equal factor on nullable field",
			expr: `(tenant != 7 or price > 100) and (tenant != 7 or rating > 4)`,
			want: `tenant != 7 or (price > 100 and rating > 4)`,
		},
		{
			name: "bool factor",
			expr: `(flag == true or tenant > 7) and (flag == true or price > 100)`,
			want: `flag == true or (tenant > 7 and price > 100)`,
		},
		{
			name: "string factor",
			expr: `(name == "a" or tenant > 7) and (name == "a" or price > 100)`,
			want: `name == "a" or (tenant > 7 and price > 100)`,
		},
		{
			name: "outer not",
			expr: `not ((tenant == 7 or price > 100) and (tenant == 7 or rating > 4))`,
			want: `not (tenant == 7 or (price > 100 and rating > 4))`,
		},
		{
			name: "nested inner factoring then outer factoring",
			expr: `(plain > 1 or ((tenant == 7 or price > 100) and (tenant == 7 or rating > 4))) and (plain > 1 or flag == true)`,
			want: `plain > 1 or ((tenant == 7 or (price > 100 and rating > 4)) and flag == true)`,
		},
		{
			name: "factor inside a nested residual",
			expr: `(tenant == 7 or (price > 100 and rating > 4)) and (tenant == 7 or plain > 1)`,
			want: `tenant == 7 or (price > 100 and rating > 4 and plain > 1)`,
		},
		{
			name: "residual atoms merge after factoring",
			expr: `(tenant == 7 or rating > 4) and (tenant == 7 or rating > 3)`,
			want: `tenant == 7 or rating >= 5`,
		},
		{
			name: "factored result merges with parent or",
			expr: `rating > 5 or ((rating > 4 or tenant == 7) and (rating > 4 or price > 100))`,
			want: `rating >= 5 or (tenant == 7 and price > 100)`,
		},
		{
			name: "dnf and cnf directions meet",
			expr: `((tenant == 7 and price > 100) or (tenant == 7 and rating > 4)) and ((name == "a" or rating > 1) and (name == "a" or plain > 1))`,
			want: `tenant == 7 and (price > 100 or rating > 4) and (name == "a" or (rating > 1 and plain > 1))`,
		},
		{
			name:      "single clause without common factor",
			expr:      `(tenant == 7 or price > 100) and rating > 4`,
			want:      `(tenant == 7 or price > 100) and rating > 4`,
			atom:      `tenant == 7`,
			atomCount: 1,
		},
		{
			name:      "null check is not a factor",
			expr:      `(tenant is null or price > 100) and (tenant is null or rating > 4)`,
			atom:      `tenant is null`,
			atomCount: 2,
		},
		{
			name:      "not is not a factor",
			expr:      `(not (price > 100 and rating > 4) or tenant == 7) and (not (price > 100 and rating > 4) or tenant == 8)`,
			atom:      `not (price > 100 and rating > 4)`,
			atomCount: 2,
		},
		{
			name:      "like is not a factor",
			refused:   true,
			expr:      `(name like "a%" or tenant == 7) and (name like "a%" or rating > 4)`,
			atom:      `name like "a%"`,
			atomCount: 2,
		},
		{
			name:      "non nullable column factor",
			expr:      `(plain == 1 or price > 100) and (plain == 1 or rating > 4)`,
			want:      `plain == 1 or (price > 100 and rating > 4)`,
			atom:      `plain == 1`,
			atomCount: 1,
		},
		{
			// The parser already folds a literal `true and X` to X, so the
			// constant comes from a clause that the IN / != merge turns into
			// AlwaysTrue on a non-nullable field. Only the clauses that contain
			// the factor are grouped, so the constant clause stays out of the
			// group and is folded away.
			name:      "always true clause does not block a factor",
			expr:      `(plain in [1, 2] or plain != 1) and (tenant == 7 or price > 100) and (tenant == 7 or rating > 4)`,
			want:      `tenant == 7 or (price > 100 and rating > 4)`,
			atom:      `tenant == 7`,
			atomCount: 1,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			original := pt.ParseRaw(t, helper, c.expr)
			got := optimizeFactoring(t, original, c.refused)
			pt.RequireSameThreeValued(t, original, got, rows, c.expr)

			again := optimizeFactoring(t, got, c.refused)
			pt.RequireSameThreeValued(t, original, again, rows, c.expr+" second pass")

			if c.want != "" {
				want := prepareFactoring(pt.ParseRaw(t, helper, c.want))
				require.True(t, factoringShape(t, want) == factoringShape(t, got), "want:\n%v\ngot:\n%v", want, got)
			}
			if c.atom != "" {
				atom := optimizeFactoring(t, pt.ParseRaw(t, helper, c.atom), c.refused)
				require.Equal(t, c.atomCount, pt.CountEqual(got, atom), "atom %q in %v", c.atom, got)
			}
		})
	}
}

func TestFactoringAnd_Issue54692(t *testing.T) {
	helper := buildSchemaHelperForIssue54692(t)
	const c = `category5 in [1, 2, 3]`
	clauses := make([]string, 8)
	atoms := make([]string, 8)
	for i := range clauses {
		atoms[i] = fmt.Sprintf("age == %d", 1+i%1000)
		clauses[i] = fmt.Sprintf("(%s or %s)", c, atoms[i])
	}
	cnf := strings.Join(clauses, " and ")
	original := fmt.Sprintf("%s or (%s)", c, strings.Join(atoms, " and "))

	cnfRaw := pt.ParseRaw(t, helper, cnf)
	cnfPlan := optimizeFactoring(t, cnfRaw, false)
	originalPlan := optimizeFactoring(t, pt.ParseRaw(t, helper, original), false)
	require.True(t, factoringShape(t, originalPlan) == factoringShape(t, cnfPlan), "original:\n%v\ncnf:\n%v", originalPlan, cnfPlan)

	cAtom := optimizeFactoring(t, pt.ParseRaw(t, helper, c), false)
	require.Equal(t, 1, pt.CountEqual(cnfPlan, cAtom), "C must be evaluated once: %v", cnfPlan)

	domains := map[int64][]any{
		104: {int64(1), int64(4)},
		105: {int64(1), int64(2), int64(9)},
	}
	pt.RequireSameThreeValued(t, cnfRaw, cnfPlan, pt.EnumerateRows([]int64{104, 105}, domains), cnf)
}

func TestFactoringAnd_UnsupportedColumnsAndExpressions(t *testing.T) {
	helper := pt.FactorSchema(t)
	cases := []struct {
		expr string
		atom string
	}{
		{`(JSONField["a"] == 7 or tenant == 7) and (JSONField["a"] == 7 or rating > 4)`, `JSONField["a"] == 7`},
		{`(dyn == 7 or tenant == 7) and (dyn == 7 or rating > 4)`, `dyn == 7`},
		{`(ArrayInt[0] == 7 or tenant == 7) and (ArrayInt[0] == 7 or rating > 4)`, `ArrayInt[0] == 7`},
		{`(array_contains(ArrayInt, 7) or tenant == 7) and (array_contains(ArrayInt, 7) or rating > 4)`, `array_contains(ArrayInt, 7)`},
		{`(text_match(name, "a") or tenant == 7) and (text_match(name, "a") or rating > 4)`, `text_match(name, "a")`},
		{`(tenant + 1 == 8 or price > 100) and (tenant + 1 == 8 or rating > 4)`, `tenant + 1 == 8`},
		{`(tenant == rating or price > 100) and (tenant == rating or name == "a")`, `tenant == rating`},
	}
	// JSON paths and indexed arrays import successfully but remain ineligible as common factors.
	for _, c := range cases {
		t.Run(c.expr, func(t *testing.T) {
			original := pt.ParseRaw(t, helper, c.expr)
			got := optimizeFactoring(t, original, false)
			atom := optimizeFactoring(t, pt.ParseRaw(t, helper, c.atom), false)
			require.Equal(t, 2, pt.CountEqual(got, atom), "unsupported predicate must stay in every clause: %v", got)
			require.Equal(t, planpb.BinaryExpr_LogicalAnd, got.GetBinaryExpr().GetOp())
		})
	}
}

func TestFactoringAnd_DoesNotMutateInput(t *testing.T) {
	a, b, c := nullableInt64Col(1), nullableInt64Col(2), nullableInt64Col(3)
	input := andExpr(
		orExpr(eqI64(a, 7), gtI64(b, 1)),
		orExpr(eqI64(a, 7), termI64(c, 1, 2)),
		orExpr(gtI64(c, 0), eqI64(a, 7)),
	)
	before := proto.Clone(input).(*planpb.Expr)
	validated := 0
	got, err := builtin.Optimize(input, factoringFixtureSchema(t, input), func(*planpb.Expr) error { validated++; return nil })
	require.NoError(t, err)
	require.Equal(t, 1, validated)
	require.True(t, proto.Equal(before, input), "input tree must not be modified")
	require.Equal(t, 1, pt.CountEqual(got, eqI64(a, 7)), "%v", got)
}

func TestFactoringAnd_ThreeValuedDifferential(t *testing.T) {
	rows := randomRows()
	g := &treeGen{
		r:        rand.New(rand.NewSource(54692)),
		atoms:    []func(*planpb.ColumnInfo) *planpb.Expr{atomGt0, atomGt0, atomEq1, atomNe1, atomIn21, atomRange},
		allowNot: true,
	}
	const trials = 3000
	for i := 0; i < trials; i++ {
		var e *planpb.Expr
		switch i % 4 {
		case 0:
			e = g.cnfFactorable(2)
		case 1:
			e = pt.Negate(g.cnfFactorable(2))
		case 2:
			e = orExpr(g.cnfFactorable(1), g.factorable(1))
		default:
			e = andExpr(g.factorable(1), g.cnfFactorable(1))
		}
		got := optimizeFactoring(t, e, false)
		pt.RequireSameThreeValued(t, e, got, rows, fmt.Sprintf("trial %d: %v", i, e))
		pt.RequireSameThreeValued(t, e, prepareFactoring(e), rows, fmt.Sprintf("trial %d disabled", i))
	}
}

func TestFactoringAnd_RepeatedPassSemantics(t *testing.T) {
	g := &treeGen{
		r:     rand.New(rand.NewSource(20261027)),
		atoms: []func(*planpb.ColumnInfo) *planpb.Expr{atomGt0, atomGt1, atomRange},
	}
	for i := 0; i < 3000; i++ {
		var e *planpb.Expr
		switch i % 3 {
		case 0:
			e = g.cnfFactorable(2)
		case 1:
			e = andExpr(g.cnfFactorable(1), g.factorable(1))
		default:
			e = orExpr(g.factorable(1), g.cnfFactorable(1))
		}
		got := optimizeFactoring(t, e, false)
		again := optimizeFactoring(t, got, false)
		pt.RequireSameThreeValued(t, e, again, randomRows(), fmt.Sprintf("trial %d second pass", i))
	}
}

func TestFactoringAnd_FactoringHappens(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	const trials = 500
	for i := 0; i < trials; i++ {
		factor := gtI64(nullableInt64Col(1), 0)
		var clauses []*planpb.Expr
		for j := 0; j < 2+r.Intn(4); j++ {
			residual := gtI64(nullableInt64Col(int64(10+j)), int64(r.Intn(3)))
			if r.Intn(2) == 0 {
				clauses = append(clauses, orExpr(proto.Clone(factor).(*planpb.Expr), residual))
			} else {
				clauses = append(clauses, orExpr(residual, proto.Clone(factor).(*planpb.Expr)))
			}
		}
		if r.Intn(2) == 0 {
			clauses = append(clauses, gtI64(nullableInt64Col(2), 0))
		}
		r.Shuffle(len(clauses), func(a, b int) { clauses[a], clauses[b] = clauses[b], clauses[a] })
		got := optimizeFactoring(t, andExpr(clauses...), false)
		require.Equal(t, 1, pt.CountEqual(got, factor), "trial %d: %v", i, got)
	}
}

// Reuse the old branch/node/key-work boundary shapes without imposing the
// retired implementation's budgets on the built-in optimizer.
func TestFactoringFormerBudgetShapes(t *testing.T) {
	for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalOr, planpb.BinaryExpr_LogicalAnd} {
		inner := planpb.BinaryExpr_LogicalAnd
		if op == planpb.BinaryExpr_LogicalAnd {
			inner = planpb.BinaryExpr_LogicalOr
		}
		for _, tc := range []struct {
			name                       string
			branches, residuals, terms int
		}{
			{"branches_64", 64, 1, 0},
			{"branches_65", 65, 1, 0},
			{"nodes_within", 2, 255, 0},
			{"nodes_beyond", 2, 512, 0},
			{"work_small", 2, 1, 100},
			{"work_large", 2, 1, 8192},
		} {
			t.Run(fmt.Sprintf("%s/%s", op, tc.name), func(t *testing.T) {
				factor := gtI64(nullableInt64Col(1), 0)
				if tc.terms > 0 {
					values := make([]int64, tc.terms)
					for i := range values {
						values[i] = int64(i)
					}
					factor = termI64(nullableInt64Col(1), values...)
				}
				var branches []*planpb.Expr
				row := pt.Row{1: int64(1)}
				id := int64(100)
				for i := 0; i < tc.branches; i++ {
					parts := []*planpb.Expr{proto.Clone(factor).(*planpb.Expr)}
					for j := 0; j < tc.residuals; j++ {
						parts = append(parts, gtI64(nullableInt64Col(id), 0))
						row[id] = int64((i+j)%3 - 1)
						id++
					}
					branches = append(branches, logical(inner, parts...))
				}
				source := logical(op, branches...)
				disabled := prepareFactoring(source)
				require.Equal(t, tc.branches, pt.CountEqual(disabled, factor))
				candidate := optimizeFactoring(t, source, false)
				require.Equal(t, 1, pt.CountEqual(candidate, factor))
				for _, value := range []any{nil, int64(-1), int64(0), int64(1), int64(8192)} {
					row[1] = value
					pt.RequireSameThreeValued(t, source, candidate, []pt.Row{row}, tc.name)
					pt.RequireSameThreeValued(t, pt.Negate(source), pt.Negate(candidate), []pt.Row{row}, tc.name+" under NOT")
				}
			})
		}
	}
}
