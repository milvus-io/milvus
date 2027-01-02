package tests

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Trusted callbacks distinguish matches from misses, and the context propagates NULL without invoking them.
func TestTouchstoneFunctions(t *testing.T) {
	f := newTouchstoneFixture(t, false)
	text := semantics.NewVarCharType(nil, false)
	array := semantics.NewArrayType(semantics.Int64Type, false)
	integer := func(n int64) *semantics.Value { return semantics.NewInteger(semantics.Int64Type, n) }
	str := func(s string) *semantics.Value { return semantics.NewVarChar(text, s) }
	list := func(items ...int64) *semantics.Value {
		values := make([]*semantics.Value, len(items))
		for i, n := range items {
			values[i] = integer(n)
		}
		return semantics.NewArray(array, values)
	}
	for _, tc := range []struct {
		name              fu.BuiltInFunctionName
		left, match, miss *semantics.Value
	}{
		{"", integer(1), integer(1), integer(2)},
		{"", str("tsa_01"), str("tsa_01"), str("tsa_04")},
		{fu.BuiltInArrayContains, list(1, 1, 2), integer(2), integer(3)},
		{fu.BuiltInArrayContainsAny, list(1, 1, 2), list(3, 2, 2), list()},
	} {
		left := tc.left.WithNullability(true)
		var handle *fc.FunctionHandle
		var err error
		if tc.name == "" {
			handle, err = f.context.ComparisonFunction(fu.Equal, left.Type(), tc.match.Type())
		} else {
			handle, err = f.context.LookupBuiltInFunction(tc.name, []*semantics.Type{left.Type(), tc.match.Type()})
		}
		require.NoError(t, err)
		metadata, err := f.context.Metadata(handle)
		require.NoError(t, err)
		require.Equal(t, fu.PropagateNull, metadata.NullPolicyAt(0))
		secondPolicy := fu.PropagateNull
		if tc.name != "" {
			secondPolicy = fu.NullPolicyUnspecified
		}
		require.Equal(t, secondPolicy, metadata.NullPolicyAt(1))
		for i, right := range []*semantics.Value{tc.match, tc.miss} {
			before := f.evaluations
			value, err := f.context.Evaluate(handle, []*semantics.Value{left, right})
			require.NoError(t, err)
			require.Equal(t, i == 0, value.Bool())
			require.True(t, value.Type().Equal(semantics.BoolTypeNullable))
			require.Equal(t, before+1, f.evaluations)
		}
		before := f.evaluations
		value, err := f.context.Evaluate(handle, []*semantics.Value{semantics.NewNull(left.Type()), tc.match})
		require.NoError(t, err)
		require.True(t, value.IsNull())
		require.Equal(t, before, f.evaluations)
	}
}

// Runs one explicit traversal per pass, retaining stages for subsequent interpretation tests.
func rewriteTouchstone(t *testing.T, f *touchstoneFixture) []expressions.Expression {
	t.Helper()
	passes := []struct {
		name string
		rule rewriter.ExpressionRewriter[struct{}]
	}{
		{"Contextual rewriting", scoped.NewScopedContextualRewriter(f.context)},
		{"Boolean cleanup", cr.NewBooleanCleanupRewriter(f.context)},
		{"Logical flattening", cr.NewLogicalFlatteningRewriter()},
		{"Array normalization", cr.NewArrayContainsNormalizationRewriter()},
		{"Array grouping", cr.NewArrayContainmentGroupingRewriter()},
	}
	before := f.evaluations
	snapshot, err := f.input.ToExpr()
	require.NoError(t, err)
	originalText := expressions.PrettyPrint(f.input)
	stages := []expressions.Expression{f.input}
	size := reconstruction.MeasureExpression(f.input)
	for _, pass := range passes {
		result, err := rewriter.NewExpressionTreeRewriter[struct{}](pass.rule).Rewrite(stages[len(stages)-1], struct{}{})
		require.NoError(t, err, pass.name)
		require.True(t, f.input.Type().Equal(result.Type()), pass.name)
		next := reconstruction.MeasureExpression(result)
		require.False(t, size.LessThan(next), pass.name)
		require.Equal(t, before, f.evaluations, pass.name)
		stages = append(stages, result)
		size = next
	}
	unchanged, err := f.input.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, unchanged))
	require.Equal(t, originalText, expressions.PrettyPrint(f.input))
	return stages
}

// Generates the primary touchstone result through public rules, without using Expected as a replacement.
func TestTouchstoneOptimization(t *testing.T) {
	f := newTouchstoneFixture(t, false)
	stages := rewriteTouchstone(t, f)
	result := stages[len(stages)-1]
	require.True(t, result.Equal(f.expected), "generated result differs from independently assembled Expected:\n%s", expressions.PrettyPrint(f.expected))
	require.Equal(t, reconstruction.ExpressionSize{EstimatedOperations: 47, NodeCount: 39, LiteralOccurrences: 22, InPredicateEntries: 19}, reconstruction.MeasureExpression(result))
	require.Same(t, f.input.ChildAt(0), result.ChildAt(0))
	require.Zero(t, f.evaluations)
}

// Separates NULL flags from concrete payloads, including empty arrays.
type touchstoneRow struct {
	article                 string
	review, brand           int64
	tags, categories, malls []int64
	// Field order: article, review, brand, tags, categories, malls.
	nulls [6]bool
}

// Binds every fixture reference with its complete declared Type and stable identity.
func (r touchstoneRow) environment(t *testing.T, f *touchstoneFixture) interpreter.Environment {
	t.Helper()
	c := f.columns
	refs := []*expressions.ReferenceExpression{c.articleType, c.isReview, c.brandID, c.tagIDs, c.categoryIDs, c.mallIDs}
	values := make([]*semantics.Value, len(refs))
	for i, ref := range refs {
		typ := ref.Type()
		if r.nulls[i] {
			values[i] = semantics.NewNull(typ)
			continue
		}
		switch i {
		case 0:
			values[i] = semantics.NewVarChar(typ, r.article)
		case 1:
			values[i] = semantics.NewInteger(typ, r.review)
		case 2:
			values[i] = semantics.NewInteger(typ, r.brand)
		default:
			var source []int64
			switch i {
			case 3:
				source = r.tags
			case 4:
				source = r.categories
			default:
				source = r.malls
			}
			var elements []*semantics.Value
			for _, n := range source {
				elements = append(elements, semantics.NewInteger(semantics.Int64Type, n))
			}
			values[i] = semantics.NewArray(typ, elements)
		}
	}
	return compositionEnvironment(func(ref *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
		index := ref.FieldID() - 100
		require.True(t, index >= 0 && index < int64(len(refs)))
		require.True(t, refs[index].Equal(ref))
		return utils.Some(values[index]), nil
	})
}

// Uses ordinary IN predicates and explicit False-over-NULL conjunction, independently of expressions or analysis.
func (r touchstoneRow) expectedTruth(t *testing.T) semantics.TruthValue {
	t.Helper()
	require.False(t, r.nulls[0], "NULL article requires the separate counterexample oracle")
	pass := [6]bool{
		slices.Contains([]string{"tsa_01", "tsa_02", "tsa_03"}, r.article),
		slices.Contains([]int64{8795001, 8795002, 8795003, 8795004, 8795005}, r.review),
		!slices.Contains([]int64{8794001, 8794002, 8794003, 8794004, 8794005, 8794006, 8794007, 8794008, 8794009, 8794010, 8794011}, r.brand),
		true, !slices.Contains(r.categories, 8792001), !slices.Contains(r.malls, 8793001),
	}
	for _, tag := range r.tags {
		if tag >= 8791003 && tag <= 8791009 {
			pass[3] = false
		}
	}
	truth := semantics.True
	for i, ok := range pass {
		if r.nulls[i] {
			truth = semantics.Null
		} else if !ok {
			return semantics.False
		}
	}
	return truth
}

// Covers each source restriction and nullable field without enumerating the full Cartesian product.
func touchstoneRows() []touchstoneRow {
	var rows []touchstoneRow
	for _, article := range []string{"tsa_01", "tsa_02", "tsa_03", "tsa_04", "tsa_05", "unlisted"} {
		for _, tags := range [][]int64{nil, {42, 42}, {8791001, 8791002, 8791001}, {8791003}, {8791004}, {8791005}, {8791006}, {8791007}, {8791008}, {8791009}, {8791003, 8791004, 8791005, 8791006, 8791007, 8791008, 8791009}} {
			rows = append(rows, touchstoneRow{article: article, review: 8795001, tags: tags})
		}
	}
	base := touchstoneRow{article: "tsa_01", review: 8795001}
	for _, review := range []int64{0, 8795001, 8795002, 8795003, 8795004, 8795005} {
		row := base
		row.review = review
		rows = append(rows, row)
	}
	for _, brand := range []int64{0, 8794001, 8794002, 8794003, 8794004, 8794005, 8794006, 8794007, 8794008, 8794009, 8794010, 8794011} {
		row := base
		row.brand = brand
		rows = append(rows, row)
	}
	for _, items := range [][]int64{{42, 42}, {8792001, 8792001}} {
		row := base
		row.categories = items
		rows = append(rows, row)
	}
	for _, items := range [][]int64{{42, 42}, {8793001, 8793001}} {
		row := base
		row.malls = items
		rows = append(rows, row)
	}
	for i := 1; i < 6; i++ {
		row := base
		row.nulls[i] = true
		rows = append(rows, row)
		// A concrete False must dominate NULL in another field.
		row.article = "unlisted"
		rows = append(rows, row)
	}
	allNull := base
	allNull.nulls = [6]bool{false, true, true, true, true, true}
	rows = append(rows, allNull)
	mixed := base
	mixed.nulls[3] = true
	mixed.categories = []int64{8792001}
	rows = append(rows, mixed)
	return rows
}

// Compares truth and complete Value Type at each stage against the independently supplied result.
func assertTouchstoneTruth(t *testing.T, f *touchstoneFixture, stages []expressions.Expression, row touchstoneRow, truth semantics.TruthValue) {
	t.Helper()
	want := semantics.NewBool(f.input.Type(), truth == semantics.True)
	if truth == semantics.Null {
		want = semantics.NewNull(f.input.Type())
	}
	env := row.environment(t, f)
	evaluator := interpreter.NewExpressionInterpreterWithFunctionContext(f.context)
	for i, stage := range stages {
		got, err := evaluator.Evaluate(stage, env)
		require.NoError(t, err, "stage %d, row %+v", i, row)
		require.True(t, want.Equal(got), "stage %d, row %+v: got %s, want %s", i, row, got, want)
		require.True(t, want.Type().Equal(got.Type()))
	}
}

// Every intermediate agrees with an independent oracle for concrete articles under both schemas.
func TestTouchstoneSemantics(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		f := newTouchstoneFixture(t, nullable)
		t.Run(f.columns.articleType.Type().String(), func(t *testing.T) {
			stages := rewriteTouchstone(t, f)
			for _, row := range touchstoneRows() {
				assertTouchstoneTruth(t, f, stages, row, row.expectedTruth(t))
			}
			require.Positive(t, f.evaluations)
		})
	}
}

// NULL article blocks the primary reduction while independent array normalization/grouping remains permitted.
func TestTouchstoneNullableArticle(t *testing.T) {
	f := newTouchstoneFixture(t, true)
	stages := rewriteTouchstone(t, f)
	require.Same(t, f.input, stages[1])
	result := stages[len(stages)-1]
	require.False(t, result.Equal(f.expected))
	require.Less(t, reconstruction.MeasureExpression(result).NodeCount, reconstruction.MeasureExpression(f.input).NodeCount)
	for _, tc := range []struct {
		tags         []int64
		want, unsafe semantics.TruthValue
	}{
		{nil, semantics.Null, semantics.Null},
		{[]int64{8791004}, semantics.Null, semantics.False},
		{[]int64{8791003}, semantics.False, semantics.False},
	} {
		row := touchstoneRow{review: 8795001, tags: tc.tags, nulls: [6]bool{true}}
		assertTouchstoneTruth(t, f, stages, row, tc.want)
		// Expected is evaluated only to exhibit the unsafe transformation, never used by a rewrite pass.
		assertTouchstoneTruth(t, f, []expressions.Expression{f.expected}, row, tc.unsafe)
	}
}

// Collects typed containment calls in traversal order.
func touchstoneContainment(t *testing.T, root expressions.Expression) []*expressions.CallExpression {
	var result []*expressions.CallExpression
	var visit func(expressions.Expression)
	visit = func(node expressions.Expression) {
		if call, ok := node.(*expressions.CallExpression); ok {
			native, err := call.ToExpr()
			require.NoError(t, err)
			if native.GetJsonContainsExpr() != nil {
				result = append(result, call)
				return
			}
		}
		for _, child := range node.Children() {
			visit(child)
		}
	}
	visit(root)
	return result
}

// Native handoff preserves typed containment and schema-bound VARCHAR typing.
func TestTouchstoneNativeHandoff(t *testing.T) {
	f := newTouchstoneFixture(t, false)
	stages := rewriteTouchstone(t, f)
	bound := uint64(64)
	ctx := touchstoneContext(&f.evaluations, semantics.NewVarCharType(&bound, false))
	c := f.columns
	var fields []*schemapb.FieldSchema
	for _, ref := range []*expressions.ReferenceExpression{c.articleType, c.isReview, c.brandID, c.tagIDs, c.categoryIDs, c.mallIDs} {
		column := ref.ColumnInfo()
		field := &schemapb.FieldSchema{FieldID: ref.FieldID(), Name: ref.DisplayName(), DataType: column.DataType, Nullable: column.Nullable, ElementType: column.ElementType}
		if field.DataType == schemapb.DataType_VarChar {
			field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}}
		}
		fields = append(fields, field)
	}
	translator := compositionTranslator(t, ctx, fields...)
	for _, tc := range []struct {
		name             string
		source           expressions.Expression
		containmentCount int
	}{
		{"generated", stages[len(stages)-1], 3},
		{"original", f.input, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			native, err := tc.source.ToExpr()
			require.NoError(t, err)
			snapshot := proto.Clone(native)
			imported, err := translator.FromExpr(native, tc.source.Type())
			require.NoError(t, err)
			require.True(t, tc.source.Type().Equal(imported.Type()))
			// The complete root Type survives; the source's unbounded VARCHAR is interpreted using the schema.
			var article *expressions.ReferenceExpression
			var findArticle func(expressions.Expression)
			findArticle = func(node expressions.Expression) {
				if ref, ok := node.(*expressions.ReferenceExpression); ok && ref.FieldID() == 100 {
					article = ref
				}
				for _, child := range node.Children() {
					findArticle(child)
				}
			}
			findArticle(imported)
			require.NotNil(t, article)
			require.True(t, semantics.NewVarCharType(&bound, false).Equal(article.Type()))
			calls := touchstoneContainment(t, imported)
			require.Len(t, calls, tc.containmentCount)
			for _, node := range calls {
				require.Equal(t, 2, node.ChildCount())
			}
			again, err := imported.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, again))
			// Re-import retains typed call identity and native payloads.
			fresh, err := translator.FromExpr(again, imported.Type())
			require.NoError(t, err)
			freshCalls := touchstoneContainment(t, fresh)
			require.Len(t, freshCalls, len(calls))
			for i, node := range freshCalls {
				require.True(t, calls[i].Equal(node))
				left, err := calls[i].ToExpr()
				require.NoError(t, err)
				right, err := node.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(left, right))
			}
			importedFixture := &touchstoneFixture{context: ctx, input: imported}
			before := f.evaluations
			rewritten := rewriteTouchstone(t, importedFixture)
			result := rewritten[len(rewritten)-1]
			exported, err := result.ToExpr()
			require.NoError(t, err)
			expected, err := f.expected.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(expected, exported))
			roundTrip, err := translator.FromExpr(exported, result.Type())
			require.NoError(t, err)
			require.True(t, result.Type().Equal(roundTrip.Type()))
			stable, err := roundTrip.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(exported, stable))
			require.Equal(t, before, f.evaluations)
		})
	}
	require.Zero(t, f.evaluations)
}
