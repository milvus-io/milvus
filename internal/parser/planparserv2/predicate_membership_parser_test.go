package planparserv2_test

import (
	"math"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	clientset "github.com/milvus-io/milvus/client/v3/membership/valueset"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/util/valueset"
)

func TestValueSetPredicateOptimization(t *testing.T) {
	helper := predicateDomainSchema(t)
	blob, err := clientset.BuildSigned([]int64{-1, 42})
	require.NoError(t, err)
	set, err := valueset.Parse(blob)
	require.NoError(t, err)
	for _, tc := range []struct {
		name, filter string
		bindings     map[string]*schemapb.TemplateValue
		sets         map[string]valueset.Set
	}{
		{
			name: "client", filter: "membership_match(x, {ids})",
			bindings: map[string]*schemapb.TemplateValue{"ids": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: blob}}},
		},
		{
			name: "server", filter: "x in {ids}",
			sets: map[string]valueset.Set{"ids": set},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configure := pt.Switches(t)
			attempt := observeParserAttempt(t)
			var baseline *planpb.ValueSetExpr
			for _, enabled := range []bool{false, true} {
				configure(false, enabled)
				plan, err := parser.CreateRetrievePlanArgs(helper, tc.filter+" and n > 0", tc.bindings,
					&parser.ParserVisitorArgs{ValueSets: tc.sets, DisallowApproximateMembership: true})
				require.NoError(t, err)
				root := plan.GetQuery().GetPredicates()
				require.Equal(t, planpb.BinaryExpr_LogicalAnd, root.GetBinaryExpr().GetOp())
				require.True(t, parser.PlanContainsMembershipFilter(plan))
				require.False(t, parser.PlanContainsMembershipFilterUnsafeForDelete(plan))
				var leaves []*planpb.ValueSetExpr
				pt.WalkLogical(root, func(e *planpb.Expr) {
					if leaf := e.GetValueSetExpr(); leaf != nil {
						leaves = append(leaves, leaf)
					}
				})
				require.Len(t, leaves, 1)
				leaf := leaves[0]
				require.Equal(t, int64(101), leaf.GetColumnInfo().GetFieldId())
				require.Equal(t, blob, leaf.GetValueBlob())
				if !enabled {
					require.Zero(t, attempt.attempts)
					baseline = proto.Clone(leaf).(*planpb.ValueSetExpr)
					continue
				}
				require.Equal(t, 1, attempt.attempts)
				require.NoError(t, attempt.err)
				require.Same(t, attempt.candidate, root, "the optimizer must not fall back")
				require.True(t, proto.Equal(baseline, leaf))
			}
		})
	}
}

func buildSchemaWithTimestamptz(t *testing.T) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 102, Name: "ts", DataType: schemapb.DataType_Timestamptz},
	}
	schema := &schemapb.CollectionSchema{
		Name:   "timestamptz_test",
		AutoID: false,
		Fields: fields,
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

// TestTimestamptz_NotEqual_InAndContext verifies that a single != on a
// Timestamptz field inside an AND expression stays as UnaryRangeExpr.
// A single timestamp inequality remains a comparison.
func TestTimestamptz_NotEqual_InAndContext(t *testing.T) {
	helper := buildSchemaWithTimestamptz(t)

	// This is the exact pattern from the failing e2e test:
	// pk_range AND ts != ISO '...'
	expr, err := parser.ParseExpr(helper,
		`id >= 30 and id <= 35 and ts != ISO '9999-12-31T23:46:05Z'`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr)

	// Single != should NOT be merged into TermExpr.
	var te *planpb.TermExpr
	pt.WalkLogical(expr, func(e *planpb.Expr) {
		if e.GetTermExpr() != nil {
			te = e.GetTermExpr()
		}
	})
	require.Nil(t, te,
		"single Timestamptz != should remain as UnaryRangeExpr, not be merged into TermExpr")
}

// TestTimestamptz_NotEqual_Standalone verifies a standalone != on Timestamptz
// stays as UnaryRangeExpr.
func TestTimestamptz_NotEqual_Standalone(t *testing.T) {
	helper := buildSchemaWithTimestamptz(t)

	expr, err := parser.ParseExpr(helper,
		`ts != ISO '2025-01-01T00:00:00Z'`, nil)
	require.NoError(t, err)
	require.NotNil(t, expr)

	ure := expr.GetUnaryRangeExpr()
	require.NotNil(t, ure, "standalone != should be UnaryRangeExpr")
	require.Equal(t, planpb.OpType_NotEqual, ure.GetOp())
	require.Equal(t, schemapb.DataType_Timestamptz, ure.GetColumnInfo().GetDataType())
}

// Sparse timestamp equalities produce membership; two inequalities already
// cost fewer logical operations than negated membership.
func TestTimestamptz_DiscreteComparisonsMerge(t *testing.T) {
	helper := buildSchemaWithTimestamptz(t)
	for _, tc := range []struct {
		query string
		op    planpb.OpType
	}{
		{`ts != ISO '2025-01-01T00:00:00Z' and ts != ISO '2025-06-01T00:00:00Z'`, planpb.OpType_NotEqual},
		{`ts == ISO '2025-01-01T00:00:00Z' or ts == ISO '2025-06-01T00:00:00Z'`, planpb.OpType_Equal},
	} {
		expr, err := parser.ParseExpr(helper, tc.query, nil)
		require.NoError(t, err)
		if tc.op == planpb.OpType_NotEqual {
			conjunction := expr.GetBinaryExpr()
			require.NotNil(t, conjunction)
			require.Equal(t, planpb.BinaryExpr_LogicalAnd, conjunction.Op)
			for i, child := range []*planpb.Expr{conjunction.Left, conjunction.Right} {
				comparison := child.GetUnaryRangeExpr()
				require.NotNil(t, comparison)
				require.Equal(t, planpb.OpType_NotEqual, comparison.Op)
				require.True(t, proto.Equal(&planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_Timestamptz}, comparison.ColumnInfo))
				require.Equal(t, []int64{1735689600000000, 1748736000000000}[i], comparison.Value.GetInt64Val())
			}
			continue
		}
		term := expr.GetTermExpr()
		require.NotNil(t, term)
		require.Equal(t, schemapb.DataType_Timestamptz, term.GetColumnInfo().GetDataType())
		require.Len(t, term.GetValues(), 2)
		require.Equal(t, int64(1735689600000000), term.GetValues()[0].GetInt64Val())
		require.Equal(t, int64(1748736000000000), term.GetValues()[1].GetInt64Val())
	}
}

// TestGeometryAndText_BlockedAtParser verifies that Geometry and Text fields
// cannot be used in term/comparison expressions. These types have no case in
// C++ TermExpr.cpp or UnaryExpr.cpp, so the parser must reject them.
func TestGeometryAndText_BlockedAtParser(t *testing.T) {
	fields := []*schemapb.FieldSchema{
		{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 102, Name: "geo", DataType: schemapb.DataType_Geometry},
		{FieldID: 103, Name: "txt", DataType: schemapb.DataType_Text},
	}
	schema := &schemapb.CollectionSchema{Name: "block_test", Fields: fields}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	// Geometry: == and IN should be rejected at parser level
	_, err = parser.ParseExpr(helper, `geo == "POINT(1 2)"`, nil)
	require.Error(t, err, "Geometry == should be rejected by parser")

	_, err = parser.ParseExpr(helper, `geo in ["POINT(1 2)", "POINT(3 4)"]`, nil)
	require.Error(t, err, "Geometry IN should be rejected by parser")

	// Text: any filter expression should be rejected at parser level
	_, err = parser.ParseExpr(helper, `txt == "hello"`, nil)
	require.Error(t, err, "Text == should be rejected by parser")

	_, err = parser.ParseExpr(helper, `txt in ["hello", "world"]`, nil)
	require.Error(t, err, "Text IN should be rejected by parser")

	_, err = parser.ParseExpr(helper, `txt != "hello"`, nil)
	require.Error(t, err, "Text != should be rejected by parser")
}

func TestRewritePreservesPartitionKeyPredicates(t *testing.T) {
	// Partition metadata and both operands must survive mandatory preparation.
	pt.Switches(t)(true, false)
	for _, tc := range []struct {
		dataType schemapb.DataType
		filters  []string
	}{
		{schemapb.DataType_Int64, []string{
			"pk == 10 AND pk == 20",
			"pk == 10 AND pk NOT IN [20,30]",
			"pk == 10 AND pk > 0",
			"pk == 10 OR pk > 10",
		}},
		{schemapb.DataType_VarChar, []string{
			`pk == "a" AND pk NOT IN ["b","c"]`,
			`pk == "b" AND pk > "a"`,
			`pk == "b" OR pk > "b"`,
		}},
	} {
		helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "pk", DataType: tc.dataType, IsPartitionKey: true},
		}})
		require.NoError(t, err)
		for _, filter := range tc.filters {
			t.Run(filter, func(t *testing.T) {
				input, err := parser.ParseExprTemplate(helper, filter, nil)
				require.NoError(t, err)
				want := input.GetBinaryExpr()
				require.NotNil(t, want)
				got, err := parser.ParseExpr(helper, filter, nil)
				require.NoError(t, err)
				expr := got.GetBinaryExpr()
				require.NotNil(t, expr, "got %v", got)
				require.Equal(t, want.GetOp(), expr.GetOp())
				pt.WalkLogical(got, func(node *planpb.Expr) {
					col := node.GetUnaryRangeExpr().GetColumnInfo()
					if col == nil {
						col = node.GetTermExpr().GetColumnInfo()
					}
					if col != nil {
						require.True(t, col.IsPartitionKey)
						require.Equal(t, int64(101), col.FieldId)
						require.Equal(t, tc.dataType, col.DataType)
					}
				})
				require.ElementsMatch(t, []string{want.GetLeft().String(), want.GetRight().String()},
					[]string{expr.GetLeft().String(), expr.GetRight().String()})
			})
		}
	}
}

func TestRewriteArrayContainsDisabledKeepsOriginalTree(t *testing.T) {
	pt.Switches(t)(true, false)
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 201, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}})
	require.NoError(t, err)
	observed := observeParserAttempt(t)
	result, err := parser.ParseExpr(helper, "array_contains(items, 1) or array_contains(items, 2)", nil)
	require.NoError(t, err)
	require.Zero(t, observed.attempts)
	require.NotNil(t, result.GetBinaryExpr())
	require.Equal(t, planpb.BinaryExpr_LogicalOr, result.GetBinaryExpr().Op)
	for i, child := range []*planpb.Expr{result.GetBinaryExpr().Left, result.GetBinaryExpr().Right} {
		c := child.GetJsonContainsExpr()
		require.NotNil(t, c)
		require.Equal(t, int64(201), c.GetColumnInfo().GetFieldId())
		require.Equal(t, planpb.JSONContainsExpr_Contains, c.Op)
		require.Len(t, c.Elements, 1)
		require.Equal(t, int64(i+1), c.Elements[0].GetInt64Val())
	}
}

func TestParseExpr_RejectsNaN(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "nan_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "FloatField", DataType: schemapb.DataType_Float},
			{FieldID: 102, Name: "DoubleField", DataType: schemapb.DataType_Double},
			{FieldID: 103, Name: "JSONField", DataType: schemapb.DataType_JSON},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	nanTpl := map[string]*schemapb.TemplateValue{
		"nan": {
			Val: &schemapb.TemplateValue_FloatVal{FloatVal: math.NaN()},
		},
		"list_with_nan": {
			Val: &schemapb.TemplateValue_ArrayVal{
				ArrayVal: &schemapb.TemplateArrayValue{
					Data: &schemapb.TemplateArrayValue_DoubleData{
						DoubleData: &schemapb.DoubleArray{Data: []float64{1.0, math.NaN()}},
					},
				},
			},
		},
		"nested_list_with_nan": {
			Val: &schemapb.TemplateValue_ArrayVal{
				ArrayVal: &schemapb.TemplateArrayValue{
					Data: &schemapb.TemplateArrayValue_ArrayData{
						ArrayData: &schemapb.TemplateArrayValueArray{
							Data: []*schemapb.TemplateArrayValue{
								{
									Data: &schemapb.TemplateArrayValue_DoubleData{
										DoubleData: &schemapb.DoubleArray{Data: []float64{math.NaN()}},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	rejected := []struct {
		name string
		expr string
		tpl  map[string]*schemapb.TemplateValue
	}{
		{"template scalar equal", `FloatField == {nan}`, nanTpl},
		{"template scalar in list", `FloatField in {list_with_nan}`, nanTpl},
		{"template nested array", `JSONField["a"] == {nested_list_with_nan}`, nanTpl},
		{"template under false AND", `false && FloatField == {nan}`, nanTpl},
		{"constant fold Inf - Inf", `FloatField == 1e308 * 10 - 1e308 * 10`, nil},
		{"constant fold 0 * Inf", `FloatField < 0 * (1e308 * 10)`, nil},
		{"constant fold Inf / Inf", `FloatField == (1e308 * 10) / (1e308 * 10)`, nil},
		{"constant fold Inf + (-Inf)", `FloatField == (1e308 * 10) + (-1e308 * 10)`, nil},
		{"constant fold IN list NaN", `FloatField in [1.0, 1e308 * 10 - 1e308 * 10]`, nil},
		{"constant fold JSON path NaN", `JSONField["n"] == 1e308 * 10 - 1e308 * 10`, nil},
		{"constant fold power NaN", `FloatField == (-1.0) ** 0.5`, nil},
		{"constant fold power NaN predicate", `(-1.0) ** 0.5 != 1.0`, nil},
		{"constant fold random_sample NaN", `random_sample((-1.0) ** 0.5)`, nil},
	}

	pt.Switches(t)(false, true)
	observed := observeParserAttempt(t)
	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parser.ParseExpr(helper, tc.expr, tc.tpl)
			require.Error(t, err)
			require.True(t, errors.Is(err, merr.ErrQueryPlan), "expected ErrQueryPlan, got %v", err)
			require.ErrorContains(t, err, "cannot use NaN in filter expression")
			require.Zero(t, observed.attempts)
		})
	}

	t.Run("positive and negative Inf remain allowed", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `DoubleField < 1e308 * 10 && DoubleField > -1e308 * 10`, nil)
		require.NoError(t, err)
		require.NotNil(t, expr)
	})
}

func arrayFloat32Schema(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{
		Name: "array_float32_rewrite",
		Fields: []*schemapb.FieldSchema{{
			FieldID: 201, Name: "ArrayFloat32", DataType: schemapb.DataType_Array,
			ElementType: schemapb.DataType_Float, Nullable: true,
		}},
	})
	require.NoError(t, err)
	return helper
}

func parseArrayFloat32Plan(t *testing.T, helper *typeutil.SchemaHelper, filter string, optimize bool) *planpb.Expr {
	t.Helper()
	pt.Switches(t)(false, optimize)
	expr, err := parser.ParseExpr(helper, filter, nil)
	require.NoError(t, err)
	return expr
}

func TestRewriteArrayFloat32IndexMergesMembership(t *testing.T) {
	helper := arrayFloat32Schema(t)
	singleton := parseArrayFloat32Plan(t, helper, "ArrayFloat32[0] in [1.5]", true).GetUnaryRangeExpr()
	require.NotNil(t, singleton)
	require.Equal(t, planpb.OpType_Equal, singleton.GetOp())
	require.Equal(t, 1.5, singleton.GetValue().GetFloatVal())

	for _, tc := range []struct {
		filter string
		values []float64
	}{
		{"ArrayFloat32[0] == 1.5 OR ArrayFloat32[0] == 2.5", []float64{1.5, 2.5}},
		{"ArrayFloat32[0] in [1.5, 2.5] OR ArrayFloat32[0] == 3.5", []float64{1.5, 2.5, 3.5}},
	} {
		t.Run(tc.filter, func(t *testing.T) {
			expr := parseArrayFloat32Plan(t, helper, tc.filter, true)
			term := expr.GetTermExpr()
			require.NotNil(t, term)
			require.Equal(t, int64(201), term.ColumnInfo.FieldId)
			require.Equal(t, schemapb.DataType_Array, term.ColumnInfo.DataType)
			require.Equal(t, schemapb.DataType_Float, term.ColumnInfo.ElementType)
			require.Equal(t, []string{"0"}, term.ColumnInfo.NestedPath)
			require.True(t, term.ColumnInfo.Nullable)
			require.False(t, term.ColumnInfo.IsElementLevel)
			var values []float64
			for _, value := range term.Values {
				require.IsType(t, &planpb.GenericValue_FloatVal{}, value.Val)
				values = append(values, value.GetFloatVal())
			}
			require.ElementsMatch(t, tc.values, values)
		})
	}
}

func TestRewriteArrayFloat32KeepsWholeArrayNormalization(t *testing.T) {
	helper := arrayFloat32Schema(t)
	for _, optimize := range []bool{false, true} {
		expr := parseArrayFloat32Plan(t, helper, "ArrayFloat32 in [[1.5], [2.5]]", optimize)
		binary := expr.GetBinaryExpr()
		require.NotNil(t, binary)
		require.Equal(t, planpb.BinaryExpr_LogicalOr, binary.GetOp())
		for _, child := range []*planpb.Expr{binary.GetLeft(), binary.GetRight()} {
			comparison := child.GetUnaryRangeExpr()
			require.NotNil(t, comparison)
			require.Equal(t, planpb.OpType_Equal, comparison.GetOp())
			require.NotNil(t, comparison.GetValue().GetArrayVal())
			require.Empty(t, comparison.GetColumnInfo().GetNestedPath())
		}
	}
}
