package tests

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/tests/touchstone"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestTouchstoneBuiltinSemanticParity(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	serving, native := &params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr
	for _, setting := range []*paramtable.ParamItem{serving, native} {
		old := setting.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(setting.Key, old)) })
	}
	for _, nullable := range []bool{false, true} {
		for _, nativeEnabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("nullable=%t/native=%t", nullable, nativeEnabled), func(t *testing.T) {
				require.NoError(t, params.Save(native.Key, fmt.Sprint(nativeEnabled)))
				require.NoError(t, params.Save(serving.Key, "false"))
				schema := touchstone.Schema("touchstone", nullable)
				helper, err := typeutil.CreateSchemaHelper(schema)
				require.NoError(t, err)
				source, err := planparserv2.ParseExpr(helper, touchstone.Query, nil)
				require.NoError(t, err)
				sourceBefore, schemaBefore := proto.Clone(source), proto.Clone(schema)
				validations := 0
				candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error {
					validations++
					return nil
				})
				require.NoError(t, err)
				require.Equal(t, 1, validations)
				require.NotNil(t, candidate)
				require.False(t, proto.Equal(source, candidate), "the touchstone must actually be rewritten")
				require.NoError(t, params.Save(serving.Key, "true"))
				served, err := planparserv2.ParseExpr(helper, touchstone.Query, nil)
				require.NoError(t, err)
				require.True(t, proto.Equal(candidate, served))
				require.True(t, proto.Equal(sourceBefore, source))
				require.True(t, proto.Equal(schemaBefore, schema))
				cases, err := touchstone.Cases(nullable)
				require.NoError(t, err)
				for _, c := range cases {
					want, ok := map[string]int{"UNKNOWN": -1, "FALSE": 0, "TRUE": 1}[c.Expected]
					require.True(t, ok, c.Name)
					for name, plan := range map[string]*planpb.Expr{"source": source, "candidate": candidate, "serving": served} {
						require.Equal(t, want, touchstoneTruth(t, plan, c.Row), "%s/%s", name, c.Name)
					}
				}
			})
		}
	}
}

// Asserts the parsed touchstone's tag exclusions merge into one negated native ContainsAny.
func TestTouchstoneStructuralReduction(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	serving, native := &params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr
	for _, setting := range []*paramtable.ParamItem{serving, native} {
		old := setting.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(setting.Key, old)) })
	}
	require.NoError(t, params.Save(native.Key, "false"))
	require.NoError(t, params.Save(serving.Key, "false"))
	schema := touchstone.Schema("touchstone", false)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	source, err := planparserv2.ParseExpr(helper, touchstone.Query, nil)
	require.NoError(t, err)
	candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	require.False(t, proto.Equal(source, candidate), "the touchstone must actually be reduced")
	tag := touchstoneTagContainment(t, candidate)
	require.Equal(t, planpb.JSONContainsExpr_ContainsAny, tag.GetOp())
	require.Equal(t, []int64{8791003, 8791004, 8791005, 8791006, 8791007, 8791008, 8791009}, int64Elements(tag.GetElements()))
}

// Returns the single negated tag_ids containment in the reduced plan.
func touchstoneTagContainment(t *testing.T, expr *planpb.Expr) *planpb.JSONContainsExpr {
	t.Helper()
	var found *planpb.JSONContainsExpr
	var visit func(*planpb.Expr, bool)
	visit = func(node *planpb.Expr, negated bool) {
		if node == nil {
			return
		}
		if contains := node.GetJsonContainsExpr(); contains != nil && contains.GetColumnInfo().GetFieldId() == 104 {
			require.True(t, negated, "tag containment must remain negated")
			require.Nil(t, found, "expected one merged tag containment")
			found = contains
			return
		}
		switch n := node.Expr.(type) {
		case *planpb.Expr_UnaryExpr:
			visit(n.UnaryExpr.GetChild(), n.UnaryExpr.GetOp() == planpb.UnaryExpr_Not)
		case *planpb.Expr_BinaryExpr:
			visit(n.BinaryExpr.GetLeft(), negated)
			visit(n.BinaryExpr.GetRight(), negated)
		}
	}
	visit(expr, false)
	require.NotNil(t, found, "expected a tag containment occurrence")
	return found
}

// Evaluate only the native forms used by the fixture, independently of the optimizer.
func touchstoneTruth(t *testing.T, expr *planpb.Expr, row touchstone.Row) int {
	t.Helper()
	switch node := expr.GetExpr().(type) {
	case *planpb.Expr_AlwaysTrueExpr:
		return 1
	case *planpb.Expr_UnaryExpr:
		require.Equal(t, planpb.UnaryExpr_Not, node.UnaryExpr.GetOp())
		v := touchstoneTruth(t, node.UnaryExpr.GetChild(), row)
		if v < 0 {
			return v
		}
		return 1 - v
	case *planpb.Expr_BinaryExpr:
		left, right := touchstoneTruth(t, node.BinaryExpr.GetLeft(), row), touchstoneTruth(t, node.BinaryExpr.GetRight(), row)
		switch node.BinaryExpr.GetOp() {
		case planpb.BinaryExpr_LogicalAnd:
			if left == 0 || right == 0 {
				return 0
			}
			if left < 0 || right < 0 {
				return -1
			}
			return 1
		case planpb.BinaryExpr_LogicalOr:
			if left == 1 || right == 1 {
				return 1
			}
			if left < 0 || right < 0 {
				return -1
			}
			return 0
		}
	case *planpb.Expr_TermExpr:
		var value *planpb.GenericValue
		switch node.TermExpr.GetColumnInfo().GetFieldId() {
		case 101:
			if row.Article != nil {
				value = &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: *row.Article}}
			}
		case 102:
			if row.Review != nil {
				value = &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: *row.Review}}
			}
		case 103:
			if row.Brand != nil {
				value = &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: *row.Brand}}
			}
		default:
			t.Fatalf("unsupported term column: %v", node.TermExpr.GetColumnInfo())
		}
		if value == nil {
			return -1
		}
		for _, candidate := range node.TermExpr.GetValues() {
			if proto.Equal(value, candidate) {
				return 1
			}
		}
		return 0
	case *planpb.Expr_UnaryRangeExpr:
		require.Equal(t, int64(101), node.UnaryRangeExpr.GetColumnInfo().GetFieldId())
		require.Equal(t, planpb.OpType_Equal, node.UnaryRangeExpr.GetOp())
		require.IsType(t, &planpb.GenericValue_StringVal{}, node.UnaryRangeExpr.GetValue().GetVal())
		if row.Article == nil {
			return -1
		}
		if *row.Article == node.UnaryRangeExpr.GetValue().GetStringVal() {
			return 1
		}
		return 0
	case *planpb.Expr_JsonContainsExpr:
		var values []int64
		switch node.JsonContainsExpr.GetColumnInfo().GetFieldId() {
		case 104:
			values = row.Tags
		case 105:
			values = row.Categories
		case 106:
			values = row.Malls
		default:
			t.Fatalf("unsupported array column: %v", node.JsonContainsExpr.GetColumnInfo())
		}
		if values == nil {
			return -1
		}
		require.Contains(t, []planpb.JSONContainsExpr_JSONOp{planpb.JSONContainsExpr_Contains, planpb.JSONContainsExpr_ContainsAny}, node.JsonContainsExpr.GetOp())
		for _, candidate := range node.JsonContainsExpr.GetElements() {
			require.IsType(t, &planpb.GenericValue_Int64Val{}, candidate.GetVal())
		}
		for _, value := range values {
			for _, candidate := range node.JsonContainsExpr.GetElements() {
				if value == candidate.GetInt64Val() {
					return 1
				}
			}
		}
		return 0
	}
	t.Fatalf("unsupported touchstone expression: %v", expr)
	return 0
}
