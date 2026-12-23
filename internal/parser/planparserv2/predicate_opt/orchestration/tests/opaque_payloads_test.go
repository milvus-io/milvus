package tests

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/roaringfilter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// These are structural retention fixtures, including deliberately uninterpreted
// enum/blob/calendar boundaries. Acceptance here does not certify native validity.
func opaquePayloadFixtures() map[string]*planpb.Expr {
	col := &planpb.ColumnInfo{FieldId: 321, DataType: schemapb.DataType_JSON, NestedPath: []string{"items", "0", "字"}, Nullable: true}
	array := func(values []*planpb.GenericValue, same bool, typ schemapb.DataType) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{Array: values, SameType: same, ElementType: typ}}}
	}
	values := []*planpb.GenericValue{
		{Val: &planpb.GenericValue_BoolVal{BoolVal: true}},
		{Val: &planpb.GenericValue_BoolVal{BoolVal: false}},
		testutil.Integer(math.MinInt64), testutil.Integer(math.MaxInt64), testutil.Integer(1<<53 + 1),
		{Val: &planpb.GenericValue_StringVal{StringVal: "字\x00é"}},
		{Val: &planpb.GenericValue_StringVal{StringVal: ""}},
		{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{0, 255, 1}}},
		{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{}}},
	}
	for _, bits := range []uint64{0, 1 << 63, 0x7ff8000000000042, 0xfff8000000000123} {
		values = append(values, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.Float64frombits(bits)}})
	}
	values = append(values, array([]*planpb.GenericValue{testutil.Integer(-7), testutil.Integer(19)}, true, schemapb.DataType_Int64), array(nil, true, schemapb.DataType_VarChar))
	recursive := array([]*planpb.GenericValue{array(values, false, schemapb.DataType_None)}, true, schemapb.DataType_Array)
	fixtures := map[string]*planpb.Expr{
		"recursive_json": {Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: &planpb.JSONContainsExpr{ColumnInfo: col, Elements: []*planpb.GenericValue{recursive}, Op: planpb.JSONContainsExpr_ContainsAny, ElementsSameType: true, TemplateVariableName: "bound"}}},
		"exists":         {Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: col}}},
	}
	child := fixtures["recursive_json"]
	for _, op := range []planpb.JSONContainsExpr_JSONOp{planpb.JSONContainsExpr_Contains, planpb.JSONContainsExpr_ContainsAll, -1, 2147483647} {
		fixtures[fmt.Sprintf("json_op_%d", op)] = &planpb.Expr{Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: &planpb.JSONContainsExpr{ColumnInfo: col, Elements: values, Op: op}}}
	}
	for _, op := range []planpb.GISFunctionFilterExpr_GISOp{planpb.GISFunctionFilterExpr_STIsValid, planpb.GISFunctionFilterExpr_DWithin, -1, 2147483647} {
		fixtures[fmt.Sprintf("gis_%d", op)] = &planpb.Expr{Expr: &planpb.Expr_GisfunctionFilterExpr{GisfunctionFilterExpr: &planpb.GISFunctionFilterExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 322, DataType: schemapb.DataType_Geometry, Nullable: true}, Op: op, WktString: "POINT (1 2)", Distance: 12.5}}}
	}
	for _, interval := range []*planpb.Interval{nil, {}, {Years: -1, Months: 2, Days: -3, Hours: 4, Minutes: -5, Seconds: 6}, {Years: math.MinInt64, Seconds: math.MaxInt64}} {
		name := fmt.Sprintf("interval_%d", len(fixtures))
		fixtures[name] = &planpb.Expr{Expr: &planpb.Expr_TimestamptzArithCompareExpr{TimestamptzArithCompareExpr: &planpb.TimestamptzArithCompareExpr{TimestamptzColumn: &planpb.ColumnInfo{FieldId: 323, DataType: schemapb.DataType_Timestamptz, Nullable: true}, ArithOp: planpb.ArithOpType_Sub, Interval: interval, CompareOp: planpb.OpType_GreaterEqual, CompareValue: testutil.Integer(-123456789)}}}
	}
	for _, mode := range []planpb.MatchType{planpb.MatchType_MatchAll, planpb.MatchType_MatchAny, planpb.MatchType_MatchLeast, planpb.MatchType_MatchMost, planpb.MatchType_MatchExact} {
		fixtures[fmt.Sprintf("match_%d", mode)] = &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{StructName: "items", Predicate: child, MatchType: mode, Count: 7}}}
	}
	for i, predicate := range []*planpb.Expr{nil, child} {
		fixtures[fmt.Sprintf("sample_%d", i)] = &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.125, Predicate: predicate}}}
	}
	for i, blob := range [][]byte{nil, {}, {0, 255, 1, 128}} {
		fixtures[fmt.Sprintf("bloom_%d", i)] = &planpb.Expr{Expr: &planpb.Expr_BloomFilterExpr{BloomFilterExpr: &planpb.BloomFilterExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 324, DataType: schemapb.DataType_Int64, IsPrimaryKey: true, IsAutoID: true}, FilterBlob: blob}}}
		fixtures[fmt.Sprintf("roaring_%d", i)] = &planpb.Expr{Expr: &planpb.Expr_RoaringFilterExpr{RoaringFilterExpr: &planpb.RoaringFilterExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 325, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int16, IsElementLevel: true, NestedPath: []string{"member"}}, BitmapBlob: blob}}}
	}
	return fixtures
}

// Optimize must retain the exact borrowed opaque subtree and still reduce its
// scalar sibling. Wire snapshots distinguish NaN payloads and negative zero,
// which proto.Equal alone would not distinguish.
func TestOptimizeOpaquePayloadBoundaries(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64}}})
	require.NoError(t, err)
	lower := func(n int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, Op: planpb.OpType_GreaterThan, Value: testutil.Integer(n)}}}
	}
	and := func(a, b *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: a, Right: b}}}
	}
	for name, fixture := range opaquePayloadFixtures() {
		t.Run(name, func(t *testing.T) {
			for _, composed := range []bool{false, true} {
				t.Run(fmt.Sprintf("composed_%t", composed), func(t *testing.T) {
					opaque := proto.Clone(fixture).(*planpb.Expr)
					source := opaque
					if composed {
						source = and(opaque, and(lower(7), lower(10)))
					}
					before, err := proto.Marshal(source)
					require.NoError(t, err)
					payloadBefore, err := proto.Marshal(opaque)
					require.NoError(t, err)
					validated := 0
					result, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { validated++; return nil })
					require.NoError(t, err)
					require.Equal(t, 1, validated)
					leaves := []*planpb.Expr{}
					var visit func(*planpb.Expr)
					visit = func(e *planpb.Expr) {
						if b := e.GetBinaryExpr(); b != nil {
							require.Equal(t, planpb.BinaryExpr_LogicalAnd, b.Op)
							visit(b.Left)
							visit(b.Right)
						} else {
							leaves = append(leaves, e)
						}
					}
					visit(result)
					wantLeaves := 1
					if composed {
						wantLeaves = 2
					}
					require.Len(t, leaves, wantLeaves)
					retained := 0
					for _, leaf := range leaves {
						if match := leaf.GetMatchExpr(); match != nil {
							require.True(t, proto.Equal(opaque, leaf))
							require.Same(t, opaque.GetMatchExpr().Predicate, match.Predicate)
							retained++
							continue
						}
						if leaf == opaque {
							retained++
							continue
						}
						bound := leaf.GetUnaryRangeExpr()
						require.NotNil(t, bound)
						require.Equal(t, planpb.OpType_GreaterThan, bound.Op)
						require.Equal(t, int64(100), bound.ColumnInfo.FieldId)
						require.Equal(t, int64(10), bound.Value.GetInt64Val())
					}
					require.Equal(t, 1, retained)
					payloadAfter, err := proto.Marshal(opaque)
					require.NoError(t, err)
					require.Equal(t, payloadBefore, payloadAfter)
					after, err := proto.Marshal(source)
					require.NoError(t, err)
					require.Equal(t, before, after)
				})
			}
		})
	}
}

// Decisive Boolean cleanup omits every opaque variant except random sampling.
func TestOptimizeOpaqueOmissionPolicy(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{})
	require.NoError(t, err)
	no := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}}}}
	fixtures := opaquePayloadFixtures()
	fixtures["unknown_call"] = &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "unknown_predicate"}}}
	for name, fixture := range fixtures {
		t.Run(name, func(t *testing.T) {
			source := testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, no, fixture)
			before, err := proto.Marshal(source)
			require.NoError(t, err)
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			if fixture.GetRandomSampleExpr() != nil {
				require.NotNil(t, candidate.GetBinaryExpr())
				require.Same(t, fixture, candidate.GetBinaryExpr().Right)
			} else {
				require.True(t, proto.Equal(no, candidate), "%s", candidate)
			}
			after, err := proto.Marshal(source)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestOptimizeContradictionRemovesMembership(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "x", DataType: schemapb.DataType_Int64}}})
	require.NoError(t, err)
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}
	blob, err := roaringfilter.Build([]int64{1, 2, 3})
	require.NoError(t, err)
	membership := &planpb.Expr{Expr: &planpb.Expr_RoaringFilterExpr{RoaringFilterExpr: &planpb.RoaringFilterExpr{ColumnInfo: column, BitmapBlob: blob}}}
	bound := func(op planpb.OpType, value int64) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: op, Value: testutil.Integer(value)}}}
	}
	source := testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd,
		testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, bound(planpb.OpType_GreaterThan, 10), bound(planpb.OpType_LessThan, 0)), membership)
	before := proto.Clone(source)
	want := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}}}}
	validated := 0
	got, err := orchestration.Optimize(source, helper, func(candidate *planpb.Expr) error {
		validated++
		require.True(t, proto.Equal(want, candidate), "got %v", candidate)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, validated)
	require.True(t, proto.Equal(want, got), "got %v", got)
	require.Less(t, proto.Size(got), proto.Size(before))
	require.True(t, proto.Equal(before, source))
}
