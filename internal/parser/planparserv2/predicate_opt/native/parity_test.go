package native

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPredicateNativeGrowingParity(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole)))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	params := paramtable.Get()
	serving, native := &params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr
	servingBefore, nativeBefore := serving.GetValue(), native.GetValue()
	require.NoError(t, params.Save(serving.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(serving.Key, servingBefore))
		require.NoError(t, params.Save(native.Key, nativeBefore))
	})
	schema := &schemapb.CollectionSchema{Name: "predicate_native", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "f", DataType: schemapb.DataType_Double, Nullable: true},
		{
			FieldID: 103, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
		},
		{FieldID: 104, Name: "small", DataType: schemapb.DataType_Float, Nullable: true},
		{FieldID: 105, Name: "doc", DataType: schemapb.DataType_JSON, Nullable: true},
		{
			FieldID: 106, Name: "reals", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Double, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
		},
		{
			FieldID: 107, Name: "floats", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
		},
		{FieldID: 108, Name: "small_nan", DataType: schemapb.DataType_Float, Nullable: true},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 801, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: collection, SegmentID: 801, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer segment.Release()
	long := func(values ...int64) *schemapb.ScalarField {
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
	}
	x := long(math.MinInt64, 0, 1, 2, 9007199254740992, 9007199254740993, math.MaxInt64, 0)
	x.ValidData = []bool{true, true, true, true, true, true, true, false}
	f := &schemapb.ScalarField{
		ValidData: []bool{true, true, true, true, true, true, true, false},
		Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{
			math.Inf(-1), -1, math.Copysign(0, -1), 0, 1, math.Inf(1), math.NaN(), 0,
		}}},
	}
	items := &schemapb.ScalarField{
		ValidData: []bool{true, true, true, true, true, true, false, true},
		Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: []*schemapb.ScalarField{
			long(1), long(), long(2), long(1, 2, 2), long(1), long(), long(), long(1),
		}}},
	}
	realArray := func(values ...float64) *schemapb.ScalarField {
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: values}}}
	}
	reals := &schemapb.ScalarField{
		ValidData: []bool{true, true, true, true, true, true, false, true},
		Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Double, Data: []*schemapb.ScalarField{
			realArray(1), realArray(), realArray(math.Copysign(0, -1)), realArray(1, 2, 2), realArray(math.Inf(1)), realArray(math.NaN()), realArray(), realArray(.5),
		}}},
	}
	floatArray := func(values ...float32) *schemapb.ScalarField {
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: values}}}
	}
	floats := &schemapb.ScalarField{
		ValidData: []bool{true, true, true, true, true, true, false, true},
		Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Float, Data: []*schemapb.ScalarField{
			floatArray(1), floatArray(), floatArray(2), floatArray(1, 2), floatArray(0), floatArray(), floatArray(), floatArray(3),
		}}},
	}
	ctx := context.Background()
	smallNaN := floatArray(-1, 0, 1, 1, 2, 3, float32(math.NaN()), 0)
	smallNaN.ValidData = []bool{true, true, true, true, true, true, true, false}
	_, err = segment.Insert(ctx, &segcore.InsertRequest{
		RowIDs: []int64{0, 1, 2, 3, 4, 5, 6, 7}, Timestamps: []uint64{1, 1, 1, 1, 1, 1, 1, 1},
		Record: &segcorepb.InsertRecord{NumRows: 8, FieldsData: []*schemapb.FieldData{
			{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: long(0, 1, 2, 3, 4, 5, 6, 7)}},
			{FieldId: 101, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: x}},
			{FieldId: 102, Type: schemapb.DataType_Double, Field: &schemapb.FieldData_Scalars{Scalars: f}},
			{FieldId: 103, Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: items}},
			{FieldId: 106, Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: reals}},
			{FieldId: 107, Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: floats}},
			{FieldId: 108, Type: schemapb.DataType_Float, Field: &schemapb.FieldData_Scalars{Scalars: smallNaN}},
			{FieldId: 104, Type: schemapb.DataType_Float, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, true, true, true, true, true, true, false},
				Data:      &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{-1, 0, 1, 1, 2, 3, 4, 0}}},
			}}},
			{FieldId: 105, Type: schemapb.DataType_JSON, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				ValidData: []bool{true, true, true, true, true, true, false, true},
				Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{
					[]byte(`{"a":1,"v":9007199254740993}`), []byte(`{"v":9007199254740992}`),
					[]byte(`{"a":null,"v":1.5}`), []byte(`{"a":[],"v":"v"}`),
					[]byte(`{"a":{},"v":true}`), []byte(`{"a":[1],"v":null}`),
					[]byte(`{}`), []byte(`{"b":1}`),
				}}},
			}}},
		}},
	})
	require.NoError(t, err)
	validate := func(predicate *planpb.Expr) error {
		plan, err := newNativePlan(collection, predicate)
		if err == nil {
			plan.Delete()
		}
		return err
	}
	// An exact 1 in the list would mask a mismatch between FLOAT and DOUBLE
	// membership. Empty arrays and the NULL parent pass neither polarity.
	for _, tc := range []struct {
		query string
		rows  []int64
	}{
		{`floats[0] in [1.00000001, 2]`, []int64{0, 2, 3}},
		{`floats[0] not in [1.00000001, 2]`, []int64{4, 7}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			candidate, err := builtin.Optimize(source, helper, validate)
			require.NoError(t, err)
			require.False(t, proto.Equal(source, candidate))
			require.True(t, proto.Equal(before, source))

			require.NoError(t, params.Save(serving.Key, "true"))
			t.Cleanup(func() { require.NoError(t, params.Save(serving.Key, "false")) })
			served, err := planparserv2.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(candidate, served))
			require.Equal(t, tc.rows, retrieveNative(t, collection, segment, source))
			require.Equal(t, tc.rows, retrieveNative(t, collection, segment, served))
		})
	}
	// Feed unprepared lists directly to the optimizer. Missing paths, nulls
	// and other JSON types must match neither polarity.
	for _, tc := range []struct {
		query string
		rows  []int64
	}{
		{`doc["v"] in ["v", "v"]`, []int64{3}},
		{`doc["v"] in [true, false, true]`, []int64{4}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			for _, negated := range []bool{false, true} {
				query := tc.query
				if negated {
					query = "not (" + query + ")"
				}
				source, err := planparserv2.ParseExprTemplate(helper, query, nil)
				require.NoError(t, err)
				candidate, err := builtin.Optimize(source, helper, validate)
				require.NoError(t, err)
				require.NotNil(t, candidate)
				require.False(t, proto.Equal(source, candidate))
				for _, plan := range []*planpb.Expr{source, candidate} {
					rows := retrieveNative(t, collection, segment, plan)
					if negated {
						require.Empty(t, rows, query)
					} else {
						require.Equal(t, tc.rows, rows, query)
					}
				}
			}
		})
	}
	// Expected offsets are computed from the inserted rows, independently of either optimizer.
	tests := []struct {
		name, text          string
		trueRows, falseRows []int64
	}{
		{"constant true", "true", []int64{0, 1, 2, 3, 4, 5, 6, 7}, nil},
		{"deferred false", "x == {candidate} and x == 2 and false and x == 3", nil, []int64{0, 1, 2, 3, 4, 5, 6, 7}},
		{"negated equality", "not (x == 1)", []int64{0, 1, 3, 4, 5, 6}, []int64{2}},
		{"bound negated equality", "not (x == {candidate})", []int64{0, 1, 3, 4, 5, 6}, []int64{2}},
		{"JSON singleton", `doc["a"] in [1]`, []int64{0}, nil},
		{"JSON singleton miss", `doc["a"] in [2]`, nil, []int64{0}},
		{"JSON precise integer", `doc["v"] in [9007199254740993]`, []int64{0}, []int64{1, 2}},
		{"JSON precise equality", `doc["v"] == 9007199254740993`, []int64{0}, []int64{1, 2}},
		{"JSON numeric buckets", `doc["v"] in [9007199254740993, 1.5]`, []int64{0, 2}, []int64{1}},
		{"repeated JSON integers", `doc["v"] in [9007199254740993, 1, 9007199254740993]`, []int64{0}, []int64{1, 2}},
		{"repeated JSON buckets", `doc["v"] in [9007199254740993, "v", 1, "a", 9007199254740993, "v"]`, []int64{0, 3}, nil},
		{"JSON scalar buckets", `doc["v"] in [true, 9007199254740993, 1.5, "v"]`, []int64{0, 2, 3, 4}, nil},
		{"JSON string", `doc["v"] in ["v"]`, []int64{3}, nil},
		{"JSON bool", `doc["v"] in [true]`, []int64{4}, nil},
		{"negated JSON equality", `not (doc["a"] == 1)`, nil, []int64{0}},
		{"negated JSON nonmatch", `not (doc["a"] == 2)`, []int64{0}, nil},
		{"negated subscript equality", "not (items[0] == 1)", []int64{2}, []int64{0, 3, 4, 7}},
		{"factoring or", "(x > 1 and pk == 3) or (x > 1 and pk == 4)", []int64{3, 4}, []int64{0, 1, 2, 5, 6, 7}},
		{"factoring and", "(x > 1 or pk == 1) and (x > 1 or pk == 2)", []int64{3, 4, 5, 6}, []int64{0, 1, 2}},
		{"factoring absorption", "x > 1 or (x > 1 and pk == 3)", []int64{3, 4, 5, 6}, []int64{0, 1, 2}},
		{"columns less", "x < pk", []int64{0, 1, 2, 3}, []int64{4, 5, 6}},
		{"columns reversed", "pk < x", []int64{4, 5, 6}, []int64{0, 1, 2, 3}},
		{"closed range", "0 <= x <= 2", []int64{1, 2, 3}, []int64{0, 4, 5, 6}},
		{"open range", "0 < x < 2", []int64{2}, []int64{0, 1, 3, 4, 5, 6}},
		{"left closed range", "0 <= x < 2", []int64{1, 2}, []int64{0, 3, 4, 5, 6}},
		{"right closed range", "0 < x <= 2", []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"integer subtraction", "pk - 1 > 2", []int64{4, 5, 6, 7}, []int64{0, 1, 2, 3}},
		{"floating addition", "f + 1 > 1.0", []int64{4, 5}, []int64{0, 1, 2, 3, 6}},
		{"in_predicate", "x in [1] and x in [1, 2]", []int64{2}, []int64{0, 1, 3, 4, 5, 6}},
		{"repeated numeric membership", "x in [3, 1, 3]", []int64{2}, []int64{0, 1, 3, 4, 5, 6}},
		{"repeated float membership", "small in [3, 1, 3]", []int64{2, 3, 5}, []int64{0, 1, 4, 6}},
		{"repeated PK membership", "pk in [3, 1, 3]", []int64{1, 3}, []int64{0, 2, 4, 5, 6, 7}},
		{"nullable guard", "x is null or x > 1", []int64{3, 4, 5, 6, 7}, []int64{0, 1, 2}},
		{"nullable array", "array_contains_any(items, [1, 2]) and x > 1", []int64{3, 4}, []int64{0, 1, 2, 5}},
		{"nullable contains all", "array_contains_all(items, [1, 2]) and x > 1", []int64{3}, []int64{0, 1, 2, 4, 5, 7}},
		{"contains scalar", "array_contains(items, 1)", []int64{0, 3, 4, 7}, []int64{1, 2, 5}},
		{"contains duplicates", "array_contains_all(items, [1, 2, 2])", []int64{3}, []int64{0, 1, 2, 4, 5, 7}},
		{"contains empty any", "array_contains_any(items, [])", nil, []int64{0, 1, 2, 3, 4, 5, 7}},
		{"contains empty all", "array_contains_all(items, [])", []int64{0, 1, 2, 3, 4, 5, 7}, nil},
		{"contains mixed floating conversion", "array_contains_any(reals, [1, 0.5])", []int64{0, 3, 7}, []int64{1, 2, 4, 5}},
		{"contains floating zero", "array_contains(reals, 0.0)", []int64{2}, []int64{0, 1, 3, 4, 5, 7}},
		{"contains floating duplicates", "array_contains_all(reals, [1.0, 2.0, 2.0])", []int64{3}, []int64{0, 1, 2, 4, 5, 7}},
		{"contains bound scalar", "array_contains(items, {candidate})", []int64{0, 3, 4, 7}, []int64{1, 2, 5}},
		{"positive or groups any", "array_contains(items, 1) or array_contains(items, 2)", []int64{0, 2, 3, 4, 7}, []int64{1, 5}},
		{"positive or absorbs any", "array_contains(items, 1) or array_contains_any(items, [2, 3])", []int64{0, 2, 3, 4, 7}, []int64{1, 5}},
		{"positive and groups all", "array_contains(items, 1) and array_contains(items, 2)", []int64{3}, []int64{0, 1, 2, 4, 5, 7}},
		{"positive and absorbs all", "array_contains(items, 1) and array_contains_all(items, [2])", []int64{3}, []int64{0, 1, 2, 4, 5, 7}},
		{"indexed array stronger bound", "items[0] > 0 and items[0] > 1", []int64{2}, []int64{0, 3, 4, 7}},
		{"indexed array membership", "items[0] == 1 or items[0] == 3", []int64{0, 3, 4, 7}, []int64{2}},
		{"repeated array subscript", "items[0] in [3, 1, 3]", []int64{0, 3, 4, 7}, []int64{2}},
		{"indexed array contradiction", "items[0] > 2 and items[0] < 1", nil, []int64{0, 2, 3, 4, 7}},
		{"indexed array different indexes", "items[0] == 1 and items[1] == 2", []int64{3}, []int64{2}},
		{"indexed array compact union", "(4 <= items[0] <= 6) or (0 <= items[0] <= 3) or (8 <= items[0] <= 9)", []int64{0, 2, 3, 4, 7}, nil},
		{"large integers", "x > 9007199254740992 and x != 9223372036854775807", []int64{5}, []int64{0, 1, 2, 3, 4, 6}},
		{"float excluded middle", "f > 0.0 or f <= 0.0", []int64{0, 1, 2, 3, 4, 5}, []int64{6}},
		{"float zero", "f >= 0.0 and f <= 0.0", []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"float redundant bounds", "f > -1.0 and f > 0.0", []int64{4, 5}, []int64{0, 1, 2, 3, 6}},
	}
	for _, nativeEnabled := range []bool{false, true} {
		require.NoError(t, params.Save(native.Key, fmt.Sprint(nativeEnabled)))
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s/native=%t", test.name, nativeEnabled), func(t *testing.T) {
				bindings := map[string]*schemapb.TemplateValue{"candidate": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 1}}}
				source, err := planparserv2.ParseExpr(helper, test.text, bindings)
				require.NoError(t, err)
				before := proto.Clone(source)
				plans := map[string]*planpb.Expr{"original": source}
				validated := 0
				candidate, err := builtin.Optimize(source, helper, func(e *planpb.Expr) error {
					validated++
					return validate(e)
				})
				require.NoError(t, err)
				require.NotNil(t, candidate)
				require.Equal(t, 1, validated)
				if !nativeEnabled && test.name == "float redundant bounds" {
					require.False(t, proto.Equal(source, candidate))
				}
				plans["built-in"] = candidate
				oldServing := serving.SwapTempValue("true")
				t.Cleanup(func() { serving.SwapTempValue(oldServing) })
				served, err := planparserv2.ParseExpr(helper, test.text, bindings)
				require.NoError(t, err)
				require.True(t, proto.Equal(candidate, served))
				plans["parser serving"] = served
				require.True(t, proto.Equal(before, source))
				for name, plan := range plans {
					require.Equal(t, test.trueRows, retrieveNative(t, collection, segment, plan), "%s true", name)
					// NULL rows must match neither the predicate nor its negation.
					negated := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: plan}}}
					require.Equal(t, test.falseRows, retrieveNative(t, collection, segment, negated), "%s false", name)
				}
			})
		}
	}
	// Rows 1 and 5 are empty, row 6 is NULL, and rows 0, 4 and 7 are [1].
	// Exercise the served plan even when a nonempty array forces fallback.
	t.Run("whole array empties", func(t *testing.T) {
		bindings := map[string]*schemapb.TemplateValue{
			"sdk": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{}}},
			"json": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{
				Data: &schemapb.TemplateArrayValue_JsonData{JsonData: &schemapb.JSONArray{}},
			}}},
		}
		for _, enabled := range []bool{false, true} {
			old := serving.SwapTempValue(fmt.Sprint(enabled))
			t.Cleanup(func() { serving.SwapTempValue(old) })
			for _, tc := range []struct {
				query string
				rows  []int64
			}{
				{"items == []", []int64{1, 5}},
				{"items != []", []int64{0, 2, 3, 4, 7}},
				{"items == {sdk}", []int64{1, 5}},
				{"items != {sdk}", []int64{0, 2, 3, 4, 7}},
				{"items == {json}", []int64{1, 5}},
				{"items != {json}", []int64{0, 2, 3, 4, 7}},
				{"items in [[], [1]]", []int64{0, 1, 4, 5, 7}},
				{"items not in [[], [1]]", []int64{2, 3}},
			} {
				plan, err := planparserv2.ParseExpr(helper, tc.query, bindings)
				require.NoError(t, err, tc.query)
				require.Equal(t, tc.rows, retrieveNative(t, collection, segment, plan), "%s enabled=%t", tc.query, enabled)
			}
		}
	})
	// A wrong-kind branch is UNKNOWN, not false. For the mixed disjunction
	// only the scalar and array hits are true; its negation matches no rows.
	t.Run("mixed JSON membership", func(t *testing.T) {
		for _, enabled := range []bool{false, true} {
			old := serving.SwapTempValue(fmt.Sprint(enabled))
			t.Cleanup(func() { serving.SwapTempValue(old) })
			for _, query := range []string{
				`doc["a"] in [1, "v", [1]]`,
				`doc["a"] == 1 or doc["a"] == "v" or doc["a"] == [1]`,
			} {
				plan, err := planparserv2.ParseExpr(helper, query, nil)
				require.NoError(t, err)
				require.Equal(t, []int64{0, 5}, retrieveNative(t, collection, segment, plan), query)
				negated, err := planparserv2.ParseExpr(helper, "not ("+query+")", nil)
				require.NoError(t, err)
				require.Empty(t, retrieveNative(t, collection, segment, negated), query)
			}
		}
	})
	// Array-valued JSON comparisons refuse typed import. Both serving modes
	// must execute the original NOT: only rows 3 and 5 hold arrays.
	t.Run("negated JSON array fallback", func(t *testing.T) {
		old := serving.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(serving.Key, old)) })
		for _, enabled := range []bool{false, true} {
			require.NoError(t, params.Save(serving.Key, fmt.Sprint(enabled)))
			plan, err := planparserv2.ParseExpr(helper, `not (doc["a"] == [1])`, nil)
			require.NoError(t, err)
			require.Equal(t, planpb.OpType_Equal, plan.GetUnaryExpr().GetChild().GetUnaryRangeExpr().GetOp())
			require.Equal(t, []int64{3}, retrieveNative(t, collection, segment, plan))
			require.Equal(t, []int64{5}, retrieveNative(t, collection, segment, plan.GetUnaryExpr().GetChild()))
		}
	})
	// Isolate typed rewrites from legacy rewriting.
	require.NoError(t, params.Save(native.Key, "false"))
	require.NoError(t, params.Save(serving.Key, "false"))
	// Row 6 is NaN for small_nan and f, but 4 for small. Row 7 is NULL.
	for _, tc := range []struct {
		field               string
		trueRows, falseRows []int64
	}{
		{"small", []int64{2, 3, 4}, []int64{0, 1, 5, 6}},
		{"small_nan", []int64{2, 3, 4}, []int64{0, 1, 5, 6}},
		{"f", []int64{4}, []int64{0, 1, 2, 3, 5, 6}},
	} {
		t.Run("finite grouping/"+tc.field, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, tc.field+" == 1.0 OR "+tc.field+" == 2.0", nil)
			require.NoError(t, err)
			require.Equal(t, planpb.BinaryExpr_LogicalOr, source.GetBinaryExpr().GetOp())
			want, err := planparserv2.ParseExpr(helper, tc.field+" in [1.0, 2.0]", nil)
			require.NoError(t, err)
			require.NotNil(t, want.GetTermExpr())

			// NaN literals are invalid parser inputs. Construct the extra equality
			// directly so native execution also checks the synthetic mixed OR.
			nan := proto.Clone(source.GetBinaryExpr().GetLeft()).(*planpb.Expr)
			nan.GetUnaryRangeExpr().Value = &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.NaN()}}
			mixed := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
				Op: planpb.BinaryExpr_LogicalOr, Left: source, Right: nan,
			}}}
			for name, input := range map[string]*planpb.Expr{"finite": source, "mixed": mixed} {
				t.Run(name, func(t *testing.T) {
					before := proto.Clone(input)
					candidate, err := builtin.Optimize(input, helper, validate)
					require.NoError(t, err)
					require.True(t, proto.Equal(before, input))
					require.True(t, proto.Equal(want, candidate), "want finite IN, got %v", candidate)
					for _, plan := range []*planpb.Expr{input, candidate} {
						require.Equal(t, tc.trueRows, retrieveNative(t, collection, segment, plan))
						negated := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: plan}}}
						require.Equal(t, tc.falseRows, retrieveNative(t, collection, segment, negated))
					}
				})
			}
		})
	}
	for _, tc := range []struct {
		name, query         string
		trueRows, falseRows []int64
	}{
		{"native float32 narrowing", `small == 1.00000001`, []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"FLOAT duplicate IN", `small in [1.0, 1.00000001]`, []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"FLOAT duplicate NOT IN", `small not in [1.0, 1.00000001]`, []int64{0, 1, 4, 5, 6}, []int64{2, 3}},
		{"indexed FLOAT duplicate IN", `floats[0] in [1.0, 1.00000001]`, []int64{0, 3}, []int64{2, 4, 7}},
		{"indexed FLOAT duplicate NOT IN", `floats[0] not in [1.0, 1.00000001]`, []int64{2, 4, 7}, []int64{0, 3}},
		{"open FLOAT chain", `1.0 < small < 1.00000001`, nil, []int64{0, 1, 2, 3, 4, 5, 6}},
		{"lower-inclusive FLOAT chain", `1.0 <= small < 1.00000001`, nil, []int64{0, 1, 2, 3, 4, 5, 6}},
		{"upper-inclusive FLOAT chain", `1.0 < small <= 1.00000001`, nil, []int64{0, 1, 2, 3, 4, 5, 6}},
		{"closed FLOAT chain", `1.0 <= small <= 1.00000001`, []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"reverse FLOAT chain", `1.00000001 > small > 0.99999999`, nil, []int64{0, 1, 2, 3, 4, 5, 6}},
		{"open DOUBLE chain", `0.99999999 < f < 1.00000001`, []int64{4}, []int64{0, 1, 2, 3, 5, 6}},
		// Segcore rounds both ARRAY<FLOAT> endpoints to float32 before comparing.
		{"indexed FLOAT open chain", `0.99999999 < floats[0] < 1.00000001`, nil, []int64{0, 2, 3, 4, 7}},
		{"indexed FLOAT closed chain", `1.00000001 <= floats[0] <= 1.99999999`, []int64{0, 2, 3}, []int64{4, 7}},
		{"indexed FLOAT lower-inclusive chain", `1.00000001 <= floats[0] < 2.00000001`, []int64{0, 3}, []int64{2, 4, 7}},
		{"indexed FLOAT upper-inclusive chain", `0.99999999 < floats[0] <= 1.99999999`, []int64{2}, []int64{0, 3, 4, 7}},
		{"strict float32 bounds", `small > 1.0 && small < 1.00000001`, nil, []int64{0, 1, 2, 3, 4, 5, 6}},
		{"inclusive float32 bounds", `small >= 1.0 && small <= 1.00000001`, []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"float32 IN and equality", `small in [1.0, 2.0] && small == 1.00000001`, []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"float32 IN intersection", `small in [1.0, 2.0] && small in [1.00000001, 3.0]`, []int64{2, 3}, []int64{0, 1, 4, 5, 6}},
		{"float32 IN and strict range", `small in [1.0, 2.0] && small > 1.00000001`, []int64{4}, []int64{0, 1, 2, 3, 5, 6}},
		{"factored exists residual", `(x > 1 and exists doc["a"]) or (x > 1 and exists doc["b"])`, []int64{5}, []int64{0, 1, 2, 3, 4, 6}},
		{"float32 IN and inclusive range", `small in [1.0, 2.0] && small >= 1.00000001`, []int64{2, 3, 4}, []int64{0, 1, 5, 6}},
		{"indexed FLOAT equality", `floats[0] == 1.00000001`, []int64{0, 3}, []int64{2, 4, 7}},
		{"indexed FLOAT exclusion", `floats[0] in [1.0, 1.00000001] && floats[0] != 1.0`, nil, []int64{0, 2, 3, 4, 7}},
		{"float32 underflow", `small == 1e-50`, []int64{1}, []int64{0, 2, 3, 4, 5, 6}},
		{"float32 overflow", `small < 1e40`, []int64{0, 1, 2, 3, 4, 5, 6}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			candidate, err := builtin.Optimize(source, helper, validate)
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.False(t, proto.Equal(source, candidate))
			for _, plan := range []*planpb.Expr{source, candidate} {
				require.Equal(t, tc.trueRows, retrieveNative(t, collection, segment, plan))
				negated := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: plan}}}
				require.Equal(t, tc.falseRows, retrieveNative(t, collection, segment, negated))
			}
			require.True(t, proto.Equal(before, source))
		})
	}
}

func newNativePlan(collection *segcore.CCollection, predicate *planpb.Expr) (*segcore.RetrievePlan, error) {
	wire, err := proto.Marshal(&planpb.PlanNode{
		Node:           &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{Predicates: predicate, Limit: 100}},
		OutputFieldIds: []int64{100},
	})
	if err != nil {
		return nil, err
	}
	return segcore.NewRetrievePlan(collection, wire, typeutil.MaxTimestamp, 100, 0, 0, 0)
}

func retrieveNative(t *testing.T, collection *segcore.CCollection, segment segcore.CSegment, predicate *planpb.Expr) []int64 {
	t.Helper()
	plan, err := newNativePlan(collection, predicate)
	require.NoError(t, err)
	defer plan.Delete()
	require.NoError(t, plan.EnableCandidateMode())
	result, err := segment.Retrieve(context.Background(), plan)
	require.NoError(t, err)
	defer result.Release()
	data, err := result.GetResult()
	require.NoError(t, err)
	offsets := slices.Clone(data.GetOffset())
	slices.Sort(offsets)
	return offsets
}
