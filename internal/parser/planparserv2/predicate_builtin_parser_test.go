package planparserv2

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	builtinruntime "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	builtinsemantics "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	builtintranslation "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestBuiltinSharedContextFromParser(t *testing.T) {
	params := paramtable.Get()
	key := params.ProxyCfg.EnablePredicateOptimization.Key
	previous := params.ProxyCfg.EnablePredicateOptimization.GetValue()
	require.NoError(t, params.Save(key, "false"))
	t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}}},
		{FieldID: 103, Name: "doc", DataType: schemapb.DataType_JSON},
		{FieldID: 104, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	translator := builtintranslation.NewTranslator(helper, builtinruntime.SharedFunctionContext())
	for _, text := range []string{
		"1 <= age < 3",
		`text == "hi"`,
		"age in [1, 2] and age is not null",
		`JSON_CONTAINS(doc["items"], 2)`,
		"ARRAY_CONTAINS(items, 1)",
		`exists doc["key"]`,
	} {
		t.Run(text, func(t *testing.T) {
			source, err := ParseExpr(helper, text, nil)
			require.NoError(t, err)
			before, schemaBefore := proto.Clone(source), proto.Clone(schema)
			result, err := translator.FromExpr(source, builtinsemantics.BoolType)
			require.NoError(t, err)
			output, err := result.ToExpr()
			require.NoError(t, err)
			require.NoError(t, validateElementFilterPlacement(output))
			validations := 0
			candidate, err := orchestration.RoundTrip(source, helper, func(expr *planpb.Expr) error {
				validations++
				return validateElementFilterPlacement(expr)
			})
			require.NoError(t, err)
			require.Equal(t, 1, validations)
			require.True(t, proto.Equal(output, candidate))
			optimized, err := orchestration.Optimize(source, helper, validateElementFilterPlacement)
			require.NoError(t, err)
			require.NotNil(t, optimized)
			require.NoError(t, validateElementFilterPlacement(optimized))
			require.True(t, proto.Equal(before, source))
			require.True(t, proto.Equal(schemaBefore, schema))
		})
	}
}

func TestBuiltinParserScalarAndArrayDomains(t *testing.T) {
	params := paramtable.Get()
	serving := &params.ProxyCfg.EnablePredicateOptimization
	old := serving.GetValue()
	require.NoError(t, params.Save(serving.Key, "false"))
	t.Cleanup(func() { require.NoError(t, params.Save(serving.Key, old)) })
	for _, tc := range []struct {
		typ     schemapb.DataType
		literal string
	}{
		{schemapb.DataType_Bool, "true"},
		{schemapb.DataType_Int8, "127"},
		{schemapb.DataType_Int16, "32767"},
		{schemapb.DataType_Int32, "2147483647"},
		{schemapb.DataType_Int64, "9007199254740993"},
		{schemapb.DataType_Float, "1.5"},
		{schemapb.DataType_Double, "1.1"},
		{schemapb.DataType_VarChar, `"猫"`},
	} {
		for _, nullable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/nullable=%t", tc.typ, nullable), func(t *testing.T) {
				fields := []*schemapb.FieldSchema{
					{FieldID: 101, Name: "x", DataType: tc.typ, Nullable: nullable},
					{FieldID: 102, Name: "y", DataType: tc.typ},
				}

				if tc.typ == schemapb.DataType_VarChar {
					for _, field := range fields {
						field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}}
					}
				}
				if tc.typ != schemapb.DataType_VarChar {
					fields = append(fields, &schemapb.FieldSchema{FieldID: 103, Name: "items", DataType: schemapb.DataType_Array, ElementType: tc.typ, Nullable: nullable, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "32"}}})
				}
				helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: fields})
				require.NoError(t, err)
				queries := []string{"x == " + tc.literal, "x == y", "x in [" + tc.literal + "]"}
				if tc.typ != schemapb.DataType_VarChar {
					queries = append(queries, "array_contains(items, "+tc.literal+")", "not array_contains_any(items, ["+tc.literal+","+tc.literal+"])")
				}
				for _, query := range queries {
					t.Run(query, func(t *testing.T) {
						source, err := ParseExpr(helper, query, nil)
						require.NoError(t, err)
						before := proto.Clone(source)
						candidate, err := orchestration.Optimize(source, helper, validateElementFilterPlacement)
						require.NoError(t, err)
						require.NotNil(t, candidate)
						require.True(t, proto.Equal(before, source))
					})
				}
			})
		}
	}
}

func TestBuiltinTextMetadataRetention(t *testing.T) {
	params := paramtable.Get()
	serving := &params.ProxyCfg.EnablePredicateOptimization
	old := serving.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(serving.Key, old)) })
	schema := newTestSchema(true)
	enableMatch(schema)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	for _, query := range []string{`text_match(VarCharField, "query", minimum_should_match=2)`, `phrase_match(VarCharField, "query", 2)`} {
		t.Run(query, func(t *testing.T) {
			require.NoError(t, params.Save(serving.Key, "false"))
			source, err := ParseExpr(helper, query, nil)
			require.NoError(t, err)
			require.NotEmpty(t, source.GetUnaryRangeExpr().ExtraValues)
			before := proto.Clone(source)
			require.NoError(t, params.Save(serving.Key, "true"))
			got, err := ParseExpr(helper, query, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(before, got))
			require.True(t, proto.Equal(before, source))
		})
	}
}

func TestBuiltinMembershipAccounting(t *testing.T) {
	helper := newTestSchemaHelper(t)
	template, _ := roaringBytesTemplate(t, 1, 2, 3)
	values := map[string]*schemapb.TemplateValue{"rb": template}
	const source = "membership_match(Int64Field, {rb}, type=roaring)"
	legacyBudget, enabledBudget := NewMembershipPreflightBudget(), NewMembershipPreflightBudget()
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	old := item.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(item.Key, old)) })
	require.NoError(t, params.Save(item.Key, "false"))
	legacy, err := parseExprInner(helper, source, values, &ParserVisitorArgs{MembershipBudget: legacyBudget})
	require.NoError(t, err)
	require.NoError(t, params.Save(item.Key, "true"))
	observations := 0
	attempts := 0
	var optimize func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)
	patch := mockey.Mock(orchestration.Optimize).Origin(&optimize).To(func(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
		attempts++
		return optimize(source, schema, validate)
	}).Build()
	defer patch.UnPatch()
	got, err := parseExprInner(helper, source, values, &ParserVisitorArgs{
		MembershipBudget: enabledBudget,
		OnParsedExpr:     func(*planpb.Expr) { observations++ },
	})
	require.NoError(t, err)
	require.Equal(t, 1, observations)
	require.Equal(t, 1, attempts)
	require.True(t, proto.Equal(legacy, got))
	require.Equal(t, legacyBudget.occurrenceBytes, enabledBudget.occurrenceBytes)
	require.Equal(t, legacyBudget.aggregateDecodedBytes, enabledBudget.aggregateDecodedBytes)
	require.Len(t, enabledBudget.validated, len(legacyBudget.validated))
}

func TestBuiltinScorerSwitchCapture(t *testing.T) {
	helper := newTestSchemaHelper(t)
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	old := item.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(item.Key, old)) })
	for _, initial := range []bool{false, true} {
		t.Run(strconv.FormatBool(initial), func(t *testing.T) {
			require.NoError(t, params.Save(item.Key, strconv.FormatBool(initial)))
			observed := 0
			var optimizedValues []int64
			var run func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)
			patch := mockey.Mock(orchestration.Optimize).Origin(&run).To(func(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
				result, err := run(source, schema, validate)
				require.NoError(t, err)
				optimizedValues = append(optimizedValues, source.GetUnaryRangeExpr().GetValue().GetInt64Val())
				return result, err
			}).Build()
			defer patch.UnPatch()
			score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_Rerank, Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}, {Key: "filter", Value: "Int64Field < 20"}, {Key: "weight", Value: "2"}}}}}
			plan, err := CreateSearchPlanArgs(helper, "Int64Field > 7", "FloatVectorField", &planpb.QueryInfo{GroupByFieldId: -1}, nil, score, &ParserVisitorArgs{OnParsedExpr: func(*planpb.Expr) {
				observed++
				if observed == 1 {
					require.NoError(t, params.Save(item.Key, strconv.FormatBool(!initial)))
				}
			}})
			require.NoError(t, err)
			require.Len(t, plan.GetScorers(), 1)
			require.Equal(t, 2, observed)
			expected := int64(20)
			if initial {
				expected = 7
			}
			require.Equal(t, []int64{expected}, optimizedValues)
		})
	}
}

func TestBuiltinScorerMembershipBudget(t *testing.T) {
	helper := newTestSchemaHelper(t)
	template, _ := roaringBytesTemplate(t, 1, 2, 3)
	values := map[string]*schemapb.TemplateValue{"rb": template}
	const filter = "membership_match(Int64Field, {rb}, type=roaring)"
	score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_Rerank, Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}, {Key: "filter", Value: filter}, {Key: "weight", Value: "2"}}}}}
	score.Functions = append(score.Functions, proto.Clone(score.Functions[0]).(*schemapb.FunctionSchema))
	single := NewMembershipPreflightBudget()
	_, err := parseExprInner(helper, filter, values, &ParserVisitorArgs{MembershipBudget: single})
	require.NoError(t, err)
	require.Positive(t, single.occurrenceBytes)
	params := paramtable.Get()
	limit, serving := &params.ProxyCfg.MaxMembershipFilterPlanSize, &params.ProxyCfg.EnablePredicateOptimization
	oldLimit, oldServing := limit.GetValue(), serving.GetValue()
	t.Cleanup(func() {
		require.NoError(t, params.Save(limit.Key, oldLimit))
		require.NoError(t, params.Save(serving.Key, oldServing))
	})
	for _, enabled := range []string{"false", "true"} {
		t.Run(enabled, func(t *testing.T) {
			require.NoError(t, params.Save(serving.Key, enabled))
			require.NoError(t, params.Save(limit.Key, oldLimit))
			budget := NewMembershipPreflightBudget()
			_, err := CreateSearchPlanArgs(helper, filter, "FloatVectorField", &planpb.QueryInfo{GroupByFieldId: -1}, values, score, &ParserVisitorArgs{MembershipBudget: budget})
			require.NoError(t, err)
			require.Equal(t, 3*single.occurrenceBytes, budget.occurrenceBytes)
			require.Equal(t, 3*single.aggregateDecodedBytes, budget.aggregateDecodedBytes)
			require.Len(t, budget.validated, len(single.validated))
			combinedSize := max(3*single.occurrenceBytes, int64(3*single.aggregateDecodedBytes))
			for _, headroom := range []int64{1, 0, -1} {
				t.Run(strconv.FormatInt(headroom, 10), func(t *testing.T) {
					require.NoError(t, params.Save(limit.Key, strconv.FormatInt(combinedSize+headroom, 10)))
					_, err = CreateSearchPlanArgs(helper, filter, "FloatVectorField", &planpb.QueryInfo{GroupByFieldId: -1}, values, score, nil)
					if headroom >= 0 {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, merr.ErrParameterTooLarge)
						require.Contains(t, err.Error(), "parse scorer filter failed")
						require.Equal(t, merr.InputError, merr.GetErrorType(err))
					}
				})
			}
		})
	}
}

func TestBuiltinRoundTripFromParser(t *testing.T) {
	params := paramtable.Get()
	key := params.ProxyCfg.EnablePredicateOptimization.Key
	previous := params.ProxyCfg.EnablePredicateOptimization.GetValue()
	require.NoError(t, params.Save(key, "false"))
	t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	schema := newTestSchema(true)
	for _, field := range schema.Fields {
		if field.DataType == schemapb.DataType_VarChar {
			field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}}
		}
	}
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 2000, Name: "NullableInt", DataType: schemapb.DataType_Int64, Nullable: true})
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	for _, test := range []struct {
		text                string
		builtIn             bool
		builtInPreserves    bool
		checkExpandedRange  bool
		expectElementFilter bool
	}{
		{text: "true", builtIn: true},
		{text: "Int64Field > 7", builtIn: true},
		{text: "NullableInt is null", builtIn: true},
		{text: "NullableInt is not null", builtIn: true},
		{text: "Int64Field in [9, 2, 9]", builtIn: true},
		{text: `VarCharField == "hello"`, builtIn: true},
		{text: "Int64Field > 2 && (NullableInt is null || Int64Field == 9)", builtIn: true},
		{text: "3 <= Int64Field < 12", builtIn: true, checkExpandedRange: true},
		{text: "ARRAY_CONTAINS(ArrayField, 1)", builtIn: true, builtInPreserves: true},
		{text: "ARRAY_CONTAINS_ALL(ArrayField, [1, 2])", builtIn: true, builtInPreserves: true},
		{text: `JSON_CONTAINS(JSONField["arr"], 1)`, builtIn: true, builtInPreserves: true},
		{text: `Int64Field > 2 && JSON_CONTAINS(JSONField["arr"], 1)`, builtIn: true},
		{text: `exists JSONField["key"]`, builtIn: true, builtInPreserves: true},
		{text: "Int64Field + 1 > 7", builtIn: true, builtInPreserves: true},
		{text: `MATCH_ANY(struct_array, $[sub_int] > 1)`, builtIn: true, builtInPreserves: true},
		{text: `JSONField["key"] == 1`, builtIn: true, builtInPreserves: true},
		{text: "Int64Field > Int32Field"},
		{text: `element_filter(struct_array, $[sub_int] > 1)`, builtIn: true, builtInPreserves: true, expectElementFilter: true},
		{text: `Int64Field > 5 && element_filter(struct_array, $[sub_int] > 1)`, builtIn: true, builtInPreserves: true, expectElementFilter: true},
	} {
		t.Run(test.text, func(t *testing.T) {
			source, err := ParseExpr(helper, test.text, nil)
			require.NoError(t, err)
			require.NoError(t, validateElementFilterPlacement(source))
			if test.expectElementFilter {
				require.NotNil(t, source.GetElementFilterExpr())
			}
			before, schemaBefore := proto.Clone(source), proto.Clone(schema)
			builtInValidations := 0
			candidate, err := orchestration.RoundTrip(source, helper, func(candidate *planpb.Expr) error {
				builtInValidations++
				return validateElementFilterPlacement(candidate)
			})
			if test.builtIn {
				require.NoError(t, err)
				require.Equal(t, 1, builtInValidations)
				require.NotNil(t, candidate)
				if test.builtInPreserves {
					require.True(t, proto.Equal(before, candidate))
				}
			} else {
				require.Nil(t, candidate)
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				require.Equal(t, 0, builtInValidations)
			}
			if test.checkExpandedRange {
				requireExpandedRange(t, source, candidate)
			}
			require.True(t, proto.Equal(before, source))
			require.True(t, proto.Equal(schemaBefore, schema))
			// The candidate shares the immutable source's opaque subtrees, so a
			// source reset would invalidate it; preservation is asserted above.
		})
	}
	t.Run("invalid element filter placement", func(t *testing.T) {
		_, err := ParseExpr(helper, `not element_filter(struct_array, $[sub_int] > 1)`, nil)
		require.Error(t, err)
	})
}

func requireExpandedRange(t *testing.T, source, candidate *planpb.Expr) {
	t.Helper()
	interval := source.GetBinaryRangeExpr()
	require.NotNil(t, interval)
	and := candidate.GetBinaryExpr()
	require.NotNil(t, and)
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, and.Op)
	lower, upper := and.Left.GetUnaryRangeExpr(), and.Right.GetUnaryRangeExpr()
	require.NotNil(t, lower)
	require.NotNil(t, upper)
	require.Equal(t, planpb.OpType_GreaterEqual, lower.Op)
	require.Equal(t, planpb.OpType_LessThan, upper.Op)
	require.True(t, proto.Equal(interval.ColumnInfo, lower.ColumnInfo))
	require.True(t, proto.Equal(interval.ColumnInfo, upper.ColumnInfo))
	require.True(t, proto.Equal(interval.LowerValue, lower.Value))
	require.True(t, proto.Equal(interval.UpperValue, upper.Value))
}

func TestDisabledParserMandatoryNormalization(t *testing.T) {
	params := paramtable.Get()
	flag := &params.ProxyCfg.EnablePredicateOptimization
	previous := flag.GetValue()
	require.NoError(t, params.Save(flag.Key, "false"))
	t.Cleanup(func() { require.NoError(t, params.Save(flag.Key, previous)) })
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64},
		{FieldID: 105, Name: "flag", DataType: schemapb.DataType_Bool},
	}})
	require.NoError(t, err)
	patch := mockey.Mock(orchestration.Optimize).To(func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error) {
		t.Error("disabled parser attempted optional optimization")
		return nil, nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	for _, tc := range []struct {
		query   string
		negated bool
		values  []int64
	}{
		{"x in [3,1,1]", false, []int64{1, 3}},
		{"x in [5]", false, []int64{5}},
		{"x not in [3,1,1]", true, []int64{1, 3}},
		{"x not in [5]", true, []int64{5}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			e, err := ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			if tc.negated {
				require.NotNil(t, e.GetUnaryExpr())
				require.Equal(t, planpb.UnaryExpr_Not, e.GetUnaryExpr().GetOp())
				e = e.GetUnaryExpr().GetChild()
			}
			term := e.GetTermExpr()
			require.NotNil(t, term)
			require.False(t, term.GetIsInField())
			require.Equal(t, int64(101), term.GetColumnInfo().GetFieldId())
			require.Len(t, term.GetValues(), len(tc.values))
			for i, v := range tc.values {
				require.Equal(t, v, term.Values[i].GetInt64Val())
			}
		})
	}
	e, err := ParseExpr(helper, "flag in [true,false,true]", nil)
	require.NoError(t, err)
	require.Len(t, e.GetTermExpr().GetValues(), 3)
	for i, v := range []bool{true, false, true} {
		require.Equal(t, &planpb.GenericValue_BoolVal{BoolVal: v}, e.GetTermExpr().Values[i].GetVal())
	}
	for _, q := range []string{"1 == 1", "not (1 == 1)"} {
		e, err := ParseExpr(helper, q, nil)
		require.NoError(t, err)
		if q == "not (1 == 1)" {
			require.NotNil(t, e.GetUnaryExpr())
			require.Equal(t, planpb.UnaryExpr_Not, e.GetUnaryExpr().GetOp())
			e = e.GetUnaryExpr().GetChild()
		}
		require.NotNil(t, e.GetAlwaysTrueExpr())
	}

	// A literal TRUE disappears during parsing. Use a contradiction that only
	// optional optimization can fold, and require both original operands.
	e, err = ParseExpr(helper, "x > 10 and x in [5]", nil)
	require.NoError(t, err)
	binary := e.GetBinaryExpr()
	require.NotNil(t, binary)
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, binary.Op)
	require.Equal(t, planpb.OpType_GreaterThan, binary.Left.GetUnaryRangeExpr().GetOp())
	require.Equal(t, int64(10), binary.Left.GetUnaryRangeExpr().GetValue().GetInt64Val())
	require.Len(t, binary.Right.GetTermExpr().GetValues(), 1)
	require.Equal(t, int64(5), binary.Right.GetTermExpr().Values[0].GetInt64Val())
}

func TestWholeArrayMembershipBothSwitchSettings(t *testing.T) {
	params := paramtable.Get()
	flag := &params.ProxyCfg.EnablePredicateOptimization
	previous := flag.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(flag.Key, previous)) })
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true},
	}})
	require.NoError(t, err)
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			require.NoError(t, params.Save(flag.Key, strconv.FormatBool(enabled)))
			checkEquality := func(e *planpb.Expr, first int64) {
				t.Helper()
				eq := e.GetUnaryRangeExpr()
				require.NotNil(t, eq)
				require.Equal(t, planpb.OpType_Equal, eq.Op)
				require.Equal(t, int64(101), eq.GetColumnInfo().GetFieldId())
				values := eq.GetValue().GetArrayVal().GetArray()
				require.Len(t, values, 2)
				require.Equal(t, first, values[0].GetInt64Val())
				require.Equal(t, first+1, values[1].GetInt64Val())
			}
			e, err := ParseExpr(helper, "items in [[],[1,2]]", nil)
			require.NoError(t, err)
			or := e.GetBinaryExpr()
			require.NotNil(t, or)
			require.Equal(t, planpb.BinaryExpr_LogicalOr, or.Op)
			empty := or.Left.GetUnaryRangeExpr()
			require.Equal(t, planpb.OpType_Equal, empty.GetOp())
			require.True(t, empty.GetValue().GetArrayVal().GetSameType())
			require.Empty(t, empty.GetValue().GetArrayVal().GetArray())
			checkEquality(or.Right, 1)
			e, err = ParseExpr(helper, "items not in [[1,2],[3,4]]", nil)
			require.NoError(t, err)
			require.NotNil(t, e.GetUnaryExpr())
			require.Equal(t, planpb.UnaryExpr_Not, e.GetUnaryExpr().Op)
			or = e.GetUnaryExpr().Child.GetBinaryExpr()
			require.NotNil(t, or)
			require.Equal(t, planpb.BinaryExpr_LogicalOr, or.Op)
			checkEquality(or.Left, 1)
			checkEquality(or.Right, 3)
		})
	}
}
