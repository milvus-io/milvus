package exprutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/membership/valueset"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/testutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func mkColumnInfo(isPK bool) *planpb.ColumnInfo {
	return &planpb.ColumnInfo{IsPrimaryKey: isPK, DataType: schemapb.DataType_Int64}
}

func mkTermExpr(isPK bool) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: mkColumnInfo(isPK),
		Values:     []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}},
	}}}
}

func mkUnaryRangeExpr(isPK bool) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: mkColumnInfo(isPK),
		Op:         planpb.OpType_Equal,
		Value:      &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 5}},
	}}}
}

func mkBinaryRangeExpr(isPK bool) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{
		ColumnInfo:     mkColumnInfo(isPK),
		LowerValue:     &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}},
		UpperValue:     &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 10}},
		LowerInclusive: true,
		UpperInclusive: false,
	}}}
}

func mkBinaryExpr(op planpb.BinaryExpr_BinaryOp, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op: op, Left: left, Right: right,
	}}}
}

func mkUnaryExpr(child *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{
		Op:    planpb.UnaryExpr_Not,
		Child: child,
	}}}
}

func TestHasOptimizablePkPredicate(t *testing.T) {
	tests := []struct {
		name   string
		expr   *planpb.Expr
		expect bool
	}{
		{"nil", nil, false},
		{"term on pk", mkTermExpr(true), true},
		{"term on non-pk", mkTermExpr(false), false},
		{"unary range on pk", mkUnaryRangeExpr(true), true},
		{"unary range on non-pk", mkUnaryRangeExpr(false), false},
		{"binary range on pk", mkBinaryRangeExpr(true), true},
		{"binary range on non-pk", mkBinaryRangeExpr(false), false},
		{"AND: pk left, non-pk right", mkBinaryExpr(planpb.BinaryExpr_LogicalAnd, mkTermExpr(true), mkTermExpr(false)), true},
		{"AND: non-pk left, pk right", mkBinaryExpr(planpb.BinaryExpr_LogicalAnd, mkTermExpr(false), mkTermExpr(true)), true},
		{"AND: neither pk", mkBinaryExpr(planpb.BinaryExpr_LogicalAnd, mkTermExpr(false), mkTermExpr(false)), false},
		{"OR: both pk", mkBinaryExpr(planpb.BinaryExpr_LogicalOr, mkTermExpr(true), mkTermExpr(true)), true},
		{"OR: one non-pk", mkBinaryExpr(planpb.BinaryExpr_LogicalOr, mkTermExpr(true), mkTermExpr(false)), false},
		{"NOT wrapping pk", mkUnaryExpr(mkTermExpr(true)), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expect, HasOptimizablePkPredicate(tc.expr))
		})
	}
}

func TestParsePartitionKeys(t *testing.T) {
	prefix := "TestParsePartitionKeys"
	collectionName := prefix + funcutil.GenRandomStr()

	fieldName2Type := make(map[string]schemapb.DataType)
	fieldName2Type["int64_field"] = schemapb.DataType_Int64
	fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
	fieldName2Type["fvec_field"] = schemapb.DataType_FloatVector
	schema := testutil.ConstructCollectionSchemaByDataType(collectionName, fieldName2Type,
		"int64_field", false, 8)
	partitionKeyField := &schemapb.FieldSchema{
		Name:           "partition_key_field",
		DataType:       schemapb.DataType_Int64,
		IsPartitionKey: true,
	}
	schema.Fields = append(schema.Fields, partitionKeyField)

	fieldID := common.StartOfUserFieldID
	for _, field := range schema.Fields {
		field.FieldID = int64(fieldID)
		fieldID++
	}
	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	queryInfo := &planpb.QueryInfo{
		Topk:         10,
		MetricType:   "L2",
		SearchParams: "",
		RoundDecimal: -1,
	}

	type testCase struct {
		name                 string
		expr                 string
		expected             int
		validPartitionKeys   []int64
		invalidPartitionKeys []int64
	}
	cases := []testCase{
		{
			name:                 "binary_expr_and with term",
			expr:                 "partition_key_field in [7, 8] && int64_field >= 10",
			expected:             2,
			validPartitionKeys:   []int64{7, 8},
			invalidPartitionKeys: []int64{},
		},
		{
			name:                 "binary_expr_and with equal",
			expr:                 "partition_key_field == 7 && int64_field >= 10",
			expected:             1,
			validPartitionKeys:   []int64{7},
			invalidPartitionKeys: []int64{},
		},
		{
			name:                 "binary_expr_and with term2",
			expr:                 "partition_key_field in [7, 8] && int64_field == 10",
			expected:             2,
			validPartitionKeys:   []int64{7, 8},
			invalidPartitionKeys: []int64{10},
		},
		{
			name:                 "binary_expr_and with partition key in range",
			expr:                 "partition_key_field in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] && partition_key_field > 11",
			expected:             0,
			validPartitionKeys:   []int64{},
			invalidPartitionKeys: []int64{},
		},
		{
			name:                 "binary_expr_and with partition key in range2",
			expr:                 "int64_field == 10 && partition_key_field > 9",
			expected:             0,
			validPartitionKeys:   []int64{},
			invalidPartitionKeys: []int64{},
		},
		{
			name:                 "binary_expr_and with term and not",
			expr:                 "partition_key_field in [7, 8] && partition_key_field not in [10, 20]",
			expected:             2,
			validPartitionKeys:   []int64{7, 8},
			invalidPartitionKeys: []int64{10, 20},
		},
		{
			name:                 "binary_expr_or with term and not",
			expr:                 "partition_key_field in [7, 8] or partition_key_field not in [10, 20]",
			expected:             0,
			validPartitionKeys:   []int64{},
			invalidPartitionKeys: []int64{},
		},
		{
			name:                 "binary_expr_or with term and not 2",
			expr:                 "partition_key_field in [7, 8] or int64_field not in [10, 20]",
			expected:             0,
			validPartitionKeys:   []int64{},
			invalidPartitionKeys: []int64{},
		},
	}

	for _, tc := range cases {
		idx := 0
		t.Run(tc.name, func(t *testing.T) {
			idx++
			t.Log(idx, tc.name, tc.expr)
			// test search plan
			searchPlan, err := planparserv2.CreateSearchPlan(schemaHelper, tc.expr, "fvec_field", queryInfo, nil, nil)
			assert.NoError(t, err)
			expr, err := ParseExprFromPlan(searchPlan)
			assert.NoError(t, err)
			partitionKeys := ParseKeys(expr, PartitionKey)
			assert.Equal(t, tc.expected, len(partitionKeys))
			for _, key := range partitionKeys {
				int64Val := key.Val.(*planpb.GenericValue_Int64Val).Int64Val
				assert.Contains(t, tc.validPartitionKeys, int64Val)
				assert.NotContains(t, tc.invalidPartitionKeys, int64Val)
			}

			// test query plan
			queryPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, tc.expr, nil)
			assert.NoError(t, err)
			expr, err = ParseExprFromPlan(queryPlan)
			assert.NoError(t, err)
			partitionKeys = ParseKeys(expr, PartitionKey)
			assert.Equal(t, tc.expected, len(partitionKeys))
			for _, key := range partitionKeys {
				int64Val := key.Val.(*planpb.GenericValue_Int64Val).Int64Val
				assert.Contains(t, tc.validPartitionKeys, int64Val)
				assert.NotContains(t, tc.invalidPartitionKeys, int64Val)
			}
		})
	}
}

func TestValidatePartitionKeyIsolation(t *testing.T) {
	prefix := "TestValidatePartitionKeyIsolation"
	collectionName := prefix + funcutil.GenRandomStr()

	fieldName2Type := make(map[string]schemapb.DataType)
	fieldName2Type["int64_field"] = schemapb.DataType_Int64
	fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
	fieldName2Type["fvec_field"] = schemapb.DataType_FloatVector
	schema := testutil.ConstructCollectionSchemaByDataType(collectionName, fieldName2Type,
		"int64_field", false, 8)
	schema.Properties = append(schema.Properties, &commonpb.KeyValuePair{
		Key:   common.PartitionKeyIsolationKey,
		Value: "true",
	})
	partitionKeyField := &schemapb.FieldSchema{
		Name:           "key_field",
		DataType:       schemapb.DataType_Int64,
		IsPartitionKey: true,
	}
	schema.Fields = append(schema.Fields, partitionKeyField)
	fieldID := common.StartOfUserFieldID
	for _, field := range schema.Fields {
		field.FieldID = int64(fieldID)
		fieldID++
	}
	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	type testCase struct {
		name                string
		expr                string
		expectedErrorString string
	}
	cases := []testCase{
		{
			name:                "partition key isolation equal",
			expr:                "key_field == 10",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with same field equal",
			expr:                "key_field == 10 && key_field == 10",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with same field equal diff",
			expr:                "key_field == 10 && key_field == 20",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with same field equal 3",
			expr:                "key_field == 10 && key_field == 11 && key_field == 12",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with varchar field equal",
			expr:                "key_field == 10 && varChar_field == 'a'",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with varchar field not equal",
			expr:                "key_field == 10 && varChar_field != 'a'",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with varchar field in",
			expr:                "key_field == 10 && varChar_field in ['a', 'b']",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with varchar field in Reversed",
			expr:                "varChar_field in ['a', 'b'] && key_field == 10",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with varchar field OR",
			expr:                "key_field == 10 && (varChar_field == 'a' || varChar_field == 'b')",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND with varchar field OR Reversed",
			expr:                "(varChar_field == 'a' || varChar_field == 'b') && key_field == 10",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal to arithmic operations",
			expr:                "key_field == (1+1)",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation empty",
			expr:                "",
			expectedErrorString: "partition key not found in expr or the expr is invalid when validating partition key isolation",
		},
		{
			name:                "partition key isolation not equal",
			expr:                "key_field != 10",
			expectedErrorString: "partition key isolation does not support NotEqual",
		},
		{
			name:                "partition key isolation term",
			expr:                "key_field in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]",
			expectedErrorString: "partition key isolation does not support IN",
		},
		{
			name:                "partition key isolation term multiple",
			expr:                "key_field in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20]",
			expectedErrorString: "partition key isolation does not support IN",
		},
		{
			name:                "partition key isolation NOT term",
			expr:                "key_field not in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]",
			expectedErrorString: "partition key isolation does not support IN",
		},
		{
			name:                "partition key isolation less",
			expr:                "key_field < 10",
			expectedErrorString: "partition key isolation does not support LessThan",
		},
		{
			name:                "partition key isolation less or equal",
			expr:                "key_field <= 10",
			expectedErrorString: "partition key isolation does not support LessEq",
		},
		{
			name:                "partition key isolation greater",
			expr:                "key_field > 10",
			expectedErrorString: "partition key isolation does not support GreaterThan",
		},
		{
			name:                "partition key isolation equal greator or equal",
			expr:                "key_field >= 10",
			expectedErrorString: "partition key isolation does not support GreaterEqual",
		},
		{
			name:                "partition key isolation NOT equal",
			expr:                "not(key_field == 10)",
			expectedErrorString: "partition key isolation does not support NotEqual",
		},
		{
			name:                "partition key isolation equal AND with same field term",
			expr:                "key_field == 10 && key_field in [10]",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal OR with same field equal",
			expr:                "key_field == 10 || key_field == 11",
			expectedErrorString: "partition key isolation does not support",
		},
		{
			name:                "partition key isolation equal OR with same field equal Reversed",
			expr:                "key_field == 11 || key_field == 10",
			expectedErrorString: "partition key isolation does not support",
		},
		{
			name:                "partition key isolation equal OR with other field equal",
			expr:                "key_field == 10 || varChar_field == 'a'",
			expectedErrorString: "partition key isolation does not support",
		},
		{
			name:                "partition key isolation equal OR with other field equal Reversed",
			expr:                "varChar_field == 'a' || key_field == 10",
			expectedErrorString: "partition key isolation does not support",
		},
		{
			name:                "partition key isolation equal OR with other field equal",
			expr:                "key_field == 10 || varChar_field == 'a'",
			expectedErrorString: "partition key isolation does not support",
		},
		{
			// Rewriter merges OR into IN, then AND+IN+Equal simplifies:
			// key_field == 10 && key_field in [10, 11] → key_field == 10
			// Final plan is just ==, so isolation validation passes.
			name:                "partition key isolation equal AND",
			expr:                "key_field == 10 && (key_field == 10 || key_field == 11)",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation other field equal",
			expr:                "varChar_field == 'a'",
			expectedErrorString: "partition key not found in expr or the expr is invalid when validating partition key isolation",
		},
		{
			name:                "partition key isolation other field equal AND",
			expr:                "varChar_field == 'a' && int64_field == 1",
			expectedErrorString: "partition key not found in expr or the expr is invalid when validating partition key isolation",
		},
		{
			// Common-factor extraction moves key_field == 10 outside the OR,
			// leaving only non-partition-key predicates in the OR branches.
			name:                "partition key isolation complex OR",
			expr:                "(key_field == 10 and int64_field == 11) or (key_field == 10 and varChar_field == 'a')",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation complex OR with different keys",
			expr:                "(key_field == 10 and int64_field == 11) or (key_field == 20 and varChar_field == 'a')",
			expectedErrorString: "partition key isolation does not support OR",
		},
		{
			name:                "partition key isolation complex OR with missing key",
			expr:                "(key_field == 10 and int64_field == 11) or varChar_field == 'a'",
			expectedErrorString: "partition key isolation does not support OR",
		},
		{
			name:                "partition key isolation equal AND contradiction folds to AlwaysFalse",
			expr:                "key_field == 10 && int64_field > 10 && int64_field < 5",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation equal AND false literal folds to AlwaysFalse",
			expr:                "key_field == 10 && 1 == 2",
			expectedErrorString: "",
		},
		{
			name:                "partition key isolation invalid op AND contradiction folds to AlwaysFalse",
			expr:                "key_field > 10 && int64_field > 10 && int64_field < 5",
			expectedErrorString: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			queryPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, tc.expr, nil)
			assert.NoError(t, err)
			planExpr, err := ParseExprFromPlan(queryPlan)
			assert.NoError(t, err)
			if tc.expectedErrorString != "" {
				assert.ErrorContains(t, ValidatePartitionKeyIsolation(planExpr), tc.expectedErrorString)
			} else {
				assert.NoError(t, ValidatePartitionKeyIsolation(planExpr))
			}
		})
	}

	t.Run("membership_match does not count as the partition key filter", func(t *testing.T) {
		set, err := valueset.BuildSigned([]int64{10})
		require.NoError(t, err)
		validate := func(expr string) error {
			queryPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, expr, map[string]*schemapb.TemplateValue{
				"keys": {Val: &schemapb.TemplateValue_BytesVal{BytesVal: set}},
			})
			require.NoError(t, err)
			planExpr, err := ParseExprFromPlan(queryPlan)
			require.NoError(t, err)
			return ValidatePartitionKeyIsolation(planExpr)
		}
		require.ErrorContains(t, validate("membership_match(key_field, {keys})"), "membership_match does not count")
		require.NoError(t, validate("key_field == 10 && membership_match(key_field, {keys})"))
	})

	t.Run("partition key isolation rejects both range representations", func(t *testing.T) {
		flag := &paramtable.Get().ProxyCfg.EnablePredicateOptimization
		previous := flag.SwapTempValue("false")
		defer flag.SwapTempValue(previous)
		const filter = "1 < key_field < 10"
		raw, err := planparserv2.ParseExpr(schemaHelper, filter, nil)
		require.NoError(t, err)
		require.NotNil(t, raw.GetBinaryRangeExpr())
		require.ErrorContains(t, ValidatePartitionKeyIsolation(raw), "partition key isolation does not support BinaryRange")

		// The typed optimizer emits two bounds. Isolation rejects the first
		// comparison rather than the original two-sided range.
		flag.SwapTempValue("true")
		optimized, err := planparserv2.ParseExpr(schemaHelper, filter, nil)
		require.NoError(t, err)
		require.Equal(t, planpb.BinaryExpr_LogicalAnd, optimized.GetBinaryExpr().GetOp())
		require.ErrorContains(t, ValidatePartitionKeyIsolation(optimized), "partition key isolation does not support GreaterThan")
	})

	t.Run("root AlwaysFalse accepted and constant folding preserved", func(t *testing.T) {
		for _, exprStr := range []string{
			"key_field == 10 && int64_field > 10 && int64_field < 5",
			"key_field == 10 && 1 == 2",
			"key_field == 10 && random_sample(0.1) && false",
		} {
			queryPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			require.NoError(t, err, exprStr)
			planExpr, err := ParseExprFromPlan(queryPlan)
			require.NoError(t, err, exprStr)
			require.True(t, isAlwaysFalseExpr(planExpr), exprStr)
			require.NoError(t, ValidatePartitionKeyIsolation(planExpr), exprStr)
		}

		// Template partition key with false literal also folds to AlwaysFalse and passes isolation.
		tpl := map[string]*schemapb.TemplateValue{
			"pk": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 10}},
		}
		queryPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, "key_field == {pk} && 1 == 2", tpl)
		require.NoError(t, err)
		planExpr, err := ParseExprFromPlan(queryPlan)
		require.NoError(t, err)
		require.True(t, isAlwaysFalseExpr(planExpr))
		require.NoError(t, ValidatePartitionKeyIsolation(planExpr))

		// Negating a folded AlwaysFalse must still fold to AlwaysTrue so IsAlwaysTruePlan
		// and isolation guards cannot be bypassed.
		negPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, "not (key_field == 10 && false)", nil)
		require.NoError(t, err)
		require.True(t, planparserv2.IsAlwaysTruePlan(negPlan))
		negExpr, err := ParseExprFromPlan(negPlan)
		require.NoError(t, err)
		require.ErrorContains(t, ValidatePartitionKeyIsolation(negExpr), "partition key not found")

		// Dead OR branch folds away, leaving a valid single-partition equality.
		orPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, "(key_field == 10 && false) || key_field == 20", nil)
		require.NoError(t, err)
		orExpr, err := ParseExprFromPlan(orPlan)
		require.NoError(t, err)
		require.NoError(t, ValidatePartitionKeyIsolation(orExpr))
		keys := ParseKeys(orExpr, PartitionKey)
		require.Len(t, keys, 1)
		require.Equal(t, int64(20), keys[0].GetInt64Val())
	})

	t.Run("single-value partition key IN passes without predicate optimization", func(t *testing.T) {
		flag := &paramtable.Get().ProxyCfg.EnablePredicateOptimization
		previous := flag.SwapTempValue("false")
		defer flag.SwapTempValue(previous)

		for _, exprStr := range []string{
			"key_field in [10]",
			"key_field in [10, 10]",
		} {
			queryPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			require.NoError(t, err, exprStr)
			planExpr, err := ParseExprFromPlan(queryPlan)
			require.NoError(t, err, exprStr)
			require.NotNil(t, planExpr.GetTermExpr(), exprStr)
			require.NoError(t, ValidatePartitionKeyIsolation(planExpr), exprStr)
			keys := ParseKeys(planExpr, PartitionKey)
			require.NotEmpty(t, keys, exprStr)
			require.Equal(t, int64(10), keys[0].GetInt64Val(), exprStr)
		}

		multiPlan, err := planparserv2.CreateRetrievePlan(schemaHelper, "key_field in [10, 20]", nil)
		require.NoError(t, err)
		multiExpr, err := ParseExprFromPlan(multiPlan)
		require.NoError(t, err)
		require.ErrorContains(t, ValidatePartitionKeyIsolation(multiExpr), "partition key isolation does not support IN")

		for _, tc := range []struct {
			expr    string
			errPart string
		}{
			{expr: "key_field in []", errPart: "partition key isolation does not support IN"},
			{expr: "key_field not in [10]", errPart: "partition key isolation does not support NOT"},
			{expr: "key_field in [10] || int64_field == 1", errPart: "partition key isolation does not support OR"},
			{expr: "key_field > 10 && int64_field > 10 && int64_field < 5", errPart: "partition key isolation does not support GreaterThan"},
		} {
			p, err := planparserv2.CreateRetrievePlan(schemaHelper, tc.expr, nil)
			require.NoError(t, err, tc.expr)
			e, err := ParseExprFromPlan(p)
			require.NoError(t, err, tc.expr)
			require.ErrorContains(t, ValidatePartitionKeyIsolation(e), tc.errPart, tc.expr)
		}

		// Direct TermExpr edge cases: IsInField=true, unsupported value type, and mixed value types.
		for _, expr := range []*planpb.Expr{
			{
				Expr: &planpb.Expr_TermExpr{
					TermExpr: &planpb.TermExpr{
						ColumnInfo: &planpb.ColumnInfo{IsPartitionKey: true, DataType: schemapb.DataType_Int64},
						Values:     []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 10}}},
						IsInField:  true,
					},
				},
			},
			{
				Expr: &planpb.Expr_TermExpr{
					TermExpr: &planpb.TermExpr{
						ColumnInfo: &planpb.ColumnInfo{IsPartitionKey: true, DataType: schemapb.DataType_Bool},
						Values:     []*planpb.GenericValue{{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}},
					},
				},
			},
			{
				Expr: &planpb.Expr_TermExpr{
					TermExpr: &planpb.TermExpr{
						ColumnInfo: &planpb.ColumnInfo{IsPartitionKey: true, DataType: schemapb.DataType_VarChar},
						Values: []*planpb.GenericValue{
							{Val: &planpb.GenericValue_StringVal{StringVal: "a"}},
							{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}},
						},
					},
				},
			},
		} {
			require.ErrorContains(t, ValidatePartitionKeyIsolation(expr), "partition key isolation does not support IN")
		}

		// VarChar partition key IN coverage (StringVal branch in hasSingleUniquePartitionKeyValue).
		varcharSchema := testutil.ConstructCollectionSchemaByDataType(
			collectionName+"VarChar",
			map[string]schemapb.DataType{
				"int64_field":   schemapb.DataType_Int64,
				"str_key_field": schemapb.DataType_VarChar,
				"fvec_field":    schemapb.DataType_FloatVector,
			},
			"int64_field", false, 8,
		)
		varcharSchema.Properties = append(varcharSchema.Properties, &commonpb.KeyValuePair{
			Key:   common.PartitionKeyIsolationKey,
			Value: "true",
		})
		vFieldID := common.StartOfUserFieldID
		for _, field := range varcharSchema.Fields {
			field.FieldID = int64(vFieldID)
			vFieldID++
			if field.Name == "str_key_field" {
				field.IsPartitionKey = true
			}
		}
		varcharSchemaHelper, err := typeutil.CreateSchemaHelper(varcharSchema)
		require.NoError(t, err)

		for _, exprStr := range []string{
			"str_key_field in ['a']",
			"str_key_field in ['a', 'a']",
		} {
			queryPlan, err := planparserv2.CreateRetrievePlan(varcharSchemaHelper, exprStr, nil)
			require.NoError(t, err, exprStr)
			planExpr, err := ParseExprFromPlan(queryPlan)
			require.NoError(t, err, exprStr)
			require.NoError(t, ValidatePartitionKeyIsolation(planExpr), exprStr)
			keys := ParseKeys(planExpr, PartitionKey)
			require.NotEmpty(t, keys, exprStr)
			require.Equal(t, "a", keys[0].GetStringVal(), exprStr)
		}

		for _, exprStr := range []string{
			"str_key_field in ['a', 'b']",
			"str_key_field in []",
		} {
			queryPlan, err := planparserv2.CreateRetrievePlan(varcharSchemaHelper, exprStr, nil)
			require.NoError(t, err, exprStr)
			planExpr, err := ParseExprFromPlan(queryPlan)
			require.NoError(t, err, exprStr)
			require.ErrorContains(t, ValidatePartitionKeyIsolation(planExpr), "partition key isolation does not support IN", exprStr)
		}
	})
}
