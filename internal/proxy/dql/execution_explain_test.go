// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package dql

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func intLiteral(v int64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
}

func stringLiteral(v string) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: v}}
}

func renderExplainWithASTForTest(
	params []*commonpb.KeyValuePair,
	explains []*explainpb.ExecutionExplain,
	leaves map[int64]explain.LeafInfo,
	asts map[int]explain.PlanAST,
	schema *schemapb.CollectionSchema,
	subSearches []explain.SubSearchMeta,
	indexNames func([]int64) map[int64]string,
) (string, error) {
	cfg, err := ParseExplainConfig(params)
	if err != nil {
		return "", err
	}
	return renderExplain(cfg, explains, leaves, asts, schema, nil, subSearches, indexNames)
}

func renderExplainForTest(
	params []*commonpb.KeyValuePair,
	explains []*explainpb.ExecutionExplain,
	leaves map[int64]explain.LeafInfo,
	schema *schemapb.CollectionSchema,
	subSearches []explain.SubSearchMeta,
	indexNames func([]int64) map[int64]string,
) (string, error) {
	return renderExplainWithASTForTest(params, explains, leaves, nil, schema, subSearches, indexNames)
}

func configureExplainPlanWithASTForTest(
	plan *planpb.PlanNode,
	params []*commonpb.KeyValuePair,
	disableExplain bool,
	hasUserExpr bool,
	subReqIndex int,
	schema *schemapb.CollectionSchema,
	next *int64,
	leaves *map[int64]explain.LeafInfo,
	asts *map[int]explain.PlanAST,
) error {
	var cfg ExplainConfig
	if !disableExplain {
		var err error
		cfg, err = ParseExplainConfig(params)
		if err != nil {
			return err
		}
	}
	configureExplainPlan(plan, cfg, disableExplain, hasUserExpr, subReqIndex, schema, next, leaves, asts)
	return nil
}

func configureExplainPlanForTest(
	plan *planpb.PlanNode,
	params []*commonpb.KeyValuePair,
	disableExplain bool,
	hasUserExpr bool,
	subReqIndex int,
	schema *schemapb.CollectionSchema,
	next *int64,
	leaves *map[int64]explain.LeafInfo,
) error {
	return configureExplainPlanWithASTForTest(plan, params, disableExplain, hasUserExpr, subReqIndex, schema, next, leaves, nil)
}

func assignExplainIDsWithSubReq(
	plan *planpb.PlanNode,
	subReqIndex int,
	schema *schemapb.CollectionSchema,
	next *int64,
	leaves *map[int64]explain.LeafInfo,
) {
	tagExplainExprs(plan, subReqIndex, schema, next, leaves, nil)
}

func describeExplainLeaf(node *planpb.Expr, fieldNames map[int64]string) (string, string, int64) {
	cond, typ, fid, _ := formatLeafExpr(node, fieldNames, nil)
	return cond, typ, fid
}

func TestDescribeExplainLeaf(t *testing.T) {
	fields := map[int64]string{101: "title", 103: "price", 100: "sku_id", 105: "j", 107: "tags"}

	rangeExpr := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 103},
		Op:         planpb.OpType_GreaterThan,
		Value:      intLiteral(100),
	}}}
	condition, typ, fieldID := describeExplainLeaf(rangeExpr, fields)
	assert.Equal(t, "price in (100, +inf)", condition)
	assert.Equal(t, "range", typ)
	assert.Equal(t, int64(103), fieldID)

	colExpr := &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{
		Info: &planpb.ColumnInfo{FieldId: 101},
	}}}
	condition, typ, fieldID = describeExplainLeaf(colExpr, fields)
	assert.Equal(t, "title", condition)
	assert.Equal(t, "column", typ)
	assert.Equal(t, int64(101), fieldID)

	arithExpr := &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{
		Left:  colExpr,
		Right: &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: &planpb.ColumnInfo{FieldId: 103}}}},
		Op:    planpb.ArithOpType_Add,
	}}}
	condition, typ, fieldID = describeExplainLeaf(arithExpr, fields)
	assert.Equal(t, "title add price", condition)
	assert.Equal(t, "arith", typ)
	assert.Equal(t, int64(101), fieldID)

	binaryRange := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{
		ColumnInfo:     &planpb.ColumnInfo{FieldId: 103},
		LowerInclusive: true,
		UpperInclusive: false,
		LowerValue:     intLiteral(2),
		UpperValue:     intLiteral(10),
	}}}
	condition, typ, _ = describeExplainLeaf(binaryRange, fields)
	assert.Equal(t, "price in [2, 10)", condition)
	assert.Equal(t, "range", typ)

	term := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100},
		Values:     []*planpb.GenericValue{intLiteral(1), intLiteral(2), intLiteral(3)},
	}}}
	condition, typ, fieldID = describeExplainLeaf(term, fields)
	assert.Equal(t, "sku_id in [1, 2, 3]", condition)
	assert.Equal(t, "in", typ)
	assert.Equal(t, int64(100), fieldID)

	// Inverted TermExpr (42 in tags) renders value on the left.
	inFieldTerm := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 107},
		Values:     []*planpb.GenericValue{intLiteral(42)},
		IsInField:  true,
	}}}
	condition, typ, _ = describeExplainLeaf(inFieldTerm, fields)
	assert.Equal(t, "42 in tags", condition)
	assert.Equal(t, "in", typ)

	// ArrayLength renders as array_length(tags) > 2.
	arrLen := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 107},
		ArithOp:    planpb.ArithOpType_ArrayLength,
		Op:         planpb.OpType_GreaterThan,
		Value:      intLiteral(2),
	}}}
	condition, typ, _ = describeExplainLeaf(arrLen, fields)
	assert.Equal(t, "array_length(tags) > 2", condition)
	assert.Equal(t, "array_length", typ)

	// Membership filters hide internal bloom/roaring details.
	bloom := &planpb.Expr{Expr: &planpb.Expr_BloomFilterExpr{BloomFilterExpr: &planpb.BloomFilterExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100},
		FilterBlob: []byte{1, 2, 3, 4},
	}}}
	condition, typ, _ = describeExplainLeaf(bloom, fields)
	assert.Equal(t, "sku_id membership_filter", condition)
	assert.Equal(t, "membership", typ)

	roaring := &planpb.Expr{Expr: &planpb.Expr_RoaringFilterExpr{RoaringFilterExpr: &planpb.RoaringFilterExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100},
	}}}
	condition, typ, _ = describeExplainLeaf(roaring, fields)
	assert.Equal(t, "sku_id membership_filter", condition)
	assert.Equal(t, "membership", typ)

	// Dynamic $meta field unwraps to user dynamic key name.
	dynCond, dynTyp, dynFID, dynUserField := formatLeafExpr(
		&planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 199, NestedPath: []string{"color"}},
			Op:         planpb.OpType_Equal,
			Value:      stringLiteral("red"),
		}}},
		nil,
		map[int64]bool{199: true},
	)
	assert.Equal(t, `color == "red"`, dynCond)
	assert.Equal(t, "equal", dynTyp)
	assert.Equal(t, int64(199), dynFID)
	assert.Equal(t, "color", dynUserField)
	assert.NotContains(t, dynCond, "$meta")

	// Nested JSON path keys containing quotes or backslashes are escaped cleanly.
	escapedJSONCond, _, _ := describeExplainLeaf(
		&planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 105, DataType: schemapb.DataType_JSON, NestedPath: []string{`a"b`, `c\d`}},
			Op:         planpb.OpType_Equal,
			Value:      intLiteral(1),
		}}},
		fields,
	)
	assert.Equal(t, `j["a\"b"]["c\\d"] == 1`, escapedJSONCond)

	// ARRAY integer subscript stays bare (tags[0]), whereas JSON numeric path stays quoted (j["0"]).
	arrSubCond, _, _ := describeExplainLeaf(
		&planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 107, DataType: schemapb.DataType_Array, NestedPath: []string{"0"}},
			Op:         planpb.OpType_Equal,
			Value:      intLiteral(10),
		}}},
		fields,
	)
	assert.Equal(t, "tags[0] == 10", arrSubCond)

	jsonSubCond, _, _ := describeExplainLeaf(
		&planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 105, DataType: schemapb.DataType_JSON, NestedPath: []string{"0"}},
			Op:         planpb.OpType_Equal,
			Value:      intLiteral(10),
		}}},
		fields,
	)
	assert.Equal(t, `j["0"] == 10`, jsonSubCond)

	// BinaryArithExpr with ValueExpr literal operand and BytesVal GenericValue format cleanly.
	arithLiteralCond, _, _ := describeExplainLeaf(
		&planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{
			Left:  &planpb.Expr{Expr: &planpb.Expr_ColumnExpr{ColumnExpr: &planpb.ColumnExpr{Info: &planpb.ColumnInfo{FieldId: 103}}}},
			Right: &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: intLiteral(5)}}},
			Op:    planpb.ArithOpType_Add,
		}}},
		fields,
	)
	assert.Equal(t, "price add 5", arithLiteralCond)

	bytesCond, _, _ := describeExplainLeaf(
		&planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
			ColumnInfo: &planpb.ColumnInfo{FieldId: 101},
			Op:         planpb.OpType_Equal,
			Value:      &planpb.GenericValue{Val: &planpb.GenericValue_BytesVal{BytesVal: []byte{1, 2, 3, 4}}},
		}}},
		fields,
	)
	assert.Equal(t, "title == <4 bytes>", bytesCond)
}

func TestDescribeExplainLeafBoundsMembershipList(t *testing.T) {
	values := make([]*planpb.GenericValue, 12)
	for i := range values {
		values[i] = intLiteral(int64(i))
	}
	term := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100},
		Values:     values,
	}}}
	condition, _, _ := describeExplainLeaf(term, nil)
	assert.Equal(t, "unknown in [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, ... <12 values>]", condition)
}

func TestAssignExplainIDsTagsLeavesAndElementFilterScope(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "sku_id"},
		{FieldID: 103, Name: "price"},
		{FieldID: 201, Name: "items[score]"},
	}}
	elemExpr := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 201},
		Op:         planpb.OpType_GreaterThan,
		Value:      intLiteral(10),
	}}}
	docExpr := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100},
		Values:     []*planpb.GenericValue{intLiteral(1), intLiteral(2)},
	}}}
	root := &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{
		StructName:  "items",
		ElementExpr: elemExpr,
		Predicate:   docExpr,
	}}}
	plan := &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
		Predicates: root,
	}}}

	var next int64
	var leaves map[int64]explain.LeafInfo
	assignExplainIDsWithSubReq(plan, 1, schema, &next, &leaves)

	assert.Equal(t, int64(2), next)
	assert.Equal(t, int64(0), root.GetExprId())
	require.Len(t, leaves, 2)
	assert.True(t, leaves[1].ElementFilter)
	assert.True(t, leaves[1].HasSubReq)
	assert.Equal(t, 1, leaves[1].SubReqIndex)
	assert.False(t, leaves[2].ElementFilter)
	assert.Equal(t, "sku_id", leaves[2].Field)
}

func TestTagExplainExprsClonesSharedPredicates(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "sku_id"},
	}}
	sharedLeaf := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100},
		Op:         planpb.OpType_Equal,
		Value:      intLiteral(7),
	}}}
	origRoot := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{
		Op:    planpb.BinaryExpr_LogicalAnd,
		Left:  sharedLeaf,
		Right: sharedLeaf,
	}}}

	t.Run("query_plan", func(t *testing.T) {
		plan := &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{
			Predicates: origRoot,
		}}}
		var next int64
		var leaves map[int64]explain.LeafInfo
		var asts map[int]explain.PlanAST
		configureExplainPlan(plan, ExplainConfig{Level: planpb.ExplainLevel_ExplainLevelSummary}, false, true, -1, schema, &next, &leaves, &asts)

		assert.Equal(t, int64(0), origRoot.GetExprId())
		assert.Equal(t, int64(0), sharedLeaf.GetExprId())

		clonedRoot := plan.GetQuery().GetPredicates()
		require.NotNil(t, clonedRoot)
		assert.NotSame(t, origRoot, clonedRoot)
		clonedBin := clonedRoot.GetBinaryExpr()
		require.NotNil(t, clonedBin)
		assert.NotSame(t, sharedLeaf, clonedBin.GetLeft())
		assert.NotSame(t, sharedLeaf, clonedBin.GetRight())
		assert.NotSame(t, clonedBin.GetLeft(), clonedBin.GetRight())
		assert.Equal(t, int64(1), clonedBin.GetLeft().GetExprId())
		assert.Equal(t, int64(2), clonedBin.GetRight().GetExprId())
		require.Len(t, leaves, 2)
		assert.Equal(t, "sku_id == 7", leaves[1].Condition)
		assert.Equal(t, "sku_id == 7", leaves[2].Condition)
	})

	t.Run("vector_anns_plan", func(t *testing.T) {
		plan := &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{
			Predicates: origRoot,
		}}}
		var next int64
		var leaves map[int64]explain.LeafInfo
		var asts map[int]explain.PlanAST
		configureExplainPlan(plan, ExplainConfig{Level: planpb.ExplainLevel_ExplainLevelSummary}, false, true, 0, schema, &next, &leaves, &asts)

		assert.Equal(t, int64(0), origRoot.GetExprId())
		assert.Equal(t, int64(0), sharedLeaf.GetExprId())

		clonedRoot := plan.GetVectorAnns().GetPredicates()
		require.NotNil(t, clonedRoot)
		assert.NotSame(t, origRoot, clonedRoot)
		clonedBin := clonedRoot.GetBinaryExpr()
		require.NotNil(t, clonedBin)
		assert.NotSame(t, clonedBin.GetLeft(), clonedBin.GetRight())
		assert.Equal(t, int64(1), clonedBin.GetLeft().GetExprId())
		assert.Equal(t, int64(2), clonedBin.GetRight().GetExprId())
		require.Len(t, leaves, 2)
	})
}

func enableExplainKV() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{{Key: ExplainKey, Value: "default"}}
}

func enableJSONExplainKV() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{Key: ExplainKey, Value: explain.LevelSummary},
		{Key: ExplainFormatKey, Value: explain.FormatJSON},
	}
}

func TestExplainParams(t *testing.T) {
	kv := func(key, value string) *commonpb.KeyValuePair {
		return &commonpb.KeyValuePair{Key: key, Value: value}
	}

	cfg, err := ParseExplainConfig(nil)
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelNone, cfg.Level)
	assert.Equal(t, "text", cfg.Format)

	cfg, err = ParseExplainConfig([]*commonpb.KeyValuePair{kv(ExplainKey, "default")})
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelSummary, cfg.Level)
	assert.Equal(t, "text", cfg.Format)

	cfg, err = ParseExplainConfig([]*commonpb.KeyValuePair{
		kv(ExplainKey, "SUMMARY"),
		kv(ExplainFormatKey, "JSON"),
	})
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelSummary, cfg.Level)
	assert.Equal(t, "json", cfg.Format)

	cfg, err = ParseExplainConfig([]*commonpb.KeyValuePair{
		kv(ExplainKey, "DETAIL"),
	})
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelDetail, cfg.Level)
	assert.Equal(t, "text", cfg.Format)

	_, err = ParseExplainConfig([]*commonpb.KeyValuePair{kv(ExplainFormatKey, "yaml")})
	assert.Error(t, err)
	_, err = ParseExplainConfig([]*commonpb.KeyValuePair{kv(ExplainKey, "verbose")})
	assert.Error(t, err)
	_, err = ParseExplainConfig([]*commonpb.KeyValuePair{kv(ExplainKey, "trace")})
	assert.Error(t, err)

	// Nested ParamsKey JSON (RESTful v2 / search_params["params"]).
	cfg, err = ParseExplainConfig([]*commonpb.KeyValuePair{
		kv(ParamsKey, `{"explain": "detail", "explain_format": "json"}`),
	})
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelDetail, cfg.Level)
	assert.Equal(t, "json", cfg.Format)

	cfg, err = ParseExplainConfig([]*commonpb.KeyValuePair{
		kv(ParamsKey, `{"explain": true}`),
	})
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelSummary, cfg.Level)
	assert.Equal(t, "text", cfg.Format)

	// Top-level KV wins directly without scanning nested ParamsKey JSON.
	cfg, err = ParseExplainConfig([]*commonpb.KeyValuePair{
		kv(ExplainKey, "false"),
		kv(ParamsKey, `{"explain": "summary"}`),
	})
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelNone, cfg.Level)

	cfg, err = ParseExplainConfig([]*commonpb.KeyValuePair{
		kv(ExplainKey, "summary"),
		kv(ExplainFormatKey, "text"),
		kv(ParamsKey, `{"explain_format": "json"}`),
	})
	require.NoError(t, err)
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelSummary, cfg.Level)
	assert.Equal(t, "text", cfg.Format)
}

func explainSegment() *explainpb.ExecutionExplain {
	return &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      50000,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments: 1,
					RowsIn:   50000,
					RowsOut:  31,
					Conditions: []*explainpb.ExplainConditionStats{{
						ExprId:   3,
						FieldId:  101,
						Segments: 1,
						RowsIn:   50000,
						IdxScan:  50000,
						RowsOut:  31,
						Used: []*explainpb.ExplainIndexUseStats{{
							IndexId:      459123456789100001,
							Family:       "ngram",
							Segments:     1,
							IdxScan:      50000,
							RowsSegments: 1,
							RowsIn:       50000,
							RowsOut:      31,
						}},
					}},
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_MVCC,
					Segments: 1,
					RowsIn:   31,
					RowsOut:  31,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 1,
					RowsIn:   31,
					RowsOut:  10,
				},
			},
		},
	}
}

func TestRenderExplainLevelsAndFormats(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "title"}},
	}
	leaves := map[int64]explain.LeafInfo{
		3: {Condition: `title contains "%降噪%"`, Type: "contains", FieldID: 101, Field: "title"},
	}

	rendered, err := renderExplainForTest(nil, []*explainpb.ExecutionExplain{explainSegment()}, leaves, schema, nil, nil)
	require.NoError(t, err)
	assert.Empty(t, rendered)

	rendered, err = renderExplainForTest(enableExplainKV(), []*explainpb.ExecutionExplain{explainSegment()}, leaves, schema, nil, nil)
	require.NoError(t, err)
	assert.Contains(t, rendered, "query (segments=1 [sealed=1, growing=0], rows_total=50000)")
	assert.Contains(t, rendered, "[op 0] filter (segments=1, rows: 50000 -> 31)")
	assert.Contains(t, rendered, `expr: title contains "%降噪%"`)
	assert.Contains(t, rendered, "index ngram (ngram):")
	assert.NotContains(t, rendered, "459123456789100001")
	assert.NotContains(t, rendered, "expr_id")
	assert.NotContains(t, rendered, "field_id")

	rendered, err = renderExplainForTest(enableJSONExplainKV(), []*explainpb.ExecutionExplain{explainSegment()}, leaves, schema, nil, nil)
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(rendered), &decoded))
	assert.Equal(t, "summary", decoded["level"])
	assert.EqualValues(t, 1, decoded["sealed_segments"])
	assert.EqualValues(t, 0, decoded["growing_segments"])
	assert.NotContains(t, rendered, "index_id")
	assert.NotContains(t, rendered, "field_id")
	assert.NotContains(t, rendered, "expr_id")
}

func TestRenderExplainUsesIndexNamesAndPrimaryKeyLabel(t *testing.T) {
	leaves := map[int64]explain.LeafInfo{3: {Condition: `title contains "%降噪%"`, Type: "contains", FieldID: 101, Field: "title"}}
	names := map[int64]string{459123456789100001: "title_ngram"}
	segments := []*explainpb.ExecutionExplain{explainSegment()}

	rendered, err := renderExplainForTest(enableExplainKV(), segments, leaves, nil, nil, func([]int64) map[int64]string { return names })
	require.NoError(t, err)
	assert.Contains(t, rendered, "index title_ngram (ngram):")

	rendered, err = renderExplainForTest(enableJSONExplainKV(), segments, leaves, nil, nil, func([]int64) map[int64]string { return names })
	require.NoError(t, err)
	assert.Contains(t, rendered, `"index_name":"title_ngram"`)
	assert.NotContains(t, rendered, "index_id")

	// Built-in PK path (index_id=0, family="pk") renders as primary_key without RPC.
	pkLeaves := map[int64]explain.LeafInfo{1: {Condition: "id == 5", Type: "equal", FieldID: 100, Field: "id"}}
	pkSegment := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      100,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments: 1,
				RowsIn:   100,
				RowsOut:  1,
				Conditions: []*explainpb.ExplainConditionStats{{
					ExprId:   1,
					FieldId:  100,
					Segments: 1,
					RowsIn:   100,
					IdxScan:  100,
					RowsOut:  1,
					Used: []*explainpb.ExplainIndexUseStats{{
						IndexId:  0,
						Family:   "pk",
						Segments: 1,
						IdxScan:  100,
					}},
				}},
			}},
		},
	}
	called := false
	pkRendered, err := renderExplainForTest(enableExplainKV(), []*explainpb.ExecutionExplain{pkSegment}, pkLeaves, nil, nil, func([]int64) map[int64]string {
		called = true
		return nil
	})
	require.NoError(t, err)
	assert.False(t, called)
	assert.Contains(t, pkRendered, "index primary_key (pk):")
}

func TestRenderExplainUnfilteredVectorSearch(t *testing.T) {
	unfilteredSeg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      1000,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_MVCC,
					Segments: 1,
					RowsIn:   1000,
					RowsOut:  990,
				},
				{
					Kind:     explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments: 1,
					RowsIn:   990,
					RowsOut:  10,
				},
			},
		},
	}
	rendered, err := renderExplainForTest(enableExplainKV(), []*explainpb.ExecutionExplain{unfilteredSeg}, nil, nil, nil, nil)
	require.NoError(t, err)
	assert.Contains(t, rendered, "[op 0] mvcc (segments=1, rows: 1000 -> 990)")
	assert.Contains(t, rendered, "[op 1] vector_search (segments=1, rows: 990 -> 10)")
}

func TestRenderExplainNestedCallExprPreservesField(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "address"}},
	}
	nestedCall := &planpb.Expr{
		Expr: &planpb.Expr_CallExpr{
			CallExpr: &planpb.CallExpr{
				FunctionName: "outer_fn",
				FunctionParameters: []*planpb.Expr{{
					Expr: &planpb.Expr_CallExpr{
						CallExpr: &planpb.CallExpr{
							FunctionName: "inner_fn",
							FunctionParameters: []*planpb.Expr{{
								Expr: &planpb.Expr_ColumnExpr{
									ColumnExpr: &planpb.ColumnExpr{
										Info: &planpb.ColumnInfo{FieldId: 101},
									},
								},
							}},
						},
					},
				}},
			},
		},
	}
	plan := &planpb.PlanNode{
		Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{Predicates: nestedCall},
		},
	}

	var next int64
	var leaves map[int64]explain.LeafInfo
	require.NoError(t, configureExplainPlanForTest(plan, enableExplainKV(), false, true, -1, schema, &next, &leaves))
	require.Contains(t, leaves, int64(1))
	assert.Equal(t, int64(101), leaves[1].FieldID)
	assert.Equal(t, "address", leaves[1].Field)
	assert.Equal(t, "outer_fn(...)", leaves[1].Condition)
}

func TestConfigureExplainPlanAndEmptyExprUntagged(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "title"}},
	}
	newPlan := func() *planpb.PlanNode {
		return &planpb.PlanNode{
			Node: &planpb.PlanNode_Query{
				Query: &planpb.QueryPlanNode{
					Predicates: &planpb.Expr{
						Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}},
					},
				},
			},
		}
	}

	// Empty user expression (hasUserExpr=false) enables explain without tagging
	// parser-synthesized AlwaysTrueExpr.
	var next int64
	var leaves map[int64]explain.LeafInfo
	plan := newPlan()
	require.NoError(t, configureExplainPlanForTest(plan, enableExplainKV(), false, false, -1, schema, &next, &leaves))
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelSummary, plan.GetPlanOptions().GetExplainLevel())
	assert.Equal(t, int64(0), plan.GetQuery().GetPredicates().GetExprId())
	assert.Empty(t, leaves)

	// Sub-search plan (subReqIndex >= 0) enables explain.
	subPlan := newPlan()
	require.NoError(t, configureExplainPlanForTest(subPlan, enableExplainKV(), false, false, 0, schema, &next, &leaves))
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelSummary, subPlan.GetPlanOptions().GetExplainLevel())

	// User-written AlwaysTrue ("1 == 1", hasUserExpr=true) tags AlwaysTrueExpr.
	plan = newPlan()
	require.NoError(t, configureExplainPlanForTest(plan, enableExplainKV(), false, true, -1, schema, &next, &leaves))
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelSummary, plan.GetPlanOptions().GetExplainLevel())
	assert.Equal(t, int64(1), plan.GetQuery().GetPredicates().GetExprId())
	assert.Len(t, leaves, 1)

	// Detail mode sets ExplainLevelDetail.
	require.NoError(t, configureExplainPlanForTest(subPlan, []*commonpb.KeyValuePair{{Key: ExplainKey, Value: explain.LevelDetail}}, false, true, 0, schema, &next, &leaves))
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelDetail, subPlan.GetPlanOptions().GetExplainLevel())

	// Requery / recall rerun resets ExplainLevel to None.
	require.NoError(t, configureExplainPlanForTest(subPlan, enableJSONExplainKV(), true, true, 0, schema, &next, &leaves))
	assert.Equal(t, planpb.ExplainLevel_ExplainLevelNone, subPlan.GetPlanOptions().GetExplainLevel())

	// HybridSearch sub-request search_params rejects explain / explain_format.
	assert.NoError(t, rejectSubSearchExplain(nil))
	assert.Error(t, rejectSubSearchExplain(enableExplainKV()))
	assert.Error(t, rejectSubSearchExplain([]*commonpb.KeyValuePair{{Key: ParamsKey, Value: `{"explain":"summary"}`}}))
	assert.Error(t, rejectSubSearchExplain([]*commonpb.KeyValuePair{{Key: ParamsKey, Value: `{"explain_format":"json"}`}}))
}

func TestExplainIndexNamesResolvesFromMixCoord(t *testing.T) {
	const collID = int64(42)
	mix := mocks.NewMockMixCoordClient(t)
	mix.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{
		CollectionID: collID,
	}).Return(&indexpb.ListIndexesResponse{
		Status: merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{
			{CollectionID: collID, FieldID: 101, IndexID: 9001, IndexName: "title_inv"},
			{CollectionID: collID, FieldID: 101, IndexID: 9002, IndexName: "title_ngram"},
		},
	}, nil).Once()

	node := &fakeHintNode{mix: mix}

	// Pre-fetched collectionIndexes (e.g. from index_hints PreExecute) resolves with zero RPCs.
	prefetched := &collectionIndexes{
		ByID: map[int64]*indexpb.IndexInfo{
			9009: {IndexID: 9009, IndexName: "prefetched_idx"},
		},
	}
	assert.Equal(t, map[int64]string{9009: "prefetched_idx"}, explainIndexNames(context.Background(), node, collID, prefetched, []int64{9009}))

	names := explainIndexNames(context.Background(), node, collID, nil, []int64{9001, 9002})
	assert.Equal(t, map[int64]string{
		9001: "title_inv",
		9002: "title_ngram",
	}, names)

	// Subsequent calls query ListIndexes directly so newly created indexes resolve immediately.
	mix.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{
		CollectionID: collID,
	}).Return(&indexpb.ListIndexesResponse{
		Status: merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{
			{CollectionID: collID, FieldID: 101, IndexID: 9001, IndexName: "title_inv"},
			{CollectionID: collID, FieldID: 101, IndexID: 9003, IndexName: "title_sort"},
		},
	}, nil).Once()
	refreshed := explainIndexNames(context.Background(), node, collID, nil, []int64{9003})
	assert.Equal(t, map[int64]string{9003: "title_sort"}, refreshed)
}

func TestExplainIndexNamesCallerTimeoutReturnsNil(t *testing.T) {
	const collID = int64(88)
	unblock := make(chan struct{})
	defer close(unblock)

	mix := mocks.NewMockMixCoordClient(t)
	mix.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{
		CollectionID: collID,
	}).RunAndReturn(func(ctx context.Context, _ *indexpb.ListIndexesRequest, _ ...grpc.CallOption) (*indexpb.ListIndexesResponse, error) {
		select {
		case <-unblock:
			return nil, context.Canceled
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}).Once()

	node := &fakeHintNode{mix: mix}
	callerCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	names := explainIndexNames(callerCtx, node, collID, nil, []int64{5001})
	assert.Nil(t, names)
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestDescribeExplainLeafPreservesTextMatchAndGIS(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:  101,
				Name:     "body",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "max_length", Value: "256"},
					{Key: "enable_match", Value: "true"},
				},
			},
			{FieldID: 102, Name: "geo", DataType: schemapb.DataType_Geometry},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	describe := func(exprStr string, tmpl map[string]*schemapb.TemplateValue) string {
		parsed, err := planparserv2.ParseExpr(helper, exprStr, tmpl)
		require.NoError(t, err)
		plan := &planpb.PlanNode{
			Node: &planpb.PlanNode_Query{
				Query: &planpb.QueryPlanNode{Predicates: parsed},
			},
		}
		var next int64
		var leaves map[int64]explain.LeafInfo
		require.NoError(t, configureExplainPlanForTest(plan, enableExplainKV(), false, true, -1, schema, &next, &leaves))
		require.Contains(t, leaves, int64(1))
		return leaves[1].Condition
	}

	assert.Equal(t, `phrase_match(body, "red fox", slop=1)`, describe(`phrase_match(body, "red fox", 1)`, nil))
	assert.Equal(t, `text_match(body, "red fox", minimum_should_match=2)`, describe(`text_match(body, "red fox", minimum_should_match=2)`, nil))
	assert.Equal(t, `text_match_fuzzy(body, "query", max_edit_distance=1)`, describe(`text_match_fuzzy(body, "query", max_edit_distance=1)`, nil))
	assert.Equal(t, `geo dwithin "POINT (12.34 56.78)" distance=25`, describe(`st_dwithin(geo, {pt}, 25)`, map[string]*schemapb.TemplateValue{
		"pt": {Val: &schemapb.TemplateValue_StringVal{StringVal: "POINT (12.34 56.78)"}},
	}))
}

func TestConcurrentEmptyRetrievePlanExplainTaggingIsRaceFree(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Name: "test_empty_expr",
		Fields: []*schemapb.FieldSchema{{
			FieldID:      100,
			Name:         "pk",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	const workers = 32
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		workerID := int64(i * 10)
		go func() {
			defer wg.Done()
			plan, err := planparserv2.CreateRetrievePlan(helper, "", nil)
			require.NoError(t, err)
			next := workerID
			var leaves map[int64]explain.LeafInfo
			require.NoError(t, configureExplainPlanForTest(plan, enableExplainKV(), false, true, -1, schema, &next, &leaves))
			raw, err := proto.Marshal(plan)
			require.NoError(t, err)
			var decoded planpb.PlanNode
			require.NoError(t, proto.Unmarshal(raw, &decoded))
			assert.Equal(t, workerID+1, decoded.GetQuery().GetPredicates().GetExprId())
		}()
	}
	wg.Wait()
}

func TestExplainTrackerAttachPopulatesExplainResultWithoutMutatingStatus(t *testing.T) {
	status := merr.Success()
	var out *milvuspb.ExplainResult
	var tracker explainTracker

	require.NoError(t, tracker.attach(context.Background(), &out, nil, false, nil, 0, nil, nil))
	assert.Nil(t, out)
	assert.Empty(t, status.GetExtraInfo())

	var textTracker explainTracker
	require.NoError(t, textTracker.attach(context.Background(), &out, enableExplainKV(), false, nil, 0, nil, nil))
	require.NotNil(t, out)
	assert.Equal(t, explain.FormatText, out.GetFormat())
	assert.Equal(t, "query (segments=0 [sealed=0, growing=0], rows_total=0)\n", out.GetText())
	assert.Empty(t, status.GetExtraInfo())

	var jsonOut *milvuspb.ExplainResult
	var jsonTracker explainTracker
	require.NoError(t, jsonTracker.attach(context.Background(), &jsonOut, enableJSONExplainKV(), false, nil, 0, nil, nil))
	require.NotNil(t, jsonOut)
	assert.Equal(t, explain.FormatJSON, jsonOut.GetFormat())
	assert.JSONEq(t, `{"level":"summary","segments":0,"sealed_segments":0,"growing_segments":0,"rows_total":0}`, jsonOut.GetText())
}

func TestRewrittenTemplatedPredicatesRenderBoundValuesInExplain(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Name: "test_rewritten_templates",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "email", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "128"}}},
			{FieldID: 102, Name: "age", DataType: schemapb.DataType_Int64},
			{FieldID: 103, Name: "tags", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "16"}, {Key: "max_length", Value: "64"}}},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	templates := map[string]*schemapb.TemplateValue{
		"ea": {Val: &schemapb.TemplateValue_StringVal{StringVal: "alice@private.example"}},
		"eb": {Val: &schemapb.TemplateValue_StringVal{StringVal: "bob@private.example"}},
		"lo": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 31337}},
		"hi": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 99991}},
		"ta": {Val: &schemapb.TemplateValue_StringVal{StringVal: "tag_alpha_bound"}},
		"tb": {Val: &schemapb.TemplateValue_StringVal{StringVal: "tag_beta_bound"}},
	}

	exprStr := `(email == {ea} or email == {eb}) and (age > {lo} and age < {hi}) and (array_contains(tags, {ta}) or array_contains(tags, {tb}))`
	plan, err := planparserv2.CreateRetrievePlan(helper, exprStr, templates)
	require.NoError(t, err)

	var next int64
	var leaves map[int64]explain.LeafInfo
	require.NoError(t, configureExplainPlanForTest(plan, enableExplainKV(), false, true, -1, schema, &next, &leaves))
	require.Len(t, leaves, 3)

	var conds []*explainpb.ExplainConditionStats
	for id, info := range leaves {
		conds = append(conds, &explainpb.ExplainConditionStats{
			ExprId:          id,
			FieldId:         info.FieldID,
			Segments:        1,
			RawScanSegments: 1,
			RowsIn:          10,
			RawScan:         10,
			RowsOut:         2,
			Reasons: []*explainpb.ExplainDeclineStats{{
				Reason:   "no_index",
				Segments: 1,
				RawScan:  10,
			}},
		})
	}

	seg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      10,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:       explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments:   1,
				RowsIn:     10,
				RowsOut:    2,
				Conditions: conds,
			}},
		},
	}
	textOut, err := renderExplainForTest(enableExplainKV(), []*explainpb.ExecutionExplain{seg}, leaves, schema, nil, nil)
	require.NoError(t, err)
	assert.Contains(t, textOut, "alice@private.example")
	assert.Contains(t, textOut, "31337")
	assert.Contains(t, textOut, "tag_alpha_bound")
}

func TestDescribeExplainLeafMissingSchemaNeverEmitsFieldIdInAnyPosition(t *testing.T) {
	existsExpr := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{
		Info: &planpb.ColumnInfo{FieldId: 101, NestedPath: []string{"k"}},
	}}}
	arrLenExpr := &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 102},
		ArithOp:    planpb.ArithOpType_ArrayLength,
		Op:         planpb.OpType_GreaterThan,
		Value:      intLiteral(2),
	}}}
	inFieldExpr := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 103},
		IsInField:  true,
		Values:     []*planpb.GenericValue{intLiteral(5)},
	}}}
	cmpExpr := &planpb.Expr{Expr: &planpb.Expr_CompareExpr{CompareExpr: &planpb.CompareExpr{
		LeftColumnInfo:  &planpb.ColumnInfo{FieldId: 104},
		RightColumnInfo: &planpb.ColumnInfo{FieldId: 105},
		Op:              planpb.OpType_LessThan,
	}}}

	for _, e := range []*planpb.Expr{existsExpr, arrLenExpr, inFieldExpr, cmpExpr} {
		cond, _, _ := describeExplainLeaf(e, nil)
		assert.NotContains(t, cond, "field_10")
		assert.Contains(t, cond, "unknown")
	}

	fieldNames := map[int64]string{104: "a", 105: "b"}
	cond, kind, fid, userField := formatLeafExpr(cmpExpr, fieldNames, nil)
	assert.Equal(t, "a lessthan b", cond)
	assert.Equal(t, "compare", kind)
	assert.Zero(t, fid)
	assert.Empty(t, userField)
}

func TestRenderExplainZeroSegmentsAndBuildEmptyExplain(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Name: "test_zero_seg",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 103, Name: "price", DataType: schemapb.DataType_Int64},
		},
	}

	// Unfiltered 0-segment explain emits valid summary instead of "".
	textUnfiltered, err := renderExplainForTest(enableExplainKV(), nil, nil, schema, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, "query (segments=0 [sealed=0, growing=0], rows_total=0)\n", textUnfiltered)

	jsonUnfiltered, err := renderExplainForTest(enableJSONExplainKV(), nil, nil, schema, nil, nil)
	require.NoError(t, err)
	assert.JSONEq(t, `{"level":"summary","segments":0,"sealed_segments":0,"growing_segments":0,"rows_total":0}`, jsonUnfiltered)

	// Filtered 0-segment explain emits honest segments=0 without fabricating unexecuted operators.
	leaves := map[int64]explain.LeafInfo{
		1: {Condition: "price in (10, +inf)", Type: "range", FieldID: 103, Field: "price"},
	}
	textFiltered, err := renderExplainForTest(enableExplainKV(), nil, leaves, schema, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, "query (segments=0 [sealed=0, growing=0], rows_total=0)\n", textFiltered)

	// BuildEmptyExplain handles disabled, invalid, and early returns.
	emptyRes, err := BuildEmptyExplain(nil)
	require.NoError(t, err)
	assert.Nil(t, emptyRes)

	assert.Error(t, ValidateExplainParams([]*commonpb.KeyValuePair{{Key: ExplainKey, Value: "invalid"}}))
	assert.Error(t, ValidateExplainParams([]*commonpb.KeyValuePair{{Key: ExplainKey, Value: "trace"}}))
	assert.NoError(t, ValidateExplainParams([]*commonpb.KeyValuePair{{Key: ExplainKey, Value: "detail"}}))
	_, err = BuildEmptyExplain([]*commonpb.KeyValuePair{{Key: ExplainKey, Value: "trace"}})
	assert.Error(t, err)

	detailZeroRes, err := BuildEmptyExplain([]*commonpb.KeyValuePair{
		{Key: ExplainKey, Value: explain.LevelDetail},
		{Key: ExplainFormatKey, Value: explain.FormatJSON},
	})
	require.NoError(t, err)
	require.NotNil(t, detailZeroRes)
	assert.Equal(t, explain.FormatJSON, detailZeroRes.GetFormat())
	assert.JSONEq(t, `{"level":"detail","segments":0,"sealed_segments":0,"growing_segments":0,"rows_total":0}`, detailZeroRes.GetText())

	// Canceled request context skips index lookup instead of detaching via WithoutCancel.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	mockNode := &fakeHintNode{mix: mocks.NewMockMixCoordClient(t)}
	assert.Nil(t, explainIndexNames(canceledCtx, mockNode, 1, nil, []int64{9001}))

	emptyRes, err = BuildEmptyExplain(enableExplainKV())
	require.NoError(t, err)
	require.NotNil(t, emptyRes)
	assert.Equal(t, explain.FormatText, emptyRes.GetFormat())
	assert.Equal(t, "query (segments=0 [sealed=0, growing=0], rows_total=0)\n", emptyRes.GetText())

	emptyJSONRes, err := BuildEmptyExplain(enableJSONExplainKV())
	require.NoError(t, err)
	require.NotNil(t, emptyJSONRes)
	assert.Equal(t, explain.FormatJSON, emptyJSONRes.GetFormat())
	assert.JSONEq(t, `{"level":"summary","segments":0,"sealed_segments":0,"growing_segments":0,"rows_total":0}`, emptyJSONRes.GetText())
}

func TestRenderExplainPreservesProxyASTTreeAndFunnelOrder(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "ast_tree",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "64"}}},
			{FieldID: 102, Name: "price", DataType: schemapb.DataType_Int64},
			{FieldID: 103, Name: "stock", DataType: schemapb.DataType_Int64},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	// PlanNode AST: (title == "pro" OR title like "%max%") AND NOT (stock in [1, 2])
	// When NOT (stock in [1, 2]) runs first (rows_in=200) and the OR block runs
	// on the 90 survivors (title=="pro" rows_in=90 -> title contains "max" rows_in=60),
	// rendering preserves the logical tree while ordering commutative AND/OR
	// children by rows_in descending.
	plan, err := planparserv2.CreateRetrievePlan(helper, `(title == "pro" or title like "%max%") and not (stock in [1, 2])`, nil)
	require.NoError(t, err)

	var next int64
	var leaves map[int64]explain.LeafInfo
	var asts map[int]explain.PlanAST
	require.NoError(t, configureExplainPlanWithASTForTest(plan, enableExplainKV(), false, true, -1, schema, &next, &leaves, &asts))
	require.Len(t, leaves, 3)

	var maxID, proID, stockID int64
	for id, info := range leaves {
		switch {
		case strings.Contains(info.Condition, "contains"):
			maxID = id
		case strings.Contains(info.Condition, "== \"pro\""):
			proID = id
		default:
			stockID = id
		}
	}

	seg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        2,
			SealedSegments:  1,
			GrowingSegments: 1,
			RowsTotal:       200,
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments: 2,
				RowsIn:   200,
				RowsOut:  50,
				Conditions: []*explainpb.ExplainConditionStats{
					{
						ExprId:   maxID,
						FieldId:  101,
						Segments: 2,
						RowsIn:   60,
						RowsOut:  20,
					},
					{
						ExprId:   proID,
						FieldId:  101,
						Segments: 2,
						RowsIn:   90,
						RowsOut:  30,
					},
					{
						ExprId:   stockID,
						FieldId:  103,
						Segments: 2,
						RowsIn:   200,
						RowsOut:  110,
					},
				},
			}},
		},
	}

	textOut, err := renderExplainWithASTForTest(enableExplainKV(), []*explainpb.ExecutionExplain{seg}, leaves, asts, schema, nil, nil)
	require.NoError(t, err)
	assert.Contains(t, textOut, "query (segments=2 [sealed=1, growing=1], rows_total=200)")
	assert.Contains(t, textOut, "    not:\n      expr: stock in [1, 2]")
	assert.Contains(t, textOut, "    or:\n      expr: title == \"pro\"")
	assert.Less(t, strings.Index(textOut, "not:\n"), strings.Index(textOut, "or:\n"))
	assert.Less(t, strings.Index(textOut, `title == "pro"`), strings.Index(textOut, `title contains "max"`))

	jsonOut, err := renderExplainWithASTForTest(enableJSONExplainKV(), []*explainpb.ExecutionExplain{seg}, leaves, asts, schema, nil, nil)
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &decoded))
	ops := decoded["operators"].([]any)
	require.Len(t, ops, 1)
	conds := ops[0].(map[string]any)["conditions"].([]any)
	require.Len(t, conds, 2)
	notNode := conds[0].(map[string]any)
	assert.Equal(t, "not", notNode["logic"])
	orNode := conds[1].(map[string]any)
	assert.Equal(t, "or", orNode["logic"])
	orChildren := orNode["children"].([]any)
	require.Len(t, orChildren, 2)
	assert.Equal(t, `title == "pro"`, orChildren[0].(map[string]any)["condition"])
	assert.Equal(t, `title contains "max"`, orChildren[1].(map[string]any)["condition"])
}

func TestExplainIndexHintsDiagnostics(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Name: "test_explain_hints",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "title", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "price", DataType: schemapb.DataType_Int64},
			{FieldID: 103, Name: "meta", DataType: schemapb.DataType_JSON},
			{
				FieldID:  104,
				Name:     "vec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "4"},
				},
			},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	mix := mocks.NewMockMixCoordClient(t)
	mix.EXPECT().ListIndexes(mock.Anything, mock.Anything).Return(&indexpb.ListIndexesResponse{
		Status: merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{
			{FieldID: 101, IndexID: 5001, IndexName: "idx_title_ng4"},
			{FieldID: 101, IndexID: 5002, IndexName: "idx_title_inv"},
			{FieldID: 102, IndexID: 5003, IndexName: "idx_price_sort"},
			{
				FieldID:   101,
				IndexID:   5004,
				IndexName: "idx_title_hidden",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexVisibleKey, Value: "false"},
				},
			},
			{FieldID: 104, IndexID: 5006, IndexName: "idx_vec_hnsw"},
		},
	}, nil)
	node := &fakeHintNode{mix: mix}

	plan, err := planparserv2.CreateRetrievePlan(helper, `title == "foo"`, nil)
	require.NoError(t, err)

	params := []*commonpb.KeyValuePair{
		{Key: ExplainKey, Value: "summary"},
		{Key: ExplainFormatKey, Value: "text"},
		{
			Key:   IndexHintsKey,
			Value: `["idx_typo", "idx_title_ng4", "idx_vec_hnsw", "idx_title_hidden", "idx_price_sort"]`,
		},
	}

	var tracker explainTracker
	cfg, err := tracker.config(params)
	require.NoError(t, err)
	configureExplainPlan(plan, cfg, false, true, -1, schema, &tracker.nextExprID, &tracker.leaves, &tracker.asts)
	hintRes, err := applyQueryIndexHint(context.Background(), node, 10, schema, plan, params)
	require.NoError(t, err)
	require.NotNil(t, hintRes)
	tracker.colIndexes = hintRes.colIndexes
	tracker.hints = hintRes.explainHints

	seg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:        3,
			SealedSegments:  2,
			GrowingSegments: 1,
			RowsTotal:       60000,
			Hints: []*explainpb.ExplainHintStats{{
				IndexId:      5001,
				UsedSegments: 0,
				Unused: []*explainpb.ExplainHintReasonStats{
					{Reason: "growing", Segments: 1},
					{Reason: "unsupported_op", Segments: 2},
				},
			}},
			Operators: []*explainpb.ExplainOpStats{{
				Kind:     explainpb.ExplainOp_EXPLAIN_OP_FILTER,
				Segments: 3,
				RowsIn:   60000,
				RowsOut:  12,
				Conditions: []*explainpb.ExplainConditionStats{{
					ExprId:          1,
					FieldId:         101,
					Segments:        3,
					RawScanSegments: 1,
					RowsIn:          60000,
					RowsOut:         12,
					IdxScan:         50000,
					RawScan:         10000,
					Used: []*explainpb.ExplainIndexUseStats{{
						IndexId:  5002,
						Family:   "inverted",
						Segments: 2,
						IdxScan:  50000,
					}},
					Reasons: []*explainpb.ExplainDeclineStats{{
						Reason:   "growing",
						Segments: 1,
						RawScan:  10000,
					}},
				}},
			}},
		},
	}

	var textRes *milvuspb.ExplainResult
	require.NoError(t, tracker.attach(context.Background(), &textRes, params, false, node, 10, schema, []*explainpb.ExecutionExplain{seg}))
	require.NotNil(t, textRes)
	assert.Contains(t, textRes.GetText(),
		"  hints:\n"+
			"    idx_typo: ignored (unknown_index)\n"+
			"    idx_title_ng4: used_segments=0, unused=[unsupported_op=2, growing=1]\n"+
			"    idx_vec_hnsw: ignored (vector_index)\n"+
			"    idx_title_hidden: ignored (invisible_index)\n"+
			"    idx_price_sort: ignored (unreferenced)\n")

	tracker.cfgParsed = false
	jsonParams := []*commonpb.KeyValuePair{
		{Key: ExplainKey, Value: "summary"},
		{Key: ExplainFormatKey, Value: "json"},
	}
	var jsonRes *milvuspb.ExplainResult
	require.NoError(t, tracker.attach(context.Background(), &jsonRes, jsonParams, false, node, 10, schema, []*explainpb.ExecutionExplain{seg}))
	require.NotNil(t, jsonRes)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(jsonRes.GetText()), &decoded))
	hintsArr, ok := decoded["hints"].([]any)
	require.True(t, ok)
	require.Len(t, hintsArr, 5)
	assert.Equal(t, "idx_typo", hintsArr[0].(map[string]any)["index_name"])
	assert.Equal(t, "unknown_index", hintsArr[0].(map[string]any)["ignored_reason"])
	_, hasUsedOnIgnored := hintsArr[0].(map[string]any)["used_segments"]
	assert.False(t, hasUsedOnIgnored)

	ngEntry := hintsArr[1].(map[string]any)
	assert.Equal(t, "idx_title_ng4", ngEntry["index_name"])
	assert.Equal(t, float64(0), ngEntry["used_segments"])

	// ListIndexes failure under non-strict mode records lookup_failed on every hint.
	failMix := mocks.NewMockMixCoordClient(t)
	failMix.EXPECT().ListIndexes(mock.Anything, mock.Anything).Return(nil, merr.WrapErrServiceInternalMsg("coord down"))
	failNode := &fakeHintNode{mix: failMix}
	failRes, err := applyQueryIndexHint(context.Background(), failNode, 11, schema, plan, []*commonpb.KeyValuePair{
		{Key: IndexHintsKey, Value: `["idx_a", "idx_b"]`},
	})
	require.NoError(t, err)
	require.NotNil(t, failRes)
	assert.Equal(t, []explain.HintSpec{
		{IndexName: "idx_a", IgnoredReason: "lookup_failed"},
		{IndexName: "idx_b", IgnoredReason: "lookup_failed"},
	}, failRes.explainHints)
}

func TestRenderExplainTimingAndPrefetchWaitInJSONAndText(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "title"}},
	}
	leaves := map[int64]explain.LeafInfo{
		3: {Condition: `title contains "%降噪%"`, Type: "contains", FieldID: 101, Field: "title"},
	}
	seg := &explainpb.ExecutionExplain{
		Group: &explainpb.ExplainSegmentGroup{
			Segments:       1,
			SealedSegments: 1,
			RowsTotal:      50000,
			Operators: []*explainpb.ExplainOpStats{
				{
					Kind:             explainpb.ExplainOp_EXPLAIN_OP_FILTER,
					Segments:         1,
					RowsIn:           50000,
					RowsOut:          31,
					Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 8_100_000, MinNs: 8_100_000, MaxNs: 8_100_000},
					PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 6_300_000, MinNs: 6_300_000, MaxNs: 6_300_000},
					Conditions: []*explainpb.ExplainConditionStats{{
						ExprId:       3,
						FieldId:      101,
						Segments:     1,
						RowsIn:       50000,
						IdxScan:      50000,
						RawScan:      31,
						RowsOut:      31,
						EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
						PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 6_500_000, MinNs: 6_500_000, MaxNs: 6_500_000},
						Used: []*explainpb.ExplainIndexUseStats{{
							IndexId:      459123456789100001,
							Family:       "ngram",
							Segments:     1,
							IdxScan:      50000,
							RawScan:      31,
							RowsSegments: 1,
							RowsIn:       50000,
							RowsOut:      31,
							EvalTime:     &explainpb.ExplainTimeAccum{Count: 1, SumNs: 1_500_000, MinNs: 1_500_000, MaxNs: 1_500_000},
							PrefetchTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 6_500_000, MinNs: 6_500_000, MaxNs: 6_500_000},
						}},
					}},
				},
				{
					Kind:             explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH,
					Segments:         1,
					RowsIn:           31,
					RowsOut:          10,
					Time:             &explainpb.ExplainTimeAccum{Count: 1, SumNs: 4_200_000, MinNs: 4_200_000, MaxNs: 4_200_000},
					PrefetchWaitTime: &explainpb.ExplainTimeAccum{Count: 1, SumNs: 0, MinNs: 0, MaxNs: 0},
				},
			},
		},
	}

	textOut, err := renderExplainForTest(enableExplainKV(), []*explainpb.ExecutionExplain{seg}, leaves, schema, nil, func([]int64) map[int64]string {
		return map[int64]string{459123456789100001: "title_ngram"}
	})
	require.NoError(t, err)
	assert.Contains(t, textOut, "[op 0] filter (segments=1, rows: 50000 -> 31, time=8.1ms, prefetch_wait=6.3ms)")
	assert.Contains(t, textOut, `expr: title contains "%降噪%" (segments=1, rows: 50000 -> 31, idx_scan=50000, raw_scan=31, eval=1.5ms, prefetch=6.5ms)`)
	assert.Contains(t, textOut, "index title_ngram (ngram): segments=1, rows: 50000 -> 31, idx_scan=50000, raw_scan=31, eval=1.5ms, prefetch=6.5ms")
	assert.Contains(t, textOut, "[op 1] vector_search (segments=1, rows: 31 -> 10, time=4.2ms)")

	jsonOut, err := renderExplainForTest(enableJSONExplainKV(), []*explainpb.ExecutionExplain{seg}, leaves, schema, nil, func([]int64) map[int64]string {
		return map[int64]string{459123456789100001: "title_ngram"}
	})
	require.NoError(t, err)
	assert.Contains(t, jsonOut, `"time_ns":{"sum_ns":8100000,"min_ns":8100000,"avg_ns":8100000,"max_ns":8100000}`)
	assert.Contains(t, jsonOut, `"prefetch_wait_time_ns":{"sum_ns":6300000,"min_ns":6300000,"avg_ns":6300000,"max_ns":6300000}`)
	assert.Contains(t, jsonOut, `"eval_time_ns":{"sum_ns":1500000,"min_ns":1500000,"avg_ns":1500000,"max_ns":1500000}`)
	assert.Contains(t, jsonOut, `"prefetch_time_ns":{"sum_ns":6500000,"min_ns":6500000,"avg_ns":6500000,"max_ns":6500000}`)
	assert.NotContains(t, jsonOut, "459123456789100001")
}

func TestRenderExplainDetailModeJSONAndTextNoInternalIDLeak(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "title"}},
	}
	leaves := map[int64]explain.LeafInfo{
		3: {Condition: `title contains "%降噪%"`, Type: "contains", FieldID: 101, Field: "title"},
	}

	fast := explainSegment()
	fast.Group.Operators[0].Time = &explainpb.ExplainTimeAccum{Count: 1, SumNs: 900_000, MinNs: 900_000, MaxNs: 900_000}
	fast.Group.SegmentStats = []*explainpb.ExplainSegmentStats{{
		SegmentId: 77001,
		RowsTotal: fast.Group.RowsTotal,
		Operators: fast.Group.Operators,
	}}

	slow := explainSegment()
	slow.Group.RowsTotal = 80000
	slow.Group.Operators[0].RowsIn = 80000
	slow.Group.Operators[0].Time = &explainpb.ExplainTimeAccum{Count: 1, SumNs: 9_500_000, MinNs: 9_500_000, MaxNs: 9_500_000}
	slow.Group.SegmentStats = []*explainpb.ExplainSegmentStats{{
		SegmentId: 77002,
		RowsTotal: slow.Group.RowsTotal,
		Operators: slow.Group.Operators,
	}}

	merged := explain.Merge(fast, slow)

	detailTextKV := []*commonpb.KeyValuePair{{Key: ExplainKey, Value: explain.LevelDetail}}
	detailJSONKV := []*commonpb.KeyValuePair{
		{Key: ExplainKey, Value: explain.LevelDetail},
		{Key: ExplainFormatKey, Value: explain.FormatJSON},
	}
	resolver := func([]int64) map[int64]string {
		return map[int64]string{459123456789100001: "title_ngram"}
	}

	textOut, err := renderExplainForTest(detailTextKV, []*explainpb.ExecutionExplain{merged}, leaves, schema, nil, resolver)
	require.NoError(t, err)
	assert.Contains(t, textOut, "  segments_detail (count=2):\n")
	assert.Contains(t, textOut, "    [segment 77002] sealed (rows_total=80000)\n")
	assert.Contains(t, textOut, "    [segment 77001] sealed (rows_total=50000)\n")
	assert.Less(t, strings.Index(textOut, "[segment 77002]"), strings.Index(textOut, "[segment 77001]"))
	assert.NotContains(t, textOut, "459123456789100001")

	jsonOut, err := renderExplainForTest(detailJSONKV, []*explainpb.ExecutionExplain{merged}, leaves, schema, nil, resolver)
	require.NoError(t, err)
	assert.Contains(t, jsonOut, `"level":"detail"`)
	assert.Contains(t, jsonOut, `"segment_id":77002`)
	assert.Contains(t, jsonOut, `"segment_id":77001`)
	assert.NotContains(t, jsonOut, "459123456789100001")
	assert.NotContains(t, jsonOut, `"expr_id"`)
	assert.NotContains(t, jsonOut, `"field_id"`)
	assert.NotContains(t, jsonOut, `"index_id"`)
	assert.NotContains(t, jsonOut, `"node_id"`)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &decoded))
	assert.Equal(t, "detail", decoded["level"])
	segDetails := decoded["segments_detail"].([]any)
	require.Len(t, segDetails, 2)
	seg0 := segDetails[0].(map[string]any)
	assert.Equal(t, float64(77002), seg0["segment_id"])
	op0 := seg0["operators"].([]any)[0].(map[string]any)
	cond0 := op0["conditions"].([]any)[0].(map[string]any)
	used0 := cond0["used"].([]any)[0].(map[string]any)
	assert.Equal(t, "title_ngram", used0["index_name"])
}
