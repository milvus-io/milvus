// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package planparserv2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestNestedAndWithWrapperPredicatePreservation(t *testing.T) {
	schema := newTestSchema(true)
	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)

	fieldID := func(name string) int64 {
		f, err := schemaHelper.GetFieldFromName(name)
		require.NoError(t, err)
		return f.GetFieldID()
	}

	t.Run("nested element_filter preserves outer and inner predicates", func(t *testing.T) {
		expr, err := ParseExpr(schemaHelper, "Int64Field > 1 && (Int32Field == 7 && ELEMENT_FILTER(struct_array, $[sub_int] == 1))", nil)
		require.NoError(t, err)

		ef := expr.GetElementFilterExpr()
		require.NotNil(t, ef)
		pred := ef.GetPredicate().GetBinaryExpr()
		require.NotNil(t, pred)
		require.Equal(t, planpb.BinaryExpr_LogicalAnd, pred.GetOp())
		require.Equal(t, fieldID("Int64Field"), pred.GetLeft().GetUnaryRangeExpr().GetColumnInfo().GetFieldId())
		require.Equal(t, fieldID("Int32Field"), pred.GetRight().GetUnaryRangeExpr().GetColumnInfo().GetFieldId())
	})

	collectAndFieldIDs := func(e *planpb.Expr) []int64 {
		var ids []int64
		var walk func(*planpb.Expr)
		walk = func(node *planpb.Expr) {
			if node == nil {
				return
			}
			if bin := node.GetBinaryExpr(); bin != nil {
				require.Equal(t, planpb.BinaryExpr_LogicalAnd, bin.GetOp())
				walk(bin.GetLeft())
				walk(bin.GetRight())
				return
			}
			if ur := node.GetUnaryRangeExpr(); ur != nil {
				ids = append(ids, ur.GetColumnInfo().GetFieldId())
			}
		}
		walk(e)
		return ids
	}

	t.Run("triple nested element_filter preserves all outer predicates", func(t *testing.T) {
		expr, err := ParseExpr(schemaHelper, "Int64Field > 1 && (Int32Field == 7 && (Int16Field == 3 && ELEMENT_FILTER(struct_array, $[sub_int] == 1)))", nil)
		require.NoError(t, err)

		ef := expr.GetElementFilterExpr()
		require.NotNil(t, ef)
		require.ElementsMatch(t,
			[]int64{fieldID("Int64Field"), fieldID("Int32Field"), fieldID("Int16Field")},
			collectAndFieldIDs(ef.GetPredicate()),
		)
	})

	t.Run("nested random_sample preserves outer and inner predicates", func(t *testing.T) {
		expr, err := ParseExpr(schemaHelper, "Int64Field > 1 && (Int32Field == 7 && random_sample(0.5))", nil)
		require.NoError(t, err)

		rs := expr.GetRandomSampleExpr()
		require.NotNil(t, rs)
		pred := rs.GetPredicate().GetBinaryExpr()
		require.NotNil(t, pred)
		require.Equal(t, planpb.BinaryExpr_LogicalAnd, pred.GetOp())
		require.Equal(t, fieldID("Int64Field"), pred.GetLeft().GetUnaryRangeExpr().GetColumnInfo().GetFieldId())
		require.Equal(t, fieldID("Int32Field"), pred.GetRight().GetUnaryRangeExpr().GetColumnInfo().GetFieldId())
	})

	t.Run("nested element_filter propagates and fills templates in outer or inner predicate", func(t *testing.T) {
		templates := map[string]*schemapb.TemplateValue{
			"x": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 7}},
		}
		for _, raw := range []string{
			"Int64Field == {x} && (Int32Field == 1 && ELEMENT_FILTER(struct_array, $[sub_int] == 1))",
			"Int64Field == 1 && (Int32Field == {x} && ELEMENT_FILTER(struct_array, $[sub_int] == 1))",
		} {
			node, err := CreateRetrievePlan(schemaHelper, raw, templates)
			require.NoError(t, err)
			pred := node.GetQuery().GetPredicates().GetElementFilterExpr().GetPredicate().GetBinaryExpr()
			require.NotNil(t, pred, raw)
			require.Equal(t, planpb.BinaryExpr_LogicalAnd, pred.GetOp())
		}
	})

	t.Run("rejects element_filter combined via OR in both ParseExpr and ParseExprTemplate", func(t *testing.T) {
		invalidExprs := []string{
			"Int64Field > 1 || ELEMENT_FILTER(struct_array, $[sub_int] == 1)",
			"ELEMENT_FILTER(struct_array, $[sub_int] == 1) || Int64Field > 1",
			"(Int64Field > 1 || ELEMENT_FILTER(struct_array, $[sub_int] == 1)) && Int32Field == 7",
			"not (Int64Field > 1 || ELEMENT_FILTER(struct_array, $[sub_int] == 1))",
			"(Int64Field > 1 || ELEMENT_FILTER(struct_array, $[sub_int] == 1)) && ELEMENT_FILTER(struct_array, $[sub_int] == 2)",
		}
		for _, raw := range invalidExprs {
			_, err := ParseExpr(schemaHelper, raw, nil)
			require.Error(t, err, "ParseExpr should reject %s", raw)
			_, err = ParseExprTemplate(schemaHelper, raw, nil)
			require.Error(t, err, "ParseExprTemplate should reject %s", raw)
		}
	})

	t.Run("allows element_filter with boolean literal OR folding and passes placement guard", func(t *testing.T) {
		for _, raw := range []string{
			"false || ELEMENT_FILTER(struct_array, $[sub_int] == 1)",
			"ELEMENT_FILTER(struct_array, $[sub_int] == 1) || false",
		} {
			expr, err := ParseExpr(schemaHelper, raw, nil)
			require.NoError(t, err, raw)
			require.NotNil(t, expr.GetElementFilterExpr(), raw)
		}

		expr, err := ParseExpr(schemaHelper, "true || ELEMENT_FILTER(struct_array, $[sub_int] == 1)", nil)
		require.NoError(t, err)
		require.Nil(t, expr.GetElementFilterExpr())

		templates := map[string]*schemapb.TemplateValue{
			"x": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 1}},
		}
		expr, err = ParseExpr(schemaHelper, "true || ELEMENT_FILTER(struct_array, $[sub_int] == {x})", templates)
		require.NoError(t, err)
		require.Nil(t, expr.GetElementFilterExpr())
	})
}
