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

package agg

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestStructAggregationProjection(t *testing.T) {
	ok, op, path := MatchAggregationExpression("MAX(items[price])")
	require.True(t, ok)
	require.Equal(t, "max", op)
	require.Equal(t, "items[price]", path)
	for _, bad := range []string{"sum(items[])", "min(items[price][other])", "avg(items[price)"} {
		matched, _, _ := MatchAggregationExpression(bad)
		require.False(t, matched)
	}
	group := &schemapb.FieldSchema{FieldID: 101, Name: "items[name]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar}
	value := &schemapb.FieldSchema{FieldID: 102, Name: path, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float}
	schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{
		{Name: "items", Fields: []*schemapb.FieldSchema{group, value}},
	}}
	reducer := NewGroupAggReducer([]int64{101}, []*planpb.Aggregate{{Op: planpb.AggregateOp_max, FieldId: 102}}, -1, schema)
	empty, err := reducer.emptyFields()
	require.NoError(t, err)
	require.Equal(t, schemapb.DataType_VarChar, empty[0].GetType())
	require.Equal(t, schemapb.DataType_Float, empty[1].GetType())
	_, err = reducer.DecodePartial(empty, 0)
	require.NoError(t, err)
	require.Equal(t, schemapb.DataType_Array, group.GetDataType())
	require.Equal(t, schemapb.DataType_Array, ProjectionType(&schemapb.FieldSchema{Name: "array", DataType: schemapb.DataType_Array}))
}

func TestValidateElementScope(t *testing.T) {
	child := func(name string, id int64) *schemapb.StructArrayFieldSchema {
		return &schemapb.StructArrayFieldSchema{Name: name, Fields: []*schemapb.FieldSchema{{FieldID: id, Name: name + "[v]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float}}}
	}
	schema := &schemapb.CollectionSchema{
		Fields:            []*schemapb.FieldSchema{{FieldID: 100, Name: "id"}, {FieldID: 101, Name: "duration"}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{child("items", 102), child("other", 103)},
	}
	schema.StructArrayFields[0].Fields = append(schema.StructArrayFields[0].Fields,
		&schemapb.FieldSchema{FieldID: 104, Name: "items[tags]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array})
	for _, tc := range []struct {
		name    string
		key     int64
		fields  []int64
		filter  string
		invalid bool
	}{
		{"parent keys", 100, []int64{102}, "", false},
		{"ordinary aggregation", 100, []int64{101, 0}, "", false},
		{"child grouping", 102, []int64{0}, "", false},
		{"explicit element count", 100, []int64{102, 0}, "items", false},
		{"ambiguous count", 100, []int64{102, 0}, "", true},
		{"repeated parent measure", 102, []int64{101}, "", true},
		{"sibling arrays", 102, []int64{103}, "", true},
		{"nested array", 104, []int64{0}, "", true},
		{"wrong filter", 100, []int64{102}, "other", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &planpb.QueryPlanNode{GroupByFieldIds: []int64{tc.key}}
			for _, id := range tc.fields {
				q.Aggregates = append(q.Aggregates, &planpb.Aggregate{Op: planpb.AggregateOp_count, FieldId: id})
			}
			if tc.filter != "" {
				q.Predicates = &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: tc.filter}}}
			}
			err := ValidateElementScope(schema, q)
			if tc.invalid {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
