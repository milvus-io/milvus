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

package dql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestStructOrderAfterMerge(t *testing.T) {
	label := &schemapb.FieldSchema{FieldID: 101, Name: "items[k]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar}
	value := &schemapb.FieldSchema{FieldID: 102, Name: "items[v]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float}
	schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{
		{Name: "items", Fields: []*schemapb.FieldSchema{label, value}},
	}}
	aggs, err := agg.NewAggregate("avg", 102, "avg(items[v])", schemapb.DataType_Float)
	require.NoError(t, err)
	q := &planpb.QueryPlanNode{GroupByFieldIds: []int64{101}, Aggregates: agg.AggregatesToPB(aggs)}
	plan := func(key string) (*aggregateOrder, error) {
		return planAggregateOrder(schema, q, []string{"avg(items[v])"}, []string{"items[k]"}, []string{key}, aggs)
	}
	order, err := plan("avg(items[v]):desc")
	require.NoError(t, err)
	require.Equal(t, 1, order.visible)
	require.Equal(t, []int{0, 1}, order.positions)
	require.Equal(t, schemapb.DataType_Double, order.fields[0].DataType)
	require.False(t, order.fields[0].Ascending)
	require.True(t, order.fields[1].Ascending)
	require.Equal(t, schemapb.DataType_VarChar, order.fields[1].DataType)
	order, err = plan("items[k]:desc")
	require.NoError(t, err)
	require.Equal(t, []int{1}, order.positions)
	_, err = plan("items[v]:asc")
	require.Error(t, err)
}

func TestStructCountRanksMergedGroups(t *testing.T) {
	key := &schemapb.FieldSchema{FieldID: 101, Name: "items[k]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{
		{Name: "items", Fields: []*schemapb.FieldSchema{key}},
	}}
	aggs, err := agg.NewAggregate("count", 0, "count(*)", schemapb.DataType_None)
	require.NoError(t, err)
	q := &planpb.QueryPlanNode{GroupByFieldIds: []int64{101}, Aggregates: agg.AggregatesToPB(aggs)}
	order, err := planAggregateOrder(schema, q, []string{"items[k]", "count(*)"}, []string{"items[k]"}, []string{"count(*):desc"}, aggs)
	require.NoError(t, err)
	field := func(values ...int64) *schemapb.FieldData {
		return &schemapb.FieldData{Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
		}}}
	}
	// Key 3 wins globally despite ranking second in both partial results.
	for offset, want := range [][]int64{{3}, {1}, {2}, {}, {}} {
		pipeline := buildOrderedAggregatePipeline(schema, 1, int64(offset), q.GroupByFieldIds, q.Aggregates, order)
		result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{
			{FieldsData: []*schemapb.FieldData{field(2, 3), field(9, 7)}},
			{FieldsData: []*schemapb.FieldData{field(1, 3), field(9, 7)}},
		})
		require.NoError(t, err)
		require.Len(t, result.GetFieldsData(), 2)
		require.Equal(t, "count(*)", result.GetFieldsData()[1].GetFieldName())
		require.NotNil(t, result.GetFieldsData()[1].GetScalars().GetLongData())
		require.Len(t, result.GetFieldsData()[1].GetScalars().GetLongData().GetData(), len(want))
		require.NotNil(t, result.GetFieldsData()[0].GetScalars().GetLongData())
		require.ElementsMatch(t, want, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	}
}

func TestAggregateOrderDispatch(t *testing.T) {
	require.False(t, needsAggregateOrder(nil, []string{"sum(v):desc"}))
	require.False(t, needsAggregateOrder([]string{"id"}, []string{"id:desc"}))
	require.False(t, needsAggregateOrder([]string{"id"}, []string{"id:asc", "sum(v):desc"}))
	require.True(t, needsAggregateOrder([]string{"id"}, []string{"id:asc", "sum(items[v]):desc"}))
	require.True(t, needsAggregateOrder([]string{"items[k]"}, []string{"count(*):desc"}))
	require.True(t, needsAggregateOrder([]string{"items[k]"}, []string{"items[k]:asc"}))
}

func orderedElementSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "items[v]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true},
		}}},
	}
}

func TestOrderedAggregateRanksFinalAverage(t *testing.T) {
	schema := orderedElementSchema()
	aggs, err := agg.NewAggregate("avg", 101, "avg(items[v])", schemapb.DataType_Int64)
	require.NoError(t, err)
	q := &planpb.QueryPlanNode{GroupByFieldIds: []int64{100}, Aggregates: agg.AggregatesToPB(aggs)}
	order, err := planAggregateOrder(schema, q, []string{"avg(items[v])"}, []string{"id"}, []string{"avg(items[v]):desc:nulls_last"}, aggs)
	require.NoError(t, err)
	field := func(v ...int64) *schemapb.FieldData {
		return &schemapb.FieldData{Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}}}}
	}
	// Key 1 has the largest sum and largest unweighted mean of shard
	// means. Key 2 has the largest final average, 8 versus 80/11.
	inputs := []*internalpb.RetrieveResults{
		{FieldsData: []*schemapb.FieldData{field(1, 2), field(40, 8), field(10, 1)}},
		{FieldsData: []*schemapb.FieldData{field(1), field(40), field(1)}},
	}
	for offset, expected := range [][]float64{{8}, {80.0 / 11}, {}} {
		pipeline := buildOrderedAggregatePipeline(schema, 1, int64(offset), q.GroupByFieldIds, q.Aggregates, order)
		output, err := pipeline.Execute(context.Background(), inputs)
		require.NoError(t, err)
		require.Len(t, output.GetFieldsData(), 1)
		col := output.GetFieldsData()[0]
		require.Equal(t, "avg(items[v])", col.GetFieldName())
		require.Equal(t, schemapb.DataType_Double, col.GetType())
		require.ElementsMatch(t, expected, col.GetScalars().GetDoubleData().GetData())
	}
}

func TestAggregateOrderWorkerLimitAndNulls(t *testing.T) {
	schema := orderedElementSchema()
	aggs, err := agg.NewAggregate("max", 101, "max(items[v])", schemapb.DataType_Int64)
	require.NoError(t, err)
	query := &planpb.QueryPlanNode{GroupByFieldIds: []int64{100}, Aggregates: agg.AggregatesToPB(aggs)}
	task := &QueryTask{
		schema:          &schemaInfo{CollectionSchema: schema},
		RetrieveRequest: &internalpb.RetrieveRequest{Limit: 2},
		request:         &milvuspb.QueryRequest{OutputFields: []string{"id", "max(items[v])"}},
		plan:            &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: query}},
		queryParams:     &queryParams{groupByFields: []string{"id"}, orderByFields: []string{"max(items[v]):desc:nulls_last"}, limit: 1, offset: 1},
		userAggregates:  aggs,
	}
	require.NoError(t, task.bindQueryOrder())
	require.EqualValues(t, typeutil.Unlimited, task.GetLimit())
	require.Empty(t, task.GetOrderByFields())
	require.Empty(t, query.GetOrderByFields())
	require.EqualValues(t, 1, task.queryParams.limit)
	require.EqualValues(t, 1, task.queryParams.offset)
	field := func(v ...int64) *schemapb.FieldData {
		return &schemapb.FieldData{Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}}}}
	}
	values := field(0, 7)
	typeutil.SetFieldDataValidData(values, []bool{false, true})
	pipeline := buildOrderedAggregatePipeline(schema, 1, 1, query.GetGroupByFieldIds(), query.GetAggregates(), task.resultOrder)
	page, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{{FieldsData: []*schemapb.FieldData{field(1, 2), values}}})
	require.NoError(t, err)
	require.Len(t, page.GetFieldsData(), 2)
	require.Equal(t, []int64{1}, page.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(page.GetFieldsData()[1]))
}

func TestAggregateOrderExtremaBudget(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", Fields: []*schemapb.FieldSchema{
			{FieldID: 102, Name: "items[v]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float},
		}}},
	}
	for _, tc := range []struct {
		op, dir, key string
		want         int64
	}{
		{"max", "desc", "", 2520},
		{"min", "asc", "id:asc", 2520},
		{"max", "desc", "id:desc", 0},
		{"max", "asc", "", 0},
		{"min", "desc", "", 0},
		{"avg", "desc", "", 0},
		{"sum", "desc", "", 0},
		{"count", "desc", "", 0},
	} {
		expression := tc.op + "(items[v])"
		aggs, err := agg.NewAggregate(tc.op, 102, expression, schemapb.DataType_Float)
		require.NoError(t, err)
		q := &planpb.QueryPlanNode{GroupByFieldIds: []int64{100}, Aggregates: agg.AggregatesToPB(aggs)}
		specs := []string{expression + ":" + tc.dir}
		if tc.key != "" {
			specs = append(specs, tc.key)
		}
		order, err := planAggregateOrder(schema, q, []string{expression}, []string{"id"}, specs, aggs)
		require.NoError(t, err)
		order.hintExtrema(q, -1)
		require.Zero(t, q.Aggregates[0].GetExtremaTopk())
		order.hintExtrema(q, 2520)
		require.Equal(t, tc.want, q.Aggregates[0].GetExtremaTopk(), specs)
		require.Empty(t, q.GetOrderByFields())
	}
}
