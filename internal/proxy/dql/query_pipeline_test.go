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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func testSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: "timestamp", DataType: schemapb.DataType_Int64},
		},
	}
}

func testSchemaWithStructArray() *schemapb.CollectionSchema {
	schema := testSchema()
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{
		{
			FieldID: 200,
			Name:    "items",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:     201,
					Name:        "items[tag]",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_VarChar,
				},
			},
		},
	}
	return schema
}

func makeTestIntIDs(ids []int64) *schemapb.IDs {
	return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}
}

func makeTestInt64Field(fieldID int64, name string, vals []int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldId:   fieldID,
		FieldName: name,
		Type:      schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: vals}},
			},
		},
	}
}

// =========================================================================
// Plain query pipeline
// =========================================================================

func TestNewQueryPipeline_Plain(t *testing.T) {
	schema := testSchema()
	pipeline, err := NewQueryPipeline(
		schema, 3, 0, reduce.IReduceNoOrder,
		nil, nil, nil, nil,
		[]int64{100, 101},
		nil, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, pipeline)

	// Two results sorted by PK
	r1 := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{1, 3}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", []int64{1, 3}),
			makeTestInt64Field(101, "val", []int64{10, 30}),
			makeTestInt64Field(common.TimeStampField, "timestamp", []int64{100, 100}),
		},
	}
	r2 := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{2, 4}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", []int64{2, 4}),
			makeTestInt64Field(101, "val", []int64{20, 40}),
			makeTestInt64Field(common.TimeStampField, "timestamp", []int64{100, 100}),
		},
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r1, r2})
	require.NoError(t, err)
	assert.NotNil(t, result)
	// Should have 2 field columns (pk, val) — timestamp is dropped by complementFieldOperator
	assert.Equal(t, 2, len(result.GetFieldsData()))
}

func TestNewQueryPipeline_Plain_ComplementFields(t *testing.T) {
	schema := testSchema()
	pipeline, err := NewQueryPipeline(
		schema, 2, 0, reduce.IReduceNoOrder,
		nil, nil, nil, nil,
		[]int64{100, 101},
		nil, nil,
	)
	require.NoError(t, err)

	// Input without FieldName set (simulates segcore output)
	r := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{1, 2}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "", []int64{1, 2}),
			makeTestInt64Field(101, "", []int64{10, 20}),
			makeTestInt64Field(common.TimeStampField, "", []int64{100, 100}),
		},
	}
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r})
	require.NoError(t, err)

	// complementFieldOperator should set FieldName from schema and drop timestamp
	for _, fd := range result.GetFieldsData() {
		assert.NotEmpty(t, fd.GetFieldName(), "FieldName should be set by complementFieldOperator")
		assert.NotEqual(t, int64(common.TimeStampField), fd.GetFieldId(), "timestamp should be dropped")
	}
}

// =========================================================================
// ORDER BY pipeline
// =========================================================================

func TestNewQueryPipeline_OrderBy(t *testing.T) {
	schema := testSchema()
	orderByFields := []*orderby.OrderByField{
		orderby.NewOrderByField(101, "val", schemapb.DataType_Int64),
	}
	pipeline, err := NewQueryPipeline(
		schema, 3, 0, reduce.IReduceNoOrder,
		orderByFields, nil, nil, nil,
		[]int64{100, 101},
		nil, nil,
	)
	require.NoError(t, err)

	// Two shard results, unsorted by val
	r1 := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{1, 2}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", []int64{1, 2}),
			makeTestInt64Field(101, "val", []int64{30, 10}),
			makeTestInt64Field(common.TimeStampField, "timestamp", []int64{100, 100}),
		},
	}
	r2 := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{3, 4}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", []int64{3, 4}),
			makeTestInt64Field(101, "val", []int64{20, 5}),
			makeTestInt64Field(common.TimeStampField, "timestamp", []int64{100, 100}),
		},
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r1, r2})
	require.NoError(t, err)
	assert.NotNil(t, result)
	// Timestamp should be dropped
	for _, fd := range result.GetFieldsData() {
		assert.NotEqual(t, int64(common.TimeStampField), fd.GetFieldId())
	}
}

func TestNewQueryPipeline_OrderBy_WithOffset(t *testing.T) {
	schema := testSchema()
	orderByFields := []*orderby.OrderByField{
		orderby.NewOrderByField(101, "val", schemapb.DataType_Int64),
	}
	pipeline, err := NewQueryPipeline(
		schema, 2, 1, reduce.IReduceNoOrder, // limit=2, offset=1
		orderByFields, nil, nil, nil,
		[]int64{100, 101},
		nil, nil,
	)
	require.NoError(t, err)

	r := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{1, 2, 3}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", []int64{1, 2, 3}),
			makeTestInt64Field(101, "val", []int64{30, 10, 20}),
			makeTestInt64Field(common.TimeStampField, "timestamp", []int64{100, 100, 100}),
		},
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r})
	require.NoError(t, err)
	assert.NotNil(t, result)
}

// The sort key column of a JSON path orders the shard results, and the offset
// applies to the global order. The column must not reach the user.
func TestNewQueryPipeline_OrderByJSONPath(t *testing.T) {
	schema := testSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "meta", DataType: schemapb.DataType_JSON})
	fields, err := translateOrderByFields([]string{`meta["price"]:desc:nulls_last`}, nil, schema)
	require.NoError(t, err)
	orderByFields, err := orderby.ConvertFromPlanOrderByFields(fields, schema)
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(
		schema, 2, 1, reduce.IReduceNoOrder, // limit=2, offset=1
		orderByFields, nil, nil, nil,
		[]int64{101, 100},
		nil, nil,
	)
	require.NoError(t, err)

	shard := func(ids, vals []int64, keys []string, valid []bool) *internalpb.RetrieveResults {
		return &internalpb.RetrieveResults{
			Ids: makeTestIntIDs(ids),
			FieldsData: []*schemapb.FieldData{
				makeTestInt64Field(100, "pk", ids),
				{
					FieldId: fields[0].GetFieldId(), Type: schemapb.DataType_VarChar, ValidData: valid,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: keys}},
					}},
				},
				makeTestInt64Field(101, "val", vals),
				makeTestInt64Field(common.TimeStampField, "timestamp", make([]int64, len(ids))),
			},
		}
	}
	// Descending order over the shards: 4, 1, 3, 5, then the row without a value.
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{
		shard([]int64{1, 2}, []int64{10, 20}, []string{"n2800000109007199254740993", ""}, []bool{true, false}),
		shard([]int64{4, 3, 5}, []int64{40, 30, 50},
			[]string{"sa", "n2800000109007199254740992", "n28000000115"}, []bool{true, true, true}),
	})
	require.NoError(t, err)
	require.Len(t, result.GetFieldsData(), 2)
	require.EqualValues(t, 101, result.GetFieldsData()[0].GetFieldId())
	require.Equal(t, []int64{10, 30}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	require.EqualValues(t, 100, result.GetFieldsData()[1].GetFieldId())
	require.Equal(t, []int64{1, 3}, result.GetFieldsData()[1].GetScalars().GetLongData().GetData())
}

// =========================================================================
// Empty results
// =========================================================================

func TestNewQueryPipeline_EmptyResult(t *testing.T) {
	schema := testSchema()
	pipeline, err := NewQueryPipeline(
		schema, 10, 0, reduce.IReduceNoOrder,
		nil, nil, nil, nil,
		[]int64{100, 101},
		nil, nil,
	)
	require.NoError(t, err)

	// Empty results
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{})
	require.NoError(t, err)
	assert.NotNil(t, result)
	// FillRetrieveResultIfEmpty should fill empty field data with schema
	assert.True(t, len(result.GetFieldsData()) > 0, "empty result should have field schema filled")
}

// =========================================================================
// GROUP BY pipeline
// =========================================================================

func TestNewQueryPipeline_GroupBy(t *testing.T) {
	schema := testSchema()

	// Build outputMap: user wants ["val", "count(*)"]
	// GROUP BY val, count(*) aggregation
	count, err := agg.NewAggregate("count", 500, "count(*)", 0)
	require.NoError(t, err)
	aggsBases := []agg.LogicalAggregate{count}
	outputMap, err := agg.NewAggregationFieldMap(
		[]string{"val", "count(*)"},
		[]string{"val"},
		aggsBases,
	)
	require.NoError(t, err)

	pipeline, err := NewQueryPipeline(
		schema, 10, 0, reduce.IReduceNoOrder,
		nil,          // no ORDER BY
		[]int64{101}, // group by val
		[]*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 500}},
		outputMap,
		nil, // outputFieldIDs not used for GROUP BY
		nil, nil,
	)
	require.NoError(t, err)

	// Two shard results with GROUP BY layout: [group_col(val), agg_col(count)]
	r1 := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(101, "val", []int64{10, 20}),
			makeTestInt64Field(500, "count", []int64{3, 5}),
		},
	}
	r2 := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(101, "val", []int64{10, 30}),
			makeTestInt64Field(500, "count", []int64{2, 4}),
		},
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r1, r2})
	require.NoError(t, err)
	assert.NotNil(t, result)
	// Should have 2 field columns: val and count(*)
	assert.Equal(t, 2, len(result.GetFieldsData()))
}

// TestNewQueryPipeline_GroupByVariance merges 2 shards of stddev_samp(val)
// state, [mean, count, m2] per group, with and without ORDER BY. Group 10 holds
// {1, 3} and {5}, group 20 only {7}, so its sample deviation is NULL.
func TestNewQueryPipeline_GroupByVariance(t *testing.T) {
	op, err := agg.NewAggregate("stddev_samp", 101, "stddev_samp(val)", schemapb.DataType_Int64)
	require.NoError(t, err)
	outputMap, err := agg.NewAggregationFieldMap([]string{"stddev_samp(val)", "pk"}, []string{"pk"}, []agg.LogicalAggregate{op})
	require.NoError(t, err)
	doubleField := func(vals []float64) *schemapb.FieldData {
		return &schemapb.FieldData{
			Type: schemapb.DataType_Double,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: vals}},
			}},
		}
	}
	shards := func() []*internalpb.RetrieveResults {
		return []*internalpb.RetrieveResults{
			{FieldsData: []*schemapb.FieldData{
				makeTestInt64Field(100, "pk", []int64{10, 20}),
				doubleField([]float64{2, 7}),
				makeTestInt64Field(101, "val", []int64{2, 1}),
				doubleField([]float64{2, 0}),
			}},
			{FieldsData: []*schemapb.FieldData{
				makeTestInt64Field(100, "pk", []int64{10}),
				doubleField([]float64{5}),
				makeTestInt64Field(101, "val", []int64{1}),
				doubleField([]float64{0}),
			}},
		}
	}
	for _, orderBy := range [][]*orderby.OrderByField{nil, {orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}} {
		compiled, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{op})
		require.NoError(t, err)
		pipeline, err := NewQueryPipeline(testSchema(), 10, 0, reduce.IReduceNoOrder, orderBy, []int64{100},
			compiled.Physical, outputMap, nil, nil, nil)
		require.NoError(t, err)
		result, err := pipeline.Execute(context.Background(), shards())
		require.NoError(t, err)
		require.Len(t, result.GetFieldsData(), 2)
		std, pks := result.GetFieldsData()[0], result.GetFieldsData()[1].GetScalars().GetLongData().GetData()
		assert.Equal(t, "stddev_samp(val)", std.GetFieldName())
		require.ElementsMatch(t, []int64{10, 20}, pks)
		for i, pk := range pks {
			if pk == 10 {
				assert.True(t, std.GetValidData()[i])
				assert.InDelta(t, 2.0, std.GetScalars().GetDoubleData().GetData()[i], 1e-12)
			} else {
				assert.False(t, std.GetValidData()[i])
			}
		}
	}
}

func TestNewQueryPipeline_GroupByCountStarWithStructSchema(t *testing.T) {
	schema := testSchemaWithStructArray()

	count, err := agg.NewAggregate("count", 0, "count(*)", schemapb.DataType_None)
	require.NoError(t, err)
	aggsBases := []agg.LogicalAggregate{count}
	outputMap, err := agg.NewAggregationFieldMap(
		[]string{"pk", "count(*)"},
		[]string{"pk"},
		aggsBases,
	)
	require.NoError(t, err)

	pipeline, err := NewQueryPipeline(
		schema, 10, 0, reduce.IReduceNoOrder,
		nil,
		[]int64{100},
		[]*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 0}},
		outputMap,
		nil,
		nil, nil,
	)
	require.NoError(t, err)

	r1 := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(0, "", []int64{1, 2}),
			makeTestInt64Field(0, "", []int64{2, 1}),
		},
	}
	r2 := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(0, "", []int64{1, 3}),
			makeTestInt64Field(0, "", []int64{3, 4}),
		},
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r1, r2})
	require.NoError(t, err)
	require.NotNil(t, result)

	result.OutputFields = []string{"pk", "count(*)"}
	reconstructStructFieldDataForQuery(result, schema)

	require.Len(t, result.GetFieldsData(), 2)
	assert.Equal(t, "pk", result.GetFieldsData()[0].GetFieldName())
	assert.Equal(t, "count(*)", result.GetFieldsData()[1].GetFieldName())
	assert.Equal(t, int64(0), result.GetFieldsData()[1].GetFieldId())
	assert.Equal(t, []string{"pk", "count(*)"}, result.GetOutputFields())

	pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
	counts := result.GetFieldsData()[1].GetScalars().GetLongData().GetData()
	require.Len(t, pks, len(counts))

	countByPK := make(map[int64]int64, len(pks))
	for i, pk := range pks {
		countByPK[pk] = counts[i]
	}
	assert.Equal(t, map[int64]int64{1: 5, 2: 1, 3: 4}, countByPK)
}

func TestNewQueryPipeline_GroupByOrderBy(t *testing.T) {
	schema := testSchema()

	count, err := agg.NewAggregate("count", 500, "count(*)", 0)
	require.NoError(t, err)
	aggsBases := []agg.LogicalAggregate{count}
	outputMap, err := agg.NewAggregationFieldMap(
		[]string{"val", "count(*)"},
		[]string{"val"},
		aggsBases,
	)
	require.NoError(t, err)

	// ORDER BY count(*) descending
	orderByFields := []*orderby.OrderByField{
		orderby.NewOrderByField(500, "count(*)", schemapb.DataType_Int64, orderby.WithAscending(false)),
	}

	pipeline, err := NewQueryPipeline(
		schema, 10, 0, reduce.IReduceNoOrder,
		orderByFields,
		[]int64{101},
		[]*planpb.Aggregate{{Op: planpb.AggregateOp_count, FieldId: 500}},
		outputMap,
		nil,
		nil, nil,
	)
	require.NoError(t, err)

	// Raw reducer layout: [group_col(val=101), agg_col(count=500)]
	r1 := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(101, "val", []int64{10, 20}),
			makeTestInt64Field(500, "count", []int64{3, 5}),
		},
	}
	r2 := &internalpb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(101, "val", []int64{10, 30}),
			makeTestInt64Field(500, "count", []int64{2, 4}),
		},
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r1, r2})
	require.NoError(t, err)
	assert.NotNil(t, result)
	// After agg remap: should have user's output_fields [val, count(*)]
	assert.Equal(t, 2, len(result.GetFieldsData()))
}

func TestGroupByLimitPreservesAggregateAcrossWorkers(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 201, Name: "region", DataType: schemapb.DataType_Int64},
		{FieldID: 202, Name: "city", DataType: schemapb.DataType_Int64},
		{FieldID: 203, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	groupBy := []int64{201, 202}
	aggregates := []*planpb.Aggregate{{Op: planpb.AggregateOp_sum, FieldId: 203}}
	sum, err := agg.NewAggregate("sum", 203, "sum(value)", schemapb.DataType_Int64)
	require.NoError(t, err)
	outputMap, err := agg.NewAggregationFieldMap(
		[]string{"region", "city", "sum(value)"},
		[]string{"region", "city"}, []agg.LogicalAggregate{sum},
	)
	require.NoError(t, err)

	partial := func(cities ...int64) *internalpb.RetrieveResults {
		regions := make([]int64, len(cities))
		values := make([]int64, len(cities))
		for i := range cities {
			regions[i], values[i] = 1, 1
		}
		return &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(201, "region", regions),
			makeTestInt64Field(202, "city", cities),
			makeTestInt64Field(203, "sum(value)", values),
		}}
	}
	partialOrder := []*orderby.OrderByField{
		orderby.NewOrderByField(201, "region", schemapb.DataType_Int64),
	}
	completeOrder := []*orderby.OrderByField{
		partialOrder[0],
		orderby.NewOrderByField(202, "city", schemapb.DataType_Int64),
	}

	for _, tc := range []struct {
		name    string
		orderBy []*orderby.OrderByField
		workers [][]*internalpb.RetrieveResults
	}{
		{
			name: "without order by",
			workers: [][]*internalpb.RetrieveResults{
				{partial(2), partial(1)},
				{partial(1), partial(2)},
			},
		},
		{
			name:    "order by subset of group keys",
			orderBy: partialOrder,
			workers: [][]*internalpb.RetrieveResults{
				{partial(2, 1)},
				{partial(1, 2)},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workerResults := make([]*internalpb.RetrieveResults, len(tc.workers))
			for i, segments := range tc.workers {
				worker, err := queryutil.BuildQueryReducePipeline(
					"worker", schema, 1, reduce.IReduceNoOrder,
					tc.orderBy, groupBy, aggregates, 0, nil, nil,
				)
				require.NoError(t, err)
				msg, err := worker.Run(context.Background(), nil,
					queryutil.OpMsg{queryutil.PipelineInput: segments})
				require.NoError(t, err)
				workerResults[i] = msg[queryutil.PipelineOutput].(*internalpb.RetrieveResults)
			}

			proxyOrder := tc.orderBy
			if len(proxyOrder) > 0 {
				proxyOrder = completeOrder // QueryTask passes the order completed during plan creation.
			}
			proxy, err := NewQueryPipeline(schema, 1, 0, reduce.IReduceNoOrder,
				proxyOrder, groupBy, aggregates, outputMap, nil, nil, nil)
			require.NoError(t, err)
			result, err := proxy.Execute(context.Background(), workerResults)
			require.NoError(t, err)
			require.Len(t, result.GetFieldsData(), 3)
			require.Equal(t, []int64{2}, result.GetFieldsData()[2].GetScalars().GetLongData().GetData())
			if len(tc.orderBy) > 0 {
				require.Equal(t, []int64{1}, result.GetFieldsData()[1].GetScalars().GetLongData().GetData())
			}
		})
	}

	// Proxy must apply the same tie order even when a worker returns both
	// groups; otherwise it can select a group pruned on another worker.
	proxy, err := NewQueryPipeline(schema, 1, 0, reduce.IReduceNoOrder,
		completeOrder,
		groupBy, aggregates, outputMap, nil, nil, nil)
	require.NoError(t, err)
	result, err := proxy.Execute(context.Background(), []*internalpb.RetrieveResults{partial(2, 1)})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, result.GetFieldsData()[1].GetScalars().GetLongData().GetData())
}

// =========================================================================
// Element-level (element_filter) pipeline
// =========================================================================

func TestNewQueryPipeline_Plain_ElementIndices(t *testing.T) {
	schema := testSchema()
	pipeline, err := NewQueryPipeline(
		schema, 3, 0, reduce.IReduceNoOrder,
		nil, nil, nil, nil,
		[]int64{100, 101},
		nil, nil,
	)
	require.NoError(t, err)

	// Simulate element_filter results: same PK appears multiple times with different offsets
	r := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{1, 1, 2}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", []int64{1, 1, 2}),
			makeTestInt64Field(101, "val", []int64{10, 10, 20}),
			makeTestInt64Field(common.TimeStampField, "timestamp", []int64{100, 100, 100}),
		},
		ElementLevel: true,
		ElementIndices: []*internalpb.ElementIndices{
			{Indices: []int32{3}},
			{Indices: []int32{5}},
			{Indices: []int32{0}},
		},
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r})
	require.NoError(t, err)

	// ElementIndices should be propagated to the output
	require.Len(t, result.GetElementIndices(), 3)
	assert.Equal(t, []int64{3}, result.GetElementIndices()[0].GetIndices().GetData())
	assert.Equal(t, []int64{5}, result.GetElementIndices()[1].GetIndices().GetData())
	assert.Equal(t, []int64{0}, result.GetElementIndices()[2].GetIndices().GetData())

	// Timestamp should still be dropped
	for _, fd := range result.GetFieldsData() {
		assert.NotEqual(t, int64(common.TimeStampField), fd.GetFieldId())
	}
}

func TestNewQueryPipeline_Plain_NoElementLevel(t *testing.T) {
	schema := testSchema()
	pipeline, err := NewQueryPipeline(
		schema, 3, 0, reduce.IReduceNoOrder,
		nil, nil, nil, nil,
		[]int64{100, 101},
		nil, nil,
	)
	require.NoError(t, err)

	// Normal (non-element-level) results should have no ElementIndices
	r := &internalpb.RetrieveResults{
		Ids: makeTestIntIDs([]int64{1, 2}),
		FieldsData: []*schemapb.FieldData{
			makeTestInt64Field(100, "pk", []int64{1, 2}),
			makeTestInt64Field(101, "val", []int64{10, 20}),
			makeTestInt64Field(common.TimeStampField, "timestamp", []int64{100, 100}),
		},
		ElementLevel: false,
	}

	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{r})
	require.NoError(t, err)
	assert.Empty(t, result.GetElementIndices())
}

// =========================================================================
// Error handling
// =========================================================================

func TestNewQueryPipeline_GroupByOrderBy_InvalidField(t *testing.T) {
	schema := testSchema()
	// ORDER BY on a field that doesn't exist in GROUP BY or aggregates
	orderByFields := []*orderby.OrderByField{
		orderby.NewOrderByField(999, "nonexistent", schemapb.DataType_Int64),
	}
	_, err := NewQueryPipeline(
		schema, 10, 0, reduce.IReduceNoOrder,
		orderByFields,
		[]int64{101}, // group by val
		nil,          // no aggregates
		nil,          // outputMap (nil ok since we expect error before use)
		nil,
		nil, nil,
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

func TestQueryPipelineFinalizesEmptyAggregates(t *testing.T) {
	operator, err := agg.NewAggregate("count", 500, "count(*)", 0)
	require.NoError(t, err)
	compiled, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{operator})
	require.NoError(t, err)
	aggregates := compiled.Physical
	for _, grouped := range []bool{false, true} {
		for _, ordered := range []bool{false, true} {
			var groups []int64
			var groupNames []string
			names := []string{"count(*)"}
			if grouped {
				groups = []int64{101}
				groupNames = []string{"val"}
				names = []string{"val", "count(*)"}
			}
			outputMap, err := agg.NewAggregationFieldMap(names, groupNames, []agg.LogicalAggregate{operator})
			require.NoError(t, err)
			var orderFields []*orderby.OrderByField
			if ordered {
				orderFields = []*orderby.OrderByField{orderby.NewOrderByField(500, "count(*)", schemapb.DataType_Int64)}
			}
			pipeline, err := NewQueryPipeline(testSchema(), 10, 0, reduce.IReduceNoOrder, orderFields, groups, aggregates, outputMap, nil, nil, nil)
			require.NoError(t, err)
			reducer := agg.NewGroupAggReducer(groups, aggregates, -1, testSchema())
			empty, err := reducer.EncodePartial(&agg.PartialAggregationResult{})
			require.NoError(t, err)
			result, err := pipeline.Execute(t.Context(), []*internalpb.RetrieveResults{empty, {}})
			require.NoError(t, err)
			require.Len(t, result.FieldsData, len(names))
			for _, field := range result.FieldsData {
				if grouped {
					require.Empty(t, field.GetScalars().GetLongData().GetData())
				} else {
					require.Equal(t, []int64{0}, field.GetScalars().GetLongData().GetData())
				}
			}
		}
	}
}

func computedQueryInput(ids []int64) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Ids: makeTestIntIDs(ids), FieldsData: []*schemapb.FieldData{makeTestInt64Field(100, "pk", ids)},
		ComputedResults: []*schemapb.FieldData{makeTestInt64Field(0, "matches", ids)},
	}
}

func TestQueryPipelineComputedColumnsStayAligned(t *testing.T) {
	for _, offset := range []int64{1, 100} {
		pipeline, err := NewQueryPipeline(testSchema(), 1, offset, reduce.IReduceNoOrder, nil, nil, nil, nil, []int64{100}, nil, nil)
		require.NoError(t, err)
		result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{computedQueryInput([]int64{1, 3}), computedQueryInput([]int64{2, 4})})
		require.NoError(t, err)
		require.Len(t, result.FieldsData, 2)
		require.Equal(t, "matches", result.FieldsData[1].GetFieldName())
		values := result.FieldsData[1].GetScalars().GetLongData().Data
		if offset == 1 {
			require.Equal(t, []int64{2}, values)
			require.Equal(t, values, result.FieldsData[0].GetScalars().GetLongData().Data)
		} else {
			require.Empty(t, values)
		}
	}
}

func TestQueryPipelineReturnsComputedResultsWithoutSizeCheck(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().QuotaConfig.MaxOutputSize
	previous := item.GetValue()
	defer paramtable.Get().Save(item.Key, previous)
	input := computedQueryInput([]int64{1})
	column := input.ComputedResults[0]
	column.Type = schemapb.DataType_VarChar
	column.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{strings.Repeat("x", 4096)}}}}}
	require.NoError(t, paramtable.Get().Save(item.Key, "1"))
	pipeline, err := NewQueryPipeline(testSchema(), 1, 0, reduce.IReduceNoOrder, nil, nil, nil, nil, []int64{100}, nil, nil)
	require.NoError(t, err)
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{input})
	require.NoError(t, err)
	require.Equal(t, input.ComputedResults, result.FieldsData[1:])
}

// Preserve opaque JSON computed data from workers without rechecking its size.
func TestQueryPipelineReturnsJSONComputedResults(t *testing.T) {
	input := computedQueryInput([]int64{1})
	column := input.ComputedResults[0]
	column.Type = schemapb.DataType_JSON
	column.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`[{"content":"foo","starts":[0],"ends":[3]}]`)}}}}}
	pipeline, err := NewQueryPipeline(testSchema(), 1, 0, reduce.IReduceNoOrder, nil, nil, nil, nil, []int64{100}, nil, nil)
	require.NoError(t, err)
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{input})
	require.NoError(t, err)
	require.Equal(t, input.ComputedResults, result.FieldsData[1:])
}

func TestQueryComputedColumnsSurviveStructReconstruction(t *testing.T) {
	schema := testSchemaWithStructArray()
	pipeline, err := NewQueryPipeline(schema, 1, 0, reduce.IReduceNoOrder, nil, nil, nil, nil, []int64{100}, nil, nil)
	require.NoError(t, err)
	input := computedQueryInput([]int64{1})
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{input})
	require.NoError(t, err)
	result.OutputFields = []string{"pk"}
	reconstructStructFieldDataForQuery(result, schema)
	require.Len(t, result.FieldsData, 2)
	require.Equal(t, "pk", result.FieldsData[0].FieldName)
	require.Equal(t, input.ComputedResults, result.FieldsData[1:])
	require.ElementsMatch(t, []string{"pk", "matches"}, result.OutputFields)
}

func TestQueryPipelineGrepElementPage(t *testing.T) {
	pipeline, err := NewQueryPipeline(testSchema(), 3, 1, reduce.IReduceNoOrder, nil, nil, nil, nil, []int64{100}, nil, nil)
	require.NoError(t, err)
	a, b := computedQueryInput([]int64{1}), computedQueryInput([]int64{2})
	a.ElementLevel, b.ElementLevel = true, true
	a.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{1, 3, 5}}}
	b.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{0, 2}}}
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{a, b})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.FieldsData[0].GetScalars().GetLongData().Data)
	require.Equal(t, []int64{1, 2}, result.FieldsData[1].GetScalars().GetLongData().Data)
	require.Len(t, result.ElementIndices, 2)
	require.Equal(t, []int64{3, 5}, result.ElementIndices[0].GetIndices().Data)
	require.Equal(t, []int64{0}, result.ElementIndices[1].GetIndices().Data)
}

func TestQueryPipelineValidatesPhysicalLayoutBeforeSelection(t *testing.T) {
	percentile, err := agg.NewPercentileAggregate("percentile_cont", 101, "p", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	avg := agg.NewAvgAggregate(101, "avg")
	order := []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}
	for _, ops := range [][]agg.LogicalAggregate{{avg}, {percentile, avg}} {
		p, err := agg.CompileAggregationPlan(ops)
		require.NoError(t, err)
		m, err := p.FieldMap([]string{"avg"}, []string{"pk"})
		require.NoError(t, err)
		wrong := append([]*planpb.Aggregate(nil), p.Physical...)
		n := len(wrong)
		wrong[n-1], wrong[n-2] = wrong[n-2], wrong[n-1]
		_, err = NewQueryPipeline(testSchema(), 1, 0, reduce.IReduceNoOrder, order, []int64{100}, wrong, m, nil, nil, nil)
		require.ErrorContains(t, err, "unexpected aggregate partial")
		if len(ops) > 1 {
			byValue := []*orderby.OrderByField{orderby.NewOrderByField(101, "val", schemapb.DataType_Int64)}
			_, err = NewQueryPipeline(testSchema(), 1, 0, reduce.IReduceNoOrder, byValue, []int64{100}, p.Physical, m, nil, nil, nil)
			require.Error(t, err)
		}
	}
}

func TestQueryPipelineAggregationQuotaAfterPagination(t *testing.T) {
	item := &paramtable.Get().QuotaConfig.MaxOutputSize
	previous := item.GetValue()
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(item.Key, previous)) })
	require.NoError(t, paramtable.Get().Save(item.Key, "1024"))
	p, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{agg.NewAvgAggregate(101, "avg")})
	require.NoError(t, err)
	m, err := p.FieldMap([]string{"avg", "avg"}, []string{"pk"})
	require.NoError(t, err)
	values := make([]int64, 100)
	for i := range values {
		values[i] = int64(i + 1)
	}
	input := []*internalpb.RetrieveResults{{FieldsData: []*schemapb.FieldData{
		makeTestInt64Field(100, "pk", values), makeTestInt64Field(101, "sum", values), makeTestInt64Field(101, "count", values),
	}}}
	order := []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}
	for _, fields := range [][]*orderby.OrderByField{nil, order} {
		for _, limit := range []int64{1, 100} {
			pipeline, err := NewQueryPipeline(testSchema(), limit, 0, reduce.IReduceNoOrder, fields, []int64{100}, p.Physical, m, nil, nil, nil)
			require.NoError(t, err)
			result, err := pipeline.Execute(t.Context(), input)
			if limit == 100 {
				require.ErrorContains(t, err, "maxOutputSize")
				continue
			}
			require.NoError(t, err)
			require.Len(t, result.FieldsData, 2)
			require.Equal(t, []float64{1}, result.FieldsData[0].GetScalars().GetDoubleData().Data)
		}
	}
}

func TestQueryPipelineSharedTimestampProjection(t *testing.T) {
	op, err := agg.NewAggregate("min", 101, "min(ts)", schemapb.DataType_Timestamptz)
	require.NoError(t, err)
	m, err := agg.NewAggregationFieldMap([]string{"min(ts)", "min(ts)"}, nil, []agg.LogicalAggregate{op})
	require.NoError(t, err)
	source := &schemapb.TimestamptzArray{Data: []int64{0, 1000000}}
	col := &schemapb.FieldData{
		Type:      schemapb.DataType_Timestamptz,
		ValidData: []bool{true, false},
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: source},
		}},
	}
	project := func() []*schemapb.FieldData {
		out, err := m.Finalize([]*schemapb.FieldData{col})
		require.NoError(t, err)
		require.NotSame(t, out[0].GetScalars(), out[1].GetScalars())
		out[1].FieldName = "alias"
		// Equal field IDs and values alone do not imply a shared payload.
		distinct := proto.Clone(col).(*schemapb.FieldData)
		return []*schemapb.FieldData{out[0], distinct, out[1]}
	}
	out := project()
	require.Equal(t, map[int]int{2: 0}, timestampAliases(out))
	require.NoError(t, timestamptzUTC2IsoStr(out, "UTC"))
	require.NotSame(t, out[0].GetScalars().GetStringData(), out[1].GetScalars().GetStringData())
	require.Same(t, out[0].GetScalars().GetStringData(), out[2].GetScalars().GetStringData())
	require.Equal(t, []string{"1970-01-01T00:00:00Z", "1970-01-01T00:00:01Z"}, out[2].GetScalars().GetStringData().Data)
	require.Equal(t, "min(ts)", out[0].FieldName)
	require.Equal(t, "alias", out[2].FieldName)
	require.Equal(t, col.ValidData, out[2].ValidData)
	require.Same(t, source, col.GetScalars().GetTimestamptzData())
	local := project()
	require.NoError(t, timestamptzUTC2IsoStr(local, "Asia/Shanghai"))
	require.NotEqual(t, out[0].GetScalars().GetStringData().Data, local[0].GetScalars().GetStringData().Data)
	extracted := project()
	require.NoError(t, extractFieldsFromResults(extracted, "UTC", []string{common.TszYear}))
	require.Equal(t, schemapb.DataType_Array, extracted[2].Type)
	require.NotSame(t, extracted[0].GetScalars().GetArrayData(), extracted[1].GetScalars().GetArrayData())
	require.Same(t, extracted[0].GetScalars().GetArrayData(), extracted[2].GetScalars().GetArrayData())
	require.Equal(t, []int64{1970}, extracted[2].GetScalars().GetArrayData().Data[0].GetLongData().Data)
}

func TestQueryPipelineDirectAggregationLayout(t *testing.T) {
	p, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{agg.NewAvgAggregate(101, "avg")})
	require.NoError(t, err)
	m, err := p.FieldMap([]string{"avg"}, nil)
	require.NoError(t, err)
	p.Physical[0], p.Physical[1] = p.Physical[1], p.Physical[0]
	// Direct reduction validates at execution, before even an empty result is finalized.
	pipe, err := NewQueryPipeline(testSchema(), typeutil.Unlimited, 0, reduce.IReduceNoOrder, nil, nil, p.Physical, m, nil, nil, nil)
	require.NoError(t, err)
	_, err = pipe.Execute(t.Context(), nil)
	require.ErrorContains(t, err, "unexpected aggregate partial")
	// Pagination must validate before changing the physical layout.
	_, err = NewQueryPipeline(testSchema(), 1, 0, reduce.IReduceNoOrder, nil, nil, p.Physical, m, nil, nil, nil)
	require.ErrorContains(t, err, "unexpected aggregate partial")
}
