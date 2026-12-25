// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dql

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	stream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGroupedAggregateOrderProjectsOnlySelectedRows(t *testing.T) {
	// AVG and VAR_SAMP share COUNT(val). COUNT(*) is a separate sort key
	// because it includes rows with a null value.
	for _, tc := range []struct {
		order     string
		offset    int64
		wantPK    int64
		wantAvg   float64
		wantValid bool
	}{
		{"count(*):desc", 1, 20, 6, true},
		{"count(*):desc", 2, 30, 0, false},
		{"avg(val):desc:nulls_last", 0, 20, 6, true},
		{"avg(val):desc:nulls_last", 2, 30, 0, false},
	} {
		t.Run(fmt.Sprintf("%s/offset=%d", tc.order, tc.offset), func(t *testing.T) {
			result := &queryclient.LegacyQueryResult{}
			task := newQueryViewQueryTask(t, &fakeLegacyQueryClient{queryResult: result}, tc.offset+1)
			task.ctx = t.Context()
			task.schema = mustNewSchemaInfo(testSchema())
			task.request.OutputFields = []string{"avg(val)", "pk", "var_samp(val)", "avg(val)", "var_samp(val)"}
			task.queryParams = &queryParams{groupByFields: []string{"pk"}, orderByFields: []string{tc.order}, limit: 1, offset: tc.offset}
			require.NoError(t, task.createPlan(t.Context()))
			fields := []*schemapb.FieldData{
				makeTestInt64Field(100, "pk", []int64{30, 20, 10}),
				makeTestInt64Field(101, "sum", []int64{0, 12, 9}),
				testutils.NewDoubleFieldDataWithValue("mean", []float64{0, 6, 3}),
				makeTestInt64Field(101, "count", []int64{0, 2, 3}),
				testutils.NewDoubleFieldDataWithValue("m2", []float64{0, 8, 2}),
			}
			if tc.order == "count(*):desc" {
				fields = append(fields, makeTestInt64Field(0, "count(*)", []int64{1, 2, 3}))
			}
			physical := task.GetAggregates()
			require.Len(t, physical, len(fields)-1)
			require.Equal(t, planpb.AggregateMergeRule_VARIANCE, physical[1].GetMergeRule().GetFunction())
			require.Equal(t, []uint32{1, 2, 3}, physical[1].GetMergeRule().GetReadRefs())
			require.Equal(t, planpb.AggregateOp_count, physical[2].GetOp())
			require.EqualValues(t, 101, physical[2].GetFieldId())
			result.Results = []*internalpb.RetrieveResults{{Status: merr.Success(), FieldsData: fields}}
			require.NoError(t, task.Execute(t.Context()))
			require.NoError(t, task.PostExecute(t.Context()))
			out := task.Result().GetFieldsData()
			require.Len(t, out, len(task.request.OutputFields))
			require.Equal(t, task.request.OutputFields, task.Result().GetOutputFields())
			for i, field := range out {
				require.Equal(t, task.Result().GetOutputFields()[i], field.GetFieldName())
			}
			require.Same(t, out[0].GetScalars().GetDoubleData(), out[3].GetScalars().GetDoubleData())
			require.Same(t, out[2].GetScalars().GetDoubleData(), out[4].GetScalars().GetDoubleData())
			require.Equal(t, []int64{tc.wantPK}, out[1].GetScalars().GetLongData().GetData())
			require.Equal(t, []float64{tc.wantAvg}, out[0].GetScalars().GetDoubleData().GetData())
			require.Equal(t, []bool{tc.wantValid}, typeutil.GetFieldDataValidData(out[0]))
			require.Equal(t, []bool{tc.wantValid}, typeutil.GetFieldDataValidData(out[2]))
			if tc.wantValid {
				require.Equal(t, []float64{8}, out[2].GetScalars().GetDoubleData().GetData())
			}
		})
	}
}

func TestQueryTaskEquivalentAggregateProjections(t *testing.T) {
	for _, tc := range []struct {
		name    string
		grouped bool
		order   string
		wantAvg float64
		wantMax int64
	}{
		{"hidden count", true, "count(*):desc", 3, 5},
		{"projected average", true, "Avg( val ):desc", 6, 7},
		{"group key", true, "pk:asc", 3, 5},
		{"unordered", true, "", 6, 7},
		{"global", false, "", 6, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := &queryclient.LegacyQueryResult{}
			task := newQueryViewQueryTask(t, &fakeLegacyQueryClient{queryResult: result}, 1)
			task.ctx = t.Context()
			task.schema = mustNewSchemaInfo(testSchema())
			names := []string{"avg(val)", "max(val)", "AVG(val)", "MAX( val )", "avg( val )", "AVG(val)"}
			task.request.OutputFields = append([]string(nil), names...)
			task.request.OutputFields[0] = " avg(val) "
			task.queryParams = &queryParams{limit: 1}
			n := 1
			if tc.order != "" {
				task.queryParams.orderByFields = []string{tc.order}
				n = 2
			}
			var fields []*schemapb.FieldData
			if tc.grouped {
				task.queryParams.groupByFields = []string{"pk"}
				fields = append(fields, makeTestInt64Field(100, "pk", []int64{20, 10}[:n]))
			}
			// Every spelling shares the same SUM/COUNT pair and the same MAX.
			fields = append(fields,
				makeTestInt64Field(101, "sum", []int64{12, 9}[:n]),
				makeTestInt64Field(101, "count", []int64{2, 3}[:n]),
				makeTestInt64Field(101, "max", []int64{7, 5}[:n]))
			if tc.order == "count(*):desc" {
				fields = append(fields, makeTestInt64Field(0, "count(*)", []int64{2, 3}))
			}
			require.NoError(t, task.createPlan(t.Context()))
			require.Len(t, task.GetAggregates(), len(fields)-len(task.queryParams.groupByFields))
			result.Results = []*internalpb.RetrieveResults{{Status: merr.Success(), FieldsData: fields}}
			require.NoError(t, task.Execute(t.Context()))
			require.NoError(t, task.PostExecute(t.Context()))
			out := task.Result().GetFieldsData()
			require.Len(t, out, len(names))
			require.Equal(t, names, task.Result().GetOutputFields())
			require.Equal(t, " avg(val) ", task.request.OutputFields[0])
			require.Same(t, out[2].GetScalars().GetDoubleData(), out[5].GetScalars().GetDoubleData())
			require.Same(t, out[0].GetScalars().GetDoubleData(), out[2].GetScalars().GetDoubleData())
			require.Same(t, out[0].GetScalars().GetDoubleData(), out[4].GetScalars().GetDoubleData())
			require.Same(t, out[1].GetScalars().GetLongData(), out[3].GetScalars().GetLongData())
			for i, name := range names {
				require.Equal(t, name, out[i].GetFieldName())
				if i == 1 || i == 3 {
					require.Equal(t, []int64{tc.wantMax}, out[i].GetScalars().GetLongData().GetData())
				} else {
					require.Equal(t, []float64{tc.wantAvg}, out[i].GetScalars().GetDoubleData().GetData())
				}
			}
		})
	}
}

func TestQueryTaskGroupKeyProjection(t *testing.T) {
	// A query that only groups must also return names that match its columns.
	result := &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{{FieldsData: []*schemapb.FieldData{
		makeTestInt64Field(100, "pk", []int64{1, 2}),
		makeTestInt64Field(101, "val", []int64{7, 8}),
	}}}}
	task := newQueryViewQueryTask(t, &fakeLegacyQueryClient{queryResult: result}, 2)
	task.ctx = t.Context()
	task.schema = mustNewSchemaInfo(testSchema())
	task.request.OutputFields = []string{" val ", "pk", "val"}
	task.queryParams = &queryParams{groupByFields: []string{"pk", "val"}, limit: 2}
	require.NoError(t, task.createPlan(t.Context()))
	require.Empty(t, task.GetAggregates())
	require.NoError(t, task.Execute(t.Context()))
	require.NoError(t, task.PostExecute(t.Context()))
	require.Equal(t, []string{"val", "pk", "val"}, task.Result().GetOutputFields())
	require.Equal(t, " val ", task.request.OutputFields[0])
	out := task.Result().GetFieldsData()
	require.Len(t, out, 3)
	for i, want := range [][]int64{{7, 8}, {1, 2}, {7, 8}} {
		require.Equal(t, task.Result().GetOutputFields()[i], out[i].GetFieldName())
		require.Equal(t, want, out[i].GetScalars().GetLongData().GetData())
	}
}

func distinctQueryStream(t *testing.T, task *QueryTask, schema *schemapb.CollectionSchema, chunkBytes int) stream.ReduceStream {
	t.Helper()
	// Adjacent workers overlap on one value, including across the shard boundary.
	var shards []stream.ReduceStream
	for shard := range 2 {
		var children []stream.ReduceStream
		for worker := range 2 {
			i := int64(2*shard + worker)
			counts := []int64{3}
			cells := []*schemapb.ScalarField{makeTestInt64Field(101, "val", []int64{i, i + 1}).GetScalars()}
			part := &internalpb.RetrieveResults{Status: merr.Success()}
			if len(task.queryParams.groupByFields) != 0 {
				part.FieldsData = append(part.FieldsData, makeTestInt64Field(100, "pk", []int64{10, 20}))
				counts = []int64{4, 3}
				cells = []*schemapb.ScalarField{makeTestInt64Field(101, "val", []int64{5}).GetScalars(), cells[0]}
			}
			sets := testutils.NewArrayFieldDataWithValue("distinct_set", cells)
			sets.GetScalars().GetArrayData().ElementType = schemapb.DataType_Int64
			part.FieldsData = append(part.FieldsData, makeTestInt64Field(101, "count", counts), sets)
			child := &fakeLegacyQueryStream{}
			require.NoError(t, stream.SplitRetrieveResult(part, chunkBytes, func(chunk *internalpb.RetrieveResults) error {
				child.recv = append(child.recv, fakeLegacyQueryRecv{chunk: chunk})
				return nil
			}))
			children = append(children, child)
		}
		s, err := stream.NewShardReduceStream(t.Context(), task.RetrieveRequest, schema, children, chunkBytes)
		require.NoError(t, err)
		shards = append(shards, s)
	}
	root, err := stream.NewReduceStream(t.Context(), task.RetrieveRequest, schema, shards, chunkBytes)
	require.NoError(t, err)
	return root
}

func TestQueryStreamDistinctAcrossShards(t *testing.T) {
	for _, mode := range []string{"global", "grouped", "hiddenOrderKey"} {
		for _, chunkBytes := range []int{1, 256 << 10} {
			t.Run(fmt.Sprintf("%s/chunkBytes=%d", mode, chunkBytes), func(t *testing.T) {
				result := &queryclient.LegacyQueryResult{}
				task := newQueryViewQueryTask(t, &fakeLegacyQueryClient{queryResult: result}, typeutil.Unlimited)
				schema := testSchema()
				task.ctx, task.schema = t.Context(), mustNewSchemaInfo(schema)
				task.queryParams = &queryParams{limit: typeutil.Unlimited}
				task.request.OutputFields = []string{"count(val)", "sum(distinct val)", "avg(distinct val)"}
				if mode == "hiddenOrderKey" {
					task.queryParams.orderByFields = []string{"COUNT( DISTINCT val ):desc"}
					task.queryParams.limit = 1
				} else {
					task.request.OutputFields = append(task.request.OutputFields, "count(distinct val)")
				}
				if mode != "global" {
					task.queryParams.groupByFields = []string{"pk"}
					task.request.OutputFields = append(task.request.OutputFields, "pk")
				}
				require.NoError(t, task.createPlan(t.Context()))
				require.Len(t, task.Aggregates, 2)
				require.Equal(t, planpb.AggregateOp_distinct_set, task.Aggregates[1].Op)

				result.Stream = distinctQueryStream(t, task, schema, chunkBytes)
				require.NoError(t, task.Execute(t.Context()))
				require.NoError(t, task.PostExecute(t.Context()))
				out := task.Result().GetFieldsData()
				require.Len(t, out, len(task.request.OutputFields))
				type row struct {
					key, count, sum, distinct int64
					avg                       float64
				}
				var got []row
				for i, count := range out[0].GetScalars().GetLongData().GetData() {
					r := row{
						count: count,
						sum:   out[1].GetScalars().GetLongData().GetData()[i],
						avg:   out[2].GetScalars().GetDoubleData().GetData()[i],
					}
					if mode != "global" {
						r.key = out[len(out)-1].GetScalars().GetLongData().GetData()[i]
					}
					if mode != "hiddenOrderKey" {
						r.distinct = out[3].GetScalars().GetLongData().GetData()[i]
					}
					got = append(got, r)
				}
				switch mode {
				case "global":
					require.Equal(t, []row{{0, 12, 10, 5, 2}}, got)
				case "grouped":
					require.ElementsMatch(t, []row{{10, 16, 5, 1, 5}, {20, 12, 10, 5, 2}}, got)
				case "hiddenOrderKey":
					require.Equal(t, []row{{20, 12, 10, 0, 2}}, got)
				}
			})
		}
	}
}

func TestQueryStreamDistinctRepeatedProjections(t *testing.T) {
	result := &queryclient.LegacyQueryResult{}
	task := newQueryViewQueryTask(t, &fakeLegacyQueryClient{queryResult: result}, typeutil.Unlimited)
	schema := testSchema()
	task.ctx, task.schema = t.Context(), mustNewSchemaInfo(schema)
	task.queryParams = &queryParams{limit: typeutil.Unlimited}
	names := []string{"count(val)", "count(distinct val)", "COUNT( DISTINCT val )", "var_pop(distinct val)"}
	task.request.OutputFields = append([]string(nil), names...)
	require.NoError(t, task.createPlan(t.Context()))
	require.Len(t, task.Aggregates, 2)
	result.Stream = distinctQueryStream(t, task, schema, 1)
	require.NoError(t, task.Execute(t.Context()))
	require.NoError(t, task.PostExecute(t.Context()))
	out := task.Result().GetFieldsData()
	require.Len(t, out, len(names))
	for i, name := range names {
		require.Equal(t, name, out[i].GetFieldName())
	}
	// Four workers contribute 12 rows but only five distinct values (0..4).
	require.Equal(t, []int64{12}, out[0].GetScalars().GetLongData().Data)
	require.Equal(t, []int64{5}, out[1].GetScalars().GetLongData().Data)
	require.Same(t, out[1].GetScalars().GetLongData(), out[2].GetScalars().GetLongData())
	require.Equal(t, []float64{2}, out[3].GetScalars().GetDoubleData().Data)
}

func TestGroupedAggregateOrderDistinctCount(t *testing.T) {
	result := &queryclient.LegacyQueryResult{}
	task := newQueryViewQueryTask(t, &fakeLegacyQueryClient{queryResult: result}, 1)
	task.ctx, task.schema = t.Context(), mustNewSchemaInfo(testSchema())
	task.request.OutputFields = []string{"pk", "count(val)", "count(distinct val)"}
	task.queryParams = &queryParams{groupByFields: []string{"pk"}, orderByFields: []string{"COUNT( DISTINCT val ):desc"}, limit: 1}
	require.NoError(t, task.createPlan(t.Context()))
	require.Len(t, task.Aggregates, 2)
	require.Equal(t, planpb.AggregateOp_count, task.Aggregates[0].Op)
	require.Equal(t, planpb.AggregateOp_distinct_set, task.Aggregates[1].Op)

	// The larger group has fewer distinct values, so ordering by plain COUNT would select the wrong row.
	sets := testutils.NewArrayFieldDataWithValue("distinct_set", []*schemapb.ScalarField{
		makeTestInt64Field(101, "val", []int64{5}).GetScalars(),
		makeTestInt64Field(101, "val", []int64{1, 2}).GetScalars(),
	})
	sets.GetScalars().GetArrayData().ElementType = schemapb.DataType_Int64
	result.Results = []*internalpb.RetrieveResults{{Status: merr.Success(), FieldsData: []*schemapb.FieldData{
		makeTestInt64Field(100, "pk", []int64{10, 20}),
		makeTestInt64Field(101, "count", []int64{4, 3}), sets,
	}}}
	require.NoError(t, task.Execute(t.Context()))
	require.NoError(t, task.PostExecute(t.Context()))
	out := task.Result().GetFieldsData()
	require.Len(t, out, 3)
	require.Equal(t, []int64{20}, out[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{3}, out[1].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{2}, out[2].GetScalars().GetLongData().GetData())
}

func TestGroupedAggregateOrderDeduplicatesKeys(t *testing.T) {
	schema := testSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID: 202, Name: "ts", DataType: schemapb.DataType_Timestamptz,
	})
	info := mustNewSchemaInfo(schema)
	planOrder := func(specs ...string) (*groupedAggregateOrder, error) {
		task := newQueryViewQueryTask(t, &fakeLegacyQueryClient{}, 1)
		task.ctx, task.schema = t.Context(), info
		task.request.OutputFields = []string{"val", "AVG(val)"}
		task.queryParams = &queryParams{groupByFields: []string{"pk", "val"}, orderByFields: specs, limit: 1}
		err := task.createPlan(t.Context())
		return task.aggregateOrder, err
	}
	sortColumns := func(plan *groupedAggregateOrder) []string {
		var names []string
		for _, key := range plan.order {
			names = append(names, key.FieldName)
		}
		return names
	}

	plan, err := planOrder("avg(val):desc:nulls_last", "val:desc", "AVG( val ):asc:nulls_first",
		"max(ts):asc", "val:asc", "MAX(ts):desc", "min(ts):desc")
	require.NoError(t, err)
	require.Equal(t, []string{"avg(val)", "val", "max(ts)", "min(ts)", "pk"}, sortColumns(plan))
	require.Equal(t, []int{2, 1, 3, 4, 0}, plan.positions)
	require.Len(t, plan.order, 5)
	require.False(t, plan.order[0].Ascending)
	require.False(t, plan.order[0].NullsFirst)
	require.False(t, plan.order[1].Ascending)
	require.True(t, plan.order[2].Ascending)
	require.Equal(t, "pk", plan.order[4].FieldName)
	require.True(t, plan.order[4].Ascending)

	plan, err = planOrder("approx_percentile(val, 0.50, 512):desc", "APPROX_PERCENTILE(val, 5e-1):asc", "percentile_cont(val, 0.5)")
	require.NoError(t, err)
	require.Equal(t, []string{"approx_percentile(val, 0.50, 512)", "percentile_cont(val, 0.5)", "pk", "val"}, sortColumns(plan))
	require.False(t, plan.order[0].Ascending)

	plan, err = planOrder("percentile_cont(val, 0)", "percentile_cont(val, -0.0)", "approx_percentile(val, 0.5, 512,)", "approx_percentile(val, 0.50, 512)")
	require.NoError(t, err)
	require.Len(t, plan.order, 4) // Two distinct percentiles plus the two group keys.

	for _, spec := range []string{"bogus(val)", "sum(*)", "sum(ts)", "percentile_disc(val, 2)"} {
		_, err = planOrder(spec)
		require.Error(t, err, spec)
	}
	_, err = planOrder("avg(val)", "AVG(val):invalid")
	require.ErrorContains(t, err, "invalid order direction")
	_, err = planOrder("max(ts)", "val", "val:asc:invalid")
	require.ErrorContains(t, err, "invalid null ordering")
	_, err = planOrder("avg(val):desc:nulls_first:nulls_last")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = planOrder("count(*)", "VAL")
	require.ErrorContains(t, err, "ORDER BY field 'VAL' is not valid")
}

// Exercise real preprocessing: Strong and ordinary queries honor schema fences,
// while iterator continuations and Search requery retain their own snapshots.
func TestQueryTaskPreExecuteSnapshotFences(t *testing.T) {
	for _, scenario := range []struct {
		name                               string
		guarantee, wantMvcc, wantGuarantee uint64
		iterator, requery                  bool
	}{
		{name: "strong_first_read", wantGuarantee: 300},
		{name: "ordinary_customized", guarantee: 400, wantGuarantee: 400},
		{name: "iterator_continuation", guarantee: 150, iterator: true, wantMvcc: 150, wantGuarantee: 150},
		{name: "search_requery", requery: true, wantGuarantee: 300},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			schema := createTestSchema()
			patch := func(target any, values ...any) {
				m := mockTest(t, target, values...)
				t.Cleanup(func() { m.UnPatch() })
			}
			patch((*metacache.MetaCache).GetCollectionID, int64(1001), nil)
			patch((*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema, UpdateTimestamp: 300}, nil)
			patch((*metacache.MetaCache).GetCollectionSchema, schema, nil)
			patch(IsPartitionKeyMode, false, nil)
			patch(GetPartitionIDs, []int64{1}, nil)
			ctx := context.Background()
			task := &QueryTask{
				baseTask:        baseTask{MetaCache: newTestCache()},
				ctx:             ctx,
				RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{Timestamp: 200}},
				request:         &milvuspb.QueryRequest{CollectionName: "test_collection", Expr: "id in [1]", OutputFields: []string{"id"}, GuaranteeTimestamp: scenario.guarantee},
				reQuery:         scenario.requery,
			}
			if scenario.guarantee > 0 {
				task.request.ConsistencyLevel = commonpb.ConsistencyLevel_Customized
			}
			if scenario.iterator {
				task.request.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
			}
			require.NoError(t, task.PreExecute(ctx))
			require.Equal(t, scenario.wantMvcc, task.GetMvccTimestamp())
			require.Equal(t, scenario.wantGuarantee, task.GetGuaranteeTimestamp())
		})
	}
}

func TestQueryTaskPreExecuteUsesStrongVisibility(t *testing.T) {
	const (
		collectionID = int64(100)
		partitionID  = int64(200)
	)
	beginTime := time.Unix(1_700_000_000, 0)
	queryUpdateTime := beginTime.Add(time.Second)
	schedulerTime := beginTime.Add(2 * time.Second)
	schedulerTS := tsoutil.ComposeTSByTime(schedulerTime)
	collectionTTL := time.Hour

	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name:       "test_collection",
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}},
		Fields: []*schemapb.FieldSchema{{
			FieldID:      100,
			Name:         "id",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}},
	})
	collectionInfo := &collectionInfo{
		CollID:        collectionID,
		Schema:        schema,
		CollectionTTL: uint64(collectionTTL),
	}
	metaCache := newTestCache()
	collectionIDMocker := mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	defer collectionIDMocker.UnPatch()
	collectionInfoMocker := mockTest(t, (*metacache.MetaCache).GetCollectionInfo, collectionInfo, nil)
	defer collectionInfoMocker.UnPatch()
	collectionSchemaMocker := mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
	defer collectionSchemaMocker.UnPatch()
	partitionsMocker := mockey.Mock((*metacache.MetaCache).GetPartitions).Return(map[string]UniqueID{
		paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(): partitionID,
	}, nil).Build()
	defer partitionsMocker.UnPatch()

	for _, tc := range []struct {
		name          string
		updateTime    time.Time
		guaranteeTime time.Time
	}{
		{name: "query timestamp", updateTime: queryUpdateTime, guaranteeTime: schedulerTime},
		{name: "newer schema", updateTime: schedulerTime.Add(time.Second), guaranteeTime: schedulerTime.Add(time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collectionInfo.UpdateTimestamp = tsoutil.ComposeTSByTime(tc.updateTime)
			ctx := context.Background()
			task := &QueryTask{
				baseTask:  baseTask{MetaCache: metaCache},
				Condition: NewTaskCondition(ctx),
				RetrieveRequest: &internalpb.RetrieveRequest{
					Base: &commonpb.MsgBase{},
				},
				ctx: ctx,
				request: &milvuspb.QueryRequest{
					Base:               &commonpb.MsgBase{},
					DbName:             "default",
					CollectionName:     "test_collection",
					Expr:               "id in [1]",
					OutputFields:       []string{"id"},
					ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
					GuaranteeTimestamp: 0,
				},
			}
			require.NoError(t, task.OnEnqueue())
			require.False(t, task.CanSkipAllocTimestamp())
			task.SetTs(schedulerTS)

			require.NoError(t, task.PreExecute(ctx))
			require.Equal(t, commonpb.ConsistencyLevel_Strong, task.GetConsistencyLevel())
			require.Equal(t, tsoutil.ComposeTSByTime(tc.guaranteeTime), task.GetGuaranteeTimestamp())
			// StreamingNode selects Strong MVCC. TTL uses the cluster clock
			// during preprocessing.
			require.Zero(t, task.GetMvccTimestamp())
			require.Equal(t, uint64(schedulerTime.UnixMilli()*1000), task.GetEntityTtlPhysicalTime())
			require.Equal(t, tsoutil.ComposeTSByTime(schedulerTime.Add(-collectionTTL)), task.GetCollectionTtlTimestamps())
		})
	}
}

// The level forwarded to QueryView decides how the read is planned (Strong
// and Session wait for pending WAL writes; Bounded and Eventually do not), so
// it must be the level the guarantee timestamp was computed from, not the raw
// request field. SDKs that defer to the collection default send a placeholder
// level with use_default_consistency=true: pymilvus sends 0 (Strong), the Go
// SDK sends Bounded.
func TestQueryTaskPreExecuteForwardsResolvedConsistencyLevel(t *testing.T) {
	const collectionID = int64(100)
	schedulerTime := time.Unix(1_700_000_000, 0)
	schedulerTS := tsoutil.ComposeTSByTime(schedulerTime)
	graceful := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
	boundedTS := tsoutil.ComposeTSByTime(schedulerTime.Add(-graceful))

	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{{
			FieldID:      100,
			Name:         "id",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}},
	})
	info := &collectionInfo{CollID: collectionID, Schema: schema}
	for _, m := range []*mockey.Mocker{
		mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil),
		mockTest(t, (*metacache.MetaCache).GetCollectionInfo, info, nil),
		mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil),
		mockey.Mock((*metacache.MetaCache).GetPartitions).Return(map[string]UniqueID{
			paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(): 200,
		}, nil).Build(),
	} {
		defer m.UnPatch()
	}

	for _, tc := range []struct {
		name             string
		collectionLevel  commonpb.ConsistencyLevel
		requestLevel     commonpb.ConsistencyLevel
		useDefault       bool
		requestGuarantee uint64
		wantLevel        commonpb.ConsistencyLevel
		wantGuarantee    uint64
	}{
		{
			name:            "pymilvus default on bounded collection",
			collectionLevel: commonpb.ConsistencyLevel_Bounded,
			requestLevel:    commonpb.ConsistencyLevel_Strong,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Bounded,
			wantGuarantee:   boundedTS,
		},
		{
			name:            "pymilvus default on eventually collection",
			collectionLevel: commonpb.ConsistencyLevel_Eventually,
			requestLevel:    commonpb.ConsistencyLevel_Strong,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Eventually,
			wantGuarantee:   1,
		},
		{
			name:            "go sdk default on strong collection",
			collectionLevel: commonpb.ConsistencyLevel_Strong,
			requestLevel:    commonpb.ConsistencyLevel_Bounded,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Strong,
			wantGuarantee:   schedulerTS,
		},
		{
			// No session timestamp is sent, so the guarantee is 0; QueryView
			// must still plan it as Session (Strong) to keep read-your-writes.
			name:            "go sdk default on session collection",
			collectionLevel: commonpb.ConsistencyLevel_Session,
			requestLevel:    commonpb.ConsistencyLevel_Bounded,
			useDefault:      true,
			wantLevel:       commonpb.ConsistencyLevel_Session,
			wantGuarantee:   0,
		},
		{
			name:            "explicit level overrides collection",
			collectionLevel: commonpb.ConsistencyLevel_Bounded,
			requestLevel:    commonpb.ConsistencyLevel_Eventually,
			wantLevel:       commonpb.ConsistencyLevel_Eventually,
			wantGuarantee:   1,
		},
		{
			// Compatibility: the legacy marker (level 0 with a placeholder
			// guarantee timestamp) only selects the guarantee; the level
			// stays 0, so QueryView keeps planning it as Strong.
			name:             "legacy bounded marker stays strong",
			collectionLevel:  commonpb.ConsistencyLevel_Bounded,
			requestLevel:     commonpb.ConsistencyLevel_Strong,
			requestGuarantee: 2,
			wantLevel:        commonpb.ConsistencyLevel_Strong,
			wantGuarantee:    boundedTS,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info.ConsistencyLevel = tc.collectionLevel
			ctx := context.Background()
			legacy := &fakeLegacyQueryClient{queryResult: &queryclient.LegacyQueryResult{}}
			task := &QueryTask{
				baseTask:        baseTask{MetaCache: newTestCache()},
				Condition:       NewTaskCondition(ctx),
				RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
				ctx:             ctx,
				request: &milvuspb.QueryRequest{
					Base:                  &commonpb.MsgBase{},
					DbName:                "default",
					CollectionName:        "test_collection",
					Expr:                  "id in [1]",
					OutputFields:          []string{"id"},
					ConsistencyLevel:      tc.requestLevel,
					UseDefaultConsistency: tc.useDefault,
					GuaranteeTimestamp:    tc.requestGuarantee,
				},
				viewQueryClient: &fakeLegacyViewQueryClient{legacy: legacy},
			}
			require.NoError(t, task.OnEnqueue())
			task.SetTs(schedulerTS)

			require.NoError(t, task.PreExecute(ctx))
			require.Equal(t, tc.wantGuarantee, task.GetGuaranteeTimestamp())
			require.Equal(t, tc.wantLevel, task.GetConsistencyLevel())

			require.NoError(t, task.Execute(ctx))
			require.Equal(t, 1, legacy.queryCalled)
			require.Equal(t, tc.wantLevel, legacy.lastQuery.Req.GetConsistencyLevel())
		})
	}
}

func TestQueryTask_all(t *testing.T) {
	var (
		ctx = context.TODO()

		collectionName = t.Name() + funcutil.GenRandomStr()

		expr   = fmt.Sprintf("%s > 0", testInt64Field)
		hitNum = 10
	)

	legacy := &fakeLegacyQueryClient{}
	client := &fakeLegacyViewQueryClient{legacy: legacy}

	cache := newTestCache()

	fieldName2Types := map[string]schemapb.DataType{
		testBoolField:     schemapb.DataType_Bool,
		testInt32Field:    schemapb.DataType_Int32,
		testInt64Field:    schemapb.DataType_Int64,
		testFloatField:    schemapb.DataType_Float,
		testDoubleField:   schemapb.DataType_Double,
		testFloatVecField: schemapb.DataType_FloatVector,
	}
	if enableMultipleVectorFields {
		fieldName2Types[testBinaryVecField] = schemapb.DataType_BinaryVector
	}

	schema := constructCollectionSchemaByDataType(collectionName, fieldName2Types, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	collectionID := int64(1000)

	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schemaInfo, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{
		CollID: collectionID,
		Schema: schemaInfo,
	}, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": 1}, nil)

	t.Run("test query task parameters", func(t *testing.T) {
		task := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				QueryLabel: "query",
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			result: &milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: []*schemapb.FieldData{},
			},
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
				},
			},

			viewQueryClient: client,
		}

		assert.NoError(t, task.OnEnqueue())

		// test query task with timeout
		ctx1, cancel1 := context.WithTimeout(ctx, 10*time.Second)
		defer cancel1()
		// before preExecute
		assert.Equal(t, typeutil.ZeroTimestamp, task.TimeoutTimestamp)
		task.ctx = ctx1
		assert.NoError(t, task.PreExecute(ctx))

		{
			task.mustUsePartitionKey = true
			err := task.PreExecute(ctx)
			assert.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			task.mustUsePartitionKey = false
		}

		// after preExecute
		assert.Greater(t, task.TimeoutTimestamp, typeutil.ZeroTimestamp)

		// check reduce_stop_for_best
		assert.Equal(t, false, task.GetReduceStopForBest())
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   ReduceStopForBestKey,
			Value: "trxxxx",
		})
		assert.Error(t, task.PreExecute(ctx))
		task.request.QueryParams = task.request.QueryParams[0 : len(task.request.QueryParams)-1]

		// check parse collection id
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   CollectionID,
			Value: "trxxxx",
		})
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		task.request.QueryParams = task.request.QueryParams[0 : len(task.request.QueryParams)-1]

		// check collection id consistency
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   LimitKey,
			Value: "11",
		})
		task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
			Key:   CollectionID,
			Value: "8080",
		})
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		task.request.QueryParams = make([]*commonpb.KeyValuePair, 0)

		result1 := &internalpb.RetrieveResults{
			Base:   &commonpb.MsgBase{MsgType: commonpb.MsgType_RetrieveResult},
			Status: merr.Success(),
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: testutils.GenerateInt64Array(hitNum)},
				},
			},
		}

		outputFieldIDs := make([]UniqueID, 0, len(fieldName2Types))
		for i := 0; i < len(fieldName2Types); i++ {
			outputFieldIDs = append(outputFieldIDs, int64(common.StartOfUserFieldID+i))
		}
		task.OutputFieldsId = outputFieldIDs
		for fieldName, dataType := range fieldName2Types {
			result1.FieldsData = append(result1.FieldsData, generateFieldData(dataType, fieldName, hitNum))
		}
		result1.FieldsData = append(result1.FieldsData, generateFieldData(schemapb.DataType_Int64, common.TimeStampFieldName, hitNum))
		task.OutputFieldsId = append(task.OutputFieldsId, common.TimeStampField)
		task.ctx = ctx
		legacy.err = context.Canceled
		cancelErr := task.Execute(ctx)
		require.True(t, errors.Is(cancelErr, context.Canceled))
		require.Equal(t, merr.CanceledCode, merr.Code(cancelErr))

		for _, cause := range []error{merr.ErrChannelNotAvailable, merr.ErrServiceInternal} {
			legacy.err = cause
			require.ErrorIs(t, task.Execute(ctx), cause)
		}
		require.True(t, task.executeStart.IsZero())
		legacy.err = nil
		legacy.queryResult = &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{result1}}
		executed := executeLatencyCount(t, task.getQueryLabel(), "query")
		assert.NoError(t, task.Execute(ctx))
		// Observed after the reduce, in PostExecute.
		assert.Equal(t, executed, executeLatencyCount(t, task.getQueryLabel(), "query"))

		task.queryParams = &queryParams{
			limit:  100,
			offset: 100,
		}
		assert.NoError(t, task.PostExecute(ctx))
		assert.Equal(t, executed+1, executeLatencyCount(t, task.getQueryLabel(), "query"))

		for i := 0; i < len(task.result.FieldsData); i++ {
			assert.NotEqual(t, task.result.FieldsData[i].FieldId, common.TimeStampField)
		}
	})

	t.Run("test query for iterator", func(t *testing.T) {
		qt := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				QueryLabel: "query",
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			result: &milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: []*schemapb.FieldData{},
			},
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   IteratorField,
						Value: "True",
					},
				},
			},

			viewQueryClient: client,
			resultBuf:       &typeutil.ConcurrentSet[*internalpb.RetrieveResults]{},
		}
		// simulate scheduler enqueue task
		enqueTs := uint64(10000)
		qt.SetTs(enqueTs)
		qtErr := qt.PreExecute(context.TODO())
		assert.Nil(t, qtErr)
		assert.True(t, qt.queryParams.isIterator)
		qt.resultBuf.Insert(&internalpb.RetrieveResults{})
		qtErr = qt.PostExecute(context.TODO())
		assert.Nil(t, qtErr)
		// The next page must reuse the original scalar barrier.
		assert.Equal(t, enqueTs, qt.result.GetSessionTs())

		// next page query task
		qt = &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				QueryLabel: "query",
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			result: &milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: []*schemapb.FieldData{},
			},
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   IteratorField,
						Value: "True",
					},
				},
				GuaranteeTimestamp: enqueTs,
			},

			viewQueryClient: client,
			resultBuf:       &typeutil.ConcurrentSet[*internalpb.RetrieveResults]{},
		}
		qtErr = qt.PreExecute(context.TODO())
		assert.Nil(t, qtErr)
		assert.True(t, qt.queryParams.isIterator)
		// from the second page, the mvccTs is set to the sessionTs init in the first page
		assert.Equal(t, enqueTs, qt.GetMvccTimestamp())
	})

	t.Run("test count(*) with aggregation validation rules", func(t *testing.T) {
		// Test cases for the two validation rule fixes:
		// 1. Aggregation queries exempt from "empty expression needs limit" check (#47326)
		// 2. count(*) pagination only blocked when no GROUP BY (#47326)

		makeTask := func(exprStr string, outputFields []string, limitValue int64, groupByField string) *QueryTask {
			queryParams := []*commonpb.KeyValuePair{
				{Key: IgnoreGrowingKey, Value: "false"},
			}
			if limitValue > 0 {
				queryParams = append(queryParams, &commonpb.KeyValuePair{
					Key:   LimitKey,
					Value: fmt.Sprintf("%d", limitValue),
				})
			}
			if groupByField != "" {
				queryParams = append(queryParams, &commonpb.KeyValuePair{
					Key:   GroupByFieldsKey,
					Value: groupByField,
				})
			}
			task := &QueryTask{
				baseTask:  baseTask{MetaCache: cache},
				Condition: NewTaskCondition(ctx),
				RetrieveRequest: &internalpb.RetrieveRequest{
					QueryLabel: "query",
					Base: &commonpb.MsgBase{
						MsgType:  commonpb.MsgType_Retrieve,
						SourceID: paramtable.GetNodeID(),
					},
					CollectionID:   collectionID,
					OutputFieldsId: make([]int64, 0),
				},
				ctx: ctx,
				result: &milvuspb.QueryResults{
					Status:     merr.Success(),
					FieldsData: []*schemapb.FieldData{},
				},
				request: &milvuspb.QueryRequest{
					Base: &commonpb.MsgBase{
						MsgType:  commonpb.MsgType_Retrieve,
						SourceID: paramtable.GetNodeID(),
					},
					CollectionName: collectionName,
					Expr:           exprStr,
					OutputFields:   outputFields,
					QueryParams:    queryParams,
				},

				viewQueryClient: client,
			}
			task.OnEnqueue()
			return task
		}

		// Case 1: count(*) + GROUP BY + limit → should PASS
		{
			task := makeTask(
				expr,
				[]string{testInt64Field, "count(*)"},
				100,
				testInt64Field,
			)
			err := task.PreExecute(ctx)
			assert.NoError(t, err, "count(*) with GROUP BY and limit should be allowed")
		}

		// Case 2: count(*) + GROUP BY + no limit → should PASS
		{
			task := makeTask(
				expr,
				[]string{testInt64Field, "count(*)"},
				0,
				testInt64Field,
			)
			err := task.PreExecute(ctx)
			assert.NoError(t, err, "count(*) with GROUP BY and no limit should be allowed")
		}

		// Case 3: count(*) + no GROUP BY + limit → should FAIL
		{
			task := makeTask(
				expr,
				[]string{"count(*)"},
				100,
				"",
			)
			err := task.PreExecute(ctx)
			assert.Error(t, err, "count(*) without GROUP BY with limit should fail")
			assert.Contains(t, err.Error(), "count entities with pagination is not allowed")
		}

		// Case 4: aggregation + empty expr + no limit → should PASS
		{
			task := makeTask(
				"",
				[]string{testInt64Field, "count(*)"},
				0,
				testInt64Field,
			)
			err := task.PreExecute(ctx)
			assert.NoError(t, err, "aggregation with empty expr and no limit should be allowed")
		}

		// Case 5: non-aggregation + empty expr + no limit → should FAIL
		{
			task := makeTask(
				"",
				[]string{testInt64Field},
				0,
				"",
			)
			err := task.PreExecute(ctx)
			assert.Error(t, err, "non-aggregation with empty expr and no limit should fail")
			assert.Contains(t, err.Error(), "empty expression should be used with limit")
		}

		t.Run("global count winner is second on both workers", func(t *testing.T) {
			task := makeTask(expr, []string{testInt64Field, "count(*)"}, 1, testInt64Field)
			task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
				Key: OrderByFieldsKey, Value: "count(*):desc",
			})
			require.NoError(t, task.PreExecute(ctx))
			require.EqualValues(t, typeutil.Unlimited, task.GetLimit())
			require.EqualValues(t, typeutil.Unlimited, task.plan.GetQuery().GetLimit())
			require.Empty(t, task.GetOrderByFields())
			require.Empty(t, task.plan.GetQuery().GetOrderByFields())

			groupID := task.GetGroupByFieldIds()[0]
			countID := task.GetAggregates()[0].GetFieldId()
			task.resultBuf = typeutil.NewConcurrentSet[*internalpb.RetrieveResults]()
			for _, localWinner := range []int64{10, 20} {
				task.resultBuf.Insert(&internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
					makeTestInt64Field(groupID, testInt64Field, []int64{localWinner, 30}),
					makeTestInt64Field(countID, "count(*)", []int64{6, 5}),
				}})
			}
			require.NoError(t, task.PostExecute(ctx))
			require.Len(t, task.result.GetFieldsData(), 2)
			require.Equal(t, []int64{30}, task.result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			require.Equal(t, []int64{10}, task.result.GetFieldsData()[1].GetScalars().GetLongData().GetData())
		})

		t.Run("order by finalized average across workers", func(t *testing.T) {
			metric := "avg(" + testInt64Field + ")"
			task := makeTask(expr, []string{testInt32Field, " " + metric + " "}, 1, testInt32Field)
			task.request.QueryParams = append(task.request.QueryParams, &commonpb.KeyValuePair{
				Key: OrderByFieldsKey, Value: metric + ":desc",
			})
			require.NoError(t, task.PreExecute(ctx))
			require.Len(t, task.GetAggregates(), 2) // whitespace must not duplicate SUM and COUNT
			// Group 1 has keys 6..14 on one worker and 100 on the other.
			// Its sum (190) and its mean of worker averages (55) both exceed
			// group 2's values, but its global average is only 19.
			groupID := task.GetGroupByFieldIds()[0]
			valueID := task.GetAggregates()[0].GetFieldId()
			task.resultBuf = typeutil.NewConcurrentSet[*internalpb.RetrieveResults]()
			for _, partial := range []struct{ sum, count []int64 }{
				{[]int64{90, 19}, []int64{9, 1}},
				{[]int64{100, 21}, []int64{1, 1}},
			} {
				groups := testutils.NewInt32FieldDataWithValue(testInt32Field, []int32{1, 2})
				groups.FieldId = groupID
				task.resultBuf.Insert(&internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
					groups,
					makeTestInt64Field(valueID, "sum", partial.sum),
					makeTestInt64Field(valueID, "count", partial.count),
				}})
			}
			require.NoError(t, task.PostExecute(ctx))
			require.Len(t, task.result.GetFieldsData(), 2)
			require.Equal(t, []int32{2}, task.result.GetFieldsData()[0].GetScalars().GetIntData().GetData())
			require.Equal(t, []float64{20}, task.result.GetFieldsData()[1].GetScalars().GetDoubleData().GetData())
		})
	})

	t.Run("test order by without limit", func(t *testing.T) {
		// ORDER BY without explicit limit should fail with an error
		task := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   OrderByFieldsKey,
						Value: testInt64Field + ":asc",
					},
					// No limit specified
				},
			},

			viewQueryClient: client,
		}
		assert.NoError(t, task.OnEnqueue())
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "ORDER BY requires explicit limit")
	})

	t.Run("test order by with limit succeeds", func(t *testing.T) {
		// ORDER BY with explicit limit should pass the validation
		task := &QueryTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			RetrieveRequest: &internalpb.RetrieveRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionID:   collectionID,
				OutputFieldsId: make([]int64, len(fieldName2Types)),
			},
			ctx: ctx,
			request: &milvuspb.QueryRequest{
				Base: &commonpb.MsgBase{
					MsgType:  commonpb.MsgType_Retrieve,
					SourceID: paramtable.GetNodeID(),
				},
				CollectionName: collectionName,
				Expr:           expr,
				QueryParams: []*commonpb.KeyValuePair{
					{
						Key:   IgnoreGrowingKey,
						Value: "false",
					},
					{
						Key:   OrderByFieldsKey,
						Value: testInt64Field + ":asc",
					},
					{
						Key:   LimitKey,
						Value: "10",
					},
				},
			},

			viewQueryClient: client,
		}
		assert.NoError(t, task.OnEnqueue())
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})
}

func TestTranslateOrderByFieldsCompletesGroupOrder(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 201, Name: "region", DataType: schemapb.DataType_Int64},
		{FieldID: 202, Name: "event_time", DataType: schemapb.DataType_Timestamptz},
	}}
	fields, err := translateOrderByFields(
		[]string{"region:desc:nulls_last"}, []int64{201, 202}, schema)
	require.NoError(t, err)
	require.Len(t, fields, 2)
	assert.Equal(t, int64(201), fields[0].GetFieldId())
	assert.False(t, fields[0].GetAscending())
	assert.False(t, fields[0].GetNullsFirst())
	assert.Equal(t, int64(202), fields[1].GetFieldId())
	assert.True(t, fields[1].GetAscending())
	assert.False(t, fields[1].GetNullsFirst())

	// Keep explicit specs in order and append each missing group key only once.
	fields, err = translateOrderByFields(
		[]string{"region:desc", "region:asc"}, []int64{202, 201, 202, 201}, schema)
	require.NoError(t, err)
	require.Len(t, fields, 3)
	require.EqualValues(t, 201, fields[0].GetFieldId())
	require.False(t, fields[0].GetAscending())
	require.EqualValues(t, 201, fields[1].GetFieldId())
	require.True(t, fields[1].GetAscending())
	require.EqualValues(t, 202, fields[2].GetFieldId())
	require.True(t, fields[2].GetAscending())

	fields, err = translateOrderByFields(nil, []int64{201, 202}, schema)
	require.NoError(t, err)
	assert.Empty(t, fields)
}

func Test_translateToOutputFieldIDs(t *testing.T) {
	type testCases struct {
		name          string
		outputFields  []string
		schema        *schemapb.CollectionSchema
		expectedError bool
		expectedIDs   []int64
	}

	cases := []testCases{
		{
			name:         "empty output fields",
			outputFields: []string{},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100},
		},
		{
			name:         "nil output fields",
			outputFields: nil,
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100},
		},
		{
			name:         "full list",
			outputFields: []string{"ID", "Vector"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{100, 101},
		},
		{
			name:         "vector only",
			outputFields: []string{"Vector"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: false,
			expectedIDs:   []int64{101, 100},
		},
		{
			name:         "with field not exist",
			outputFields: []string{"ID", "Vector", "Extra"},
			schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: common.RowIDField,
						Name:    common.RowIDFieldName,
					},
					{
						FieldID:      100,
						Name:         "ID",
						IsPrimaryKey: true,
					},
					{
						FieldID: 101,
						Name:    "Vector",
					},
				},
			},
			expectedError: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ids, err := translateToOutputFieldIDs(tc.outputFields, tc.schema)
			if tc.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				require.Equal(t, len(tc.expectedIDs), len(ids))
				for idx, expectedID := range tc.expectedIDs {
					assert.Equal(t, expectedID, ids[idx])
				}
			}
		})
	}
}

func TestParseQueryOrderByFields(t *testing.T) {
	for _, tc := range []struct {
		wire string
		want []string
	}{
		{" , , ", nil},
		{" val:asc, , count(*):desc, pk, ", []string{"val:asc", "count(*):desc", "pk"}},
		{
			"percentile_cont(val, 0.95),approx_percentile(val, 0.95, 512):desc:nulls_last,count(*):desc",
			[]string{"percentile_cont(val, 0.95)", "approx_percentile(val, 0.95, 512):desc:nulls_last", "count(*):desc"},
		},
		{"pk, percentile_disc(val,0.5):asc", []string{"pk", "percentile_disc(val,0.5):asc"}},
		// Leave invalid arguments intact for expression validation.
		{"approx_percentile(val,,512):desc,pk", []string{"approx_percentile(val,,512):desc", "pk"}},
	} {
		params, err := parseQueryParams([]*commonpb.KeyValuePair{
			{Key: OrderByFieldsKey, Value: tc.wire},
		}, false, schemapb.DataType_Int64)
		require.NoError(t, err)
		require.Equal(t, tc.want, params.orderByFields, tc.wire)
	}

	for _, wire := range []string{
		"avg(val):desc:nulls_first:(,sum(val):asc",
		"avg(val)):desc,pk",
	} {
		_, err := parseQueryParams([]*commonpb.KeyValuePair{
			{Key: OrderByFieldsKey, Value: wire},
		}, false, schemapb.DataType_Int64)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, wire)
	}
}

func TestTaskQuery_functions(t *testing.T) {
	t.Run("test parseQueryParams", func(t *testing.T) {
		tests := []struct {
			description string

			inKey   []string
			inValue []string

			expectErr bool
			outLimit  int64
			outOffset int64
		}{
			{"empty input", []string{}, []string{}, false, typeutil.Unlimited, 0},
			{"valid limit=1", []string{LimitKey}, []string{"1"}, false, 1, 0},
			{"valid limit=1, offset=2", []string{LimitKey, OffsetKey}, []string{"1", "2"}, false, 1, 2},
			{"valid no limit, offset=2", []string{OffsetKey}, []string{"2"}, false, typeutil.Unlimited, 0},
			{"invalid limit str", []string{LimitKey}, []string{"a"}, true, 0, 0},
			{"invalid limit zero", []string{LimitKey}, []string{"0"}, true, 0, 0},
			{"invalid limit negative", []string{LimitKey}, []string{"-1"}, true, 0, 0},
			{"invalid limit 16385", []string{LimitKey}, []string{"16385"}, true, 0, 0},
			{"invalid offset negative", []string{LimitKey, OffsetKey}, []string{"1", "-1"}, true, 0, 0},
			{"invalid offset 16385", []string{LimitKey, OffsetKey}, []string{"1", "16385"}, true, 0, 0},
			{"invalid limit=16384 offset=16384", []string{LimitKey, OffsetKey}, []string{"16384", "16384"}, true, 0, 0},
		}

		for _, test := range tests {
			t.Run(test.description, func(t *testing.T) {
				var inParams []*commonpb.KeyValuePair
				for i := range test.inKey {
					inParams = append(inParams, &commonpb.KeyValuePair{
						Key:   test.inKey[i],
						Value: test.inValue[i],
					})
				}
				ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
				if test.expectErr {
					assert.Error(t, err)
					assert.Empty(t, ret)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, test.outLimit, ret.limit)
					assert.Equal(t, test.outOffset, ret.offset)
				}
			})
		}
	})

	t.Run("test parseQueryParams for reduce type", func(t *testing.T) {
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrderForBest, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "TrueXXXX",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.Error(t, err)
			assert.Nil(t, ret)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "TrueXXXXX",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.Error(t, err)
			assert.Nil(t, ret)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "True",
			})
			// when not setting iterator tag, ignore reduce_stop_for_best
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceNoOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			// when not setting reduce_stop_for_best tag, reduce by keep results in order
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "False",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "True",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceInOrder, ret.reduceType)
		}
		{
			var inParams []*commonpb.KeyValuePair
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   ReduceStopForBestKey,
				Value: "False",
			})
			inParams = append(inParams, &commonpb.KeyValuePair{
				Key:   IteratorField,
				Value: "False",
			})
			ret, err := parseQueryParams(inParams, false, schemapb.DataType_Int64)
			assert.NoError(t, err)
			assert.Equal(t, reduce.IReduceNoOrder, ret.reduceType)
		}
	})

	t.Run("test parseQueryParams for query iterator cursor", func(t *testing.T) {
		params := []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err := parseQueryParams(params, false, schemapb.DataType_Int64)
		require.NoError(t, err)
		require.NotNil(t, ret.queryIteratorCursor)
		require.NotNil(t, ret.queryIteratorCursor.LastIntPk)
		assert.EqualValues(t, 7, ret.queryIteratorCursor.GetLastIntPk())
		assert.EqualValues(t, 2, ret.queryIteratorCursor.GetLastElementOffset())

		params = []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "pk-7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_VarChar)
		require.NoError(t, err)
		require.NotNil(t, ret.queryIteratorCursor)
		assert.Equal(t, "pk-7", ret.queryIteratorCursor.GetLastStrPk())

		params = []*commonpb.KeyValuePair{
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "2"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_Int64)
		assert.Error(t, err)
		assert.Nil(t, ret)

		params = []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
			{Key: QueryIterLastPKKey, Value: "7"},
			{Key: QueryIterLastOffsetKey, Value: "-1"},
		}
		ret, err = parseQueryParams(params, false, schemapb.DataType_Int64)
		assert.Error(t, err)
		assert.Nil(t, ret)
	})

	t.Run("test parseQueryIteratorCursor", func(t *testing.T) {
		tests := []struct {
			name          string
			params        []*commonpb.KeyValuePair
			isIterator    bool
			pkDataType    schemapb.DataType
			wantNil       bool
			wantIntPK     int64
			checkIntPK    bool
			wantStrPK     string
			wantOffset    int64
			wantErrSubstr string
		}{
			{
				name:       "no cursor params",
				params:     nil,
				isIterator: true,
				pkDataType: schemapb.DataType_Int64,
				wantNil:    true,
			},
			{
				name:       "int64 pk with zero offset",
				params:     []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "0"}},
				isIterator: true,
				pkDataType: schemapb.DataType_Int64,
				wantIntPK:  7,
				checkIntPK: true,
				wantOffset: 0,
			},
			{
				name:       "varchar pk",
				params:     []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "pk-7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator: true,
				pkDataType: schemapb.DataType_VarChar,
				wantStrPK:  "pk-7",
				wantOffset: 2,
			},
			{
				name:          "cursor params require iterator",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    false,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "invalid query iterator cursor params",
			},
			{
				name:          "missing offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "incomplete query iterator cursor params",
			},
			{
				name:          "missing pk",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "incomplete query iterator cursor params",
			},
			{
				name:          "invalid offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "abc"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last element offset is invalid",
			},
			{
				name:          "negative offset",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "-1"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last element offset is invalid",
			},
			{
				name:          "invalid int64 pk",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "abc"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int64,
				wantErrSubstr: "value for query iterator last primary key is invalid",
			},
			{
				name:          "unsupported pk type",
				params:        []*commonpb.KeyValuePair{{Key: QueryIterLastPKKey, Value: "7"}, {Key: QueryIterLastOffsetKey, Value: "2"}},
				isIterator:    true,
				pkDataType:    schemapb.DataType_Int32,
				wantErrSubstr: "unsupported primary key type",
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				cursor, err := parseQueryIteratorCursor(test.params, test.isIterator, test.pkDataType)
				if test.wantErrSubstr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), test.wantErrSubstr)
					assert.Nil(t, cursor)
					return
				}
				require.NoError(t, err)
				if test.wantNil {
					assert.Nil(t, cursor)
					return
				}
				require.NotNil(t, cursor)
				assert.Equal(t, test.wantOffset, cursor.GetLastElementOffset())
				if test.checkIntPK {
					require.NotNil(t, cursor.LastIntPk)
					assert.Equal(t, test.wantIntPK, cursor.GetLastIntPk())
				}
				if test.wantStrPK != "" {
					require.NotNil(t, cursor.LastStrPk)
					assert.Equal(t, test.wantStrPK, cursor.GetLastStrPk())
				}
			})
		}
	})

	t.Run("test reduceRetrieveResults", func(t *testing.T) {
		const (
			Dim                  = 8
			Int64FieldName       = "Int64Field"
			FloatVectorFieldName = "FloatVectorField"
			Int64FieldID         = common.StartOfUserFieldID + 1
			FloatVectorFieldID   = common.StartOfUserFieldID + 2
		)
		Int64Array := []int64{11, 22}
		FloatVector := []float32{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0}

		var fieldDataArray1 []*schemapb.FieldData
		fieldDataArray1 = append(fieldDataArray1, getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, Int64Array[0:2], 1))
		fieldDataArray1 = append(fieldDataArray1, getFieldData(FloatVectorFieldName, FloatVectorFieldID, schemapb.DataType_FloatVector, FloatVector[0:16], Dim))

		var fieldDataArray2 []*schemapb.FieldData
		fieldDataArray2 = append(fieldDataArray2, getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, Int64Array[0:2], 1))
		fieldDataArray2 = append(fieldDataArray2, getFieldData(FloatVectorFieldName, FloatVectorFieldID, schemapb.DataType_FloatVector, FloatVector[0:16], Dim))

		t.Run("test nil results", func(t *testing.T) {
			ret, err := reduceRetrieveResults(context.Background(), nil, &queryParams{})
			assert.NoError(t, err)
			assert.Empty(t, ret.GetFieldsData())
		})

		t.Run("test merge", func(t *testing.T) {
			r1 := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 3},
						},
					},
				},
				FieldsData: fieldDataArray1,
			}
			r2 := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{2, 4},
						},
					},
				},
				FieldsData: fieldDataArray2,
			}

			resultFloat := []float32{
				1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0,
				1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0,
				11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0,
				11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0,
			}

			t.Run("test limited", func(t *testing.T) {
				tests := []struct {
					description string
					limit       int64
				}{
					{"limit 1", 1},
					{"limit 2", 2},
					{"limit 3", 3},
					{"limit 4", 4},
				}
				resultField0 := []int64{11, 11, 22, 22}
				for _, test := range tests {
					t.Run(test.description, func(t *testing.T) {
						result, err := reduceRetrieveResults(context.Background(), []*internalpb.RetrieveResults{r1, r2}, &queryParams{limit: test.limit})
						assert.Equal(t, 2, len(result.GetFieldsData()))
						assert.Equal(t, resultField0[0:test.limit], result.GetFieldsData()[0].GetScalars().GetLongData().Data)
						assert.InDeltaSlice(t, resultFloat[0:test.limit*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
						assert.NoError(t, err)
					})
				}
			})

			t.Run("test unLimited and maxOutputSize", func(t *testing.T) {
				paramtable.Get().Save(paramtable.Get().QuotaConfig.MaxOutputSize.Key, "1")

				ids := make([]int64, 100)
				offsets := make([]int64, 100)
				for i := range ids {
					ids[i] = int64(i)
					offsets[i] = int64(i)
				}
				fieldData := getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, ids, 1)

				result := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{
								Data: ids,
							},
						},
					},
					FieldsData: []*schemapb.FieldData{fieldData},
				}

				_, err := reduceRetrieveResults(context.Background(), []*internalpb.RetrieveResults{result}, &queryParams{limit: typeutil.Unlimited})
				assert.Error(t, err)
				paramtable.Get().Save(paramtable.Get().QuotaConfig.MaxOutputSize.Key, "1104857600")
			})

			t.Run("test offset", func(t *testing.T) {
				tests := []struct {
					description string
					offset      int64
				}{
					{"offset 0", 0},
					{"offset 1", 1},
					{"offset 2", 2},
					{"offset 3", 3},
				}
				resultField0 := []int64{11, 11, 22, 22}
				for _, test := range tests {
					t.Run(test.description, func(t *testing.T) {
						result, err := reduceRetrieveResults(context.Background(), []*internalpb.RetrieveResults{r1, r2}, &queryParams{limit: 1, offset: test.offset})
						assert.NoError(t, err)
						assert.Equal(t, 2, len(result.GetFieldsData()))
						assert.Equal(t, resultField0[test.offset:test.offset+1], result.GetFieldsData()[0].GetScalars().GetLongData().Data)
						assert.InDeltaSlice(t, resultFloat[test.offset*Dim:(test.offset+1)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
					})
				}
			})

			t.Run("test stop reduce for best for limit", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = false
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 2, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 11, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				len := len(result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				assert.InDeltaSlice(t, resultFloat[0:(len)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
			})

			t.Run("test stop reduce for best for limit and offset", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 1, offset: 1, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})

			t.Run("test stop reduce for best for limit and offset", func(t *testing.T) {
				r1.HasMoreResult = false
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 2, offset: 1, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))

				// we should get 6 result back in total, but only get 4, which means all the result should actually be part of result
				assert.Equal(t, []int64{11, 22, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})

			t.Run("test stop reduce for best for unlimited set", func(t *testing.T) {
				r1.HasMoreResult = false
				r2.HasMoreResult = false
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 11, 22, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				len := len(result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				assert.InDeltaSlice(t, resultFloat[0:(len)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
			})

			t.Run("test stop reduce for best for unlimited set amd offset", func(t *testing.T) {
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited, offset: 3, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})
			t.Run("test iterator without setting reduce stop for best", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 1, reduceType: reduce.IReduceInOrder})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})
		})

		t.Run("test SelectMinPK with pk equals MaxInt64 and firstInt true", func(t *testing.T) {
			// Test case to cover pk == minIntPK && firstInt condition in SelectMinPK
			// When the first int64 PK equals math.MaxInt64 (which equals initial minIntPK),
			// and firstInt is true, the condition firstInt || pk < minIntPK evaluates to true
			// This ensures the branch is taken even when pk == minIntPK
			const (
				Dim                  = 8
				Int64FieldName       = "Int64Field"
				FloatVectorFieldName = "FloatVectorField"
				Int64FieldID         = common.StartOfUserFieldID + 1
				FloatVectorFieldID   = common.StartOfUserFieldID + 2
			)
			maxInt64PK := int64(math.MaxInt64)
			FloatVector := []float32{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0}
			fieldDataMaxPK := getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, []int64{maxInt64PK}, 1)
			vectorDataMaxPK := getFieldData(FloatVectorFieldName, FloatVectorFieldID, schemapb.DataType_FloatVector, FloatVector[0:8], Dim)

			// Create result with MaxInt64 as the first PK to trigger pk == minIntPK && firstInt condition
			// Only the first result has data with pk = maxInt64PK
			rMaxPK := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{maxInt64PK},
						},
					},
				},
				FieldsData:    []*schemapb.FieldData{fieldDataMaxPK, vectorDataMaxPK},
				HasMoreResult: false,
			}

			// Create a second result with no data (empty result)
			rEmpty := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{},
						},
					},
				},
				FieldsData:    []*schemapb.FieldData{},
				HasMoreResult: false,
			}

			// Test with MaxInt64 first to ensure it's handled correctly when pk == minIntPK && firstInt
			// The reduced result should include the maxInt64PK result
			result, err := reduceRetrieveResults(context.Background(),
				[]*internalpb.RetrieveResults{rMaxPK, rEmpty},
				&queryParams{limit: typeutil.Unlimited})
			assert.NoError(t, err)
			assert.Equal(t, 2, len(result.GetFieldsData()))
			// Should include the maxInt64PK result
			assert.Equal(t, []int64{maxInt64PK}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
		})

		t.Run("test element-level reduce", func(t *testing.T) {
			// Helper to create element-level retrieve result
			makeElementLevelResult := func(pks []int64, elemIndices [][]int32) *internalpb.RetrieveResults {
				elemIdxList := make([]*internalpb.ElementIndices, len(elemIndices))
				for i, indices := range elemIndices {
					elemIdxList[i] = &internalpb.ElementIndices{Indices: indices}
				}
				return &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: pks},
						},
					},
					FieldsData: []*schemapb.FieldData{
						getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, pks, 1),
					},
					ElementLevel:   true,
					ElementIndices: elemIdxList,
				}
			}

			t.Run("basic element-level merge", func(t *testing.T) {
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {2}})
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0}, {1, 2}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited})
				assert.NoError(t, err)
				assert.Equal(t, 4, len(result.GetElementIndices()))
				// Verify element_indices are converted to int64
				assert.Equal(t, []int64{0, 1}, result.GetElementIndices()[0].GetIndices().GetData())
				assert.Equal(t, []int64{0}, result.GetElementIndices()[1].GetIndices().GetData())
				assert.Equal(t, []int64{2}, result.GetElementIndices()[2].GetIndices().GetData())
				assert.Equal(t, []int64{1, 2}, result.GetElementIndices()[3].GetIndices().GetData())
			})

			t.Run("element-level limit counts elements not docs", func(t *testing.T) {
				// doc1 has 3 elements, doc2 has 2 elements
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1, 2}, {0, 1}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 3}) // limit=3 elements
				assert.NoError(t, err)
				// Should get doc1 (3 elements) only
				assert.Equal(t, 1, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
				assert.Equal(t, int64(1), result.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0])
				assert.Equal(t, 1, len(result.GetElementIndices()))
			})

			t.Run("element-level limit allows partial fill", func(t *testing.T) {
				// doc1 has 2 elements, doc2 has 2 elements
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1}, {0, 1}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 3}) // limit=3 elements
				assert.NoError(t, err)
				// Behavior: process docs while availableCount < limit
				// doc1 (2 elements): 0 < 3, process, count=2
				// doc2 (2 elements): 2 < 3, process, count=4
				// Both docs are included because the check is done before processing each doc
				assert.Equal(t, 2, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
			})

			t.Run("element-level with offset", func(t *testing.T) {
				r := makeElementLevelResult([]int64{1, 2, 3}, [][]int32{{0}, {1}, {2}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 2, offset: 1}) // skip 1 doc, get 2 docs
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
				assert.Equal(t, []int64{2, 3}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			})

			t.Run("element-level offset should skip by element count not doc count", func(t *testing.T) {
				// Doc layout:
				//   pk=1: 3 elements [0,1,2]
				//   pk=2: 2 elements [0,1]
				//   pk=3: 1 element  [0]
				// Total: 6 elements
				//
				// Query: offset=3, limit=3
				// Correct (element-level offset):
				//   Skip 3 elements (all from pk=1) → return pk=2 (2 elem) + pk=3 (1 elem) = 3 elements
				// Bug (doc-level offset):
				//   Skip 3 docs (pk=1, pk=2, pk=3) → nothing left → empty result
				r := makeElementLevelResult([]int64{1, 2, 3}, [][]int32{{0, 1, 2}, {0, 1}, {0}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 3, offset: 3})
				assert.NoError(t, err)
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{2, 3}, pks, "offset=3 should skip 3 elements (all of pk=1), returning pk=2 and pk=3")
				assert.Equal(t, 2, len(result.GetElementIndices()))
				assert.Equal(t, []int64{0, 1}, result.GetElementIndices()[0].GetIndices().GetData())
				assert.Equal(t, []int64{0}, result.GetElementIndices()[1].GetIndices().GetData())
			})

			t.Run("element-level offset falls mid-document trims elements", func(t *testing.T) {
				// Doc layout:
				//   pk=1: 3 elements [0,1,2]
				//   pk=2: 2 elements [3,4]
				// Total: 5 elements
				//
				// Query: offset=2, limit=10
				// offset=2 falls in the middle of pk=1 (which has 3 elements).
				// Should skip elements [0,1] of pk=1, keep element [2].
				// Result: pk=1 with trimmed indices [2], pk=2 with [3,4] → 3 elements total
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1, 2}, {3, 4}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: 10, offset: 2})
				assert.NoError(t, err)
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2}, pks, "both docs should be present since offset lands mid-doc on pk=1")
				assert.Equal(t, 2, len(result.GetElementIndices()))
				// pk=1: original [0,1,2], trimmed first 2 → [2]
				assert.Equal(t, []int64{2}, result.GetElementIndices()[0].GetIndices().GetData())
				// pk=2: unchanged [3,4]
				assert.Equal(t, []int64{3, 4}, result.GetElementIndices()[1].GetIndices().GetData())
			})

			t.Run("element-level offset+limit pagination consistency", func(t *testing.T) {
				// Verify that two consecutive pages cover all elements without gap or overlap.
				// Doc layout (across 2 shards):
				//   shard0: pk=1 (2 elements [0,1]), pk=3 (1 element [0])
				//   shard1: pk=2 (3 elements [0,1,2]), pk=4 (2 elements [0,1])
				// Merged by PK: pk=1(2), pk=2(3), pk=3(1), pk=4(2) → total 8 elements
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {0}})
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {0, 1}})

				// Page 1: offset=0, limit=5 → first 5 elements
				page1, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 5, offset: 0})
				assert.NoError(t, err)
				page1PKs := page1.GetFieldsData()[0].GetScalars().GetLongData().GetData()

				// Page 2: offset=5, limit=5 → next 3 elements (only 8 total)
				// Recreate results since cursors are consumed
				r1 = makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {0}})
				r2 = makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {0, 1}})
				page2, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 5, offset: 5})
				assert.NoError(t, err)
				page2PKs := page2.GetFieldsData()[0].GetScalars().GetLongData().GetData()

				// Count total elements across both pages
				page1ElemCount := 0
				for _, ei := range page1.GetElementIndices() {
					page1ElemCount += len(ei.GetIndices().GetData())
				}
				page2ElemCount := 0
				for _, ei := range page2.GetElementIndices() {
					page2ElemCount += len(ei.GetIndices().GetData())
				}

				// The two pages together should cover exactly 8 elements total
				assert.Equal(t, 8, page1ElemCount+page2ElemCount,
					"page1 (%v, %d elems) + page2 (%v, %d elems) should cover all 8 elements",
					page1PKs, page1ElemCount, page2PKs, page2ElemCount)
			})

			t.Run("element-level validation: inconsistent flag", func(t *testing.T) {
				r1 := makeElementLevelResult([]int64{1}, [][]int32{{0, 1}})
				r2 := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: []int64{2}},
						},
					},
					FieldsData: []*schemapb.FieldData{
						getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, []int64{2}, 1),
					},
					ElementLevel: false, // inconsistent
				}
				_, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: typeutil.Unlimited})
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "inconsistent element-level flag")
			})

			t.Run("element-level validation: mismatched element_indices length", func(t *testing.T) {
				r := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: []int64{1, 2}}, // 2 ids
						},
					},
					FieldsData: []*schemapb.FieldData{
						getFieldData(Int64FieldName, Int64FieldID, schemapb.DataType_Int64, []int64{1, 2}, 1),
					},
					ElementLevel: true,
					ElementIndices: []*internalpb.ElementIndices{
						{Indices: []int32{0}}, // only 1 element_indices, should be 2
					},
				}
				_, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: typeutil.Unlimited})
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "element_indices length")
			})

			t.Run("element-level type conversion", func(t *testing.T) {
				r := makeElementLevelResult([]int64{1}, [][]int32{{0, 100, 200}})
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r},
					&queryParams{limit: typeutil.Unlimited})
				assert.NoError(t, err)
				assert.Equal(t, 1, len(result.GetElementIndices()))
				// Verify int32 -> int64 conversion
				indices := result.GetElementIndices()[0].GetIndices().GetData()
				assert.Equal(t, []int64{0, 100, 200}, indices)
			})

			t.Run("element-level with IReduceInOrderForBest", func(t *testing.T) {
				// 2 results from different segments, both have HasMoreResult=true
				// r1: PK=1 (2 elems), PK=3 (1 elem)
				// r2: PK=2 (3 elems), PK=4 (1 elem)
				// Merged order by PK: 1,2,3,4
				// IReduceInOrderForBest does not use input limit for elements
				// Stops when r1 drains after PK3 (ShouldStopWhenDrained=true)
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {2}})
				r1.HasMoreResult = true
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {1}})
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 4, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				// IReduceInOrderForBest does not enforce element limit (ShouldUseInputLimit=false)
				// It stops when one result is drained (ShouldStopWhenDrained=true)
				// r1 drains after PK3, so result is {1, 2, 3}
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2, 3}, pks)
				assert.Equal(t, 3, len(result.GetElementIndices()))
			})

			t.Run("element-level with IReduceInOrderForBest drains one result", func(t *testing.T) {
				// r1 has no more (HasMoreResult=false), r2 has more (HasMoreResult=true)
				// drainResult only triggers when HasMoreResult=true, so r1 draining
				// does not stop the loop — it's safe to continue with r2's remaining PKs
				r1 := makeElementLevelResult([]int64{1}, [][]int32{{0, 1}})
				r1.HasMoreResult = false
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0}, {1, 2}})
				r2.HasMoreResult = true
				result, err := reduceRetrieveResults(context.Background(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryParams{limit: 10, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				// r1 HasMoreResult=false, so drain does not trigger stop
				// All PKs are returned: 1, 2, 4
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2, 4}, pks)
				assert.Equal(t, 3, len(result.GetElementIndices()))
			})
		})
	})
}

func getFieldData(fieldName string, fieldID int64, fieldType schemapb.DataType, fieldValue interface{}, dim int64) *schemapb.FieldData {
	var fieldData *schemapb.FieldData
	switch fieldType {
	case schemapb.DataType_Bool:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Bool,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_BoolData{
						BoolData: &schemapb.BoolArray{
							Data: fieldValue.([]bool),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Int32:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Int32,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{
							Data: fieldValue.([]int32),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Int64:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Int64,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: fieldValue.([]int64),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Float:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Float,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_FloatData{
						FloatData: &schemapb.FloatArray{
							Data: fieldValue.([]float32),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_Double:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_Double,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_DoubleData{
						DoubleData: &schemapb.DoubleArray{
							Data: fieldValue.([]float64),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_VarChar:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_VarChar,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: fieldValue.([]string),
						},
					},
				},
			},
			FieldId: fieldID,
		}

	case schemapb.DataType_BinaryVector:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_BinaryVector,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: dim,
					Data: &schemapb.VectorField_BinaryVector{
						BinaryVector: fieldValue.([]byte),
					},
				},
			},
			FieldId: fieldID,
		}
	case schemapb.DataType_FloatVector:
		fieldData = &schemapb.FieldData{
			Type:      schemapb.DataType_FloatVector,
			FieldName: fieldName,
			Field: &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{
					Dim: dim,
					Data: &schemapb.VectorField_FloatVector{
						FloatVector: &schemapb.FloatArray{
							Data: fieldValue.([]float32),
						},
					},
				},
			},
			FieldId: fieldID,
		}
	default:
		mlog.Warn(context.TODO(), "not supported field type", mlog.String("fieldType", fieldType.String()))
	}

	return fieldData
}

func Test_filterSystemFields(t *testing.T) {
	outputFieldIDs := []UniqueID{common.RowIDField, common.TimeStampField, common.StartOfUserFieldID}
	filtered := filterSystemFields(outputFieldIDs)
	assert.ElementsMatch(t, []UniqueID{common.StartOfUserFieldID}, filtered)
}

func Test_createCntPlan(t *testing.T) {
	t.Run("plan without filter", func(t *testing.T) {
		plan, err := createCntPlan("", nil, nil)
		assert.NoError(t, err)
		assert.True(t, plan.GetQuery().GetIsCount())
		assert.Nil(t, plan.GetQuery().GetPredicates())
	})

	t.Run("invalid schema", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					Name:         "a",
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
				},
			},
		}
		schemaHelper, err := typeutil.CreateSchemaHelper(schema)
		require.NoError(t, err)
		plan, err := createCntPlan("a > 4", schemaHelper, nil)
		assert.NoError(t, err)
		assert.True(t, plan.GetQuery().GetIsCount())
		assert.NotNil(t, plan.GetQuery().GetPredicates())
	})
}

func Test_queryTask_createPlan(t *testing.T) {
	schema := mustNewSchemaInfo(newTestSchema())
	for _, tc := range []struct{ name, expr, output string }{
		{"query without expression", "", "Int64"},
		{"invalid expression", "b > 2", "a"},
		{"invalid output fields", "a > 2", "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &QueryTask{
				schema:          schema,
				RetrieveRequest: &internalpb.RetrieveRequest{},
				queryParams:     &queryParams{},
				request:         &milvuspb.QueryRequest{Expr: tc.expr, OutputFields: []string{tc.output}},
			}
			require.Error(t, task.createPlan(t.Context()))
		})
	}
}

func TestQueryTask_IDs2Expr(t *testing.T) {
	fieldName := "pk"
	intIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{
				Data: []int64{1, 2, 3, 4, 5},
			},
		},
	}
	stringIDs := &schemapb.IDs{
		IdField: &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{
				Data: []string{"a", "b", "c"},
			},
		},
	}
	idExpr := IDs2Expr(fieldName, intIDs)
	expectIDExpr := "pk in [ 1, 2, 3, 4, 5 ]"
	assert.Equal(t, expectIDExpr, idExpr)

	strExpr := IDs2Expr(fieldName, stringIDs)
	expectStrExpr := "pk in [ \"a\", \"b\", \"c\" ]"
	assert.Equal(t, expectStrExpr, strExpr)
}

func testDQLTimestampWithTTL(t *testing.T, canSkip func(Cache, commonpb.ConsistencyLevel, bool, uint64) bool) {
	t.Helper()
	const (
		strong  = commonpb.ConsistencyLevel_Strong
		bounded = commonpb.ConsistencyLevel_Bounded
	)
	for _, tc := range []struct {
		name                string
		level, defaultLevel commonpb.ConsistencyLevel
		useDefault          bool
		ttl, guarantee      uint64
		key, value          string
		infoErr             error
		skip, noLookup      bool
	}{
		{name: "strong without TTL", level: strong, skip: true},
		{name: "strong collection TTL", level: strong, ttl: 1},
		{name: "strong schema TTL", level: strong, key: common.CollectionTTLConfigKey, value: "3600"},
		{name: "strong entity TTL", level: strong, key: common.CollectionTTLFieldKey, value: "expires_at"},
		{name: "empty entity TTL", level: strong, key: common.CollectionTTLFieldKey, skip: true},
		{name: "explicit timestamp", level: strong, ttl: 1, guarantee: 123, skip: true, noLookup: true},
		{name: "bounded with TTL", level: bounded, ttl: 1, skip: true, noLookup: true},
		{name: "eventually with TTL", level: commonpb.ConsistencyLevel_Eventually, ttl: 1, skip: true, noLookup: true},
		{name: "default strong with TTL", useDefault: true, level: bounded, defaultLevel: strong, ttl: 1},
		{name: "default strong with TTL and nonzero guarantee", useDefault: true, level: bounded, defaultLevel: strong, ttl: 1, guarantee: 1},
		{name: "default bounded with TTL", useDefault: true, level: strong, defaultLevel: bounded, ttl: 1, skip: true},
		{name: "default bounded with TTL and nonzero guarantee", useDefault: true, level: strong, defaultLevel: bounded, ttl: 1, guarantee: 1, skip: true},
		{name: "missing collection info", infoErr: merr.ErrCollectionNotFound, ttl: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := createTestSchema()
			if tc.key != "" {
				schema.Properties = []*commonpb.KeyValuePair{{Key: tc.key, Value: tc.value}}
			}
			info := &collectionInfo{Schema: schema, CollectionTTL: tc.ttl, ConsistencyLevel: tc.defaultLevel}
			infoLookup := mockTest(t, (*metacache.MetaCache).GetCollectionInfo, info, tc.infoErr)
			require.Equal(t, tc.skip, canSkip(newTestCache(), tc.level, tc.useDefault, tc.guarantee))
			if tc.noLookup {
				require.Zero(t, infoLookup.Times())
			}
		})
	}
}

func TestQueryTaskRequerySkipsTimestampWithTTL(t *testing.T) {
	infoLookup := mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{CollectionTTL: 1}, nil)
	task := &QueryTask{
		baseTask: baseTask{MetaCache: newTestCache()},
		request:  &milvuspb.QueryRequest{ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
		reQuery:  true,
	}
	require.True(t, task.CanSkipAllocTimestamp())
	require.Zero(t, infoLookup.Times())
}

func TestQueryTask_CanSkipAllocTimestamp(t *testing.T) {
	testDQLTimestampWithTTL(t, func(cache Cache, level commonpb.ConsistencyLevel, useDefault bool, guarantee uint64) bool {
		task := &QueryTask{
			baseTask: baseTask{MetaCache: cache},
			request: &milvuspb.QueryRequest{
				DbName:                "db",
				CollectionName:        "collection",
				ConsistencyLevel:      level,
				UseDefaultConsistency: useDefault,
				GuaranteeTimestamp:    guarantee,
			},
		}
		return task.CanSkipAllocTimestamp()
	})

	task := &QueryTask{}
	require.True(t, task.CanSkipAllocTimestamp(), "nil request")

	for _, level := range []commonpb.ConsistencyLevel{
		commonpb.ConsistencyLevel_Strong,
		commonpb.ConsistencyLevel_Bounded,
		commonpb.ConsistencyLevel_Session,
		commonpb.ConsistencyLevel_Eventually,
		commonpb.ConsistencyLevel_Customized,
	} {
		t.Run(level.String(), func(t *testing.T) {
			req := &milvuspb.QueryRequest{ConsistencyLevel: level}
			task := &QueryTask{request: req}
			require.True(t, task.CanSkipAllocTimestamp())

			req.GuaranteeTimestamp = 123
			require.True(t, task.CanSkipAllocTimestamp())

			req.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
			require.True(t, task.CanSkipAllocTimestamp(), "iterator continuation")
			req.GuaranteeTimestamp = 0
			require.False(t, task.CanSkipAllocTimestamp(), "first iterator page")
		})
	}

	// A missing cache cannot establish that the collection needs a TTL cutoff.
	req := &milvuspb.QueryRequest{UseDefaultConsistency: true}
	task.request = req
	require.True(t, task.CanSkipAllocTimestamp())
	for _, value := range []string{"1", "t", "TRUE", "True"} {
		req.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: value}}
		require.False(t, task.CanSkipAllocTimestamp(), value)
	}
	for _, value := range []string{"false", "invalid"} {
		req.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: value}}
		require.True(t, task.CanSkipAllocTimestamp(), value)
	}
}

// executeLatencyCount is the number of ProxyQueryExecuteLatency
// observations for label and path.
func executeLatencyCount(t *testing.T, label, path string) uint64 {
	m := &dto.Metric{}
	require.NoError(t, metrics.ProxyQueryExecuteLatency.WithLabelValues(paramtable.GetStringNodeID(), label, path).(prometheus.Metric).Write(m))
	return m.GetHistogram().GetSampleCount()
}

func TestQueryTaskPartitionKeyRead(t *testing.T) {
	ctx := context.Background()
	schema := createTestSchema().CollectionSchema
	schema.Fields[2].IsPartitionKey = true
	info := &collectionInfo{Schema: mustNewSchemaInfo(schema)}
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(100), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, info, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"p0": 17}, nil)
	task := &QueryTask{
		ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
		request:         &milvuspb.QueryRequest{CollectionName: schema.Name, OutputFields: []string{"id"}, Expr: "name == 'alice'"},
	}
	t.Run("explicit partition", func(t *testing.T) {
		task.request.PartitionNames = []string{"p0"}
		require.ErrorIs(t, task.PreExecute(ctx), merr.ErrParameterInvalid)
		task.request.PartitionNames = nil
	})
	t.Run("partition index unavailable", func(t *testing.T) {
		mockTest(t, (*metacache.MetaCache).GetPartitionsIndex, nil, merr.ErrServiceUnavailable)
		require.ErrorIs(t, task.PreExecute(ctx), merr.ErrServiceUnavailable)
	})
	t.Run("resolve partition", func(t *testing.T) {
		mockTest(t, (*metacache.MetaCache).GetPartitionsIndex, []string{"p0"}, nil)
		require.NoError(t, task.PreExecute(ctx))
		require.Equal(t, []int64{17}, task.GetPartitionIDs())
	})
}

func TestQueryTaskPostExecuteReadErrors(t *testing.T) {
	ctx := context.Background()
	newTask := func() *QueryTask {
		return &QueryTask{
			ctx:             ctx,
			schema:          createTestSchema(),
			queryParams:     &queryParams{},
			request:         &milvuspb.QueryRequest{},
			resultBuf:       typeutil.NewConcurrentSet[*internalpb.RetrieveResults](),
			RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
		}
	}
	t.Run("canceled before reduce", func(t *testing.T) {
		task := newTask()
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		task.ctx = canceledCtx
		require.ErrorIs(t, task.PostExecute(ctx), context.Canceled)
	})
	t.Run("unknown order by column", func(t *testing.T) {
		task := newTask()
		task.OrderByFields = []*planpb.OrderByField{{FieldId: -1}}
		require.ErrorIs(t, task.PostExecute(ctx), merr.ErrParameterInvalid)
	})
	t.Run("missing primary key", func(t *testing.T) {
		task := newTask()
		task.schema.PkField = nil
		require.ErrorIs(t, task.PostExecute(ctx), merr.ErrFieldNotFound)
	})
	t.Run("unknown output column", func(t *testing.T) {
		task := newTask()
		task.OutputFieldsId = []int64{987654}
		require.Error(t, task.PostExecute(ctx))
	})
}

func TestReadTasksRejectInvalidScope(t *testing.T) {
	namespace := "ns"
	for _, tc := range []struct {
		name                          string
		idErr, infoErr, partitionsErr error
		params                        []*commonpb.KeyValuePair
		namespace                     *string
		partitions                    []string
		want                          error
	}{
		{name: "collection resolution failed", idErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "collection metadata unavailable", infoErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "partition metadata unavailable", partitions: []string{"p0"}, partitionsErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "invalid partition", partitions: []string{""}, want: merr.ErrParameterInvalid},
		{name: "unexpected namespace", namespace: &namespace, want: merr.ErrParameterInvalid},
		{name: "invalid timezone", params: []*commonpb.KeyValuePair{{Key: common.TimezoneKey, Value: "Invalid/Timezone"}}, want: merr.ErrParameterInvalid},
		{name: "invalid ignore growing", params: []*commonpb.KeyValuePair{{Key: IgnoreGrowingKey, Value: "maybe"}}, want: merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			schema := createTestSchema()
			mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(100), tc.idErr)
			mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, tc.infoErr)
			mockTest(t, (*metacache.MetaCache).GetPartitions, nil, tc.partitionsErr)
			query := &QueryTask{
				ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
				RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
				request:         &milvuspb.QueryRequest{CollectionName: schema.Name, Expr: "id > 0", QueryParams: tc.params, PartitionNames: tc.partitions, Namespace: tc.namespace},
			}
			search := &SearchTask{
				ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
				SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{}},
				request:       &milvuspb.SearchRequest{CollectionName: schema.Name, Nq: 1, SearchParams: tc.params, PartitionNames: tc.partitions, Namespace: tc.namespace},
			}
			require.ErrorIs(t, query.PreExecute(ctx), tc.want)
			require.ErrorIs(t, search.PreExecute(ctx), tc.want)
		})
	}
}

func TestQueryTaskIteratorByPrimaryKey(t *testing.T) {
	ctx := context.Background()
	schema := createTestSchema()
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(42), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"p0": 17}, nil)
	snapshot := time.Unix(1700000000, 0)
	task := &QueryTask{
		ctx: ctx, baseTask: baseTask{MetaCache: newTestCache()},
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
		ids:             &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
		request: &milvuspb.QueryRequest{
			CollectionName: schema.Name, OutputFields: []string{"id"},
			GuaranteeTimestamp: tsoutil.ComposeTSByTime(snapshot),
			QueryParams:        []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}, {Key: ReduceStopForBestKey, Value: "true"}},
		},
	}
	task.SetTs(tsoutil.ComposeTSByTime(snapshot.Add(time.Hour)))
	require.NoError(t, task.PreExecute(ctx))
	require.Equal(t, "id in [ 7 ]", task.request.GetExpr())
	require.Equal(t, task.request.GuaranteeTimestamp, task.GetMvccTimestamp())
	require.Equal(t, tsoutil.ComposeTSByTime(snapshot.Add(-time.Minute)), task.GetCollectionTtlTimestamps())
	require.Equal(t, uint64(snapshot.UnixMilli()*1000), task.GetEntityTtlPhysicalTime())
	require.True(t, task.GetReduceStopForBest())
}

func TestQueryTaskPreExecuteEntityTtlPhysicalTime(t *testing.T) {
	const (
		collectionID = int64(100)
		partitionID  = int64(200)
	)
	beginTime := time.Unix(1_700_000_000, 0)
	beginTS := tsoutil.ComposeTSByTime(beginTime)
	olderUpdateTime := beginTime.Add(-10 * time.Minute)
	olderUpdateTS := tsoutil.ComposeTSByTime(olderUpdateTime)
	newerUpdateTime := beginTime.Add(5 * time.Second)
	newerUpdateTS := tsoutil.ComposeTSByTime(newerUpdateTime)
	sessionTime := beginTime.Add(-5 * time.Minute)
	sessionTS := tsoutil.ComposeTSByTime(sessionTime)
	iterSnapshotTime := beginTime.Add(-2 * time.Minute)
	iterSnapshotTS := tsoutil.ComposeTSByTime(iterSnapshotTime)
	gracefulTime := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
	boundedTS := tsoutil.ComposeTSByTime(beginTime.Add(-gracefulTime))
	collectionTTL := time.Hour

	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_collection",
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "3600"},
		},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "expire_at", DataType: schemapb.DataType_Timestamptz, Nullable: true},
		},
	})
	info := &collectionInfo{
		CollID:        collectionID,
		Schema:        schema,
		CollectionTTL: uint64(collectionTTL),
	}
	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, info, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]UniqueID{
		paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(): partitionID,
	}, nil)

	for _, tc := range []struct {
		name          string
		level         commonpb.ConsistencyLevel
		updateTS      uint64
		reqGuarantee  uint64
		isIterator    bool
		wantGuarantee uint64
		wantMvcc      uint64
		wantTTLTime   time.Time
	}{
		{
			name:          "strong",
			level:         commonpb.ConsistencyLevel_Strong,
			updateTS:      olderUpdateTS,
			wantGuarantee: beginTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "strong_newer_schema",
			level:         commonpb.ConsistencyLevel_Strong,
			updateTS:      newerUpdateTS,
			wantGuarantee: newerUpdateTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "bounded",
			level:         commonpb.ConsistencyLevel_Bounded,
			updateTS:      olderUpdateTS,
			wantGuarantee: boundedTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "session",
			level:         commonpb.ConsistencyLevel_Session,
			updateTS:      olderUpdateTS,
			reqGuarantee:  sessionTS,
			wantGuarantee: sessionTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "eventually",
			level:         commonpb.ConsistencyLevel_Eventually,
			updateTS:      olderUpdateTS,
			wantGuarantee: olderUpdateTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "eventually_zero_update_ts",
			level:         commonpb.ConsistencyLevel_Eventually,
			updateTS:      0,
			wantGuarantee: 1,
			wantTTLTime:   beginTime,
		},
		{
			name:          "iterator_first_page",
			level:         commonpb.ConsistencyLevel_Bounded,
			updateTS:      olderUpdateTS,
			isIterator:    true,
			wantGuarantee: beginTS,
			wantMvcc:      beginTS,
			wantTTLTime:   beginTime,
		},
		{
			name:          "iterator_subsequent_page",
			level:         commonpb.ConsistencyLevel_Bounded,
			updateTS:      olderUpdateTS,
			reqGuarantee:  iterSnapshotTS,
			isIterator:    true,
			wantGuarantee: iterSnapshotTS,
			wantMvcc:      iterSnapshotTS,
			wantTTLTime:   iterSnapshotTime,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info.UpdateTimestamp = tc.updateTS
			ctx := context.Background()
			var queryParams []*commonpb.KeyValuePair
			if tc.isIterator {
				queryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
			}
			task := &QueryTask{
				baseTask:        baseTask{MetaCache: newTestCache()},
				Condition:       NewTaskCondition(ctx),
				RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
				ctx:             ctx,
				request: &milvuspb.QueryRequest{
					Base:               &commonpb.MsgBase{},
					DbName:             "default",
					CollectionName:     "test_collection",
					Expr:               "id in [1]",
					OutputFields:       []string{"id"},
					ConsistencyLevel:   tc.level,
					GuaranteeTimestamp: tc.reqGuarantee,
					QueryParams:        queryParams,
				},
			}
			require.NoError(t, task.OnEnqueue())
			task.SetTs(beginTS)

			require.NoError(t, task.PreExecute(ctx))
			require.Equal(t, tc.wantGuarantee, task.GetGuaranteeTimestamp())
			require.Equal(t, tc.wantMvcc, task.GetMvccTimestamp())
			require.Equal(t, uint64(tc.wantTTLTime.UnixMilli()*1000), task.GetEntityTtlPhysicalTime())
			require.Equal(t, tsoutil.ComposeTSByTime(tc.wantTTLTime.Add(-collectionTTL)), task.GetCollectionTtlTimestamps())
		})
	}
}
