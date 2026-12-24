package dql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPercentilePreExecute(t *testing.T) {
	collection := createTestSchema().CollectionSchema
	collection.Fields = append(collection.Fields, &schemapb.FieldSchema{FieldID: 103, Name: "price", DataType: schemapb.DataType_Int64})
	schema := mustNewSchemaInfo(collection)
	patch := func(target any, values ...any) {
		m := mockTest(t, target, values...)
		t.Cleanup(func() { m.UnPatch() })
	}
	patch((*metacache.MetaCache).GetCollectionID, int64(1001), nil)
	patch((*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	patch((*metacache.MetaCache).GetCollectionSchema, schema, nil)
	patch(IsPartitionKeyMode, false, nil)
	patch(GetPartitionIDs, []int64{1}, nil)

	ctx := context.Background()
	newTask := func(outputFields ...string) *QueryTask {
		return &QueryTask{
			baseTask:        baseTask{MetaCache: newTestCache()},
			ctx:             ctx,
			viewQueryClient: &fakeLegacyViewQueryClient{},
			RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{Timestamp: 200}},
			request: &milvuspb.QueryRequest{
				CollectionName: "test_collection",
				Expr:           "id > 0",
				OutputFields:   outputFields,
				QueryParams: []*commonpb.KeyValuePair{
					{Key: GroupByFieldsKey, Value: "name,id"},
					{Key: OrderByFieldsKey, Value: "name:desc"},
					{Key: OffsetKey, Value: "2"},
					{Key: LimitKey, Value: "3"},
				},
			},
		}
	}
	task := newTask("percentile_cont(id, 0.5)", "sum(id)")
	require.NoError(t, task.PreExecute(ctx))
	require.EqualValues(t, 5, task.GetLimit())
	plan := task.plan.GetQuery()
	require.Equal(t, task.GetLimit(), plan.GetLimit())
	require.Len(t, plan.GetOrderByFields(), 2)
	require.EqualValues(t, 102, plan.OrderByFields[0].FieldId)
	require.EqualValues(t, 100, plan.OrderByFields[1].FieldId)
	require.EqualValues(t, paramtable.Get().CommonCfg.PercentileBuckets.GetAsInt(), plan.GetAggregates()[0].GetPercentile().GetBuckets())

	withoutView := newTask("percentile_cont(id, 0.5)", "sum(id)")
	withoutView.viewQueryClient = nil
	require.ErrorIs(t, withoutView.PreExecute(ctx), merr.ErrServiceUnimplemented)

	shared := newTask("percentile_cont(id, 0.5)", "approx_percentile(id, 0.95)", "approx_percentile(id, 0.99, 512)",
		"approx_percentile(id, 0.75, 512)", "approx_percentile(price, 0.95, 2048)")
	require.NoError(t, shared.PreExecute(ctx))
	aggregates := shared.plan.GetQuery().GetAggregates()
	require.Len(t, aggregates, 2)
	require.EqualValues(t, 100, aggregates[0].GetFieldId())
	require.EqualValues(t, 512, aggregates[0].GetPercentile().GetBuckets())
	require.EqualValues(t, 103, aggregates[1].GetFieldId())
	require.EqualValues(t, 2048, aggregates[1].GetPercentile().GetBuckets())

	conflicting := newTask("approx_percentile(id, 0.95, 512)", "approx_percentile(id, 0.99, 2048)")
	err := conflicting.PreExecute(ctx)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "must use the same bucket count")
}

func percentileShard(keys []int64, samples ...[]int64) *internalpb.RetrieveResults {
	rows := make([]*schemapb.ScalarField, len(samples))
	for index, values := range samples {
		words := []int64{int64(len(values)), values[0], int64(len(values))}
		for _, v := range values {
			words = append(words, v, 1)
		}
		rows[index] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: words}}}
	}
	return &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
		makeTestInt64Field(100, "pk", keys),
		{
			Type: schemapb.DataType_Array,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
					ElementType: schemapb.DataType_Int64,
					Data:        rows,
				}},
			}},
		},
	}}
}

func TestQueryPipelinePercentileGroupOrderOffsetAndProjection(t *testing.T) {
	name := "percentile_cont(val, 0.5)"
	percentile, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	functions := []agg.LogicalAggregate{percentile}
	compiled, err := agg.CompileAggregationPlan(functions)
	require.NoError(t, err)
	plans := compiled.Physical
	mapping, err := agg.NewAggregationFieldMap([]string{name}, []string{"pk"}, functions)
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(testSchema(), 1, 1, reduce.IReduceNoOrder, []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}, []int64{100}, plans, mapping, nil, nil, nil)
	require.NoError(t, err)
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{
		percentileShard([]int64{3, 1}, []int64{30, 90}, []int64{1, 100}),
		percentileShard([]int64{1, 2, 3}, []int64{2, 3}, []int64{15, 15}, []int64{40, 50}),
	})
	require.NoError(t, err)
	require.Len(t, result.GetFieldsData(), 1)
	require.Equal(t, name, result.GetFieldsData()[0].GetFieldName())
	require.Equal(t, []float64{15}, result.GetFieldsData()[0].GetScalars().GetDoubleData().GetData())
}

func TestPercentileReadUsageIncludesRescan(t *testing.T) {
	name := "percentile_cont(val, 0.5)"
	percentile, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	functions := []agg.LogicalAggregate{percentile}
	mapping, err := agg.NewAggregationFieldMap([]string{name}, []string{"pk"}, functions)
	require.NoError(t, err)

	summary := percentileShard([]int64{1}, []int64{1})
	// One bucket for [1, 4, 10] leaves the median unresolved.
	summary.FieldsData[1].GetScalars().GetArrayData().Data[0].GetLongData().Data = []int64{3, 1, 1, 10, 3}
	summary.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{
		DataBytes: 48, ValidityBits: map[int64]uint64{101: 3},
	}}
	candidates := percentileShard([]int64{1}, []int64{1})
	// One value equal to each endpoint and 4 inside the interval.
	candidates.FieldsData[1].GetScalars().GetArrayData().Data[0].GetLongData().Data = []int64{2, 0, 1, 1, 4, 1, 1, 0}
	candidates.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{
		DataBytes: 32, ValidityBits: map[int64]uint64{101: 5},
	}}

	legacy := &fakeLegacyQueryClient{query: func(round int) (*queryclient.LegacyQueryResult, error) {
		if round == 1 {
			return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{summary}, Plans: []queryclient.ShardPlan{{}}}, nil
		}
		return &queryclient.LegacyQueryResult{Results: []*internalpb.RetrieveResults{candidates}}, nil
	}}
	task := newQueryViewQueryTask(t, legacy, 1)
	task.ctx = t.Context()
	task.schema = mustNewSchemaInfo(testSchema())
	task.queryParams = &queryParams{limit: 1}
	task.GroupByFieldIds = []int64{100}
	compiled, err := agg.CompileAggregationPlan(functions)
	require.NoError(t, err)
	task.Aggregates = compiled.Physical
	task.aggregationFieldMap = mapping
	task.CollectQueryReadUsage = true

	require.NoError(t, task.Execute(t.Context()))
	require.NoError(t, task.PostExecute(t.Context()))
	require.Equal(t, 2, legacy.queryCalled)
	require.EqualValues(t, 80, task.ReadUsage().GetDataBytes())
	require.True(t, legacy.lastQuery.Req.GetCollectQueryReadUsage())
	require.True(t, legacy.lastQuery.PercentileCandidates)
	require.Equal(t, task.GetCollectionID(), legacy.lastQuery.Req.GetCollectionID())
	require.EqualValues(t, 8, task.ReadUsage().GetValidityBits()[101])
	require.Equal(t, []float64{4}, task.result.GetFieldsData()[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, querymeter.ReadBytes{Queried: 81, Returned: 8}, task.UsageBytes())
}

func TestPercentileCandidateFailureEscapesParent(t *testing.T) {
	legacy := &fakeLegacyQueryClient{err: merr.ErrServiceUnavailable}
	task := newQueryViewQueryTask(t, legacy, 1)
	task.queryViewPlans = []queryclient.ShardPlan{{}}
	_, err := task.readPercentileCandidates(t.Context(), nil, nil)
	require.ErrorIs(t, err, legacy.err)
	require.Equal(t, 1, legacy.queryCalled)
	require.True(t, legacy.lastQuery.PercentileCandidates)
	require.Equal(t, task.GetCollectionID(), legacy.lastQuery.Req.GetCollectionID())
	require.Equal(t, task.queryViewPlans, legacy.lastQuery.Plans)
}

func TestPercentileCandidateMissingUsageIsTerminal(t *testing.T) {
	legacy := &fakeLegacyQueryClient{queryResult: &queryclient.LegacyQueryResult{
		Results: []*internalpb.RetrieveResults{{Status: merr.Success()}},
	}}
	task := newQueryViewQueryTask(t, legacy, 1)
	task.queryViewPlans = []queryclient.ShardPlan{{}}
	_, err := task.readPercentileCandidates(t.Context(), nil, &internalpb.QueryReadUsage{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.True(t, legacy.lastQuery.Req.GetCollectQueryReadUsage())
	require.Equal(t, 1, legacy.queryCalled)
}
