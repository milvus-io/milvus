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
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPercentilePreExecutePushesOrderedGroupLimit(t *testing.T) {
	schema := createTestSchema()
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
	task := &QueryTask{
		baseTask:        baseTask{MetaCache: newTestCache()},
		ctx:             ctx,
		viewQueryClient: &fakeLegacyViewQueryClient{},
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{Timestamp: 200}},
		request: &milvuspb.QueryRequest{
			CollectionName: "test_collection",
			Expr:           "id > 0",
			OutputFields:   []string{"percentile_cont(id, 0.5)", "sum(id)"},
			QueryParams: []*commonpb.KeyValuePair{
				{Key: GroupByFieldsKey, Value: "name,id"}, {Key: OrderByFieldsKey, Value: "name:desc"},
				{Key: OffsetKey, Value: "2"}, {Key: LimitKey, Value: "3"},
			},
		},
	}
	require.NoError(t, task.PreExecute(ctx))
	require.EqualValues(t, 5, task.GetLimit())
	plan := task.plan.GetQuery()
	require.Equal(t, task.GetLimit(), plan.GetLimit())
	require.Len(t, plan.GetOrderByFields(), 2)
	require.EqualValues(t, 102, plan.OrderByFields[0].FieldId)
	require.EqualValues(t, 100, plan.OrderByFields[1].FieldId)

	withoutView := &QueryTask{
		baseTask:        baseTask{MetaCache: newTestCache()},
		ctx:             ctx,
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{Timestamp: 200}},
		request:         task.request,
	}
	require.ErrorIs(t, withoutView.PreExecute(ctx), merr.ErrServiceUnimplemented)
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
	percentile, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, .5)
	require.NoError(t, err)
	functions := []agg.AggregateBase{percentile}
	plans := agg.AggregatesToPB(functions)
	mapping, err := agg.NewAggregationFieldMap([]string{name}, []string{"pk"}, functions)
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(testSchema(), 1, 1, reduce.IReduceNoOrder, []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}, []int64{100}, plans, mapping, nil, nil)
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
