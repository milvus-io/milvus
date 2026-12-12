package frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPercentileBindQuery(t *testing.T) {
	paramtable.Init()
	meta := &model.CollectionMeta{CollectionID: 1001, Name: "books", Schema: mustNewSchemaInfo(testSchema())}
	bind := func(fields ...string) (*QueryPlan, error) {
		req := &model.QueryRequest{Req: &milvuspb.QueryRequest{
			CollectionName: meta.Name, Expr: "pk > 0", OutputFields: fields,
			QueryParams: []*commonpb.KeyValuePair{
				{Key: GroupByFieldsKey, Value: "val,pk"},
				{Key: OrderByFieldsKey, Value: "val:desc"},
				{Key: OffsetKey, Value: "2"},
				{Key: LimitKey, Value: "3"},
			},
		}}
		return BindQuery(t.Context(), req, meta, collectionPartitions{}, model.RuntimeConfig{}, 7, 200, nil, true, nil, nil)
	}
	task, err := bind("percentile_cont(pk, 0.5)", "sum(pk)")
	require.NoError(t, err)
	require.EqualValues(t, 5, task.GetLimit())
	plan := task.plan.GetQuery()
	require.Equal(t, task.GetLimit(), plan.GetLimit())
	require.Len(t, plan.GetOrderByFields(), 2)
	require.EqualValues(t, 101, plan.OrderByFields[0].FieldId)
	require.EqualValues(t, 100, plan.OrderByFields[1].FieldId)
	require.EqualValues(t, paramtable.Get().CommonCfg.PercentileBuckets.GetAsInt(), plan.GetAggregates()[0].GetPercentile().GetBuckets())

	shared, err := bind("percentile_cont(pk, 0.5)", "approx_percentile(pk, 0.95)", "approx_percentile(pk, 0.99, 512)",
		"approx_percentile(pk, 0.75, 512)", "approx_percentile(val, 0.95, 2048)")
	require.NoError(t, err)
	aggregates := shared.plan.GetQuery().GetAggregates()
	require.Len(t, aggregates, 2)
	require.EqualValues(t, 100, aggregates[0].GetFieldId())
	require.EqualValues(t, 512, aggregates[0].GetPercentile().GetBuckets())
	require.EqualValues(t, 101, aggregates[1].GetFieldId())
	require.EqualValues(t, 2048, aggregates[1].GetPercentile().GetBuckets())

	_, err = bind("approx_percentile(pk, 0.95, 512)", "approx_percentile(pk, 0.99, 2048)")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "must use the same bucket count")
	for _, field := range []string{"percentile_cont(missing, 0.5)", "percentile_disc(pk, 2)"} {
		_, err = bind(field)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	params := paramtable.Get()
	key := params.CommonCfg.PercentileBuckets.Key
	previous := params.CommonCfg.PercentileBuckets.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	require.NoError(t, params.Save(key, "0"))
	_, err = bind("percentile_disc(pk, 0.5)")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestPercentileQueryRestrictions(t *testing.T) {
	paramtable.Init()
	meta := &model.CollectionMeta{CollectionID: 1001, Name: "books", Schema: mustNewSchemaInfo(testSchema())}
	req := &model.QueryRequest{Req: &milvuspb.QueryRequest{
		CollectionName: meta.Name, Expr: "random_sample(0.5)", OutputFields: []string{"percentile_disc(val, 0.5)"},
	}}
	bind := func() error {
		_, err := BindQuery(t.Context(), req, meta, collectionPartitions{}, model.RuntimeConfig{}, 7, 200, nil, true, nil, nil)
		return err
	}
	require.ErrorContains(t, bind(), "random_sample is not supported with exact percentile")
	req.Req.OutputFields = []string{"approx_percentile(val, 0.5)"}
	require.NoError(t, bind())
	req.Req.Expr = "pk > 0"
	req.Req.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}, {Key: LimitKey, Value: "3"}}
	require.ErrorContains(t, bind(), "percentile is not supported by Query iterator")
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
