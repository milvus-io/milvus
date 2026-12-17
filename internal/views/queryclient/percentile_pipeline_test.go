package queryclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPercentilePreExecute(t *testing.T) {
	paramtable.Init()
	meta := &CollectionMetadata{Schema: mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{Name: "id", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{Name: "name", FieldID: 102, DataType: schemapb.DataType_VarChar},
		{Name: "price", FieldID: 103, DataType: schemapb.DataType_Int64},
	}})}
	compile := func(fields ...string) (*planpb.QueryPlanNode, error) {
		req := booksQuery(fields...)
		req.Expr = "id > 0"
		req.GroupBy = []string{"name", "id"}
		req.OrderBy = []OrderByField{{Name: "name", Descending: true}}
		req.Limit, req.Offset = 3, 2
		c := &queryCompiler{req: req}
		if err := c.prepare(t.Context(), meta); err != nil {
			return nil, err
		}
		r, err := c.compile(t.Context(), &boundRead{ReadBinding: &frame.ReadBinding{ReadSchema: meta.Schema.CollectionSchema}, collection: meta}, nil)
		if err != nil {
			return nil, err
		}
		require.EqualValues(t, 5, r.GetLimit())
		require.EqualValues(t, 5, c.plan.GetQuery().GetLimit())
		return c.plan.GetQuery(), nil
	}
	plan, err := compile("percentile_cont(id, 0.5)", "sum(id)")
	require.NoError(t, err)
	require.Len(t, plan.GetOrderByFields(), 2)
	require.EqualValues(t, 102, plan.OrderByFields[0].FieldId)
	require.EqualValues(t, 100, plan.OrderByFields[1].FieldId)
	require.EqualValues(t, paramtable.Get().CommonCfg.PercentileBuckets.GetAsInt(), plan.GetAggregates()[0].GetPercentile().GetBuckets())
	shared, err := compile("percentile_cont(id, 0.5)", "approx_percentile(id, 0.95)", "approx_percentile(id, 0.99, 512)",
		"approx_percentile(id, 0.75, 512)", "approx_percentile(price, 0.95, 2048)")
	require.NoError(t, err)
	aggregates := shared.GetAggregates()
	require.Len(t, aggregates, 2)
	require.EqualValues(t, 100, aggregates[0].GetFieldId())
	require.EqualValues(t, 512, aggregates[0].GetPercentile().GetBuckets())
	require.EqualValues(t, 103, aggregates[1].GetFieldId())
	require.EqualValues(t, 2048, aggregates[1].GetPercentile().GetBuckets())

	_, err = compile("approx_percentile(id, 0.95, 512)", "approx_percentile(id, 0.99, 2048)")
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
	functions := []agg.AggregateBase{percentile}
	plans := agg.AggregatesToPB(functions)
	mapping, err := agg.NewAggregationFieldMap([]string{name}, []string{"pk"}, functions)
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(scanFixtureSchema(), 1, 1, reduce.IReduceNoOrder, []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}, []int64{100}, plans, mapping, nil, nil, nil)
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
