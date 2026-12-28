package segments

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func percentileArrayResult(values ...int64) *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{{
		Type: schemapb.DataType_Array,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
				ElementType: schemapb.DataType_Int64,
				Data: []*schemapb.ScalarField{{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
				}},
			}},
		}},
	}}}
}

func groupedPercentileArrayResult(groups []int64, samples ...[]int64) *internalpb.RetrieveResults {
	rows := make([]*schemapb.ScalarField, len(samples))
	for index, values := range samples {
		rows[index] = &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
		}
	}
	return &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
		makeInt64Field(100, "pk", groups),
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

func requireGroupedPercentileTopK(t *testing.T, fields []*schemapb.FieldData) {
	t.Helper()
	require.Len(t, fields, 2)
	require.Equal(t, []int64{1, 2}, fields[0].GetScalars().GetLongData().GetData())

	arrays := fields[1].GetScalars().GetArrayData()
	require.Equal(t, schemapb.DataType_Int64, arrays.GetElementType())
	require.Len(t, arrays.GetData(), 2)
	require.Equal(t, []int64{1, 100, 2, 3}, arrays.GetData()[0].GetLongData().GetData())
	require.Equal(t, []int64{20}, arrays.GetData()[1].GetLongData().GetData())
	for _, row := range arrays.GetData() {
		values := row.GetLongData().GetData()
		require.NotContains(t, values, int64(300))
		require.NotContains(t, values, int64(301))
		require.NotContains(t, values, int64(400))
		require.NotContains(t, values, int64(401))
	}
}

func TestPercentileGroupedArrayMergeWithExplicitGroupKeyTopK(t *testing.T) {
	function, err := agg.NewPercentileAggregate("percentile_cont", 101, "p", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	compiled, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{function})
	require.NoError(t, err)
	plans := compiled.Physical
	req := buildQueryReqForDelegator(2, nil,
		[]*planpb.OrderByField{{FieldId: 100, Ascending: true, NullsFirst: true}},
		[]int64{100}, plans)
	schema := testQueryPipelineSchema()
	sources := []*internalpb.RetrieveResults{
		groupedPercentileArrayResult(
			[]int64{3, 1, 4},
			[]int64{300}, []int64{1, 100}, []int64{400},
		),
		groupedPercentileArrayResult(
			[]int64{1, 2, 3, 4},
			[]int64{2, 3}, []int64{20}, []int64{301}, []int64{401},
		),
	}

	t.Run("query node", func(t *testing.T) {
		segcoreSources := make([]*segcorepb.RetrieveResults, len(sources))
		for index, source := range sources {
			segcoreSources[index] = &segcorepb.RetrieveResults{FieldsData: source.GetFieldsData()}
		}
		result, _, err := RunQNQueryPipeline(
			context.Background(), req, schema, nil, segcoreSources, nil, nil, nil, &segcore.RetrievePlan{},
		)
		require.NoError(t, err)
		requireGroupedPercentileTopK(t, result.GetFieldsData())
	})
}

func TestPercentileQNEmptyResults(t *testing.T) {
	function, err := agg.NewPercentileAggregate("percentile_cont", 101, "p", schemapb.DataType_Int64, 0.5)
	require.NoError(t, err)
	compiled, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{function})
	require.NoError(t, err)
	plans := compiled.Physical
	req := buildQueryReqForDelegator(-1, nil, nil, nil, plans)
	for _, result := range []*segcorepb.RetrieveResults{nil, {}} {
		empty, _, err := RunQNQueryPipeline(context.Background(), req, testQueryPipelineSchema(), nil,
			[]*segcorepb.RetrieveResults{result}, nil, nil, nil, &segcore.RetrievePlan{})
		require.NoError(t, err)
		require.Len(t, empty.GetFieldsData(), 1)
		array := empty.GetFieldsData()[0].GetScalars().GetArrayData()
		require.Equal(t, schemapb.DataType_Int64, array.GetElementType())
		require.Len(t, array.GetData(), 1)
		require.Empty(t, array.GetData()[0].GetLongData().GetData())
	}
}

func TestPercentileQNOutputLimitAfterMerge(t *testing.T) {
	table := paramtable.Get()
	key := table.QuotaConfig.MaxOutputSize.Key
	original := table.QuotaConfig.MaxOutputSize.GetValue()
	t.Cleanup(func() { require.NoError(t, table.Save(key, original)) })

	summary := []int64{2, 10, 2, 10, 1, 20, 1}
	for _, tc := range []struct {
		name     string
		groupIDs []int64
		input    *internalpb.RetrieveResults
	}{
		{"global", nil, percentileArrayResult(summary...)},
		{"grouped", []int64{100}, groupedPercentileArrayResult([]int64{1}, summary)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plans := []*planpb.Aggregate{{
				Op: planpb.AggregateOp_percentile, FieldId: 101, InputType: schemapb.DataType_Int64,
			}}
			req := buildQueryReqForDelegator(-1, nil, nil, tc.groupIDs, plans)
			source := &segcorepb.RetrieveResults{FieldsData: tc.input.GetFieldsData()}
			run := func(inputs ...*segcorepb.RetrieveResults) (*segcorepb.RetrieveResults, error) {
				result, _, err := RunQNQueryPipeline(
					t.Context(), req, testQueryPipelineSchema(), nil, inputs, nil, nil, nil, &segcore.RetrievePlan{},
				)
				return result, err
			}

			require.NoError(t, table.Save(key, "0"))
			one, err := run(source)
			require.NoError(t, err)
			merged, err := run(source, source)
			require.NoError(t, err)
			limit := max(proto.Size(source), proto.Size(one))
			require.Greater(t, proto.Size(merged), limit)

			require.NoError(t, table.Save(key, strconv.Itoa(limit)))
			_, err = run(source)
			require.NoError(t, err)
			_, err = run(source, source)
			require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
		})
	}
}
