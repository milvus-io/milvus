package segments

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestAggregateValidityAfterOrdering(t *testing.T) {
	paramtable.Init()
	schema := testQueryPipelineSchema()
	schema.Fields[1].Nullable = true
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "g", DataType: schemapb.DataType_Int64})
	for _, op := range []planpb.AggregateOp{planpb.AggregateOp_min, planpb.AggregateOp_max, planpb.AggregateOp_sum} {
		for _, ordered := range []bool{false, true} {
			for _, limit := range []int64{1, 10} {
				t.Run(fmt.Sprintf("%s/ordered=%v/limit=%d", op, ordered, limit), func(t *testing.T) {
					aggs := []*planpb.Aggregate{{Op: op, FieldId: 101}}
					var order []*planpb.OrderByField
					if ordered {
						order = []*planpb.OrderByField{{FieldId: 102, Ascending: true}}
					}
					req := buildQueryReqForDelegator(limit, nil, order, []int64{102}, aggs)
					values := makeInt64Field(0, "", []int64{9, 0})
					typeutil.SetFieldDataValidData(values, []bool{true, false})
					input := &segcorepb.RetrieveResults{FieldsData: []*schemapb.FieldData{makeInt64Field(102, "g", []int64{2, 1}), values}}
					before := proto.Clone(input)
					pipeline, msg, err := buildStandardQNPipeline(req, schema, nil, []*segcorepb.RetrieveResults{input}, nil, nil)
					require.NoError(t, err)
					output, err := pipeline.Run(t.Context(), nil, msg)
					require.NoError(t, err)
					qn, err := extractSegcoreResult(output, []*segcorepb.RetrieveResults{input}, req, schema)
					require.NoError(t, err)
					shard, err := RunDelegatorQueryPipeline(t.Context(), req, schema, []*internalpb.RetrieveResults{{FieldsData: qn.FieldsData}})
					require.NoError(t, err)
					require.True(t, proto.Equal(before, input), "projection cannot mutate source fields")
					for _, fields := range [][]*schemapb.FieldData{qn.FieldsData, shard.FieldsData} {
						require.Equal(t, typeutil.GetFieldDataValidData(fields[1]), fields[1].GetValidData())
						// Decode the actual response as a released reader: only top-level validity.
						legacy := proto.Clone(&internalpb.RetrieveResults{FieldsData: fields}).(*internalpb.RetrieveResults)
						for _, field := range legacy.FieldsData {
							field.GetScalars().ValidData = nil
						}
						want := int64(5)
						if op == planpb.AggregateOp_max {
							want = -5
						}
						other := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{makeInt64Field(102, "g", []int64{1}), makeInt64Field(0, "", []int64{want})}}
						reducer := agg.NewGroupAggReducer([]int64{102}, aggs, -1, schema)
						partials, err := reducer.DecodeInternalResults([]*internalpb.RetrieveResults{legacy, other})
						require.NoError(t, err)
						merged, err := reducer.Merge(t.Context(), partials)
						require.NoError(t, err)
						for i, key := range merged.GetFieldDatas()[0].GetScalars().GetLongData().GetData() {
							if key == 1 {
								require.Equal(t, want, merged.GetFieldDatas()[1].GetScalars().GetLongData().GetData()[i])
							}
						}
					}
				})
			}
		}
	}
}

func TestEmptyQNGlobalIdentityProjectsValidity(t *testing.T) {
	schema := testQueryPipelineSchema()
	req := &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{Aggregates: []*planpb.Aggregate{{Op: planpb.AggregateOp_min, FieldId: 101}, {Op: planpb.AggregateOp_count, FieldId: 101}}}}
	result, _, err := RunQNQueryPipeline(t.Context(), req, schema, nil, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []bool{false}, result.FieldsData[0].GetValidData())
	require.Equal(t, []bool{true}, result.FieldsData[1].GetValidData())
}

func TestHLLQueryNodePartials(t *testing.T) {
	schema := testQueryPipelineSchema()
	op, err := agg.NewAggregate("approx_count_distinct", 101, "estimate", schemapb.DataType_Int64)
	require.NoError(t, err)
	plan, err := agg.CompileAggregationPlan([]agg.LogicalAggregate{op})
	require.NoError(t, err)
	req := buildQueryReqForDelegator(-1, nil, nil, nil, plan.Physical)
	m, err := plan.FieldMap([]string{"estimate"}, nil)
	require.NoError(t, err)
	col := nativeHLLColumn(t)
	part := &segcorepb.RetrieveResults{FieldsData: []*schemapb.FieldData{col}}
	for _, tc := range []struct {
		inputs []*segcorepb.RetrieveResults
		want   int64
	}{
		{nil, 0}, {[]*segcorepb.RetrieveResults{part}, 3}, {[]*segcorepb.RetrieveResults{part, part}, 3},
	} {
		result, _, err := RunQNQueryPipeline(t.Context(), req, schema, nil, tc.inputs, nil, nil, nil, &segcore.RetrievePlan{})
		require.NoError(t, err)
		require.Len(t, result.FieldsData, 1)
		require.Equal(t, schemapb.DataType_Array, result.FieldsData[0].GetType())
		require.Equal(t, schemapb.DataType_Int64, result.FieldsData[0].GetScalars().GetArrayData().GetElementType())
		out, err := m.Finalize(result.FieldsData)
		require.NoError(t, err)
		require.Equal(t, []int64{tc.want}, out[0].GetScalars().GetLongData().Data)
	}
}

func nativeHLLColumn(t *testing.T) *schemapb.FieldData {
	t.Helper()
	// A native compact HLL_8 cell with three distinct integer values.
	wire, err := hex.DecodeString("08161a25421f0a1b1a190a171482829ce0b080c2810881f9f6b2a083afe805d9c99d5f10058a010101")
	require.NoError(t, err)
	col := new(schemapb.FieldData)
	require.NoError(t, proto.Unmarshal(wire, col))
	return col
}

func TestHLLQNOutputLimitAfterMerge(t *testing.T) {
	table := paramtable.Get()
	key := table.QuotaConfig.MaxOutputSize.Key
	original := table.QuotaConfig.MaxOutputSize.GetValue()
	t.Cleanup(func() { require.NoError(t, table.Save(key, original)) })
	setLimit := func(n int) { require.NoError(t, table.Save(key, strconv.Itoa(n))) }

	schema := testQueryPipelineSchema()
	hll, err := agg.NewAggregate("approx_count_distinct", 101, "estimate", schemapb.DataType_Int64)
	require.NoError(t, err)
	sum, err := agg.NewAggregate("sum", 101, "total", schemapb.DataType_Int64)
	require.NoError(t, err)
	run := func(ops []agg.LogicalAggregate, keys []int64, inputs ...*segcorepb.RetrieveResults) (*segcorepb.RetrieveResults, error) {
		plan, err := agg.CompileAggregationPlan(ops)
		require.NoError(t, err)
		req := buildQueryReqForDelegator(-1, nil, nil, keys, plan.Physical)
		result, _, err := RunQNQueryPipeline(t.Context(), req, schema, nil, inputs, nil, nil, nil, &segcore.RetrievePlan{})
		return result, err
	}

	// Both segments fit separately. The merged groups exceed the same quota.
	grouped := func(id int64) *segcorepb.RetrieveResults {
		return &segcorepb.RetrieveResults{FieldsData: []*schemapb.FieldData{
			makeInt64Field(100, "pk", []int64{id}), nativeHLLColumn(t),
		}}
	}
	ops, keys := []agg.LogicalAggregate{hll}, []int64{100}
	a, b := grouped(1), grouped(2)
	setLimit(0)
	merged, err := run(ops, keys, a, b)
	require.NoError(t, err)
	size := proto.Size(merged)
	require.Greater(t, size, max(proto.Size(a), proto.Size(b)))
	setLimit(size)
	_, err = run(ops, keys, a, b)
	require.NoError(t, err)
	setLimit(size - 1)
	_, err = run(ops, keys, a)
	require.NoError(t, err)
	_, err = run(ops, keys, a, b)
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)

	// Cover empty global identity, mixed physical columns, and scalar-only output.
	setLimit(1)
	_, err = run(ops, nil)
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
	total := makeInt64Field(0, "", []int64{42})
	_, err = run([]agg.LogicalAggregate{sum, hll}, nil, &segcorepb.RetrieveResults{
		FieldsData: []*schemapb.FieldData{total, nativeHLLColumn(t)},
	})
	require.ErrorIs(t, err, merr.ErrServiceQuotaExceeded)
	_, err = run([]agg.LogicalAggregate{sum}, nil, &segcorepb.RetrieveResults{FieldsData: []*schemapb.FieldData{total}})
	require.NoError(t, err)
}
