package dml

import (
	"context"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/internal/querytest"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestComplexDeleteQueryViewBatch(t *testing.T) {
	for _, scenario := range []string{
		"int64", "varchar", "empty", "zero_hits", "missing_usage", "usage_overflow",
		"query_error", "incomplete", "incomplete_empty", "rate_limit", "enqueue_error", "write_error",
	} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			pkType := schemapb.DataType_Int64
			values := []any{int64(1), int64(2), int64(3)}
			if scenario == "varchar" {
				pkType = schemapb.DataType_VarChar
				values = []any{"a", "文", "é"}
			}
			schema := mustNewSchemaInfo(&schemapb.CollectionSchema{Version: 7, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: pkType},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
			}})
			plan, err := planparserv2.CreateRetrievePlan(schema.SchemaHelper, "value < 3", nil)
			require.NoError(t, err)
			ids := func(values ...any) *schemapb.IDs {
				result := &schemapb.IDs{}
				for _, value := range values {
					typeutil.AppendID(result, value)
				}
				return result
			}
			rows := []*internalpb.RetrieveResults{
				{Ids: ids(values[0], values[1]), AllRetrieveCount: 7, ScannedRemoteBytes: 10, ScannedTotalBytes: 20},
				{Ids: ids(values[1], values[2]), AllRetrieveCount: 5, ScannedRemoteBytes: 30, ScannedTotalBytes: 40},
			}
			for i, result := range rows {
				result.CostAggregation = &internalpb.CostAggregation{
					QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: uint64(i+1) * 20, ValidityBits: map[int64]uint64{101: 3}},
				}
			}
			if scenario == "zero_hits" {
				for _, result := range rows {
					result.Ids = nil
				}
			}
			if scenario == "missing_usage" {
				rows[1].CostAggregation = nil
			}
			if scenario == "usage_overflow" {
				// The payload fits exactly. Only the combined validity byte overflows.
				rows[1].CostAggregation.QueryReadUsage.DataBytes = math.MaxInt64 - 20
			}
			if scenario == "empty" {
				rows = nil
			}
			if scenario == "incomplete" || scenario == "incomplete_empty" {
				rows[1].HasMoreResult = true
				if scenario == "incomplete_empty" {
					rows[1].Ids = nil
				}
			}
			host := &dmlReadHost{meta: &queryclient.CollectionMetadata{Schema: schema, CollectionID: 10, PartitionIDs: map[string]int64{"p": 11}}}
			var captured *internalpb.RetrieveRequest
			shards := &querytest.Shards{Channels: []string{"a", "b"}}
			if scenario == "query_error" {
				shards.Channels = shards.Channels[:1]
			}
			shards.Plan = func(_ context.Context, req *viewpb.GetQueryPlanRequest, plan *viewpb.QueryPlan) error {
				if req.GetShardId().GetVchannel() == "a" {
					captured = proto.CloneOf(req.GetLegacyRetrieveRequest())
				}
				if len(rows) == 0 {
					plan.WorkNodes = nil
				}
				return nil
			}
			shards.Query = func(_ context.Context, req *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
				if scenario == "query_error" {
					return nil, merr.ErrServiceUnavailable
				}
				if req.GetShardId().GetVchannel() == "a" {
					return rows[0], nil
				}
				return rows[1], nil
			}
			client := shards.Client(t, queryclient.ViewQueryClientConfig{MetadataProvider: host, TSOProvider: host, LoadInfoClient: &mocks.MockMixCoordClient{}})
			// Transient query errors consult the authoritative load config.
			loadInfo := mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(&querypb.GetQueryViewLoadInfoResponse{
				Status: merr.Success(), PartitionIDs: []int64{11},
			}, nil).Build()
			defer loadInfo.UnPatch()

			idPatch := mockey.Mock((*allocator.IDAllocator).AllocOne).Return(int64(42), nil).Build()
			defer idPatch.UnPatch()
			tsoPatch := mockey.Mock((*mockTsoAllocator).AllocOne).Return(uint64(100), nil).Build()
			defer tsoPatch.UnPatch()

			var limited *schemapb.IDs
			limitCalls := 0
			limit := mockey.Mock((*limiterMock).Alloc).To(func(_ *limiterMock, _ context.Context, dbID int64, partitions map[int64][]int64, rateType internalpb.RateType, n int) error {
				limitCalls++
				require.Equal(t, int64(9), dbID)
				require.Equal(t, map[int64][]int64{10: {11}}, partitions)
				require.Equal(t, internalpb.RateType_DMLDelete, rateType)
				limited = ids(values...)
				require.Equal(t, proto.Size(limited), n)
				if scenario == "rate_limit" {
					return merr.ErrServiceRateLimit
				}
				return nil
			}).Build()
			defer limit.UnPatch()
			var produced *schemapb.IDs
			produce := mockey.Mock((*DeleteRunner).produce).To(func(_ *DeleteRunner, ctx context.Context, primaryKeys *schemapb.IDs, partitionID int64) (*DeleteTask, error) {
				require.Equal(t, int64(11), partitionID)
				produced = proto.Clone(primaryKeys).(*schemapb.IDs)
				if scenario == "enqueue_error" {
					return nil, merr.ErrServiceUnavailable
				}
				task := &DeleteTask{Condition: NewTaskCondition(ctx), count: int64(typeutil.GetSizeOfIDs(primaryKeys)), sessionTS: 200}
				if scenario == "write_error" {
					task.Notify(merr.ErrServiceUnavailable)
				} else {
					task.Notify(nil)
				}
				return task, nil
			}).Build()
			defer produce.UnPatch()

			runner := &DeleteRunner{
				req:    &milvuspb.DeleteRequest{CollectionName: "batch_delete", Expr: "value < 3", PartitionName: "p", ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
				result: &milvuspb.MutationResult{Status: merr.Success()},
				schema: schema, plan: plan, dbID: 9, collectionID: 10, partitionIDs: []int64{11},
				idAllocator: &allocator.IDAllocator{}, limiter: &limiterMock{},
				// No legacy LB: falling back to GetShardLeaders would fail this test.
			}
			runner.viewQueryClient = client
			runner.EnableQueryReadUsage()
			runner.EnableWriteUsage()
			err = runner.Run(ctx)
			switch scenario {
			case "query_error", "enqueue_error", "write_error":
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			case "incomplete", "incomplete_empty", "missing_usage", "usage_overflow":
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			case "rate_limit":
				require.ErrorIs(t, err, merr.ErrServiceRateLimit)
			default:
				require.NoError(t, err)
			}
			if scenario == "incomplete" || scenario == "incomplete_empty" {
				require.ErrorContains(t, err, "incomplete QueryView batch for complex delete")
				require.EqualValues(t, 7, runner.AllQueryCnt())
				require.EqualValues(t, 10, runner.ScannedRemoteBytes())
				require.EqualValues(t, 20, runner.ScannedTotalBytes())
			}
			if scenario == "query_error" {
				require.Equal(t, 1, loadInfo.Times())
			} else {
				require.Zero(t, loadInfo.Times())
			}
			require.NotNil(t, captured)
			require.Equal(t, int64(9), captured.GetDbID())
			require.Equal(t, int64(10), captured.GetCollectionID())
			require.EqualValues(t, 7, captured.GetSchemaVersion())
			require.Equal(t, []int64{11}, captured.GetPartitionIDs())
			require.Equal(t, commonpb.ConsistencyLevel_Strong, captured.GetConsistencyLevel())
			require.EqualValues(t, typeutil.Unlimited, captured.GetLimit())
			require.Equal(t, metrics.DeleteQueryLabel, captured.GetQueryLabel())
			require.True(t, captured.GetCollectQueryReadUsage())
			bytes, usagePresent := runner.QueryReadBytes()
			switch scenario {
			case "query_error", "incomplete", "incomplete_empty", "missing_usage", "usage_overflow":
				require.False(t, usagePresent)
			case "empty":
				require.True(t, usagePresent)
				require.Zero(t, bytes)
			default:
				require.True(t, usagePresent)
				require.EqualValues(t, 61, bytes)
			}
			require.Equal(t, []int64{100, common.TimeStampField}, captured.GetOutputFieldsId())
			parsed := &planpb.PlanNode{}
			require.NoError(t, proto.Unmarshal(captured.GetSerializedExprPlan(), parsed))
			require.EqualValues(t, typeutil.Unlimited, parsed.GetQuery().GetLimit())
			require.True(t, proto.Equal(plan.GetQuery().GetPredicates(), parsed.GetQuery().GetPredicates()))
			if scenario == "int64" || scenario == "varchar" {
				require.True(t, proto.Equal(ids(values...), produced), "overlapping worker results must produce each PK once")
				require.EqualValues(t, 3, runner.Result().GetDeleteCnt())
				require.EqualValues(t, 200, runner.Result().GetTimestamp())
				require.EqualValues(t, 12, runner.AllQueryCnt())
				require.EqualValues(t, 40, runner.ScannedRemoteBytes())
				require.EqualValues(t, 60, runner.ScannedTotalBytes())
				if scenario == "int64" {
					require.EqualValues(t, 24, runner.WriteBytes())
				} else {
					require.EqualValues(t, len("a文é"), runner.WriteBytes())
				}
			} else {
				require.Zero(t, runner.Result().GetDeleteCnt())
				require.Zero(t, runner.WriteBytes())
			}
			switch scenario {
			case "query_error", "incomplete", "incomplete_empty", "empty", "zero_hits", "missing_usage", "usage_overflow":
				require.Zero(t, limitCalls)
			}
			if scenario != "int64" && scenario != "varchar" && scenario != "enqueue_error" && scenario != "write_error" {
				require.Nil(t, produced, "failed, incomplete or empty reads must not enqueue a delete")
			}
		})
	}
}

// A failed read says nothing about the metadata it was bound to. The next attempt
// must resolve the request again and read at a new snapshot, and only the final
// attempt's rows are deleted. The request still counts once.
func TestComplexDeleteQueryViewReplansEachAttempt(t *testing.T) {
	ctx := context.Background()
	enabled := featureusage.Enabled()
	t.Cleanup(func() { featureusage.SetEnabled(enabled) })
	featureusage.SetEnabled(true)
	newSchema := func(version int32, valueID int64) *schemaInfo {
		return mustNewSchemaInfo(&schemapb.CollectionSchema{Version: version, Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: valueID, Name: "value", DataType: schemapb.DataType_Int64},
		}})
	}
	retired, current := newSchema(7, 101), newSchema(8, 102)
	partition := mockey.Mock((*MockCache).GetPartitionID).Return(int64(11), nil).Build()
	defer partition.UnPatch()

	cache := NewMockCache(t)
	cache.EXPECT().GetDatabaseInfo(mock.Anything, "db").Return(&databaseInfo{DBID: 9}, nil)
	cache.EXPECT().GetCollectionID(mock.Anything, "db", "tenant").Return(int64(10), nil)
	cache.EXPECT().GetCollectionInfo(mock.Anything, "db", "tenant", int64(10)).Return(&collectionInfo{
		CollID: 10, VChannels: []string{"v-retired"}, Schema: retired,
	}, nil).Once()
	host := &dmlReadHost{
		meta: &queryclient.CollectionMetadata{CollectionID: 10, Schema: retired, VChannels: []string{"v-retired"}, PartitionIDs: map[string]int64{"p": 11}},
		next: &queryclient.CollectionMetadata{CollectionID: 10, Schema: current, VChannels: []string{"v-current"}, PartitionIDs: map[string]int64{"p": 12}},
	}
	var reads []*viewpb.QueryOnViewRequest
	client := host.client(t, func(req *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
		reads = append(reads, proto.CloneOf(req))
		if len(reads) == 1 {
			return nil, merr.Wrap(merr.ErrQueryViewNotReady, "read failed")
		}
		return &internalpb.RetrieveResults{
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}}, AllRetrieveCount: 2,
		}, nil
	})
	var bindings []frame.ReadBinding
	client.onBound = func(b *frame.ReadBinding) { bindings = append(bindings, *b) }
	var produced []*schemapb.IDs
	produce := mockey.Mock((*DeleteRunner).produce).To(func(dr *DeleteRunner, ctx context.Context, primaryKeys *schemapb.IDs, _ int64) (*DeleteTask, error) {
		require.Equal(t, []vChan{"v-current"}, dr.vChannels, "the write follows the attempt that read the rows")
		produced = append(produced, proto.Clone(primaryKeys).(*schemapb.IDs))
		task := &DeleteTask{Condition: NewTaskCondition(ctx), count: int64(typeutil.GetSizeOfIDs(primaryKeys))}
		task.Notify(nil)
		return task, nil
	}).Build()
	defer produce.UnPatch()

	runner := &DeleteRunner{
		metaCache: cache,
		req: &milvuspb.DeleteRequest{
			DbName: "db", CollectionName: "tenant", Expr: "value < {limit}", PartitionName: "p",
			ExprTemplateValues: map[string]*schemapb.TemplateValue{"limit": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 3}}},
		},
		idAllocator: &mockIDAllocatorInterface{},
	}
	runner.viewQueryClient = client

	before := featureCounts()
	require.NoError(t, runner.Init(ctx))
	require.Equal(t, []int64{11}, runner.partitionIDs)
	require.NoError(t, runner.Run(ctx))

	counted := featureDelta(before, featureCounts())
	require.Contains(t, counted, "delete_mode=filter")
	require.Contains(t, counted, featureusage.FeatureExprTemplateValues.Name())
	for name, count := range counted {
		require.EqualValues(t, 1, count, name)
	}
	require.Len(t, reads, 2)
	require.Len(t, bindings, 2)
	require.EqualValues(t, 7, reads[0].GetLegacyReq().GetSchemaVersion())
	require.EqualValues(t, 8, reads[1].GetLegacyReq().GetSchemaVersion())
	require.Equal(t, []int64{11}, reads[0].GetLegacyReq().GetPartitionIDs())
	require.Equal(t, []int64{12}, reads[1].GetLegacyReq().GetPartitionIDs())
	require.Same(t, current.CollectionSchema, bindings[1].ReadSchema)
	require.Greater(t, bindings[1].BarrierMVCC, bindings[0].BarrierMVCC)
	require.Equal(t, bindings[1].BarrierMVCC, reads[1].GetLegacyReq().GetGuaranteeTimestamp())
	require.Equal(t, bindings[1].BarrierMVCC, reads[1].GetMvcc().GetGrowingTimetick())
	parsed := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(reads[1].GetLegacyReq().GetSerializedExprPlan(), parsed))
	require.EqualValues(t, typeutil.Unlimited, parsed.GetQuery().GetLimit())
	require.EqualValues(t, 102, parsed.GetQuery().GetPredicates().GetUnaryRangeExpr().GetColumnInfo().GetFieldId())
	require.Len(t, produced, 1)
	require.Equal(t, []int64{1, 2}, produced[0].GetIntId().GetData())
	require.EqualValues(t, 2, runner.Result().GetDeleteCnt())
	require.EqualValues(t, 2, runner.AllQueryCnt())
}

func TestComplexDeleteRequiresViewQueryClient(t *testing.T) {
	runner := &DeleteRunner{}
	err := runner.complexDelete(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "view query client is not initialized")
}

// A drop and recreate, or an alias reassignment, must not redirect the delete.
func TestComplexDeleteRetryRejectsReplacementCollection(t *testing.T) {
	host := &dmlReadHost{meta: &queryclient.CollectionMetadata{CollectionID: 11}}
	runner := &DeleteRunner{
		req:          &milvuspb.DeleteRequest{DbName: "db", CollectionName: "tenant", Expr: "value < 3"},
		collectionID: 10, viewQueryClient: host.client(t, nil),
	}

	require.ErrorIs(t, runner.complexDelete(t.Context()), merr.ErrCollectionNotFound)
	require.EqualValues(t, 10, runner.collectionID)
}
