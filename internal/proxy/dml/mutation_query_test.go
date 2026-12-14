package dml

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type mutationTestMetadata struct {
	collection   func() *queryclient.CollectionMeta
	partitions   map[string]int64
	partitionErr error
	onInvalidate func()
}

func (m mutationTestMetadata) GetCollectionMeta(context.Context, string, string, int64) (*queryclient.CollectionMeta, error) {
	return m.collection(), nil
}

func (m mutationTestMetadata) InvalidateCollection(context.Context, string, string) {
	if m.onInvalidate != nil {
		m.onInvalidate()
	}
}

func (m mutationTestMetadata) GetPartitions(context.Context, string, string) (map[string]int64, error) {
	return m.partitions, m.partitionErr
}

func (m mutationTestMetadata) GetPartitionsIndex(context.Context, string, string) ([]string, error) {
	return []string{"_default_0"}, nil
}

type (
	mutationTestPlan    struct{ queryclient.QueryPlanClient }
	mutationTestService struct {
		queryclient.ViewQueryServiceClient
	}
)
type mutationLoadInfo struct{}

func (mutationLoadInfo) GetQueryViewLoadInfo(context.Context, *querypb.GetQueryViewLoadInfoRequest, ...grpc.CallOption) (*querypb.GetQueryViewLoadInfoResponse, error) {
	return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{11}}, nil
}

// Keep planning, read recovery, final reduction and accounting on the real client.
type mutationBatch func(context.Context, *internalpb.RetrieveRequest, *schemapb.CollectionSchema, bool) ([]*internalpb.RetrieveResults, []queryclient.ShardPlan, error)

func embeddedMutationClient(t *testing.T, meta mutationTestMetadata, query mutationBatch) queryclient.ViewQueryClient {
	t.Helper()
	cfg := queryclient.CurrentRuntimeConfig()
	cfg.EnableReduceStream = false // This fixture supplies batch worker results.
	client, err := queryclient.NewViewQueryClient(queryclient.Config{RuntimeConfig: func() queryclient.RuntimeConfig { return cfg }}, queryclient.Dependencies{
		Metadata: meta, TimestampAllocator: &mockTsoAllocator{}, QueryPlanClient: mutationTestPlan{}, QueryServiceClient: mutationTestService{}, LoadInfoClient: mutationLoadInfo{},
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	if query != nil {
		patch := mockey.Mock(mockey.GetMethod(client, "queryBatch")).To(query).Build()
		t.Cleanup(func() { patch.UnPatch() })
	}
	return client
}

func deleteTestClient(t *testing.T, dr *DeleteRunner, query mutationBatch) queryclient.ViewQueryClient {
	t.Helper()
	parts := map[string]int64{"_default_0": 11}
	if len(dr.partitionIDs) > 0 {
		parts[dr.req.GetPartitionName()] = dr.partitionIDs[0]
	}
	return embeddedMutationClient(t, mutationTestMetadata{collection: func() *queryclient.CollectionMeta {
		return &queryclient.CollectionMeta{CollectionID: dr.collectionID, DBID: dr.dbID, DBName: dr.req.GetDbName(), Name: dr.req.GetCollectionName(), Schema: dr.schema, VChannels: dr.vChannels}
	}, partitions: parts}, query)
}

type mutationTestQuery struct {
	queryclient.ViewQueryClient
	run func(context.Context, *queryclient.QueryRequest) (*queryclient.QueryResponse, error)
}

func (q mutationTestQuery) Query(ctx context.Context, req *queryclient.QueryRequest) (*queryclient.QueryResponse, error) {
	return q.run(ctx, req)
}

// Replace the client at the DML boundary for tests of lookup requests, CAS or
// metering. Each response owns its metadata just like a successful read attempt.
func mockUpsertRead(task *UpsertTask, read func(context.Context, *queryclient.QueryRequest, *queryclient.ExecutionMeta) (*milvuspb.QueryResults, segcore.StorageCost, error)) {
	task.node.(*mockUpsertNode).client = mutationTestQuery{run: func(ctx context.Context, req *queryclient.QueryRequest) (*queryclient.QueryResponse, error) {
		if err := req.ValidateReadSchema(task.schema); err != nil {
			return nil, err
		}
		meta := queryclient.ExecutionMeta{ReadSchema: task.schema.CollectionSchema, ChannelSnapshots: map[string]uint64{}}
		result, cost, err := read(ctx, req, &meta)
		if err != nil {
			return nil, err
		}
		meta.StorageCost = cost
		return &queryclient.QueryResponse{Results: result, Meta: meta}, nil
	}}
}

func upsertTestMetadata(task *UpsertTask) mutationTestMetadata {
	return mutationTestMetadata{collection: func() *queryclient.CollectionMeta {
		return &queryclient.CollectionMeta{CollectionID: task.collectionID, Name: task.collectionName, DBName: task.req.GetDbName(), Schema: task.schema, VChannels: partialUpdateCASTestVChannels}
	}, partitions: map[string]int64{"_default": 100, "_default_0": 101}}
}
