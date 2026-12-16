package testcases

import (
	"context"
	"slices"
	"testing"
	"time"

	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/go_client/base"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

// A quota probe must observe one Proxy admission decision before the SDK can retry it.
func executeDQLProbeSearch(ctx context.Context, service milvuspb.MilvusServiceClient, request *milvuspb.SearchRequest) error {
	probeCtx := context.WithValue(ctx, client.RetryOnRateLimit, false)
	response, err := service.Search(probeCtx, request, grpc_retry.Disable())
	return merr.CheckRPCCall(response, err)
}

func executeDQLSearchRequests(searches ...*milvuspb.SearchRequest) []*milvuspb.DQLRequest {
	requests := make([]*milvuspb.DQLRequest, len(searches))
	for i, search := range searches {
		requests[i] = &milvuspb.DQLRequest{Request: &milvuspb.DQLRequest_Search{Search: search}}
	}
	return requests
}

func createExecuteDQLCollection(ctx context.Context, t *testing.T, mc *base.MilvusClient, name string, pk int64) {
	t.Helper()
	schema := entity.NewSchema().WithName(name).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("marker").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
	require.NoError(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).WithConsistencyLevel(entity.ClStrong)))
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, mc.DropCollection(cleanupCtx, client.NewDropCollectionOption(name)))
	})

	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(name,
		column.NewColumnInt64("id", []int64{pk, pk + 1}),
		column.NewColumnInt64("marker", []int64{1000 + pk, 2000 + pk}),
		column.NewColumnFloatVector("vector", 2, [][]float32{{1, 0}, {0, 1}}),
	))
	require.NoError(t, err)
	flush, err := mc.Flush(ctx, client.NewFlushOption(name))
	require.NoError(t, err)
	require.NoError(t, flush.Await(ctx))
	flat, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "vector", index.NewFlatIndex(entity.IP)))
	require.NoError(t, err)
	require.NoError(t, flat.Await(ctx))
	load, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))
}

func TestExecuteDQLOrderedResults(t *testing.T) {
	t.Parallel()
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	db := common.GenRandomString("execute_dql_db", 6)
	require.NoError(t, mc.CreateDatabase(ctx, client.NewCreateDatabaseOption(db)))
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, mc.DropDatabase(cleanupCtx, client.NewDropDatabaseOption(db)))
	})
	archive := hp.CreateMilvusClient(ctx, t, &client.ClientConfig{DBName: db})
	name := common.GenRandomString("execute_dql", 6)
	createExecuteDQLCollection(ctx, t, mc, name, 1)
	createExecuteDQLCollection(ctx, t, archive, name, 101)

	vectors := []entity.Vector{entity.FloatVector{1, 0}, entity.FloatVector{0, 1}}
	req, err := client.NewSearchOption(name, 3, vectors).
		WithANNSField("vector").
		WithOutputFields("marker").
		WithConsistencyLevel(entity.ClStrong).
		Request()
	require.NoError(t, err)

	explicit := proto.CloneOf(req)
	explicit.DbName = "default"
	empty := proto.CloneOf(req)
	empty.Dsl = "id < 0"
	missing := proto.CloneOf(req)
	missing.CollectionName += "_missing"

	service := archive.GetService()
	batch := &milvuspb.ExecuteDQLRequest{
		Requests:       executeDQLSearchRequests(req, missing, explicit, empty),
		MaxConcurrency: 2,
	}
	response, err := service.ExecuteDQL(ctx, batch)
	require.NoError(t, merr.CheckRPCCall(response, err))
	require.Len(t, response.GetResults(), 4)

	for _, i := range []int{0, 2, 3} {
		ordinary, err := service.Search(ctx, batch.Requests[i].GetSearch())
		require.NoError(t, merr.CheckRPCCall(ordinary, err))
		item := response.Results[i]
		require.NotNil(t, item)
		require.NotNil(t, item.GetStatus())
		require.NoError(t, merr.Error(item.GetStatus()))
		require.NotNil(t, item.GetSearch().GetStatus())
		require.NoError(t, merr.Error(item.GetSearch().GetStatus()))
		require.Equal(t, ordinary.GetCollectionName(), item.GetSearch().GetCollectionName())
		require.True(t, proto.Equal(ordinary.GetResults(), item.GetSearch().GetResults()), "item %d differs from Search", i)
		require.EqualValues(t, 2, item.GetSearch().GetResults().GetNumQueries())
	}
	require.Equal(t, []int64{2, 2}, response.Results[0].GetSearch().GetResults().GetTopks())
	require.Equal(t, int64(101), response.Results[0].GetSearch().GetResults().GetIds().GetIntId().GetData()[0])
	require.Equal(t, int64(1), response.Results[2].GetSearch().GetResults().GetIds().GetIntId().GetData()[0])
	failure := response.Results[1]
	require.NotNil(t, failure)
	require.ErrorIs(t, merr.Error(failure.GetStatus()), merr.ErrCollectionNotFound)
	require.Nil(t, failure.GetResult())
	require.Empty(t, response.Results[3].GetSearch().GetResults().GetIds().GetIntId().GetData())

	t.Run("high concurrency preserves every result", func(t *testing.T) {
		requests := slices.Repeat(batch.Requests, 5)
		resp, err := service.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
			Requests: requests, MaxConcurrency: ^uint32(0),
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		require.Len(t, resp.GetResults(), len(requests))
		for i, item := range resp.Results {
			want := response.Results[i%len(batch.Requests)]
			require.Equal(t, want.GetStatus().GetCode(), item.GetStatus().GetCode(), "item %d", i)
			if merr.Ok(item.GetStatus()) {
				require.NotNil(t, item.GetSearch().GetStatus(), "item %d", i)
				require.NoError(t, merr.Error(item.GetSearch().GetStatus()), "item %d", i)
				require.True(t, proto.Equal(want.GetSearch().GetResults(), item.GetSearch().GetResults()), "item %d", i)
			} else {
				require.Nil(t, item.GetResult(), "item %d", i)
			}
		}
	})

	t.Run("unused database metadata", func(t *testing.T) {
		missingDB := metadata.AppendToOutgoingContext(ctx, "dbname", db+"_missing")
		resp, err := service.ExecuteDQL(missingDB, &milvuspb.ExecuteDQLRequest{
			Requests: executeDQLSearchRequests(explicit),
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		require.Len(t, resp.GetResults(), 1)
		require.NoError(t, merr.Error(resp.Results[0].GetStatus()))
	})
	t.Run("empty search fails per item", func(t *testing.T) {
		resp, err := service.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
			Requests: executeDQLSearchRequests(req, &milvuspb.SearchRequest{}),
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		require.Len(t, resp.GetResults(), 2)
		require.NoError(t, merr.Error(resp.Results[0].GetStatus()))
		require.ErrorIs(t, merr.Error(resp.Results[1].GetStatus()), merr.ErrParameterInvalid)
		require.Nil(t, resp.Results[1].GetResult())
	})
	t.Run("budget exhausted", func(t *testing.T) {
		zero := int64(0)
		resp, err := service.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
			Requests:       batch.GetRequests(),
			TimeoutMs:      &zero,
			MaxConcurrency: 1,
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		require.Len(t, resp.GetResults(), len(batch.GetRequests()))
		for _, item := range resp.GetResults() {
			require.NotNil(t, item)
			require.Equal(t, merr.TimeoutCode, item.GetStatus().GetCode())
			require.Nil(t, item.GetResult())
		}
	})
}
