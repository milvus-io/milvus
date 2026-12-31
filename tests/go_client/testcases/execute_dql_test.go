package testcases

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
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
	requireExecuteDQLSuccess(t, response, err, 4)

	for _, i := range []int{0, 2, 3} {
		ordinary, err := service.Search(ctx, batch.Requests[i].GetSearch())
		require.NoError(t, merr.CheckRPCCall(ordinary, err))
		item := response.Results[i]
		data := requireExecuteDQLSearchData(t, item)
		require.Equal(t, ordinary.GetCollectionName(), item.GetSearch().GetCollectionName())
		require.True(t, proto.Equal(ordinary.GetResults(), data), "item %d differs from Search", i)
		require.EqualValues(t, 2, data.GetNumQueries())
	}
	require.Equal(t, []int64{2, 2}, response.Results[0].GetSearch().GetResults().GetTopks())
	require.Equal(t, int64(101), response.Results[0].GetSearch().GetResults().GetIds().GetIntId().GetData()[0])
	require.Equal(t, int64(1), response.Results[2].GetSearch().GetResults().GetIds().GetIntId().GetData()[0])
	requireExecuteDQLMissingCollection(t, response.Results[1], missing.CollectionName)
	require.Empty(t, response.Results[3].GetSearch().GetResults().GetIds().GetIntId().GetData())

	t.Run("high concurrency preserves every result", func(t *testing.T) {
		// Keep the mixed prefix, then give each position a distinct exact IP score.
		requests := slices.Clone(batch.Requests)
		for i := 1; i <= 16; i++ {
			vector := entity.FloatVector{float32(i) / 32, 0}
			query, err := client.NewSearchOption(name, 1, []entity.Vector{vector}).
				WithANNSField("vector").WithConsistencyLevel(entity.ClStrong).Request()
			require.NoError(t, err)
			requests = append(requests, executeDQLSearchRequests(query)...)
		}
		// Exercise routing, failure isolation and empty hits beyond the default
		// concurrency limit. Use a different query from the mixed prefix.
		tailStart := len(requests)
		crossDB, err := client.NewSearchOption(name, 1, []entity.Vector{entity.FloatVector{0, 1}}).
			WithANNSField("vector").WithConsistencyLevel(entity.ClStrong).Request()
		require.NoError(t, err)
		crossDB.DbName = "default"
		tailMissing := proto.CloneOf(crossDB)
		tailMissing.CollectionName += "_tail_missing"
		tailEmpty := proto.CloneOf(crossDB)
		tailEmpty.Dsl = "id > 2"
		requests = append(requests, executeDQLSearchRequests(tailMissing, crossDB, tailEmpty)...)
		resp, err := service.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
			Requests: requests, MaxConcurrency: ^uint32(0),
		})
		requireExecuteDQLSuccess(t, resp, err, len(requests))
		for i, item := range resp.Results[:len(batch.Requests)] {
			want := response.Results[i]
			// A legacy error may have Code == 0. Select the checks from the known
			// result so an unexpected failure cannot skip the success assertions.
			if !merr.Ok(want.GetStatus()) {
				requireExecuteDQLMissingCollection(t, item, missing.CollectionName)
				continue
			}
			data := requireExecuteDQLSearchData(t, item)
			require.True(t, proto.Equal(want.GetSearch().GetResults(), data), "item %d", i)
		}
		// Only the prefix requested marker. Check both the declared projection
		// and the actual columns, including the empty cross-database search.
		checkNoMarker := func(i int) {
			t.Helper()
			data := resp.Results[i].GetSearch().GetResults()
			require.NotContains(t, data.GetOutputFields(), "marker", "item %d", i)
			for _, field := range data.GetFieldsData() {
				require.NotEqual(t, "marker", field.GetFieldName(), "item %d", i)
			}
		}
		for i, item := range resp.Results[len(batch.Requests):tailStart] {
			requireExecuteDQLTopOneScore(t, item, []int64{101}, []float32{float32(i+1) / 32})
			checkNoMarker(len(batch.Requests) + i)
		}
		tail := resp.Results[tailStart:]
		requireExecuteDQLMissingCollection(t, tail[0], tailMissing.CollectionName)
		requireExecuteDQLTopOne(t, tail[1], 2)
		checkNoMarker(tailStart + 1)
		noHits := requireExecuteDQLSearchData(t, tail[2])
		checkNoMarker(tailStart + 2)
		require.EqualValues(t, 1, noHits.GetNumQueries())
		require.Equal(t, []int64{0}, noHits.GetTopks())
		require.Empty(t, noHits.GetIds().GetIntId().GetData())
		require.Empty(t, noHits.GetScores())
	})

	t.Run("unused database metadata", func(t *testing.T) {
		missingDB := metadata.AppendToOutgoingContext(ctx, "dbname", db+"_missing")
		resp, err := service.ExecuteDQL(missingDB, &milvuspb.ExecuteDQLRequest{
			Requests: executeDQLSearchRequests(explicit),
		})
		requireExecuteDQLSuccess(t, resp, err, 1)
		data := requireExecuteDQLSearchData(t, resp.Results[0])
		require.True(t, proto.Equal(response.Results[2].GetSearch().GetResults(), data), "explicit default database result changed")
	})
	t.Run("empty search fails per item", func(t *testing.T) {
		resp, err := service.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
			Requests: executeDQLSearchRequests(req, &milvuspb.SearchRequest{}),
		})
		requireExecuteDQLSuccess(t, resp, err, 2)
		data := requireExecuteDQLSearchData(t, resp.Results[0])
		require.True(t, proto.Equal(response.Results[0].GetSearch().GetResults(), data), "empty sibling changed the valid result")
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
		requireExecuteDQLSuccess(t, resp, err, len(batch.GetRequests()))
		for _, item := range resp.GetResults() {
			require.NotNil(t, item)
			require.Equal(t, merr.TimeoutCode, item.GetStatus().GetCode())
			require.Nil(t, item.GetResult())
		}
	})
}

// Each query in the input-isolation fixture has one exact IP match.
func requireExecuteDQLTopOne(t *testing.T, item *milvuspb.DQLResult, ids ...int64) {
	t.Helper()
	requireExecuteDQLTopOneScore(t, item, ids, slices.Repeat([]float32{1}, len(ids)))
}

func requireExecuteDQLMissingCollection(t *testing.T, item *milvuspb.DQLResult, name string) {
	t.Helper()
	require.NotNil(t, item.GetStatus())
	require.ErrorIs(t, merr.Error(item.GetStatus()), merr.ErrCollectionNotFound)
	require.Contains(t, item.GetStatus().GetReason(), name)
	require.Nil(t, item.GetResult())
}

func requireExecuteDQLSearchData(t *testing.T, item *milvuspb.DQLResult) *schemapb.SearchResultData {
	t.Helper()
	require.NotNil(t, item.GetStatus())
	require.NoError(t, merr.Error(item.GetStatus()))
	search := item.GetSearch()
	require.NotNil(t, search)
	require.NotNil(t, search.GetStatus())
	require.NoError(t, merr.Error(search.GetStatus()))
	data := search.GetResults()
	require.NotNil(t, data)
	return data
}

func requireExecuteDQLTopOneScore(t *testing.T, item *milvuspb.DQLResult, ids []int64, scores []float32) {
	t.Helper()
	data := requireExecuteDQLSearchData(t, item)
	require.EqualValues(t, len(ids), data.GetNumQueries())
	require.Equal(t, slices.Repeat([]int64{1}, len(ids)), data.GetTopks())
	require.Equal(t, ids, data.GetIds().GetIntId().GetData())
	require.Equal(t, scores, data.GetScores())
}

func requireExecuteDQLSuccess(t *testing.T, response *milvuspb.ExecuteDQLResponse, err error, count int) {
	t.Helper()
	require.NoError(t, err)
	// merr.Error alone treats a missing status as success.
	require.NotNil(t, response.GetStatus())
	require.NoError(t, merr.Error(response.GetStatus()))
	require.Len(t, response.GetResults(), count)
}

// Exercise inputs that the public SDK normalizes or rejects before dispatch.
func TestExecuteDQLSearchInputIsolation(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	name := common.GenRandomString("execute_dql_inputs", 6)
	createExecuteDQLCollection(ctx, t, mc, name, 10)
	service := mc.GetService()
	valid, err := client.NewSearchOption(name, 1, []entity.Vector{entity.FloatVector{1, 0}}).
		WithANNSField("vector").WithConsistencyLevel(entity.ClStrong).Request()
	require.NoError(t, err)
	valid.Nq = 0 // infer one vector
	pk := func(ids ...int64) *milvuspb.SearchRequest {
		req := proto.CloneOf(valid)
		req.Nq = 9 // overridden by the number of IDs
		req.SearchInput = &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		}}
		return req
	}
	reverse := pk(11, 10)
	empty := proto.CloneOf(valid)
	empty.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{}
	vectors := make([]entity.Vector, 16385) // One above the default single-search NQ limit.
	for i := range vectors {
		vectors[i] = entity.FloatVector{1, 0}
	}
	oversized, err := client.NewSearchOption(name, 1, vectors).WithANNSField("vector").Request()
	require.NoError(t, err)
	t.Run("search is the only supported operation", func(t *testing.T) {
		ops := (&milvuspb.DQLRequest{}).ProtoReflect().Descriptor().Oneofs()
		require.Equal(t, 1, ops.Len())
		require.Equal(t, 1, ops.Get(0).Fields().Len())
		require.Equal(t, "search", string(ops.Get(0).Fields().Get(0).Name()))
		future := &milvuspb.DQLRequest{}
		require.NoError(t, proto.Unmarshal([]byte{0x12, 0}, future))
		for _, item := range []*milvuspb.DQLRequest{{}, future} {
			batch := executeDQLSearchRequests(valid, nil, reverse)
			batch[1] = item
			resp, err := service.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{Requests: batch})
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrParameterInvalid)
			require.Contains(t, resp.GetStatus().GetReason(), "requests[1]")
			require.Empty(t, resp.GetResults())
		}
	})
	checkInvalid := func(t *testing.T, search *milvuspb.SearchRequest, keywords ...string) {
		t.Helper()
		resp, err := service.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
			Requests: executeDQLSearchRequests(valid, search, reverse),
		})
		requireExecuteDQLSuccess(t, resp, err, 3)
		requireExecuteDQLTopOne(t, resp.Results[0], 10)
		requireExecuteDQLTopOne(t, resp.Results[2], 11, 10)
		failed := resp.Results[1]
		require.ErrorIs(t, merr.Error(failed.GetStatus()), merr.ErrParameterInvalid)
		reason := strings.ToLower(failed.GetStatus().GetReason())
		for _, keyword := range keywords {
			require.Contains(t, reason, keyword)
		}
		require.Nil(t, failed.GetResult())
	}
	badNQ := proto.CloneOf(valid)
	badNQ.Nq = 2
	negative := proto.CloneOf(valid)
	negative.Nq = -1
	nested := proto.CloneOf(valid)
	nested.SubReqs = []*milvuspb.SubSearchRequest{{Nq: 1}}
	malformed := proto.CloneOf(valid)
	malformed.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: []byte{0xff}}
	for _, tc := range []struct {
		name     string
		search   *milvuspb.SearchRequest
		keywords []string
	}{
		{"empty IDs", pk(), []string{"at least one", "id"}},
		{"duplicate IDs", pk(10, 10), []string{"duplicate", "id"}},
		{"missing ID", pk(10, 99), []string{"missing", "99"}},
		{"NQ mismatch", badNQ, []string{"nq 2", "does not match", "1 query rows"}},
		{"negative NQ", negative, []string{"nq", "nonnegative", "-1"}},
		{"malformed placeholder", malformed, []string{"placeholder"}},
		{"empty placeholder", empty, []string{"nq", "range", "got 0"}},
		{"NQ above limit", oversized, []string{"nq", "range", "got 16385"}},
		{"nested hybrid search", nested, []string{"ordinary search"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkInvalid(t, tc.search, tc.keywords...)
		})
	}
	t.Run("namespace disabled on collection", func(t *testing.T) {
		for _, search := range []*milvuspb.SearchRequest{proto.CloneOf(valid), pk(10)} {
			search.Namespace = proto.String("unsupported")
			native, err := service.Search(ctx, search)
			require.NoError(t, err)
			require.ErrorIs(t, merr.Error(native.GetStatus()), merr.ErrParameterInvalid)
			require.Contains(t, native.GetStatus().GetReason(), "namespace data is set but namespace disabled")
			checkInvalid(t, search, "namespace data is set but namespace disabled")
		}
	})
	t.Run("client receive limit is a transport error", func(t *testing.T) {
		req := &milvuspb.ExecuteDQLRequest{Requests: executeDQLSearchRequests(valid, reverse)}
		checkFull := func() {
			t.Helper()
			full, err := service.ExecuteDQL(ctx, req, grpc_retry.Disable())
			requireExecuteDQLSuccess(t, full, err, 2)
			requireExecuteDQLTopOne(t, full.Results[0], 10)
			requireExecuteDQLTopOne(t, full.Results[1], 11, 10)
			require.Greater(t, proto.Size(full), 64)
		}
		checkFull()
		short, err := service.ExecuteDQL(ctx, req, grpc.MaxCallRecvMsgSize(64), grpc_retry.Disable())
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
		require.Contains(t, status.Convert(err).Message(), "received message larger than max")
		require.Nil(t, short)
		checkFull()
	})
}
