package queryviewclient_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	mixcoord "github.com/milvus-io/milvus/internal/distributed/mixcoord/client"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// TestStandaloneClientParity connects a second, non-Proxy process to the same
// service discovery namespace as an explicitly targeted running cluster.
func TestStandaloneClientParity(t *testing.T) {
	addr := os.Getenv("QUERYVIEW_TEST_ADDRESS")
	if addr == "" {
		t.Skip("set QUERYVIEW_TEST_ADDRESS and QUERYVIEW_TEST_HTTP_ADDRESS for a running cluster")
	}
	httpAddr := os.Getenv("QUERYVIEW_TEST_HTTP_ADDRESS")
	require.NotEmpty(t, httpAddr)
	paramtable.Init()
	require.NotEmpty(t, os.Getenv("ETCD_ROOTPATH"))
	require.Equal(t, os.Getenv("ETCD_ROOTPATH"), paramtable.Get().EtcdCfg.RootPath.GetValue())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{Address: addr})
	require.NoError(t, err)
	defer cli.Close(ctx)
	dbName := fmt.Sprintf("ParityDB_%d", time.Now().UnixNano())
	require.NoError(t, cli.CreateDatabase(ctx, milvusclient.NewCreateDatabaseOption(dbName)))
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		require.NoError(t, cli.UseDatabase(cleanup, milvusclient.NewUseDatabaseOption("default")))
		require.NoError(t, cli.DropDatabase(cleanup, milvusclient.NewDropDatabaseOption(dbName)))
	}()
	require.NoError(t, cli.UseDatabase(ctx, milvusclient.NewUseDatabaseOption(dbName)))
	service := cli.GetService()
	name := fmt.Sprintf("QueryViewParity_%d", time.Now().UnixNano())
	schema := entity.NewSchema().
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
	err = cli.CreateCollection(ctx, milvusclient.NewCreateCollectionOption(name, schema).WithShardNum(2))
	require.NoError(t, err)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		require.NoError(t, cli.DropCollection(cleanup, milvusclient.NewDropCollectionOption(name)))
	}()
	idx, err := cli.CreateIndex(ctx, milvusclient.NewCreateIndexOption(name, "vec", index.NewFlatIndex(entity.L2)))
	require.NoError(t, err)
	require.NoError(t, idx.Await(ctx))
	load, err := cli.LoadCollection(ctx, milvusclient.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))
	ids := []int64{1, 2, 3}
	_, err = cli.Insert(ctx, milvusclient.NewColumnBasedInsertOption(name).WithInt64Column("pk", ids).
		WithFloatVectorColumn("vec", 2, [][]float32{{1, 1}, {2, 2}, {3, 3}}))
	require.NoError(t, err)

	etcd, _ := kvfactory.GetEtcdAndPath()
	defer kvfactory.CloseEtcdClient()
	mix, err := mixcoord.NewClient(ctx)
	require.NoError(t, err)
	defer mix.Close()
	streaming.Init()
	defer func() { require.NoError(t, streaming.Release()) }()
	cfg := queryclient.StandaloneConfig{
		Config:     queryclient.Config{ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue()},
		EtcdClient: etcd, MixCoordClient: mix, WALAccesser: streaming.WAL(),
	}
	local, err := queryclient.NewStandaloneClient(cfg)
	require.NoError(t, err)
	defer local.Close()

	query, err := milvusclient.NewQueryOption(name).WithFilter("pk > 0").WithOutputFields("pk", "vec").WithConsistencyLevel(entity.ClStrong).Request()
	require.NoError(t, err)
	query.DbName = dbName
	remoteRows, err := service.Query(ctx, proto.CloneOf(query))
	require.NoError(t, merr.CheckRPCCall(remoteRows, err))
	localRows, err := local.Query(ctx, &queryclient.QueryRequest{Req: query})
	require.NoError(t, err)
	columns := checkColumns(t, remoteRows.FieldsData, localRows.Results.FieldsData)
	require.Equal(t, ids, columns["pk"].GetScalars().GetLongData().GetData())
	require.Equal(t, dbName, localRows.Meta.DBName)
	require.Len(t, localRows.Meta.ChannelSnapshots, 2)
	t.Logf("Query collection %d, PKs %v, shard snapshots %v", localRows.Meta.CollectionID, ids, localRows.Meta.ChannelSnapshots)

	// A single shared bucket leaves the exact ranks unresolved on the first pass.
	percentiles := proto.CloneOf(query)
	percentiles.OutputFields = []string{"percentile_cont(pk, 0.25)", "percentile_disc(pk, 0.5)", "approx_percentile(pk, 0.5, 1)", "sum(pk)"}
	remoteAgg, err := service.Query(ctx, proto.CloneOf(percentiles))
	require.NoError(t, merr.CheckRPCCall(remoteAgg, err))
	localAgg, err := local.Query(ctx, &queryclient.QueryRequest{Req: percentiles})
	require.NoError(t, err)
	aggregates := checkColumns(t, remoteAgg.FieldsData, localAgg.Results.FieldsData)
	require.Equal(t, []float64{1.5}, aggregates[percentiles.OutputFields[0]].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, aggregates[percentiles.OutputFields[1]].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{1}, aggregates[percentiles.OutputFields[2]].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{6}, aggregates["sum(pk)"].GetScalars().GetLongData().GetData())

	vector := entity.FloatVector{1, 1}
	search, err := milvusclient.NewSearchOption(name, 2, []entity.Vector{vector}).WithANNSField("vec").
		WithFilter("pk > 0").WithOutputFields("pk", "vec").WithConsistencyLevel(entity.ClStrong).Request()
	require.NoError(t, err)
	search.DbName = dbName
	remoteHits, err := service.Search(ctx, proto.CloneOf(search))
	require.NoError(t, merr.CheckRPCCall(remoteHits, err))
	hits, err := local.Search(ctx, &queryclient.SearchRequest{Req: search})
	require.NoError(t, err)
	checkHits(t, remoteHits, hits.Results)

	hybrid, err := milvusclient.NewHybridSearchOption(name, 2, milvusclient.NewAnnRequest("vec", 2, vector), milvusclient.NewAnnRequest("vec", 2, vector)).
		WithReranker(milvusclient.NewRRFReranker()).WithOutputFields("pk", "vec").WithConsistencyLevel(entity.ClStrong).HybridRequest()
	require.NoError(t, err)
	hybrid.DbName = dbName
	remoteHybrid, err := service.HybridSearch(ctx, proto.CloneOf(hybrid))
	require.NoError(t, merr.CheckRPCCall(remoteHybrid, err))
	localHybrid, err := local.HybridSearch(ctx, &queryclient.HybridSearchRequest{Req: hybrid})
	require.NoError(t, err)
	checkHits(t, remoteHybrid, localHybrid.Results)

	stats, err := local.Statistics(ctx, &queryclient.StatisticsRequest{CollectionID: localRows.Meta.CollectionID})
	require.NoError(t, err)
	require.EqualValues(t, len(ids), stats.RowCount)
	// The public collection statistics RPC counts persisted rows. Flush the growing
	// data before comparing it to the independently sampled physical statistics.
	flush, err := cli.Flush(ctx, milvusclient.NewFlushOption(name))
	require.NoError(t, err)
	require.NoError(t, flush.Await(ctx))
	remoteStats, err := service.GetCollectionStatistics(ctx, &milvuspb.GetCollectionStatisticsRequest{DbName: dbName, CollectionName: name})
	require.NoError(t, merr.CheckRPCCall(remoteStats, err))
	remoteCounts := make(map[string]string)
	for _, kv := range remoteStats.GetStats() {
		remoteCounts[kv.Key] = kv.Value
	}
	require.Equal(t, strconv.FormatInt(stats.RowCount, 10), remoteCounts["row_count"])

	plan, err := local.ExplainSearch(ctx, search)
	require.NoError(t, err)
	localJSON, err := plan.JSON()
	require.NoError(t, err)
	body := fmt.Sprintf(`{"format":"json","search":{"dbName":%q,"collectionName":%q,"annsField":"vec","data":[[1,1]],"filter":"pk > 0","outputFields":["pk","vec"],"limit":2}}`, dbName, name)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpAddr+"/v2/vectordb/entities/explain_dql", bytes.NewBufferString(body)) //nolint:gosec // The test operator explicitly supplies the cluster endpoint.
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	reply, err := http.DefaultClient.Do(req) //nolint:gosec // Only the test endpoint receives this request.
	require.NoError(t, err)
	defer reply.Body.Close()
	require.Equal(t, http.StatusOK, reply.StatusCode)
	var envelope struct {
		Code    int
		Data    json.RawMessage
		Message string
	}
	require.NoError(t, json.NewDecoder(reply.Body).Decode(&envelope))
	require.Zero(t, envelope.Code, envelope.Message)
	require.JSONEq(t, string(localJSON), string(envelope.Data))
	t.Logf("Statistics rows %d; ExplainSearch plan %s", stats.RowCount, localJSON)
}

func checkHits(t *testing.T, remote, local *milvuspb.SearchResults) {
	t.Helper()
	require.Equal(t, []int64{1, 2}, local.GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, remote.GetResults().GetScores(), local.GetResults().GetScores())
	require.True(t, proto.Equal(remote.GetResults().GetIds(), local.GetResults().GetIds()))
	require.Equal(t, remote.GetResults().GetTopks(), local.GetResults().GetTopks())
	require.Len(t, local.GetResults().GetFieldsData(), 2)
	checkColumns(t, remote.GetResults().GetFieldsData(), local.GetResults().GetFieldsData())
	t.Logf("Hits %v, scores %v", local.GetResults().GetIds(), local.GetResults().GetScores())
}

func checkColumns(t *testing.T, expected, actual []*schemapb.FieldData) map[string]*schemapb.FieldData {
	t.Helper()
	require.Len(t, actual, len(expected))
	byName := make(map[string]*schemapb.FieldData)
	for _, col := range actual {
		byName[col.GetFieldName()] = col
	}
	for _, col := range expected {
		got := byName[col.GetFieldName()]
		require.True(t, proto.Equal(col, got), "column %s: Proxy=%v standalone=%v", col.GetFieldName(), col, got)
	}
	return byName
}
