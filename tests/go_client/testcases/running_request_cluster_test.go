//go:build running_requests_l3

package testcases

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestBatchCancelRunningSearchAcrossProxies(t *testing.T) {
	addresses := strings.Fields(os.Getenv("MILVUS_RUNNING_REQUEST_PROXY_URIS"))
	if len(addresses) == 0 {
		t.Skip("requires MILVUS_RUNNING_REQUEST_PROXY_URIS with two direct Proxy URIs")
	}
	require.Len(t, addresses, 2)
	require.NotEqual(t, addresses[0], addresses[1])

	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	proxies := make([]*client.Client, len(addresses))
	for i, address := range addresses {
		config := hp.GetDefaultClientConfig()
		config.Address = address
		proxies[i] = hp.CreateMilvusClient(ctx, t, config).Client
	}

	setup := hp.CreateDefaultMilvusClient(ctx, t)
	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, setup, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	prepare.InsertData(ctx, t, setup, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
	prepare.FlushData(ctx, t, setup, schema.CollectionName)
	prepare.CreateIndex(ctx, t, setup, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, setup, hp.NewLoadParams(schema.CollectionName))

	const nq, topK = 16384, 10
	vector := hp.GenSearchVectors(1, common.DefaultDim, entity.FieldTypeFloatVector)[0]
	vectors := make([]entity.Vector, nq)
	for i := range vectors {
		vectors[i] = vector
	}
	baseline, err := proxies[0].Search(ctx, client.NewSearchOption(schema.CollectionName, topK, vectors[:1]).
		WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	require.Len(t, baseline, 1)
	require.Equal(t, topK, baseline[0].ResultCount)

	for i, operator := range proxies {
		t.Run(fmt.Sprintf("entry-%d", i+1), func(t *testing.T) {
			assertCrossProxyCancelBatch(t, ctx, schema.CollectionName, proxies, operator, vectors, baseline[0], topK)
		})
	}
}

func assertCrossProxyCancelBatch(t *testing.T, ctx context.Context, collection string, proxies []*client.Client, operator *client.Client, vectors []entity.Vector, baseline client.ResultSet, topK int) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type outcome struct {
		rows []client.ResultSet
		err  error
	}
	exprs := make([]string, 4)
	calls := make([]chan outcome, len(exprs))
	start := make(chan struct{})
	for i := range exprs {
		exprs[i] = fmt.Sprintf("%s >= -%d", common.DefaultInt64FieldName, i+1)
		finished := make(chan outcome, 1)
		calls[i] = finished
		go func(mc *client.Client, expr string) {
			<-start
			rows, err := mc.Search(ctx, client.NewSearchOption(collection, topK, vectors).
				WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
			finished <- outcome{rows, err}
		}(proxies[i%2], exprs[i])
	}
	close(start)

	list := func() []*entity.RunningRequest {
		result, err := operator.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
		require.NoError(t, err)
		require.Len(t, result.NodeResults, 2)
		for _, node := range result.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		return result.Requests
	}
	var requests []*entity.RunningRequest
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		requests = list()
		if len(requests) == len(exprs) {
			break
		}
		for i, finished := range calls {
			select {
			case ended := <-finished:
				t.Fatalf("Search %q completed before List captured all calls: %v", exprs[i], ended.err)
			default:
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Len(t, requests, len(exprs))
	byExpr := make(map[string]*entity.RunningRequest, len(requests))
	for _, row := range requests {
		require.Equal(t, "Search", row.Type)
		require.True(t, row.Cancellable)
		require.EqualValues(t, len(vectors), row.NQ)
		byExpr[row.Expr] = row
	}
	for _, expr := range exprs {
		require.Contains(t, byExpr, expr)
	}
	a, b := byExpr[exprs[0]].ProxyID, byExpr[exprs[1]].ProxyID
	require.Positive(t, a)
	require.Positive(t, b)
	require.NotEqual(t, a, b)
	require.Equal(t, a, byExpr[exprs[2]].ProxyID)
	require.Equal(t, b, byExpr[exprs[3]].ProxyID)
	ids := []string{byExpr[exprs[0]].ID, byExpr[exprs[1]].ID}
	require.NotEqual(t, ids[0], ids[1])
	reason := "go cross-proxy batch " + common.GenRandomString("rr", 8)
	result, err := operator.CancelRequests(ctx, client.NewCancelRequestsOption(ids...).WithReason(reason))
	require.NoError(t, err)
	require.Empty(t, result.NotFound)
	require.Empty(t, result.Undetermined)
	require.Len(t, result.NodeResults, 2)
	for _, node := range result.NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
	var canceled []string
	for _, row := range result.Canceled {
		canceled = append(canceled, row.ID)
	}
	require.ElementsMatch(t, ids, canceled)

	for i, finished := range calls {
		select {
		case response := <-finished:
			if i < len(ids) {
				var coded interface{ Code() int32 }
				require.Error(t, response.err)
				require.True(t, errors.As(response.err, &coded))
				require.EqualValues(t, 3002, coded.Code())
				require.ErrorContains(t, response.err, reason)
			} else {
				require.NoError(t, response.err)
				require.Len(t, response.rows, len(vectors))
				for _, hits := range response.rows {
					require.Equal(t, baseline.ResultCount, hits.ResultCount)
					require.Equal(t, baseline.IDs, hits.IDs)
					require.InDeltaSlice(t, baseline.Scores, hits.Scores, 1e-5)
				}
			}
		case <-ctx.Done():
			t.Fatalf("Search %q did not exit: %v", exprs[i], ctx.Err())
		}
	}
	require.Empty(t, list())
}
