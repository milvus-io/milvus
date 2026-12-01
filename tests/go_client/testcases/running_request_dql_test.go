package testcases

import (
	"context"
	"fmt"
	"google.golang.org/grpc"
	"strings"
	"sync/atomic"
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

func TestCancelGoQueryAndHybridSearch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	var queryCalls, hybridCalls atomic.Int32
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(
		func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if strings.HasSuffix(method, "/Query") {
				queryCalls.Add(1)
			}
			if strings.HasSuffix(method, "/HybridSearch") {
				hybridCalls.Add(1)
			}
			return invoke(ctx, method, req, reply, conn, opts...)
		}))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
	prepare.FlushData(ctx, t, app, schema.CollectionName)
	field := common.DefaultFloatVecFieldName
	prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		field: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))

	expr := fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)
	t.Run("Query", func(t *testing.T) {
		before := queryCalls.Load()
		query := func(ctx context.Context, limit int) (client.ResultSet, error) {
			return app.Query(ctx, client.NewQueryOption(schema.CollectionName).WithFilter(expr).
				WithOutputFields(common.DefaultInt64FieldName, field).WithLimit(limit).
				WithConsistencyLevel(entity.ClStrong))
		}
		cancelGoDQL(t, ctx, operator.Client, schema.CollectionName, "Query", expr, 0, 0, func(ctx context.Context) error {
			_, err := query(ctx, 16384)
			return err
		})
		require.EqualValues(t, 1, queryCalls.Load()-before, "canceled Query was retransmitted")
		control, err := app.Query(ctx, client.NewQueryOption(schema.CollectionName).
			WithFilter(fmt.Sprintf("%s in [0, 1]", common.DefaultInt64FieldName)).
			WithOutputFields(common.DefaultInt64FieldName, field).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 2, control.ResultCount)
		primary := control.GetColumn(common.DefaultInt64FieldName)
		ids := make([]int64, control.ResultCount)
		for i := range ids {
			ids[i], err = primary.GetAsInt64(i)
			require.NoError(t, err)
		}
		require.ElementsMatch(t, []int64{0, 1}, ids)
		require.Equal(t, 2, control.GetColumn(field).Len())
	})

	t.Run("HybridSearch", func(t *testing.T) {

		const nq, topK = 4096, 10
		vectors := hp.GenSearchVectors(nq, common.DefaultDim, entity.FieldTypeFloatVector)
		hybrid := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
			ann := client.NewAnnRequest(field, topK, inputs...).WithFilter(expr)
			return app.HybridSearch(ctx, client.NewHybridSearchOption(schema.CollectionName, topK, ann, ann).
				WithReranker(client.NewRRFReranker()).WithConsistencyLevel(entity.ClStrong))
		}
		baseline, err := hybrid(ctx, vectors[:1])
		require.NoError(t, err)
		require.Len(t, baseline, 1)
		require.Equal(t, topK, baseline[0].ResultCount)
		before := hybridCalls.Load()
		cancelGoDQL(t, ctx, operator.Client, schema.CollectionName, "HybridSearch", expr, 2*nq, topK, func(ctx context.Context) error {
			_, err := hybrid(ctx, vectors)
			return err
		})
		require.EqualValues(t, 1, hybridCalls.Load()-before, "canceled HybridSearch was retransmitted")
		control, err := hybrid(ctx, vectors[:1])
		require.NoError(t, err)
		require.Len(t, control, 1)
		require.Equal(t, baseline[0].IDs, control[0].IDs)
		require.InDeltaSlice(t, baseline[0].Scores, control[0].Scores, 1e-5)
	})
}

func cancelGoDQL(t *testing.T, ctx context.Context, operator *client.Client, collection, kind, expr string, nq, topK int, call func(context.Context) error) {
	t.Helper()
	callCtx, stop := context.WithCancel(ctx)
	defer stop()
	finished := make(chan error, 1)
	go func() { finished <- call(callCtx) }()
	list := func() []*entity.RunningRequest {
		result, err := operator.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
		require.NoError(t, err)
		require.NotEmpty(t, result.NodeResults)
		for _, node := range result.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		return result.Requests
	}
	var row *entity.RunningRequest
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		select {
		case err := <-finished:
			t.Fatalf("%s completed before List captured it: %v", kind, err)
		default:
		}
		records := list()
		if len(records) > 0 {
			require.Len(t, records, 1)
			row = records[0]
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.NotNil(t, row, "List did not capture %s", kind)
	require.Equal(t, kind, row.Type)
	require.Equal(t, collection, row.CollectionName)
	require.Equal(t, expr, row.Expr)
	require.Positive(t, row.ProxyID)
	require.Equal(t, "default", row.DBName)
	require.NotEmpty(t, row.ClientAddr)
	require.False(t, row.StartTime.IsZero())
	require.GreaterOrEqual(t, row.Elapsed, time.Duration(0))
	require.GreaterOrEqual(t, row.Queued, time.Duration(0))
	require.Contains(t, []string{"Queued", "Running"}, row.State)
	for _, task := range row.TaskIDs {
		require.Positive(t, task)
	}
	require.True(t, row.Cancellable)
	if nq > 0 {
		require.EqualValues(t, nq, row.NQ)
		require.EqualValues(t, topK, row.TopK)
	}

	reason := "go dql cancellation " + common.GenRandomString("rr", 8) + "\n第二行取消原因"
	result, err := operator.CancelRequests(ctx, client.NewCancelRequestsOption(row.ID).WithReason(reason))
	require.NoError(t, err)
	require.Len(t, result.Canceled, 1)
	require.Equal(t, row.ID, result.Canceled[0].ID)
	snapshot := result.Canceled[0]
	require.Equal(t, row.ProxyID, snapshot.ProxyID)
	require.Equal(t, row.Type, snapshot.Type)
	require.Equal(t, row.DBName, snapshot.DBName)
	require.Equal(t, row.CollectionName, snapshot.CollectionName)
	require.Equal(t, row.User, snapshot.User)
	require.Equal(t, row.Expr, snapshot.Expr)
	require.Equal(t, row.StartTime, snapshot.StartTime)
	require.Empty(t, result.NotFound)
	require.Empty(t, result.Undetermined)
	select {
	case err := <-finished:
		var coded interface{ Code() int32 }
		require.ErrorContains(t, err, reason)
		require.True(t, errors.As(err, &coded), "DQL error has no server code: %v", err)
		require.EqualValues(t, 3002, coded.Code())
	case <-time.After(60 * time.Second):
		t.Fatalf("%s did not exit after cancellation", kind)
	}
	require.Empty(t, list())
}
