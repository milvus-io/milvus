package testcases

import (
	"context"
	"fmt"
	"google.golang.org/grpc"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestCancelGoIteratorBatch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	var rpcCalls atomic.Int32
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(
		func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if strings.HasSuffix(method, "/Search") || strings.HasSuffix(method, "/Query") {
				rpcCalls.Add(1)
			}
			return invoke(ctx, method, req, reply, conn, opts...)
		}))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
	prepare.FlushData(ctx, t, app, schema.CollectionName)
	pk, field := common.DefaultInt64FieldName, common.DefaultFloatVecFieldName
	prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		field: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))
	name := schema.CollectionName
	expr := fmt.Sprintf("%s >= 0", pk)

	t.Run("search", func(t *testing.T) {
		vector := hp.GenSearchVectors(1, common.DefaultDim, entity.FieldTypeFloatVector)[0]
		newIterator := func(mc *client.Client) client.SearchIterator {
			opt := client.NewSearchIteratorOption(name, vector).
				WithANNSField(field).WithFilter(expr).WithBatchSize(8192).WithIteratorLimit(24576)
			it, err := mc.SearchIterator(ctx, opt)
			require.NoError(t, err)
			return it
		}
		target := newIterator(app.Client)
		control := newIterator(operator.Client)
		first, err := control.Next(ctx)
		require.NoError(t, err)
		require.Positive(t, first.ResultCount)

		before := rpcCalls.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, 0, 0, func(ctx context.Context) error {
			_, err := target.Next(ctx)
			return err
		})

		require.EqualValues(t, 1, rpcCalls.Load()-before, "canceled iterator batch was retransmitted")
		next, err := control.Next(ctx)
		require.NoError(t, err)
		assertIteratorBatchesDisjoint(t, first.IDs, next.IDs)
	})

	t.Run("query", func(t *testing.T) {
		newIterator := func(mc *client.Client) client.QueryIterator {
			opt := client.NewQueryIteratorOption(name).WithFilter(expr).
				WithBatchSize(16384).WithIteratorLimit(49152).WithOutputFields(pk, field)
			it, err := mc.QueryIterator(ctx, opt)
			require.NoError(t, err)
			return it
		}
		target := newIterator(app.Client)
		control := newIterator(operator.Client)

		// Go QueryIterator caches its initial server response. Consume it
		// before observing and canceling the next actual Query RPC.
		initial, err := target.Next(ctx)
		require.NoError(t, err)
		initialIDs := initial.GetColumn(pk)
		require.NotNil(t, initialIDs)
		require.Equal(t, 16384, initialIDs.Len())
		last, err := initialIDs.GetAsInt64(initialIDs.Len() - 1)
		require.NoError(t, err)
		secondExpr := fmt.Sprintf("(%s) and %s > %d", expr, pk, last)
		first, err := control.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, initialIDs.Len(), first.ResultCount)

		before := rpcCalls.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Query", secondExpr, 0, 0, func(ctx context.Context) error {
			_, err := target.Next(ctx)
			return err
		})

		require.EqualValues(t, 1, rpcCalls.Load()-before, "canceled iterator batch was retransmitted")
		next, err := control.Next(ctx)
		require.NoError(t, err)
		assertIteratorBatchesDisjoint(t, first.GetColumn(pk), next.GetColumn(pk))
		require.Equal(t, next.ResultCount, next.GetColumn(field).Len())
	})
}

func assertIteratorBatchesDisjoint(t *testing.T, first, second column.Column) {
	t.Helper()
	require.NotNil(t, first)
	require.NotNil(t, second)
	require.Positive(t, first.Len())
	require.Positive(t, second.Len())
	seen := make(map[int64]struct{}, first.Len()+second.Len())
	for _, batch := range []column.Column{first, second} {
		for i := 0; i < batch.Len(); i++ {
			id, err := batch.GetAsInt64(i)
			require.NoError(t, err)
			require.NotContains(t, seen, id, "duplicate primary key across iterator batches")
			seen[id] = struct{}{}
		}
	}
}
