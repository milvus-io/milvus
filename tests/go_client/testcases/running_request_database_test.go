package testcases

import (
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/base"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestGoRunningRequestsForSameNameCollections(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	admin := hp.CreateDefaultMilvusClient(ctx, t)
	database := common.GenRandomString("rr_database", 10)
	name := common.GenRandomString("rr_same_name", 10)
	require.NoError(t, admin.CreateDatabase(ctx, client.NewCreateDatabaseOption(database)))
	t.Cleanup(func() { require.NoError(t, admin.DropDatabase(ctx, client.NewDropDatabaseOption(database))) })
	config := hp.GetDefaultClientConfig()
	config.DBName = database
	other := hp.CreateMilvusClient(ctx, t, config)
	vectors := hp.GenSearchVectors(16384, common.DefaultDim, entity.FieldTypeFloatVector)
	calls := map[string]chan error{"default": make(chan error, 1), database: make(chan error, 1)}
	var start []func()
	for db, app := range map[string]*base.MilvusClient{"default": admin, database: other} {
		prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption().TWithName(name))
		require.Equal(t, name, schema.CollectionName)
		prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
		prepare.FlushData(ctx, t, app, name)
		prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
			common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2),
		}))
		prepare.Load(ctx, t, app, hp.NewLoadParams(name))
		start = append(start, func() {
			_, err := app.Search(ctx, client.NewSearchOption(name, 10, vectors).WithFilter(fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)))
			calls[db] <- err
		})
	}
	for _, search := range start {
		go search()
	}
	ids := make(map[string]string)
	for deadline := time.Now().Add(30 * time.Second); len(ids) < 2 && time.Now().Before(deadline); {
		result, err := admin.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(name))
		require.NoError(t, err)
		clear(ids)
		for _, row := range result.Requests {
			require.Contains(t, calls, row.DBName)
			require.NotContains(t, ids, row.DBName)
			require.Equal(t, "Search", row.Type)
			ids[row.DBName] = row.ID
		}
		if len(ids) < 2 {
			for db, done := range calls {
				select {
				case err := <-done:
					t.Fatalf("search in %s finished before both requests were visible: %v", db, err)
				default:
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	require.Len(t, ids, 2)
	require.NotEqual(t, ids["default"], ids[database])
	for db, id := range ids {
		result, err := admin.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(name).WithDBName(db))
		require.NoError(t, err)
		require.Len(t, result.Requests, 1)
		require.Equal(t, id, result.Requests[0].ID)
	}
	reason := fmt.Sprintf("database scope %s", database)
	result, err := admin.CancelRequests(ctx, client.NewCancelRequestsOption(ids["default"], ids[database]).WithReason(reason))
	require.NoError(t, err)
	require.Empty(t, result.NotFound)
	require.Empty(t, result.Undetermined)
	require.Len(t, result.Canceled, 2)
	require.ElementsMatch(t, []string{ids["default"], ids[database]}, []string{result.Canceled[0].ID, result.Canceled[1].ID})
	for _, done := range calls {
		select {
		case err := <-done:
			var coded interface{ Code() int32 }
			require.True(t, errors.As(err, &coded))
			require.EqualValues(t, 3002, coded.Code())
			require.ErrorContains(t, err, reason)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	remaining, err := admin.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(name))
	require.NoError(t, err)
	require.Empty(t, remaining.Requests)
}
