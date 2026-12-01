//go:build running_requests_l3

package testcases

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestNewGoSDKRunningRequestAPIsOnOldServer(t *testing.T) {
	uri := os.Getenv("MILVUS_RUNNING_REQUEST_OLD_SERVER_URI")
	if uri == "" {
		t.Skip("requires MILVUS_RUNNING_REQUEST_OLD_SERVER_URI pointing to a pre-feature server")
	}
	expected := os.Getenv("MILVUS_RUNNING_REQUEST_OLD_SERVER_VERSION")
	if expected == "" {
		expected = "3.0.6"
	}
	ctx := hp.CreateContext(t, time.Minute)
	config := hp.GetDefaultClientConfig()
	config.Address = uri
	mc := hp.CreateMilvusClient(ctx, t, config)
	version, err := mc.GetServerVersion(ctx, client.NewGetServerVersionOption())
	require.NoError(t, err)
	version, _, _ = strings.Cut(strings.TrimPrefix(version, "v"), "-")
	require.Equal(t, strings.TrimPrefix(expected, "v"), version)

	t.Run("list", func(t *testing.T) {
		_, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption())
		require.Equal(t, codes.Unimplemented, status.Code(err), err)
	})
	t.Run("cancel", func(t *testing.T) {
		_, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption("999-compat-unknown"))
		require.Equal(t, codes.Unimplemented, status.Code(err), err)
	})
	_, err = mc.ListCollections(ctx, client.NewListCollectionOption())
	require.NoError(t, err)

	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, mc, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	name := schema.CollectionName
	pk, field := common.DefaultInt64FieldName, common.DefaultFloatVecFieldName
	vectors := make([][]float32, 4)
	for i := range vectors {
		vectors[i] = make([]float32, common.DefaultDim)
		for j := range vectors[i] {
			vectors[i][j] = float32(i)
		}
	}
	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(name,
		column.NewColumnInt64(pk, []int64{0, 1, 2, 3}),
		column.NewColumnFloatVector(field, common.DefaultDim, vectors),
	))
	require.NoError(t, err)
	prepare.FlushData(ctx, t, mc, name)
	prepare.CreateIndex(ctx, t, mc, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{field: index.NewFlatIndex(entity.L2)}))
	prepare.Load(ctx, t, mc, hp.NewLoadParams(name))

	t.Run("search", func(t *testing.T) {
		results, err := mc.Search(ctx, client.NewSearchOption(name, 2, []entity.Vector{entity.FloatVector(vectors[1])}).
			WithFilter(pk+" >= 1").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		assertOldServerRankedIDs(t, results)
		require.InDeltaSlice(t, []float32{0, common.DefaultDim}, results[0].Scores, 1e-5)
	})
	t.Run("hybrid-search", func(t *testing.T) {
		ann := client.NewAnnRequest(field, 2, entity.FloatVector(vectors[1])).WithFilter(pk + " >= 1")
		results, err := mc.HybridSearch(ctx, client.NewHybridSearchOption(name, 2, ann, ann).
			WithReranker(client.NewRRFReranker()).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		assertOldServerRankedIDs(t, results)
	})
	t.Run("query", func(t *testing.T) {
		rows, err := mc.Query(ctx, client.NewQueryOption(name).
			WithFilter(pk+" in [1, 2]").WithOutputFields(pk, field).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		ids, ok := rows.GetColumn(pk).(*column.ColumnInt64)
		require.True(t, ok)
		require.ElementsMatch(t, []int64{1, 2}, ids.Data())
		column, ok := rows.GetColumn(field).(*column.ColumnFloatVector)
		require.True(t, ok)
		require.Len(t, column.Data(), 2)
		for i, id := range ids.Data() {
			require.Equal(t, vectors[id], []float32(column.Data()[i]))
		}
	})
}

func assertOldServerRankedIDs(t *testing.T, results []client.ResultSet) {
	t.Helper()
	require.Len(t, results, 1)
	require.Equal(t, 2, results[0].ResultCount)
	ids, ok := results[0].IDs.(*column.ColumnInt64)
	require.True(t, ok)
	require.Equal(t, []int64{1, 2}, ids.Data())
}
