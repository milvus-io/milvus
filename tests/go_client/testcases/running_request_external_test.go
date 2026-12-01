package testcases

import (
	"context"
	"fmt"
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

func TestCancelGoExternalSearchAndQuery(t *testing.T) {
	const dim, nq, rowsPerFile, files = 512, 16384, 4000, 10
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	app := hp.CreateDefaultMilvusClient(ctx, t)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	storeConfig := getMinIOConfig()
	store, err := newMinIOClient(storeConfig)
	require.NoError(t, err)
	exists, err := store.BucketExists(ctx, storeConfig.bucket)
	if err != nil || !exists {
		t.Skipf("MinIO bucket %q is unavailable", storeConfig.bucket)
	}

	name := common.GenRandomString("rr_external", 10)
	prefix := "external-e2e-test/" + name
	t.Cleanup(func() { cleanupMinIOPrefix(context.Background(), store, storeConfig.bucket, prefix+"/") })
	for i := 0; i < files; i++ {
		data, err := generateParquetBytes(externalDataSchemaBasic, rowsPerFile, int64(i*rowsPerFile), dim)
		require.NoError(t, err)
		uploadParquetToMinIO(ctx, t, store, storeConfig.bucket, fmt.Sprintf("%s/chunk-%d.parquet", prefix, i), data)
	}
	schema := entity.NewSchema().WithName(name).
		WithExternalSource(extTestURI(storeConfig, prefix)).WithExternalSpec(extTestSpec(storeConfig, "parquet")).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithExternalField("id")).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).
			WithDim(dim).WithExternalField("embedding"))
	require.NoError(t, app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema)))
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, app.DropCollection(cleanup, client.NewDropCollectionOption(name)))
	})
	refreshAndWait(ctx, t, app, name)
	idx, err := app.CreateIndex(ctx, client.NewCreateIndexOption(name, "embedding", index.NewFlatIndex(entity.L2)))
	require.NoError(t, err)
	require.NoError(t, idx.Await(ctx))
	load, err := app.LoadCollection(ctx, client.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))

	const expr = "id >= 0"
	vector := make(entity.FloatVector, dim)
	for i := range vector {
		vector[i] = float32(i) // The existing Parquet generator's vector for id=0.
	}
	t.Run("Search", func(t *testing.T) {
		input := make([]entity.Vector, nq)
		for i := range input {
			input[i] = vector
		}
		search := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
			return app.Search(ctx, client.NewSearchOption(name, 1, inputs).WithANNSField("embedding").
				WithFilter(expr).WithOutputFields("id"))
		}
		verify := func() {
			results, err := search(ctx, input[:1])
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.Equal(t, 1, results[0].ResultCount)
			id, err := results[0].GetColumn("id").GetAsInt64(0)
			require.NoError(t, err)
			require.Zero(t, id)
			require.InDelta(t, 0.0, results[0].Scores[0], 1e-5)
		}
		verify()
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, 1, func(ctx context.Context) error {
			_, err := search(ctx, input)
			return err
		})
		verify()
	})

	t.Run("Query", func(t *testing.T) {
		query := func(ctx context.Context, filter string, limit int) (client.ResultSet, error) {
			return app.Query(ctx, client.NewQueryOption(name).WithFilter(filter).WithLimit(limit).
				WithOutputFields("id", "embedding"))
		}
		verify := func() {
			result, err := query(ctx, "id == 0", 1)
			require.NoError(t, err)
			require.Equal(t, 1, result.ResultCount)
			id, err := result.GetColumn("id").GetAsInt64(0)
			require.NoError(t, err)
			require.Zero(t, id)
			embedding, ok := result.GetColumn("embedding").(*column.ColumnFloatVector)
			require.True(t, ok)
			require.Equal(t, []entity.FloatVector{vector}, embedding.Data())
		}
		verify()
		cancelGoDQL(t, ctx, operator.Client, name, "Query", expr, 0, 0, func(ctx context.Context) error {
			_, err := query(ctx, expr, 16000)
			return err
		})
		verify()
	})
}
