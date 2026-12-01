package testcases

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestCancelGoStructArraySearchAndQuery(t *testing.T) {
	const rows, dim, topK = 20000, 32, 10
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	app := hp.CreateDefaultMilvusClient(ctx, t)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	name := common.GenRandomString("rr_struct", 10)
	structSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("value").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(dim))
	schema := entity.NewSchema().WithName(name).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("chunks").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(2).WithStructSchema(structSchema))
	require.NoError(t, app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).
		WithConsistencyLevel(entity.ClStrong)))
	t.Cleanup(func() { require.NoError(t, app.DropCollection(ctx, client.NewDropCollectionOption(name))) })

	for start := 0; start < rows; start += 1000 {
		ids := make([]int64, 1000)
		chunks := make([]map[string]any, len(ids))
		for i := range ids {
			id := int64(start + i)
			ids[i] = id
			chunks[i] = map[string]any{
				"value":     []int64{id % 2, id % 2},
				"embedding": [][]float32{common.GenFloatVector(dim), common.GenFloatVector(dim)},
			}
		}
		result, err := app.Insert(ctx, client.NewColumnBasedInsertOption(name).
			WithInt64Column("id", ids).WithStructArrayColumn("chunks", structSchema, chunks))
		require.NoError(t, err)
		require.EqualValues(t, len(ids), result.InsertCount)
	}
	flush, err := app.Flush(ctx, client.NewFlushOption(name))
	require.NoError(t, err)
	require.NoError(t, flush.Await(ctx))
	indexTask, err := app.CreateIndex(ctx, client.NewCreateIndexOption(name, "chunks[embedding]",
		index.NewHNSWIndex(entity.MaxSimCosine, 8, 64)))
	require.NoError(t, err)
	require.NoError(t, indexTask.Await(ctx))
	load, err := app.LoadCollection(ctx, client.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))

	const expr = "MATCH_ANY(chunks, $[value] == 0)"
	t.Run("Search", func(t *testing.T) {
		const nq = 2048
		embedding := entity.FloatVectorArray{entity.FloatVector(common.GenFloatVector(dim))}
		vectors := make([]entity.Vector, nq)
		for i := range vectors {
			vectors[i] = embedding
		}
		search := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
			return app.Search(ctx, client.NewSearchOption(name, topK, inputs).
				WithANNSField("chunks[embedding]").WithFilter(expr).
				WithSearchParam("ef", "64").WithConsistencyLevel(entity.ClStrong))
		}
		baseline, err := search(ctx, vectors[:1])
		require.NoError(t, err)
		require.Len(t, baseline, 1)
		require.Equal(t, topK, baseline[0].ResultCount)
		for i := 0; i < topK; i++ {
			id, err := baseline[0].IDs.GetAsInt64(i)
			require.NoError(t, err)
			require.Zero(t, id%2)
		}
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, topK, func(ctx context.Context) error {
			_, err := search(ctx, vectors)
			return err
		})
		actual, err := search(ctx, vectors[:1])
		require.NoError(t, err)
		require.Len(t, actual, 1)
		require.Equal(t, baseline[0].IDs, actual[0].IDs)
		require.InDeltaSlice(t, baseline[0].Scores, actual[0].Scores, 1e-5)
	})

	t.Run("Query", func(t *testing.T) {
		query := func(ctx context.Context, filter string, limit int) (client.ResultSet, error) {
			return app.Query(ctx, client.NewQueryOption(name).WithFilter(filter).WithLimit(limit).
				WithOutputFields("id", "chunks").WithConsistencyLevel(entity.ClStrong))
		}
		verify := func() any {
			result, err := query(ctx, "id == 0 and "+expr, 1)
			require.NoError(t, err)
			require.Equal(t, 1, result.ResultCount)
			id, err := result.GetColumn("id").GetAsInt64(0)
			require.NoError(t, err)
			require.Zero(t, id)
			nested, err := result.GetColumn("chunks").Get(0)
			require.NoError(t, err)
			chunks, ok := nested.(map[string]any)
			require.True(t, ok, "unexpected StructArray result: %T", nested)
			require.Equal(t, []int64{0, 0}, chunks["value"])
			require.Len(t, chunks["embedding"], 2)
			embeddings := reflect.ValueOf(chunks["embedding"])
			for i := 0; i < embeddings.Len(); i++ {
				require.Len(t, embeddings.Index(i).Interface(), dim)
			}
			return chunks
		}
		baseline := verify()
		cancelGoDQL(t, ctx, operator.Client, name, "Query", expr, 0, 0, func(ctx context.Context) error {
			_, err := query(ctx, expr, rows/2)
			return err
		})
		require.Equal(t, baseline, verify())
	})
}
