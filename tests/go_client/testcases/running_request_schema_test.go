package testcases

import (
	"context"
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

func TestCancelGoSearchOnSchemaVariants(t *testing.T) {
	const dim, rows, batch, nq = 128, 40000, 1000, 16384
	for _, variant := range []string{"mmap", "nullable", "add-field"} {
		t.Run(variant, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			app := hp.CreateDefaultMilvusClient(ctx, t)
			operator := hp.CreateDefaultMilvusClient(ctx, t)
			name := common.GenRandomString("rr_schema", 10)
			schema := entity.NewSchema().WithName(name).
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(dim))
			if variant == "nullable" {
				schema.WithField(entity.NewField().WithName("extra").WithDataType(entity.FieldTypeInt64).WithNullable(true))
			}
			require.NoError(t, app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).
				WithConsistencyLevel(entity.ClStrong)))
			t.Cleanup(func() { require.NoError(t, app.DropCollection(ctx, client.NewDropCollectionOption(name))) })

			var first entity.FloatVector
			for start := 0; start < rows; start += batch {
				ids := make([]int64, batch)
				vectors := make([][]float32, batch)
				for i := range ids {
					ids[i] = int64(start + i)
					vectors[i] = common.GenFloatVector(dim)
				}
				if start == 0 {
					first = entity.FloatVector(vectors[0])
				}
				insert := client.NewColumnBasedInsertOption(name).WithInt64Column("id", ids).
					WithFloatVectorColumn("vector", dim, vectors)
				if variant == "nullable" {
					valid := make([]bool, batch)
					values := make([]int64, 0, batch/2)
					for i, id := range ids {
						if id%2 != 0 {
							valid[i] = true
							values = append(values, id)
						}
					}
					extra, err := column.NewNullableColumnInt64("extra", values, valid)
					require.NoError(t, err)
					insert.WithColumns(extra)
				}
				result, err := app.Insert(ctx, insert)
				require.NoError(t, err)
				require.EqualValues(t, batch, result.InsertCount)
			}
			flush, err := app.Flush(ctx, client.NewFlushOption(name))
			require.NoError(t, err)
			require.NoError(t, flush.Await(ctx))
			switch variant {
			case "mmap":
				require.NoError(t, app.AlterCollectionProperties(ctx,
					client.NewAlterCollectionPropertiesOption(name).WithProperty("mmap.enabled", true)))
				current, err := app.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
				require.NoError(t, err)
				require.Equal(t, "true", current.Properties["mmap.enabled"])
			case "add-field":
				extra := entity.NewField().WithName("extra").WithDataType(entity.FieldTypeInt64).
					WithNullable(true).WithDefaultValueLong(7)
				require.NoError(t, app.AddCollectionField(ctx, client.NewAddCollectionFieldOption(name, extra)))
			}
			idx, err := app.CreateIndex(ctx, client.NewCreateIndexOption(name, "vector", index.NewFlatIndex(entity.L2)))
			require.NoError(t, err)
			require.NoError(t, idx.Await(ctx))
			load, err := app.LoadCollection(ctx, client.NewLoadCollectionOption(name))
			require.NoError(t, err)
			require.NoError(t, load.Await(ctx))

			expr := "id >= 0"
			if variant == "nullable" {
				expr += " and extra is null"
			}
			search := func(ctx context.Context, vectors []entity.Vector) ([]client.ResultSet, error) {
				opt := client.NewSearchOption(name, 1, vectors).WithANNSField("vector").
					WithFilter(expr).WithConsistencyLevel(entity.ClStrong)
				if variant != "mmap" {
					opt.WithOutputFields("extra")
				}
				return app.Search(ctx, opt)
			}
			verify := func() {
				result, err := search(ctx, []entity.Vector{first})
				require.NoError(t, err)
				require.Len(t, result, 1)
				require.Equal(t, 1, result[0].ResultCount)
				require.Len(t, result[0].Scores, 1)
				require.InDelta(t, 0, result[0].Scores[0], 1e-5)
				id, err := result[0].IDs.GetAsInt64(0)
				require.NoError(t, err)
				require.Zero(t, id)
				if variant == "nullable" {
					null, err := result[0].GetColumn("extra").IsNull(0)
					require.NoError(t, err)
					require.True(t, null)
				}
				if variant == "add-field" {
					value, err := result[0].GetColumn("extra").GetAsInt64(0)
					require.NoError(t, err)
					require.EqualValues(t, 7, value)
				}
			}

			verify()
			vectors := hp.GenSearchVectors(nq, dim, entity.FieldTypeFloatVector)
			cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, 1, func(ctx context.Context) error {
				_, err := search(ctx, vectors)
				return err
			})
			verify()
		})
	}
}
