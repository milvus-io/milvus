package testcases

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestCancelGoSearchOnSpecializedIndexes(t *testing.T) {
	const nq, topK, rows = 16384, 10, 100000
	tests := []struct {
		name       string
		fields     hp.CollectionFieldsType
		field      string
		vectorType entity.FieldType
		index      index.Index
		params     index.AnnParam
	}{
		{
			"ivf-flat", hp.Int64Vec, common.DefaultFloatVecFieldName, entity.FieldTypeFloatVector,
			index.NewIvfFlatIndex(entity.L2, 128), index.NewIvfAnnParam(128),
		},
		{
			"binary", hp.VarcharBinary, common.DefaultBinaryVecFieldName, entity.FieldTypeBinaryVector,
			index.NewBinFlatIndex(entity.HAMMING), nil,
		},
		{
			"sparse", hp.Int64VarcharSparseVec, common.DefaultSparseVecFieldName, entity.FieldTypeSparseVector,
			index.NewSparseInvertedIndex(entity.IP, 0), nil,
		},
		{
			"bm25", hp.FullTextSearch, common.DefaultTextSparseVecFieldName, entity.FieldTypeNone,
			index.NewSparseInvertedIndex(entity.BM25, 0), nil,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			app := hp.CreateDefaultMilvusClient(ctx, t)
			operator := hp.CreateDefaultMilvusClient(ctx, t)
			fields := hp.TNewFieldsOption()
			schemaOptions := hp.TNewSchemaOption()
			insert := hp.TNewDataOption().TWithNb(rows)
			if test.name == "bm25" {
				fields.TWithAnalyzerParams(map[string]any{"tokenizer": "standard"})
				schemaOptions.TWithFunction(hp.TNewBM25Function(common.DefaultTextFieldName, test.field))
				texts := make([]string, rows)
				for i := range texts {
					if i%2 == 0 {
						texts[i] = "running request cancellation"
					} else {
						texts[i] = "running request cancellation search"
					}
				}
				insert.TWithTextData(texts)
			}
			prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app,
				hp.NewCreateCollectionParams(test.fields), fields, schemaOptions)
			prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), insert)
			prepare.FlushData(ctx, t, app, schema.CollectionName)
			prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).
				TWithFieldIndex(map[string]index.Index{test.field: test.index}))
			prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))

			var query entity.Vector
			if test.name == "bm25" {
				query = entity.Text("running request cancellation")
			} else {
				query = hp.GenSearchVectors(1, common.DefaultDim, test.vectorType)[0]
			}
			vectors := make([]entity.Vector, nq)
			for i := range vectors {
				vectors[i] = query
			}

			search := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
				opt := client.NewSearchOption(schema.CollectionName, topK, inputs).
					WithANNSField(test.field).WithConsistencyLevel(entity.ClStrong)
				if test.params != nil {
					opt.WithAnnParam(test.params)
				}
				return app.Search(ctx, opt)
			}
			baseline, err := search(ctx, vectors[:1])
			require.NoError(t, err)
			require.Len(t, baseline, 1)
			require.Equal(t, topK, baseline[0].ResultCount)
			require.Len(t, baseline[0].Scores, topK)

			cancelGoDQL(t, ctx, operator.Client, schema.CollectionName, "Search", "", nq, topK, func(ctx context.Context) error {
				_, err := search(ctx, vectors)
				return err
			})

			actual, err := search(ctx, vectors[:1])
			require.NoError(t, err)
			require.Len(t, actual, 1)
			require.Equal(t, topK, actual[0].ResultCount)
			require.InDeltaSlice(t, baseline[0].Scores, actual[0].Scores, 1e-5)
			// Binary and text scores can tie. Verify unique IDs and keep
			// every baseline hit whose score is better than the cutoff.
			actualIDs := make(map[any]float32, topK)
			for i := 0; i < topK; i++ {
				id, err := actual[0].IDs.Get(i)
				require.NoError(t, err)
				actualIDs[id] = actual[0].Scores[i]
			}
			require.Len(t, actualIDs, topK)
			descending := test.name == "sparse" || test.name == "bm25"
			for i := 1; i < len(actual[0].Scores); i++ {
				if descending {
					require.GreaterOrEqual(t, actual[0].Scores[i-1], actual[0].Scores[i])
				} else {
					require.LessOrEqual(t, actual[0].Scores[i-1], actual[0].Scores[i])
				}
			}
			baselineIDs := make(map[any]float32, topK)
			for i := 0; i < topK; i++ {
				id, err := baseline[0].IDs.Get(i)
				require.NoError(t, err)
				baselineIDs[id] = baseline[0].Scores[i]
			}
			for id, score := range actualIDs {
				if expected, ok := baselineIDs[id]; ok {
					require.InDelta(t, expected, score, 1e-5, "score for ID %v", id)
					continue
				}
				require.InDelta(t, baseline[0].Scores[topK-1], score, 1e-5, "cutoff score for ID %v", id)
				literal := fmt.Sprint(id)
				if value, ok := id.(string); ok {
					literal = strconv.Quote(value)
				}
				opt := client.NewSearchOption(schema.CollectionName, 1, vectors[:1]).
					WithANNSField(test.field).WithFilter(fmt.Sprintf("%s in [%s]", schema.PKField().Name, literal)).
					WithConsistencyLevel(entity.ClStrong)
				if test.params != nil {
					opt.WithAnnParam(test.params)
				}
				candidates, err := app.Search(ctx, opt)
				require.NoError(t, err)
				require.Len(t, candidates, 1)
				require.Equal(t, 1, candidates[0].ResultCount)
				got, err := candidates[0].IDs.Get(0)
				require.NoError(t, err)
				require.Equal(t, id, got)
				require.InDelta(t, baseline[0].Scores[topK-1], candidates[0].Scores[0], 1e-5)
			}
			for i, distance := range baseline[0].Scores {
				if distance != baseline[0].Scores[topK-1] {
					id, err := baseline[0].IDs.Get(i)
					require.NoError(t, err)
					require.Contains(t, actualIDs, id)
				}
			}
		})
	}
}
