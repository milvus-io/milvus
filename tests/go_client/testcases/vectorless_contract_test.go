// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package testcases

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestVectorlessQueryAndSearchContract(t *testing.T) {
	t.Run("scalar", func(t *testing.T) { testVectorlessQueryAndSearchContract(t, false) })
	t.Run("vector_control", func(t *testing.T) { testVectorlessQueryAndSearchContract(t, true) })
}

func testVectorlessQueryAndSearchContract(t *testing.T, withVector bool) {
	t.Helper()
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	name := common.GenRandomString("vectorless_go", 8)
	schema := entity.NewSchema().WithName(name).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt32).WithNullable(true))
	ids, scores, vectors := make([]int64, 10), make([]int32, 10), make([][]float32, 10)
	for i := range ids {
		ids[i], scores[i], vectors[i] = int64(i), int32(i), []float32{float32(i), 0}
	}
	columns := []column.Column{column.NewColumnInt64("id", ids), column.NewColumnInt32("score", scores)}
	if withVector {
		schema.WithField(entity.NewField().WithName("emb").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
		columns = append(columns, column.NewColumnFloatVector("emb", 2, vectors))
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		exists, err := mc.HasCollection(cleanupCtx, client.NewHasCollectionOption(name))
		require.NoError(t, err)
		if exists {
			require.NoError(t, mc.DropCollection(cleanupCtx, client.NewDropCollectionOption(name)))
		}
	})
	require.NoError(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).WithConsistencyLevel(entity.ClStrong)))
	if withVector {
		build, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "emb", index.NewFlatIndex(entity.L2)))
		require.NoError(t, err)
		require.NoError(t, build.Await(ctx))
	}
	checkRejected := func(t *testing.T, err error) {
		t.Helper()
		require.Error(t, err)
		var coded interface{ Code() int32 }
		require.True(t, errors.As(err, &coded), "expected a server error: %v", err)
		require.EqualValues(t, 1100, coded.Code())
		require.ErrorContains(t, err, "collection "+name+" has no vector field, search is not supported")
	}
	loadTable := func() {
		t.Helper()
		load, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(name))
		require.NoError(t, err)
		require.NoError(t, load.Await(ctx))
		state, err := mc.GetLoadState(ctx, client.NewGetLoadStateOption(name))
		require.NoError(t, err)
		require.Equal(t, entity.LoadStateLoaded, state.State)
	}
	checkSearch := func(stage string) {
		t.Helper()
		for _, field := range []string{"", "emb"} {
			t.Run(stage+"/vector_"+field, func(t *testing.T) {
				option := client.NewSearchOption(name, 1, []entity.Vector{entity.FloatVector{7, 0}})
				if field != "" {
					option.WithANNSField(field)
				}
				_, err := mc.Search(ctx, option)
				checkRejected(t, err)
			})
			t.Run(stage+"/id_"+field, func(t *testing.T) {
				option := client.NewSearchByIDsOption(name, 1, column.NewColumnInt64("id", []int64{7}))
				if field != "" {
					option.WithANNSField(field)
				}
				_, err := mc.Search(ctx, option)
				checkRejected(t, err)
			})
			t.Run(stage+"/iterator_"+field, func(t *testing.T) {
				option := client.NewSearchIteratorOption(name, entity.FloatVector{7, 0}).WithBatchSize(1).WithConsistencyLevel(entity.ClStrong)
				if field != "" {
					option.WithANNSField(field)
				}
				iter, err := mc.SearchIterator(ctx, option)
				if err == nil {
					_, err = iter.Next(ctx)
				}
				checkRejected(t, err)
			})
			t.Run(stage+"/hybrid_"+field, func(t *testing.T) {
				ann := client.NewAnnRequest(field, 1, entity.FloatVector{7, 0})
				_, err := mc.HybridSearch(ctx, client.NewHybridSearchOption(name, 1, ann).
					WithReranker(client.NewRRFReranker()).WithConsistencyLevel(entity.ClStrong))
				checkRejected(t, err)
			})
		}
	}
	checkIDs := func(actual column.Column, expected []int64) {
		t.Helper()
		require.NotNil(t, actual)
		require.Equal(t, entity.FieldTypeInt64, actual.Type())
		require.Equal(t, len(expected), actual.Len())
		for i, want := range expected {
			id, err := actual.GetAsInt64(i)
			require.NoError(t, err)
			require.Equal(t, want, id, "primary key at position %d", i)
		}
	}
	// Keep the 0..9 template intact and track a separate nullable sentinel.
	probeIDs := append(append([]int64(nil), ids...), 10)
	collect := func(result client.ResultSet, actual map[int64]any) {
		t.Helper()
		require.NoError(t, result.Err)
		keys, values := result.GetColumn("id"), result.GetColumn("score")
		for row := 0; row < result.ResultCount; row++ {
			require.NotNil(t, keys)
			require.NotNil(t, values)
			id, err := keys.GetAsInt64(row)
			require.NoError(t, err)
			require.NotContains(t, actual, id, "duplicate primary key")
			missing, err := values.IsNull(row)
			require.NoError(t, err)
			if missing {
				actual[id] = nil
			} else {
				value, err := values.GetAsInt64(row)
				require.NoError(t, err)
				actual[id] = value
			}
		}
	}
	checkRows := func(expected map[int64]any) {
		t.Helper()
		count, err := mc.Query(ctx, client.NewQueryOption(name).WithOutputFields("count(*)").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 1, count.ResultCount)
		require.NotNil(t, count.GetColumn("count(*)"))
		total, err := count.GetColumn("count(*)").GetAsInt64(0)
		require.NoError(t, err)
		require.EqualValues(t, len(expected), total)
		rows, err := mc.Get(ctx, client.NewQueryOption(name).WithIDs(column.NewColumnInt64("id", probeIDs)).
			WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		actual := make(map[int64]any)
		collect(rows, actual)
		require.Equal(t, expected, actual)
		iterator, err := mc.QueryIterator(ctx, client.NewQueryIteratorOption(name).
			WithOutputFields("id", "score").WithBatchSize(3).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		seen := make(map[int64]any)
		for {
			page, err := iterator.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			require.Positive(t, page.ResultCount)
			require.LessOrEqual(t, page.ResultCount, 3)
			require.LessOrEqual(t, len(seen)+page.ResultCount, len(expected))
			collect(page, seen)
		}
		require.Equal(t, expected, seen)
	}
	loadTable()
	expected := make(map[int64]any)
	checkRows(expected)
	if !withVector {
		checkSearch("empty")
		checkRows(expected)
	}
	insert, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(name, columns...))
	require.NoError(t, err)
	require.EqualValues(t, 10, insert.InsertCount)
	checkIDs(insert.IDs, ids)
	for _, id := range ids {
		expected[id] = id
	}
	checkRows(expected)
	insertNull := func(id int64) {
		t.Helper()
		nullScores, err := column.NewNullableColumnInt32("score", []int32{}, []bool{false})
		require.NoError(t, err)
		fields := []column.Column{column.NewColumnInt64("id", []int64{id}), nullScores}
		if withVector {
			fields = append(fields, column.NewColumnFloatVector("emb", 2, [][]float32{{float32(id), 0}}))
		}
		result, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(name, fields...))
		require.NoError(t, err)
		require.EqualValues(t, 1, result.InsertCount)
		checkIDs(result.IDs, []int64{id})
		expected[id] = nil
	}
	insertNull(10)
	verifyRows := func() {
		t.Helper()
		checkRows(expected)
		rows, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("score >= 5").
			WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 5, rows.ResultCount)
		var got []int64
		for i := 0; i < rows.ResultCount; i++ {
			id, err := rows.GetColumn("id").GetAsInt64(i)
			require.NoError(t, err)
			score, err := rows.GetColumn("score").GetAsInt64(i)
			require.NoError(t, err)
			require.Equal(t, id, score)
			got = append(got, id)
		}
		require.ElementsMatch(t, []int64{5, 6, 7, 8, 9}, got)
		point, err := mc.Get(ctx, client.NewQueryOption(name).WithIDs(column.NewColumnInt64("id", []int64{7})).WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 1, point.ResultCount)
		checkIDs(point.GetColumn("id"), []int64{7})
		score, err := point.GetColumn("score").GetAsInt64(0)
		require.NoError(t, err)
		require.EqualValues(t, 7, score)
	}
	verifyRows()
	search := func() ([]client.ResultSet, error) {
		return mc.Search(ctx, client.NewSearchOption(name, 1, []entity.Vector{entity.FloatVector{7, 0}}).
			WithOutputFields("score").WithConsistencyLevel(entity.ClStrong))
	}
	if withVector {
		for _, stage := range []string{"growing", "sealed", "reloaded"} {
			if stage == "sealed" {
				flush, err := mc.Flush(ctx, client.NewFlushOption(name))
				require.NoError(t, err)
				require.NoError(t, flush.Await(ctx))
			}
			if stage == "reloaded" {
				require.NoError(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(name)))
				loadTable()
			}
			if stage != "growing" {
				verifyRows()
			}
			hits, err := search()
			require.NoError(t, err, stage)
			require.Len(t, hits, 1)
			require.NoError(t, hits[0].Err)
			require.Equal(t, 1, hits[0].ResultCount)
			checkIDs(hits[0].IDs, []int64{7})
			require.Equal(t, []float32{0}, hits[0].Scores)
			scores := hits[0].GetColumn("score")
			require.NotNil(t, scores)
			score, err := scores.GetAsInt64(0)
			require.NoError(t, err)
			require.EqualValues(t, 7, score)
		}
		return
	}
	_, err = search()
	checkRejected(t, err)
	checkSearch("growing")
	checkRows(expected)
	flush, err := mc.Flush(ctx, client.NewFlushOption(name))
	require.NoError(t, err)
	require.NoError(t, flush.Await(ctx))
	checkSearch("sealed")
	verifyRows()
	require.NoError(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(name)))
	loadTable()
	checkSearch("reloaded")
	verifyRows()
	require.NoError(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(name)))
	build, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "score", index.NewInvertedIndex()))
	require.NoError(t, err)
	require.NoError(t, build.Await(ctx))
	loadTable()
	verifyRows()
	checkSearch("indexed")
	checkRows(expected)
	upsert, err := mc.Upsert(ctx, client.NewColumnBasedInsertOption(name, column.NewColumnInt64("id", []int64{7}), column.NewColumnInt32("score", []int32{42})))
	require.NoError(t, err)
	require.EqualValues(t, 1, upsert.UpsertCount)
	checkIDs(upsert.IDs, []int64{7})
	updated, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 7 && score == 42").WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	require.NoError(t, updated.Err)
	require.Equal(t, 1, updated.ResultCount)
	checkIDs(updated.GetColumn("id"), []int64{7})
	expected[7] = int64(42)
	checkRows(expected)
	removed, err := mc.Delete(ctx, client.NewDeleteOption(name).WithExpr("id == 7"))
	require.NoError(t, err)
	require.EqualValues(t, 1, removed.DeleteCount)
	deleted, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 7").WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	require.Zero(t, deleted.ResultCount)
	delete(expected, 7)
	checkRows(expected)
	insertNull(7)
	checkRows(expected)
	// A rejected search must not leave an active request on any proxy.
	active, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(name))
	require.NoError(t, err)
	require.NotEmpty(t, active.NodeResults)
	for _, node := range active.NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
	require.Empty(t, active.Requests)
}
