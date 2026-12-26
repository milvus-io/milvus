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

// Value set coverage of membership_match through the public Go SDK.
package testcases

import (
	"context"
	"fmt"
	"slices"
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

const (
	valueSetSealedRows = 2000 // enough for the scalar indexes to be built
	valueSetRows       = valueSetSealedRows + 200
	valueSetKeys       = 700
)

// The keys of row i. Every ninth row has none.
func valueSetNull(i int) bool     { return i%9 == 8 }
func valueSetInt(i int) int64     { return int64(i%valueSetKeys-valueSetKeys/2) * 6_700_417_000_003 }
func valueSetInt8(i int) int8     { return int8(i%200 - 100) }
func valueSetStr(i int) string    { return fmt.Sprintf("dök-%04d", i%valueSetKeys) }
func valueSetVec(i int) []float32 { return []float32{float32(i), 0} }

func insertValueSetRows(t *testing.T, ctx CtxT, mc MC, name string, from, to int) {
	t.Helper()
	var ids []int64
	var int8s []int8
	var ints []int64
	var strs []string
	var valid []bool
	var vectors [][]float32
	for i := from; i < to; i++ {
		ids = append(ids, int64(i))
		int8s = append(int8s, valueSetInt8(i))
		vectors = append(vectors, valueSetVec(i))
		valid = append(valid, !valueSetNull(i))
		if !valueSetNull(i) {
			ints = append(ints, valueSetInt(i))
			strs = append(strs, valueSetStr(i))
		}
	}
	intColumn, err := column.NewNullableColumnInt64("i64", ints, valid)
	require.NoError(t, err)
	strColumn, err := column.NewNullableColumnVarChar("str", strs, valid)
	require.NoError(t, err)
	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(name).
		WithInt64Column("id", ids).WithInt8Column("i8", int8s).
		WithColumns(intColumn, strColumn).WithFloatVectorColumn("vector", 2, vectors))
	require.NoError(t, err)
}

// createValueSetCollection creates an empty collection with the given fields and a
// vector. It is dropped after the test.
func createValueSetCollection(t *testing.T, ctx CtxT, mc MC, fields ...*entity.Field) string {
	t.Helper()
	name := common.GenRandomString("value_set", 6)
	schema := entity.NewSchema().WithName(name)
	for _, field := range append(fields, entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(2)) {
		schema.WithField(field)
	}
	require.NoError(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).
		WithConsistencyLevel(entity.ClStrong)))
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, mc.DropCollection(cleanupCtx, client.NewDropCollectionOption(name)))
	})
	return name
}

func valueSetFields() []*entity.Field {
	return []*entity.Field{
		entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true),
		entity.NewField().WithName("i8").WithDataType(entity.FieldTypeInt8),
		entity.NewField().WithName("i64").WithDataType(entity.FieldTypeInt64).WithNullable(true),
		entity.NewField().WithName("str").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithNullable(true),
	}
}

// setupValueSetCollection loads a collection with sealed and growing rows.
func setupValueSetCollection(t *testing.T, ctx CtxT, mc MC, indexes map[string]index.Index) string {
	t.Helper()
	name := createValueSetCollection(t, ctx, mc, valueSetFields()...)
	insertValueSetRows(t, ctx, mc, name, 0, valueSetSealedRows)
	flushTask, err := mc.Flush(ctx, client.NewFlushOption(name))
	require.NoError(t, err)
	require.NoError(t, flushTask.Await(ctx))
	task, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "vector", index.NewFlatIndex(entity.L2)))
	require.NoError(t, err)
	tasks := []*client.CreateIndexTask{task}
	for field, fieldIndex := range indexes {
		task, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, field, fieldIndex))
		require.NoError(t, err, field)
		tasks = append(tasks, task)
	}
	for _, task := range tasks {
		require.NoError(t, task.Await(ctx))
	}
	loadTask, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, loadTask.Await(ctx))
	insertValueSetRows(t, ctx, mc, name, valueSetSealedRows, valueSetRows)
	return name
}

func valueSetBlob(t *testing.T, members any) client.ValueSetBlob {
	t.Helper()
	blob, err := client.NewValueSetBlob(members)
	require.NoError(t, err)
	return blob
}

// rowsWhere returns the ids of the rows that match, in order.
func rowsWhere(match func(i int) bool) []int64 {
	ids := []int64{}
	for i := 0; i < valueSetRows; i++ {
		if match(i) {
			ids = append(ids, int64(i))
		}
	}
	return ids
}

// TestValueSetMatch checks membership_match against the inserted rows and against
// `in` with the same values, for no, few and many values, without an index and
// with STL_SORT, INVERTED, BITMAP, Trie and AUTOINDEX.
func TestValueSetMatch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	for name, indexes := range map[string]map[string]index.Index{
		"no index": {},
		"sorted":   {"i8": index.NewSortedIndex(), "i64": index.NewSortedIndex(), "str": index.NewSortedIndex()},
		"inverted": {"i8": index.NewInvertedIndex(), "i64": index.NewInvertedIndex(), "str": index.NewInvertedIndex()},
		"trie":     {"i8": index.NewBitmapIndex(), "str": index.NewTrieIndex()},
		"auto":     {"i8": index.NewAutoIndex(entity.L2), "i64": index.NewAutoIndex(entity.L2), "str": index.NewAutoIndex(entity.L2)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			collection := setupValueSetCollection(t, ctx, mc, indexes)
			for _, keys := range []int{0, 7, valueSetKeys} {
				// Unsorted, with repeats and with values that no row has.
				ids, ints, strs, int8s := []int64{}, []int64{}, []string{}, []int8{}
				if keys > 0 {
					ids, ints, strs, int8s = []int64{-1, -1}, []int64{1, 1}, []string{"é", "", "é"}, []int8{127}
				}
				for i := keys - 1; i >= 0; i-- {
					ids, ints, strs = append(ids, int64(i)), append(ints, valueSetInt(i)), append(strs, valueSetStr(i))
					if i < 200 {
						int8s = append(int8s, valueSetInt8(i))
					}
				}
				hasKey := func(i int) bool { return !valueSetNull(i) && i%valueSetKeys < keys }
				noKey := func(i int) bool { return !valueSetNull(i) && i%valueSetKeys >= keys }
				for _, tc := range []struct {
					field   string
					members any
					yes, no func(i int) bool
				}{
					{"i64", ints, hasKey, noKey},
					{"str", strs, hasKey, noKey},
					{"i8", int8s, func(i int) bool { return i%200 < keys }, func(i int) bool { return i%200 >= keys }},
					{"id", ids, func(i int) bool { return i < keys }, func(i int) bool { return i >= keys }},
				} {
					blob := valueSetBlob(t, tc.members)
					filter := fmt.Sprintf("membership_match(%s, {ids}, type=value_set)", tc.field)
					for expr, want := range map[string][]int64{
						filter:                     rowsWhere(tc.yes),
						"not " + filter:            rowsWhere(tc.no),
						filter + " and id >= 1900": rowsWhere(func(i int) bool { return tc.yes(i) && i >= 1900 }),
						filter + " or id < 20":     rowsWhere(func(i int) bool { return tc.yes(i) || i < 20 }),
					} {
						require.Equal(t, want, queryMembershipIDs(t, ctx, mc, collection, expr, "ids", blob),
							"%s with %d keys", expr, keys)
					}
					if keys > 0 {
						require.Equal(t, rowsWhere(tc.yes),
							queryMembershipIDs(t, ctx, mc, collection, tc.field+" in {ids}", "ids", tc.members), tc.field)
					}
				}
			}
		})
	}
}

func TestValueSetInSearchAndDelete(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	collection := setupValueSetCollection(t, ctx, mc, map[string]index.Index{"str": index.NewSortedIndex()})

	const filter = "membership_match(str, {ids}, type=value_set)"
	blob := valueSetBlob(t, []string{valueSetStr(3), valueSetStr(5), valueSetStr(6), "absent"})
	isMember := func(i int) bool { return !valueSetNull(i) && slices.Contains([]int{3, 5, 6}, i%valueSetKeys) }
	want := rowsWhere(isMember)
	require.Len(t, want, 10)

	sorted := func(results []client.ResultSet, err error) []int64 {
		require.NoError(t, err)
		require.Len(t, results, 1)
		ids := slices.Clone(results[0].IDs.(*column.ColumnInt64).Data())
		slices.Sort(ids)
		return ids
	}
	vector := []entity.Vector{entity.FloatVector(valueSetVec(4))}
	require.Equal(t, want, sorted(mc.Search(ctx, client.NewSearchOption(collection, 100, vector).
		WithANNSField("vector").WithFilter(filter).WithTemplateParam("ids", blob))))
	require.Equal(t, want, sorted(mc.HybridSearch(ctx, client.NewHybridSearchOption(collection, 100,
		client.NewAnnRequest("vector", 100, vector...).WithFilter(filter).WithTemplateParam("ids", blob),
		client.NewAnnRequest("vector", 100, vector...).WithFilter(filter).WithTemplateParam("ids", blob)))))

	// The boost moves the members to the top. Only row 4, at distance 0, stays among them.
	boost := entity.NewFunction().WithName("boost").WithType(entity.FunctionTypeRerank).
		WithParam("reranker", "boost").WithParam("filter", filter).WithParam("weight", "0.0000001")
	boosted, err := mc.Search(ctx, client.NewSearchOption(collection, valueSetRows, vector).
		WithANNSField("vector").WithFunctionReranker(boost).WithTemplateParam("ids", blob))
	require.NoError(t, err)
	require.Len(t, boosted, 1)
	require.ElementsMatch(t, append([]int64{4}, want...),
		boosted[0].IDs.(*column.ColumnInt64).Data()[:len(want)+1])

	// A set of a realistic size, 8 MB. Every third id is in it.
	many := make([]int64, 1_000_000)
	for i := range many {
		many[i] = int64(i-1000) * 3
	}
	require.Equal(t, rowsWhere(func(i int) bool { return i%3 == 0 }),
		queryMembershipIDs(t, ctx, mc, collection, "membership_match(id, {ids})", "ids", valueSetBlob(t, many)))

	deleted, err := mc.Delete(ctx, client.NewDeleteOption(collection).WithExpr(filter).WithTemplateParam("ids", blob))
	require.NoError(t, err)
	require.EqualValues(t, len(want), deleted.DeleteCount)
	require.Equal(t, rowsWhere(func(i int) bool { return !isMember(i) }),
		queryMembershipIDs(t, ctx, mc, collection, "id >= 0", "", nil))

	// Rows without a key match neither the filter nor its negation.
	_, err = mc.Delete(ctx, client.NewDeleteOption(collection).WithExpr("not "+filter).
		WithTemplateParam("ids", valueSetBlob(t, []string{valueSetStr(7)})))
	require.NoError(t, err)
	require.Equal(t, rowsWhere(func(i int) bool { return valueSetNull(i) || i%valueSetKeys == 7 }),
		queryMembershipIDs(t, ctx, mc, collection, "id >= 0", "", nil))
}

func TestValueSetOnVarCharPrimaryKey(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	collection := createValueSetCollection(t, ctx, mc,
		entity.NewField().WithName("key").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithIsPrimaryKey(true))

	const sealedRows, rows = 500, 600
	insert := func(from, to int) {
		var keys []string
		var vectors [][]float32
		for i := from; i < to; i++ {
			keys = append(keys, valueSetStr(i))
			vectors = append(vectors, valueSetVec(i))
		}
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collection).
			WithVarcharColumn("key", keys).WithFloatVectorColumn("vector", 2, vectors))
		require.NoError(t, err)
	}
	insert(0, sealedRows)
	flushLoadMembership(t, ctx, mc, collection)
	insert(sealedRows, rows)

	members := []string{"absent"}
	for i := 0; i < rows; i += 7 {
		members = append(members, valueSetStr(i))
	}
	blob := valueSetBlob(t, members)
	count := func(filter string) int64 {
		result, err := mc.Query(ctx, client.NewQueryOption(collection).WithFilter(filter).
			WithTemplateParam("ids", blob).WithOutputFields(common.QueryCountFieldName))
		require.NoError(t, err)
		n, err := result.GetColumn(common.QueryCountFieldName).GetAsInt64(0)
		require.NoError(t, err)
		return n
	}
	const filter = "membership_match(key, {ids}, type=value_set)"
	require.EqualValues(t, len(members)-1, count(filter))
	require.EqualValues(t, rows-len(members)+1, count("not "+filter))

	_, err := mc.Delete(ctx, client.NewDeleteOption(collection).WithExpr(filter).WithTemplateParam("ids", blob))
	require.NoError(t, err)
	require.Zero(t, count(filter))
	require.EqualValues(t, rows-len(members)+1, count("not "+filter))
}

func TestValueSetRejectsWrongInput(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	collection := createValueSetCollection(t, ctx, mc, valueSetFields()...)

	ints, strs := valueSetBlob(t, []int64{1, 2}), valueSetBlob(t, []string{"a", "b"})
	for _, tc := range []struct {
		expr string
		blob client.ValueSetBlob
		want string
	}{
		{"membership_match(str, {ids}, type=value_set)", ints, "field str of type VarChar cannot be matched against a set of int64 values"},
		{"membership_match(i64, {ids}, type=value_set)", strs, "field i64 of type Int64 cannot be matched against a set of string values"},
		{"membership_match(i64, {ids}, type=value_set)", ints[:len(ints)-1], "membership_match blob is invalid"},
		{"membership_match(i64, {ids}, type=roaring)", ints, "does not match filter blob format"},
	} {
		_, err := mc.Query(ctx, client.NewQueryOption(collection).WithFilter(tc.expr).
			WithTemplateParam("ids", tc.blob).WithOutputFields("id"))
		common.CheckErr(t, err, false, tc.want)
	}
}
