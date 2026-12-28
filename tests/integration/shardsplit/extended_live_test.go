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

package shardsplit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func connectCustom(t *testing.T, schema object, indexes []object, shards int) *cluster {
	t.Helper()
	rows := defaultMiniClusterSplitMaxRows
	if rawRows := os.Getenv("MILVUS_SPLIT_MAX_ROWS"); rawRows != "" {
		var err error
		rows, err = strconv.Atoi(rawRows)
		require.NoError(t, err)
	}
	require.GreaterOrEqual(t, rows, 16)

	var (
		uri     = os.Getenv("MILVUS_SPLIT_URI")
		root    string
		etcdCli *clientv3.Client
		ownEtcd bool
		err     error
	)
	if uri == "" {
		mc := ensureSharedMiniCluster(t, rows)
		uri = "http://127.0.0.1:19530"
		root = path.Join(mc.RootPath(), paramtable.Get().EtcdCfg.MetaSubPath.GetValue())
		etcdCli = mc.EtcdCli
	} else {
		endpoint := os.Getenv("MILVUS_SPLIT_ETCD")
		root = os.Getenv("MILVUS_SPLIT_META_ROOT")
		require.NotEmpty(t, endpoint, "set MILVUS_SPLIT_ETCD to the cluster etcd endpoint")
		require.NotEmpty(t, root, "set MILVUS_SPLIT_META_ROOT to the etcd metadata root including /meta")
		etcdCli, err = clientv3.New(clientv3.Config{Endpoints: strings.Split(endpoint, ","), DialTimeout: 5 * time.Second})
		require.NoError(t, err)
		ownEtcd = true
	}

	c := &cluster{
		uri:        strings.TrimRight(uri, "/"),
		root:       root,
		threshold:  rows,
		collection: fmt.Sprintf("r51x_%d", time.Now().UnixNano()),
		etcd:       etcdCli,
		http:       &http.Client{Timeout: 60 * time.Second},
	}
	if ownEtcd {
		t.Cleanup(func() { _ = c.etcd.Close() })
	}
	c.token = os.Getenv("MILVUS_SPLIT_TOKEN")
	c.sdk, err = milvusclient.New(t.Context(), &milvusclient.ClientConfig{Address: c.uri, APIKey: c.token})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.sdk.Close(context.Background()) })

	p := object{
		"schema": schema,
		"params": object{"shardsNum": shards, "consistencyLevel": "Strong"},
	}
	if len(indexes) > 0 {
		p["indexParams"] = indexes
	}
	_, err = c.do(t.Context(), "collections/create", p, "")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = c.do(ctx, "collections/drop", object{}, "")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	desc, err := c.sdk.DescribeCollection(ctx, milvusclient.NewDescribeCollectionOption(c.collection))
	require.NoError(t, err)
	c.id = desc.ID
	return c
}

func TestLiveSplitVarCharPK(t *testing.T) {
	schema := object{
		"autoId":             false,
		"enableDynamicField": false,
		"fields": []object{
			{"fieldName": "pk", "dataType": "VarChar", "isPrimary": true, "elementTypeParams": object{"max_length": "64"}},
			{"fieldName": "version", "dataType": "Int64"},
			{"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": object{"dim": "4"}},
		},
	}
	c := connectCustom(t, schema, []object{indexParams()}, 1)
	ctx := t.Context()

	n := c.threshold + c.threshold/2
	byResidue := make(map[uint32]string, 2)
	for first := 0; first < n; first += 64 {
		batch := make([]object, 0, min(64, n-first))
		for i := first; i < min(n, first+64); i++ {
			pk := fmt.Sprintf("key_%06d", i)
			res := typeutil.HashString2Uint32(pk) % 2
			if _, ok := byResidue[res]; !ok {
				byResidue[res] = pk
			}
			batch = append(batch, object{
				"pk":      pk,
				"version": i,
				"vector":  []float32{float32(i % 29), 1, 0, 0},
			})
		}
		_, err := c.do(ctx, "entities/insert", object{"data": batch}, "")
		require.NoError(t, err)
	}
	require.Len(t, byResidue, 2)
	c.flush(t)
	_ = c.await(t, 1, nil)

	modulus, residuesByShard := c.collectionRouting(t)
	require.EqualValues(t, 2, modulus)
	activeShards := 0
	for _, r := range residuesByShard {
		if len(r) > 0 {
			activeShards++
		}
	}
	require.Equal(t, 2, activeShards)

	// Insert additional post-split VarChar rows landing on both targets and delete one pre-split key.
	postKey := "key_post_split"
	_, err := c.do(ctx, "entities/insert", object{"data": []object{
		{"pk": postKey, "version": 9999, "vector": []float32{7, 1, 0, 0}},
	}}, "")
	require.NoError(t, err)
	_, err = c.do(ctx, "entities/delete", object{"filter": fmt.Sprintf("pk == %q", byResidue[0])}, "")
	require.NoError(t, err)

	// Point query surviving pre-split key on residue 1, deleted key on residue 0, and post-split key.
	rows, err := c.query(ctx, fmt.Sprintf("pk == %q", byResidue[1]), "pk", "version")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, byResidue[1], rows[0]["pk"])

	deleted, err := c.query(ctx, fmt.Sprintf("pk == %q", byResidue[0]), "pk")
	require.NoError(t, err)
	require.Empty(t, deleted)

	postRows, err := c.query(ctx, fmt.Sprintf("pk == %q", postKey), "pk", "version")
	require.NoError(t, err)
	require.Len(t, postRows, 1)
	require.Equal(t, "9999", fmt.Sprint(postRows[0]["version"]))

	count, err := c.query(ctx, `pk != ""`, "count(*)")
	require.NoError(t, err)
	require.Len(t, count, 1)
	require.Equal(t, strconv.Itoa(n), fmt.Sprint(count[0]["count(*)"]))
	c.search(t)
}

func TestLiveSplitHNSWIndexOnline(t *testing.T) {
	schema := object{
		"autoId":             false,
		"enableDynamicField": false,
		"fields": []object{
			{"fieldName": "id", "dataType": "Int64", "isPrimary": true},
			{"fieldName": "version", "dataType": "Int64"},
			{"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": object{"dim": "8"}},
		},
	}
	hnswIndex := object{
		"fieldName":  "vector",
		"indexName":  "vec_hnsw",
		"indexType":  "HNSW",
		"metricType": "L2",
		"params":     object{"M": 16, "efConstruction": 128},
	}
	c := connectCustom(t, schema, []object{hnswIndex}, 1)
	ctx := t.Context()

	makeVec := func(id int) []float32 {
		return []float32{
			float32(id%31) + 0.1, float32((id/31)%31) + 0.2,
			float32(id%17) + 0.3, float32(id%13) + 0.4,
			1, 2, 3, 4,
		}
	}
	n := c.threshold + c.threshold/2
	for first := 0; first < n; first += 64 {
		batch := make([]object, 0, min(64, n-first))
		for i := first; i < min(n, first+64); i++ {
			batch = append(batch, object{"id": i, "version": 1, "vector": makeVec(i)})
		}
		_, err := c.do(ctx, "entities/insert", object{"data": batch}, "")
		require.NoError(t, err)
	}
	// Delete one pre-split row and flush to trigger online HNSW split.
	_, err := c.do(ctx, "entities/delete", object{"filter": "id == 5"}, "")
	require.NoError(t, err)
	c.flush(t)

	// Run concurrent HNSW search + insert workers across the entire online split lifecycle.
	workCtx, stopWork := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var readErrs, writeErrs, readOK, inserted atomic.Int64
	wg.Add(2)
	go func() {
		defer wg.Done()
		for workCtx.Err() == nil {
			raw, err := c.do(workCtx, "entities/search", object{
				"data":             [][]float32{makeVec(1)},
				"annsField":        "vector",
				"limit":            1,
				"outputFields":     []string{"id"},
				"consistencyLevel": "Strong",
			}, "")
			if workCtx.Err() != nil {
				return
			}
			if err != nil {
				readErrs.Add(1)
				t.Logf("concurrent HNSW search error: %v", err)
				continue
			}
			var hits []object
			if decErr := json.Unmarshal(raw, &hits); decErr != nil {
				readErrs.Add(1)
				t.Logf("concurrent HNSW search decode error: %v", decErr)
				continue
			}
			if len(hits) != 1 || fmt.Sprint(hits[0]["id"]) != "1" {
				readErrs.Add(1)
				t.Logf("concurrent HNSW search unexpected hits: %v", hits)
				continue
			}
			readOK.Add(1)
		}
	}()
	go func() {
		defer wg.Done()
		for nextID := n + 1000; workCtx.Err() == nil && nextID < n+1064; nextID++ {
			_, err := c.do(workCtx, "entities/insert", object{"data": []object{
				{"id": nextID, "version": 2, "vector": makeVec(nextID)},
			}}, "")
			if workCtx.Err() != nil {
				return
			}
			if err != nil {
				writeErrs.Add(1)
				t.Logf("concurrent HNSW insert error: %v", err)
				continue
			}
			inserted.Add(1)
			time.Sleep(25 * time.Millisecond)
		}
	}()

	done := c.await(t, 1, nil)[0]
	stopWork()
	wg.Wait()

	require.Zero(t, readErrs.Load(), "HNSW online search encountered errors during split")
	require.Zero(t, writeErrs.Load(), "concurrent insert encountered errors during HNSW split")
	require.Positive(t, readOK.Load())

	modulus, residuesByShard := c.collectionRouting(t)
	require.EqualValues(t, 2, modulus)

	count, err := c.query(ctx, "id >= 0", "count(*)")
	require.NoError(t, err)
	require.Len(t, count, 1)
	require.Equal(t, strconv.FormatInt(int64(n-1)+inserted.Load(), 10), fmt.Sprint(count[0]["count(*)"]))

	deleted, err := c.query(ctx, "id == 5", "id")
	require.NoError(t, err)
	require.Empty(t, deleted)

	// Verify exact top-1 HNSW recall for a surviving PK mapped to each of the 2 split target shards.
	require.Len(t, done.TargetVchannels, 2)
	for _, target := range done.TargetVchannels {
		residues := residuesByShard[target]
		require.NotEmpty(t, residues, "missing routing residues for split target %s", target)
		probePK := -1
		for candidate := 0; candidate < n; candidate++ {
			if candidate == 5 {
				continue
			}
			hash, hashErr := typeutil.Hash32Int64(int64(candidate))
			require.NoError(t, hashErr)
			if slices.Contains(residues, hash%modulus) {
				probePK = candidate
				break
			}
		}
		require.GreaterOrEqual(t, probePK, 0, "no surviving PK mapped to split target %s", target)
		raw, err := c.do(ctx, "entities/search", object{
			"data":             [][]float32{makeVec(probePK)},
			"annsField":        "vector",
			"limit":            1,
			"outputFields":     []string{"id"},
			"consistencyLevel": "Strong",
		}, "")
		require.NoError(t, err)
		var hits []object
		require.NoError(t, json.Unmarshal(raw, &hits))
		require.Len(t, hits, 1)
		require.Equal(t, strconv.Itoa(probePK), fmt.Sprint(hits[0]["id"]), "top-1 HNSW recall mismatch on target %s", target)
	}
}

func TestLiveSplitPKIndexMutualExclusion(t *testing.T) {
	ctx := t.Context()

	// Direction 1: collection with KV PKIndex must not admit shard split even above row threshold.
	cPK := connect(t, false, false)
	_, err := cPK.do(ctx, "indexes/create", object{"indexParams": []object{
		{"fieldName": "id", "indexName": "pk_kv", "indexType": "KV", "params": object{"unique": "true"}},
	}}, "")
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "disabled") {
		t.Skipf("streaming.pkindex.enabled is disabled on target cluster: %v", err)
	}
	require.NoError(t, err)

	n := cPK.threshold + cPK.threshold/2
	rows := make([]object, 0, n)
	for pk := 0; pk < n; pk++ {
		rows = append(rows, splitImportRow(pk, 0))
	}
	_, err = cPK.do(ctx, "entities/insert", object{"data": rows}, "")
	require.NoError(t, err)
	cPK.flush(t)
	time.Sleep(4 * time.Second)
	tasks, err := cPK.tasks(ctx)
	require.NoError(t, err)
	require.Empty(t, tasks, "collection with KV PKIndex must not start shard split")
	modulus, _ := cPK.collectionRouting(t)
	require.EqualValues(t, 1, modulus)

	// Direction 2: collection that already split must reject creating a KV PKIndex.
	cSplit := connect(t, false, false)
	_, err = cSplit.do(ctx, "entities/insert", object{"data": rows}, "")
	require.NoError(t, err)
	cSplit.flush(t)
	_ = cSplit.await(t, 1, nil)
	_, err = cSplit.do(ctx, "indexes/create", object{"indexParams": []object{
		{"fieldName": "id", "indexName": "pk_kv", "indexType": "KV", "params": object{"unique": "true"}},
	}}, "")
	require.Error(t, err)
	require.ErrorContains(t, err, "after shard split")
}
