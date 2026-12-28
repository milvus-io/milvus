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
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	rckv "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	minicluster "github.com/milvus-io/milvus/tests/integration/cluster"
)

const defaultMiniClusterSplitMaxRows = 128

var (
	sharedMiniMu      sync.Mutex
	sharedMiniCluster *minicluster.MiniClusterV3
	sharedMiniCancel  context.CancelFunc
)

func TestMain(m *testing.M) {
	code := m.Run()
	sharedMiniMu.Lock()
	mc, cancel := sharedMiniCluster, sharedMiniCancel
	sharedMiniCluster, sharedMiniCancel = nil, nil
	sharedMiniMu.Unlock()
	if mc != nil {
		mc.Stop()
	}
	if cancel != nil {
		cancel()
	}
	os.Exit(code)
}

func resolveIntegrationWorkDir() (string, bool) {
	candidates := []string{
		os.Getenv(minicluster.MilvusWorkDirEnvKey),
		".",
		filepath.Clean("../.."),
		filepath.Clean("../../.."),
	}
	for _, dir := range candidates {
		if dir == "" {
			continue
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			continue
		}
		if info, err := os.Stat(filepath.Join(abs, "bin", "milvus")); err == nil && !info.IsDir() { //nolint:gosec // test probes local repo/workdir bin/milvus
			return abs, true
		}
	}
	return "", false
}

func ensureSharedMiniCluster(t *testing.T, maxRows int) *minicluster.MiniClusterV3 {
	t.Helper()
	sharedMiniMu.Lock()
	defer sharedMiniMu.Unlock()
	if sharedMiniCluster != nil {
		return sharedMiniCluster
	}
	workDir, ok := resolveIntegrationWorkDir()
	if !ok {
		t.Skip("set MILVUS_SPLIT_URI or build bin/milvus (MILVUS_WORK_DIR) to run live split tests")
	}
	paramtable.Init()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute) //nolint:gosec // canceled in TestMain after m.Run()
	sharedMiniCancel = cancel
	extraEnv := map[string]string{
		"DATACOORD_SHARDSPLIT_ENABLE":        "true",
		"DATACOORD_SHARDSPLIT_MAXSHARDROWS":  strconv.Itoa(maxRows),
		"DATACOORD_SHARDSPLIT_CHECKINTERVAL": "1",
		"ROOTCOORD_DMLCHANNELNUM":            "16",
		"STREAMING_PKINDEX_ENABLED":          "true",
	}
	if mq := os.Getenv("MQ_TYPE"); mq != "" {
		extraEnv["MQ_TYPE"] = mq
	}
	sharedMiniCluster = minicluster.NewMiniClusterV3(
		ctx,
		minicluster.WithWorkDir(workDir),
		minicluster.WithExtraEnv(extraEnv),
	)
	return sharedMiniCluster
}

// Run against either an explicitly configured Milvus cluster (MILVUS_SPLIT_URI)
// or a lazily provisioned in-process MiniClusterV3 when MILVUS_SPLIT_URI is unset.
type cluster struct {
	uri, root, collection string
	token                 string
	sdk                   *milvusclient.Client
	threshold             int
	id                    int64
	etcd                  *clientv3.Client
	http                  *http.Client
}

type object = map[string]any

func connect(t *testing.T, auto, loaded bool) *cluster {
	t.Helper()
	return connectWithShards(t, auto, loaded, 1)
}

func connectWithShards(t *testing.T, auto, loaded bool, shards int) *cluster {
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
		collection: fmt.Sprintf("r51_%d", time.Now().UnixNano()),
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
	p := object{"schema": object{"autoId": auto, "enableDynamicField": false, "fields": []object{
		{"fieldName": "id", "dataType": "Int64", "isPrimary": true},
		{"fieldName": "version", "dataType": "Int64"},
		{"fieldName": "tags", "dataType": "Array", "elementDataType": "Int64", "elementTypeParams": object{"max_capacity": "32"}},
		{"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": object{"dim": "4"}},
	}}, "params": object{"shardsNum": shards, "consistencyLevel": "Strong"}}
	if loaded {
		schema := p["schema"].(object)
		schema["fields"] = append(schema["fields"].([]object),
			object{"fieldName": "document", "dataType": "VarChar", "elementTypeParams": object{"max_length": "128", "enable_analyzer": true}},
			object{"fieldName": "bm25", "dataType": "SparseFloatVector"})
		schema["functions"] = []object{{"name": "bm25_fn", "type": "BM25", "inputFieldNames": []string{"document"}, "outputFieldNames": []string{"bm25"}}}
		p["indexParams"] = []object{indexParams(), {"fieldName": "bm25", "indexName": "text_index", "indexType": "SPARSE_INVERTED_INDEX", "metricType": "BM25"}}
	}
	t.Logf("creating %s (autoID=%t, loaded=%t)", c.collection, auto, loaded)
	_, err = c.do(t.Context(), "collections/create", p, "")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, e := c.do(ctx, "collections/drop", object{}, "")
		if e != nil {
			t.Logf("cleanup %s: %v", c.collection, e)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	desc, err := c.sdk.DescribeCollection(ctx, milvusclient.NewDescribeCollectionOption(c.collection))
	require.NoError(t, err)
	c.id = desc.ID
	t.Logf("collection %s id %d", c.collection, c.id)
	return c
}

func (c *cluster) collectionRouting(t *testing.T) (uint32, map[string][]uint32) {
	t.Helper()
	prefix := path.Join(c.root, rckv.CollectionInfoMetaPrefix) + "/"
	suffix := "/" + strconv.FormatInt(c.id, 10)
	resp, err := c.etcd.Get(t.Context(), prefix, clientv3.WithPrefix())
	require.NoError(t, err)
	for _, kv := range resp.Kvs {
		if !strings.HasSuffix(string(kv.Key), suffix) {
			continue
		}
		var coll etcdpb.CollectionInfo
		require.NoError(t, proto.Unmarshal(kv.Value, &coll))
		if coll.GetID() != c.id {
			continue
		}
		residues := make(map[string][]uint32, len(coll.GetVirtualChannelNames()))
		for i, vc := range coll.GetVirtualChannelNames() {
			if i < len(coll.GetShardInfos()) {
				residues[vc] = slices.Clone(coll.ShardInfos[i].GetResidues())
			}
		}
		modulus := coll.GetShardModulus()
		if modulus == 0 {
			modulus = uint32(coll.GetShardsNum())
		}
		return modulus, residues
	}
	t.Fatalf("collection %d routing metadata not found under %s", c.id, prefix)
	return 0, nil
}

func indexParams() object {
	return object{"fieldName": "vector", "indexName": "vec", "indexType": "FLAT", "metricType": "L2"}
}

func (c *cluster) do(ctx context.Context, op string, p object, key string) (json.RawMessage, error) {
	p["collectionName"] = c.collection
	buf, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.uri+"/v2/vectordb/"+op, bytes.NewReader(buf)) //nolint:gosec // test helper targets configured Milvus endpoint
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	// Keep generated Int64 primary keys exact through the JSON boundary.
	req.Header.Set("Accept-Type-Allow-Int64", "true")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := c.http.Do(req) //nolint:gosec // test helper targets configured Milvus endpoint
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var result struct {
		Code    int
		Message string
		Data    json.RawMessage
	}
	if err = json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("%s (http %s): %w", op, resp.Status, err)
	}
	if resp.StatusCode != http.StatusOK || result.Code != 0 {
		return nil, fmt.Errorf("%s (http %d, Milvus %d): %s", op, resp.StatusCode, result.Code, result.Message)
	}
	return result.Data, nil
}

func row(pk, version int, auto bool) object {
	r := object{"version": version, "tags": []int{}, "vector": []float32{float32(pk % 29), 1, 0, 0}}
	if !auto {
		r["document"] = "routing shards with concurrent mutations"
		r["id"] = pk
	}
	return r
}

func (c *cluster) write(t *testing.T, start, end int, auto bool) {
	t.Helper()
	for first := start; first < end; first += 128 {
		batch := make([]object, 0, min(end-first, 128))
		for i := first; i < min(end, first+128); i++ {
			batch = append(batch, row(i, 0, auto))
		}
		_, err := c.do(t.Context(), "entities/insert", object{"data": batch}, "")
		require.NoError(t, err)
	}
}

func (c *cluster) flush(t *testing.T) {
	t.Helper()
	_, err := c.do(t.Context(), "collections/flush", object{}, "")
	require.NoError(t, err)
}

func (c *cluster) query(ctx context.Context, expr string, fields ...string) ([]object, error) {
	raw, err := c.do(ctx, "entities/query", object{"filter": expr, "outputFields": fields, "consistencyLevel": "Strong"}, "")
	if err != nil {
		return nil, err
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var rows []object
	err = d.Decode(&rows)
	return rows, err
}

func (c *cluster) search(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	raw, err := c.do(ctx, "entities/search", object{"data": [][]float32{{0, 1, 0, 0}}, "annsField": "vector", "limit": 1, "consistencyLevel": "Strong"}, "")
	require.NoError(t, err)
	var hits []object
	require.NoError(t, json.Unmarshal(raw, &hits))
	require.Len(t, hits, 1)
}

func (c *cluster) tasks(ctx context.Context) ([]*datapb.ShardSplitTaskInfo, error) {
	prefix := path.Join(c.root, metautil.ShardSplitTaskPrefix, strconv.FormatInt(c.id, 10)) + "/"
	response, err := c.etcd.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	var tasks []*datapb.ShardSplitTaskInfo
	for _, kv := range response.Kvs {
		if strings.Contains(strings.TrimPrefix(string(kv.Key), prefix), "/") {
			continue
		}
		var task datapb.ShardSplitTaskInfo
		if err := proto.Unmarshal(kv.Value, &task); err != nil {
			return nil, err
		}
		if task.CollectionId != c.id {
			return nil, fmt.Errorf("unexpected collection %d in %s", task.CollectionId, kv.Key)
		}
		tasks = append(tasks, &task)
	}
	slices.SortFunc(tasks, func(a, b *datapb.ShardSplitTaskInfo) int {
		return cmp.Compare(a.TaskId, b.TaskId)
	})
	return tasks, nil
}

func (c *cluster) await(t *testing.T, want int, workerErr <-chan error) []*datapb.ShardSplitTaskInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	previous := ""
	for {
		all, err := c.tasks(ctx)
		require.NoError(t, err)
		var complete []*datapb.ShardSplitTaskInfo
		state := ""
		for _, task := range all {
			state += fmt.Sprintf("%d=%s ", task.TaskId, task.State)
			if task.State == datapb.ShardSplitTaskState_ShardSplitDone {
				require.NotZero(t, task.SwitchTimeTick)
				require.Len(t, task.TargetVchannels, 2)
				complete = append(complete, task)
			}
		}
		if state != previous {
			t.Logf("collection %s tasks %s", c.collection, state)
			previous = state
		}
		if len(complete) >= want {
			return complete
		}
		select {
		case err := <-workerErr:
			t.Fatalf("concurrent writer/Strong reader: %v", err)
		case <-ctx.Done():
			t.Fatalf("timed out awaiting %d completed splits in %s; last states %q", want, c.collection, state)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (c *cluster) exercise(ctx context.Context, worker int, stop <-chan struct{}, cycles *atomic.Int64) error {
	pk, transient := 2*worker, -worker-1
	upsertExpr, deleteExpr := fmt.Sprintf("id == %d", pk), fmt.Sprintf("id == %d", transient)
	// Acknowledged writes are checked by new Strong reads throughout the split.
	// Distinct IDs prevent a concurrent upsert from obscuring a missed delete.
	for version := 1; ctx.Err() == nil; version++ {
		if _, err := c.do(ctx, "entities/upsert", object{"data": []object{row(pk, version, false)}}, ""); err != nil {
			return err
		}
		r, err := c.query(ctx, upsertExpr, "id", "version")
		if err != nil {
			return err
		}
		if len(r) != 1 || fmt.Sprint(r[0]["version"]) != strconv.Itoa(version) {
			return fmt.Errorf("Strong read after upsert %d returned %v", version, r)
		}
		// Use a separate key for the insert/delete pair while old owners drain.
		if _, err := c.do(ctx, "entities/insert", object{"data": []object{row(transient, version, false)}}, ""); err != nil {
			return err
		}
		if _, err := c.do(ctx, "entities/delete", object{"filter": deleteExpr}, ""); err != nil {
			return err
		}
		r, err = c.query(ctx, deleteExpr, "id")
		if err != nil {
			return err
		}
		if len(r) != 0 {
			return fmt.Errorf("Strong read resurrected deleted key: %v", r)
		}
		raw, err := c.do(ctx, "entities/search", object{"data": []string{"routing"}, "annsField": "bm25", "limit": 1, "consistencyLevel": "Strong"}, "")
		if err != nil {
			return err
		}
		var hits []object
		if err = json.Unmarshal(raw, &hits); err != nil {
			return err
		}
		if len(hits) != 1 {
			return fmt.Errorf("expected one Strong BM25 hit, received %v", hits)
		}
		cycles.Add(1)
		select {
		case <-stop:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return ctx.Err()
}

func TestRepeatedLiveSplitWithWrites(t *testing.T) {
	c := connect(t, false, true)
	n := c.threshold + c.threshold/2
	c.write(t, 0, n, false)
	c.flush(t)
	ctx, cancel := context.WithCancel(t.Context())
	var cycles atomic.Int64
	const workers = 4
	done := make(chan error, workers)
	stop := make(chan struct{})
	var work sync.WaitGroup
	for i := range workers {
		work.Go(func() {
			if err := c.exercise(ctx, i, stop, &cycles); err != nil && !errors.Is(err, context.Canceled) {
				done <- err
			}
		})
	}
	defer func() {
		cancel()
		work.Wait()
		close(done)
		for err := range done {
			t.Errorf("concurrent writer/Strong reader: %v", err)
		}
	}()
	// Submit one logical relative update after the switch cutover. Verify the
	// server's own handoff applies the operand exactly once.
	var switched *datapb.ShardSplitTaskInfo
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		tasks, err := c.tasks(ctx)
		if assert.NoError(check, err) && assert.Len(check, tasks, 1) {
			task := tasks[0]
			if assert.NotZero(check, task.SwitchTimeTick) &&
				assert.Contains(check, []datapb.ShardSplitTaskState{datapb.ShardSplitTaskState_ShardSplitDraining, datapb.ShardSplitTaskState_ShardSplitRetiringSource, datapb.ShardSplitTaskState_ShardSplitDone}, task.State) {
				switched = task
			}
		}
	}, 4*time.Minute, 50*time.Millisecond)
	t.Logf("submitting one ARRAY_APPEND during %s with switch tick %d", switched.State, switched.SwitchTimeTick)
	_, err := c.do(ctx, "entities/upsert", object{"data": []object{{"id": 1, "tags": []int{7}}}, "partialUpdate": true, "fieldOps": []object{{"fieldName": "tags", "op": "ARRAY_APPEND"}}}, "")
	require.NoError(t, err)
	first := c.await(t, 1, done)[0]
	firstCycles := cycles.Load()
	require.Positive(t, firstCycles, "no concurrent DML/query round trip before first split completed")
	c.search(t)
	r, err := c.query(t.Context(), "id == 1", "tags")
	require.NoError(t, err)
	require.Len(t, r, 1)
	require.Equal(t, "[7]", fmt.Sprint(r[0]["tags"]))
	total := c.threshold * 3
	c.write(t, n, total, false)
	c.flush(t)
	tasks := c.await(t, 3, done)
	require.ElementsMatch(t, first.TargetVchannels, []string{tasks[1].SourceVchannel, tasks[2].SourceVchannel})
	require.Greater(t, cycles.Load(), firstCycles, "no concurrent DML/query round trip while the children split")
	close(stop)
	work.Wait()
	c.search(t)
	deleted, err := c.query(t.Context(), "id < 0", "id")
	require.NoError(t, err)
	require.Empty(t, deleted, "an acknowledged delete resurfaced after source retirement")
	r, err = c.query(t.Context(), "id >= 0", "count(*)")
	require.NoError(t, err)
	require.Len(t, r, 1)
	require.Equal(t, strconv.Itoa(total), fmt.Sprint(r[0]["count(*)"]))
	for start := 0; start < total; start += 128 {
		end := min(start+128, total)
		result, err := c.sdk.Query(t.Context(), milvusclient.NewQueryOption(c.collection).
			WithConsistencyLevel(entity.ClStrong).
			WithFilter(fmt.Sprintf("id >= %d and id < %d", start, end)).
			WithOutputFields("id").WithLimit(128))
		require.NoError(t, err)
		keys := result.GetColumn("id")
		require.NotNil(t, keys)
		actual := make([]int64, keys.Len())
		for i := range actual {
			actual[i], err = keys.GetAsInt64(i)
			require.NoError(t, err)
		}
		slices.Sort(actual)
		require.Len(t, actual, end-start)
		for i, id := range actual {
			require.EqualValues(t, start+i, id)
		}
	}
}

func (c *cluster) autoIDs(t *testing.T, n int) []json.Number {
	t.Helper()
	rows := make([]object, n)
	for i := range rows {
		rows[i] = row(i, -1, true)
	}
	raw, err := c.do(t.Context(), "entities/insert", object{"data": rows}, "")
	require.NoError(t, err)
	var data struct {
		InsertIDs []json.Number `json:"insertIds"`
	}
	require.NoError(t, json.Unmarshal(raw, &data))
	require.Len(t, data.InsertIDs, n)
	return data.InsertIDs
}

func TestUnloadedLiveSplitPreservesPreAndPostSplitAutoIDs(t *testing.T) {
	c := connect(t, true, false)
	loadState := func() {
		raw, err := c.do(t.Context(), "collections/get_load_state", object{}, "")
		require.NoError(t, err)
		require.Contains(t, string(raw), "NotLoad")
	}
	loadState()

	single, batch := c.autoIDs(t, 1), c.autoIDs(t, 13)
	n := c.threshold + c.threshold/2
	c.write(t, 0, n, true)
	c.flush(t)
	_ = c.await(t, 1, nil)[0]
	loadState()
	modulus, _ := c.collectionRouting(t)
	require.Equal(t, uint32(2), modulus)
	fresh := c.autoIDs(t, 17)
	c.flush(t)
	_, err := c.do(t.Context(), "indexes/create", object{"indexParams": []object{indexParams()}}, "")
	require.NoError(t, err)
	_, err = c.do(t.Context(), "collections/load", object{}, "")
	require.NoError(t, err)
	rows, err := c.query(t.Context(), "version == -1", "id")
	require.NoError(t, err)
	var actual []string
	for _, r := range rows {
		actual = append(actual, fmt.Sprint(r["id"]))
	}
	var expected []string
	for _, id := range slices.Concat(single, batch, fresh) {
		expected = append(expected, id.String())
	}
	require.ElementsMatch(t, expected, actual)
	raw, err := c.do(t.Context(), "collections/get_stats", object{}, "")
	require.NoError(t, err)
	var stats struct {
		RowCount json.Number `json:"rowCount"`
	}
	require.NoError(t, json.Unmarshal(raw, &stats))
	require.Equal(t, strconv.Itoa(n+len(expected)), stats.RowCount.String())
	_, err = c.do(t.Context(), "entities/delete", object{"filter": "id == " + fresh[1].String()}, "")
	require.NoError(t, err)
	rows, err = c.query(t.Context(), "id == "+fresh[1].String(), "id")
	require.NoError(t, err)
	require.Empty(t, rows)
	c.search(t)
}

// No target receives native DML between publication and the first read.
// The first target mutation must resolve an adopted row for ARRAY_APPEND.
func TestFirstStrongReadAndPartialUpdateOnIdleSplitTarget(t *testing.T) {
	c := connect(t, false, true)
	n := c.threshold + c.threshold/2
	c.write(t, 0, n, false)
	c.flush(t)
	task := c.await(t, 1, nil)[0]
	target := task.TargetVchannels[0]
	modulus, residuesByShard := c.collectionRouting(t)
	residues := residuesByShard[target]
	pk := -1
	for i := 0; i < n; i++ {
		hash, err := typeutil.Hash32Int64(int64(i))
		require.NoError(t, err)
		if slices.Contains(residues, hash%modulus) {
			pk = i
			break
		}
	}
	require.GreaterOrEqual(t, pk, 0)
	expr := fmt.Sprintf("id == %d", pk)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	rows, err := c.query(ctx, expr, "id", "tags")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Empty(t, rows[0]["tags"])
	c.search(t)
	_, err = c.do(t.Context(), "entities/upsert", object{"data": []object{{"id": pk, "tags": []int{11}}}, "partialUpdate": true, "fieldOps": []object{{"fieldName": "tags", "op": "ARRAY_APPEND"}}}, "")
	require.NoError(t, err)
	rows, err = c.query(t.Context(), expr, "tags")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "[11]", fmt.Sprint(rows[0]["tags"]))
}

func TestSplitDoublesModulusWithoutMovingUnsplitSibling(t *testing.T) {
	c := connectWithShards(t, true, false, 2)
	_, err := c.do(t.Context(), "collections/alter_properties", object{"properties": object{"allow_insert_auto_id": true}}, "")
	require.NoError(t, err)

	var oddPK int
	for candidate := 1_000_001; ; candidate++ {
		h, err := typeutil.Hash32Int64(int64(candidate))
		require.NoError(t, err)
		if h%2 == 1 {
			oddPK = candidate
			break
		}
	}
	r := row(oddPK, -1, true)
	r["id"] = oddPK
	_, err = c.do(t.Context(), "entities/insert", object{"data": []object{r}}, "")
	require.NoError(t, err)

	n := c.threshold + c.threshold/2
	var batch []object
	for candidate, written := 1, 0; written < n; candidate++ {
		hash, err := typeutil.Hash32Int64(int64(candidate))
		require.NoError(t, err)
		if hash%2 != 0 {
			continue
		}
		r := row(candidate, 0, true)
		r["id"] = candidate
		batch = append(batch, r)
		written++
		if len(batch) == 128 || written == n {
			_, err = c.do(t.Context(), "entities/insert", object{"data": batch}, "")
			require.NoError(t, err)
			batch = nil
		}
	}
	c.flush(t)
	require.Eventually(t, func() bool {
		all, err := c.tasks(t.Context())
		require.NoError(t, err)
		return len(all) == 1 && all[0].State >= datapb.ShardSplitTaskState_ShardSplitCompacting
	}, 2*time.Minute, 25*time.Millisecond)
	during := c.autoIDs(t, 19)

	_ = c.await(t, 1, nil)[0]
	modulus, _ := c.collectionRouting(t)
	require.Equal(t, uint32(4), modulus)

	after := c.autoIDs(t, 19)
	c.flush(t)
	_, err = c.do(t.Context(), "indexes/create", object{"indexParams": []object{indexParams()}}, "")
	require.NoError(t, err)
	_, err = c.do(t.Context(), "collections/load", object{}, "")
	require.NoError(t, err)
	keys := append(slices.Concat(during, after), json.Number(strconv.Itoa(oddPK)))
	rows, err := c.query(t.Context(), "version == -1", "id")
	require.NoError(t, err)
	got := make([]json.Number, 0, len(rows))
	for _, row := range rows {
		got = append(got, row["id"].(json.Number))
	}
	require.ElementsMatch(t, keys, got)
	raw, err := c.do(t.Context(), "collections/get_stats", object{}, "")
	require.NoError(t, err)
	var stats struct {
		RowCount json.Number `json:"rowCount"`
	}
	require.NoError(t, json.Unmarshal(raw, &stats))
	require.Equal(t, strconv.Itoa(n+len(keys)), stats.RowCount.String())
}
