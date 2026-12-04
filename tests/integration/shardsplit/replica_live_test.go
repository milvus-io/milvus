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
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The two clusters must already be paired. Setting MILVUS_SPLIT_SWITCHOVER=1
// also switches the entire dedicated pair, retries on its new primary, and
// restores its initial direction. The default only observes the replica.
func TestReplicatedLiveSplit(t *testing.T) {
	uri := os.Getenv("MILVUS_SPLIT_REPLICA_URI")
	if uri == "" {
		t.Skip("set MILVUS_SPLIT_REPLICA_URI to exercise a dedicated CDC pair")
	}
	primary := connect(t, true, false)
	replica := *primary
	replica.token = os.Getenv("MILVUS_SPLIT_REPLICA_TOKEN")
	replica.uri, replica.root = uri, os.Getenv("MILVUS_SPLIT_REPLICA_META_ROOT")
	require.NotEmpty(t, replica.root)
	endpoint := os.Getenv("MILVUS_SPLIT_REPLICA_ETCD")
	require.NotEmpty(t, endpoint)
	var err error
	replica.etcd, err = clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { replica.etcd.Close() })
	before := primary.keyedAutoIDs(t, "_across_clusters", 17)
	total := primary.threshold + primary.threshold/2 + len(before)
	primary.write(t, 0, total-len(before), true)
	primary.flush(t)

	local := primary.await(t, 1, nil)[0]
	peer := replica.await(t, 1, nil)[0]
	require.Equal(t, local.TaskId, peer.TaskId)
	require.Equal(t, local.NewShardModulus, peer.NewShardModulus)
	require.Equal(t, local.ReplicateTopologyVersion, peer.ReplicateTopologyVersion)
	for i, tgt := range local.TargetVchannels {
		require.Equal(t, local.TargetResidues[tgt].Values, peer.TargetResidues[peer.TargetVchannels[i]].Values)
	}

	_, err = primary.do(t.Context(), "indexes/create", object{"indexParams": []object{indexParams()}}, "")
	require.NoError(t, err)
	_, err = primary.do(t.Context(), "collections/load", object{}, "")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		rows, err := replica.query(t.Context(), "version == -1", "id")
		return err == nil && len(rows) == len(before)
	}, 2*time.Minute, time.Second)
	rows, err := replica.query(t.Context(), "version == -1", "id")
	require.NoError(t, err)
	ids := make([]json.Number, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r["id"].(json.Number))
	}
	require.ElementsMatch(t, before, ids)
	if os.Getenv("MILVUS_SPLIT_SWITCHOVER") != "1" {
		return
	}

	initial, err := primary.etcd.Get(t.Context(), path.Join(primary.root, streamingcoord.ReplicateConfigurationKey))
	require.NoError(t, err)
	require.Len(t, initial.Kvs, 1)
	var m streamingpb.ReplicateConfigurationMeta
	require.NoError(t, proto.Unmarshal(initial.Kvs[0].Value, &m))
	original := m.GetReplicateConfiguration()
	require.Len(t, original.GetClusters(), 2)
	require.Len(t, original.GetCrossClusterTopology(), 1)
	reversed := proto.Clone(original).(*commonpb.ReplicateConfiguration)
	edge := reversed.CrossClusterTopology[0]
	edge.SourceClusterId, edge.TargetClusterId = edge.TargetClusterId, edge.SourceClusterId
	// Restore before connect's collection cleanup executes, including if one
	// of the two configuration acknowledgments fails.
	t.Cleanup(func() { require.NoError(t, updateTopology(context.Background(), original, primary, &replica)) })
	require.NoError(t, updateTopology(t.Context(), reversed, primary, &replica))
	require.Equal(t, before, replica.keyedAutoIDs(t, "_across_clusters", len(before)))
	replica.flush(t)
	raw, err := replica.do(t.Context(), "collections/get_stats", object{}, "")
	require.NoError(t, err)
	var stats struct {
		RowCount json.Number `json:"rowCount"`
	}
	require.NoError(t, json.Unmarshal(raw, &stats))
	require.EqualValues(t, fmt.Sprint(total), stats.RowCount.String())
}

func updateTopology(ctx context.Context, config *commonpb.ReplicateConfiguration, clusters ...*cluster) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	var group errgroup.Group
	for _, c := range clusters {
		group.Go(func() error {
			sdk, err := milvusclient.New(ctx, &milvusclient.ClientConfig{Address: c.uri, APIKey: c.token})
			if err != nil {
				return err
			}
			defer sdk.Close(context.Background())
			return sdk.UpdateReplicateConfiguration(ctx, &milvuspb.UpdateReplicateConfigurationRequest{ReplicateConfiguration: config})

		})
	}
	return group.Wait()
}

// This Linux fault fixture requires the PID of the dedicated primary CDC worker.
// Resume it before collection cleanup even on test failure.
func TestLivePreparedMixedTransactionSurvivesAbort(t *testing.T) {
	pidText := os.Getenv("MILVUS_SPLIT_CDC_WORKER_PID")
	if pidText == "" {
		t.Skip("set MILVUS_SPLIT_CDC_WORKER_PID to pause a dedicated primary CDC worker")
	}
	pid, err := strconv.Atoi(pidText)
	require.NoError(t, err)
	require.Positive(t, pid)
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	require.NoError(t, err)
	args := strings.Split(string(raw), "\x00")
	run := slices.Index(args, "run")
	require.GreaterOrEqual(t, run, 0)
	require.Greater(t, len(args), run+1)
	require.Equal(t, "cdc", args[run+1], "the fault injection must target the dedicated CDC worker")

	c := connect(t, false, true)
	require.NoError(t, syscall.Kill(pid, syscall.SIGSTOP))
	t.Cleanup(func() { require.NoError(t, syscall.Kill(pid, syscall.SIGCONT)) })
	n := c.threshold + c.threshold/2
	c.write(t, 0, n, false)
	c.flush(t)
	var prepared *datapb.ShardSplitTaskInfo
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		tasks, err := c.tasks(t.Context())
		if assert.NoError(check, err) && assert.Len(check, tasks, 1) &&
			assert.Equal(check, datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting, tasks[0].State) {
			prepared = tasks[0]
		}
	}, 2*time.Minute, 100*time.Millisecond)
	keys := make(map[string]int)
	for pk := 0; len(keys) < len(prepared.TargetVchannels); pk++ {
		require.Less(t, pk, n)
		h, err := typeutil.Hash32Int64(int64(pk))
		require.NoError(t, err)
		for _, target := range prepared.TargetVchannels {
			if slices.Contains(prepared.TargetResidues[target].Values, h%prepared.NewShardModulus) {
				keys[target] = pk
			}
		}
	}
	var updates []object
	for _, target := range prepared.TargetVchannels {
		updates = append(updates, object{"id": keys[target], "tags": []int{42}})
	}
	_, err = c.do(t.Context(), "entities/upsert", object{"data": updates, "partialUpdate": true, "fieldOps": []object{{"fieldName": "tags", "op": "ARRAY_APPEND"}}}, "")
	require.NoError(t, err)
	batch := make([]object, 17)
	for i := range batch {
		batch[i] = row(n+i, -99, false)
	}
	insert := func() []int64 {
		raw, err := c.do(t.Context(), "entities/insert", object{"data": batch}, c.collection+"_prepared_mixed")
		require.NoError(t, err)
		var result struct {
			IDs []int64 `json:"insertIds"`
		}
		require.NoError(t, json.Unmarshal(raw, &result))
		require.Len(t, result.IDs, len(batch))
		return result.IDs
	}
	before := insert()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		tasks, err := c.tasks(t.Context())
		if assert.NoError(check, err) && assert.NotEmpty(check, tasks) {
			assert.Equal(check, prepared.TaskId, tasks[0].TaskId)
			assert.Zero(check, tasks[0].FenceTimeTick)
			assert.Equal(check, datapb.ShardSplitTaskState_ShardSplitAborted, tasks[0].State)
		}
	}, 5*time.Minute, 100*time.Millisecond)
	require.Equal(t, before, insert())
	c.flush(t)
	desc, err := c.sdk.DescribeCollection(t.Context(), milvusclient.NewDescribeCollectionOption(c.collection))
	require.NoError(t, err)
	require.EqualValues(t, 1, desc.ShardNum)
	for _, pk := range keys {
		rows, err := c.query(t.Context(), fmt.Sprintf("id == %d", pk), "tags")
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "[42]", fmt.Sprint(rows[0]["tags"]))
	}
	rows, err := c.query(t.Context(), "version == -99", "count(*)")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, strconv.Itoa(len(batch)), fmt.Sprint(rows[0]["count(*)"]))
	t.Logf("aborted task %d before fence, checked ARRAY_APPEND on both residues and retained %d keyed Inserts", prepared.TaskId, len(batch))
}
