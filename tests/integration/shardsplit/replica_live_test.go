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
	"strings"
	"testing"
	"time"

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
)

// The two clusters must already be paired. Setting MILVUS_SPLIT_SWITCHOVER=1
// holds Prewarming via an uncommitted import, switches roles mid-split,
// commits/completes the split on the promoted primary, verifies post-switchover
// writes replicate back to the demoted primary, and restores the initial topology.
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
	replica.etcd, err = clientv3.New(clientv3.Config{Endpoints: strings.Split(endpoint, ","), DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = replica.etcd.Close() })

	// Load the collection before triggering the split so online QueryView prewarm
	// and cutover run on both primary and replica.
	_, err = primary.do(t.Context(), "indexes/create", object{"indexParams": []object{indexParams()}}, "")
	require.NoError(t, err)
	_, err = primary.do(t.Context(), "collections/load", object{}, "")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		raw, loadErr := replica.do(t.Context(), "collections/get_load_state", object{}, "")
		return loadErr == nil && strings.Contains(string(raw), "LoadStateLoaded")
	}, 2*time.Minute, 500*time.Millisecond)

	switchOver := os.Getenv("MILVUS_SPLIT_SWITCHOVER") == "1"
	var (
		original *commonpb.ReplicateConfiguration
		reversed *commonpb.ReplicateConfiguration
		holdJob  struct {
			ID string `json:"jobId"`
		}
	)
	if switchOver {
		initial, getErr := primary.etcd.Get(t.Context(), path.Join(primary.root, streamingcoord.ReplicateConfigurationKey))
		require.NoError(t, getErr)
		require.Len(t, initial.Kvs, 1)
		var m streamingpb.ReplicateConfigurationMeta
		require.NoError(t, proto.Unmarshal(initial.Kvs[0].Value, &m))
		original = m.GetReplicateConfiguration()
		require.Len(t, original.GetClusters(), 2)
		require.Len(t, original.GetCrossClusterTopology(), 1)
		reversed = proto.Clone(original).(*commonpb.ReplicateConfiguration)
		edge := reversed.CrossClusterTopology[0]
		edge.SourceClusterId, edge.TargetClusterId = edge.TargetClusterId, edge.SourceClusterId
		// Restore before connect's collection cleanup executes, including if one
		// of the two configuration acknowledgments fails.
		t.Cleanup(func() { require.NoError(t, updateTopology(context.Background(), original, primary, &replica)) })

		// Hold Prewarming before cutover using an uncommitted 0-row import.
		holdKey := uploadSplitImportNamed(t, primary, "hold.json", []object{})
		holdRaw, importErr := primary.do(t.Context(), "jobs/import/create", object{
			"files":   [][]string{{holdKey}},
			"options": object{"auto_commit": "false"},
		}, "")
		require.NoError(t, importErr)
		require.NoError(t, json.Unmarshal(holdRaw, &holdJob))
		require.NotEmpty(t, holdJob.ID)
	}

	before := primary.autoIDs(t, 17)
	total := primary.threshold + primary.threshold/2 + len(before)
	primary.write(t, 0, total-len(before), true)
	primary.flush(t)

	if !switchOver {
		local := primary.await(t, 1, nil)[0]
		peer := replica.await(t, 1, nil)[0]
		require.Equal(t, local.TaskId, peer.TaskId)
		localModulus, localResidues := primary.collectionRouting(t)
		peerModulus, peerResidues := replica.collectionRouting(t)
		require.Equal(t, localModulus, peerModulus)
		for i, tgt := range local.TargetVchannels {
			require.Equal(t, localResidues[tgt], peerResidues[peer.TargetVchannels[i]])
		}
		require.Eventually(t, func() bool {
			rows, qErr := replica.query(t.Context(), "version == -1", "id")
			return qErr == nil && len(rows) == len(before)
		}, 2*time.Minute, time.Second)
		rows, err := replica.query(t.Context(), "version == -1", "id")
		require.NoError(t, err)
		ids := make([]json.Number, 0, len(rows))
		for _, r := range rows {
			ids = append(ids, r["id"].(json.Number))
		}
		require.ElementsMatch(t, before, ids)
		return
	}

	held := waitForPrewarmingSplit(t, primary)
	require.Zero(t, held.GetSwitchTimeTick())
	require.Eventually(t, func() bool {
		tasks, tErr := replica.tasks(t.Context())
		if tErr != nil || len(tasks) != 1 || tasks[0].GetTaskId() != held.GetTaskId() || tasks[0].GetSwitchTimeTick() != 0 {
			return false
		}
		if tasks[0].GetState() != datapb.ShardSplitTaskState_ShardSplitCompacting &&
			tasks[0].GetState() != datapb.ShardSplitTaskState_ShardSplitPrewarming {
			return false
		}
		raw, descErr := replica.do(t.Context(), "jobs/import/describe", object{"jobId": holdJob.ID}, "")
		if descErr != nil {
			return false
		}
		var progress struct {
			State string `json:"state"`
		}
		return json.Unmarshal(raw, &progress) == nil && progress.State == "Uncommitted"
	}, 2*time.Minute, 100*time.Millisecond)

	// Switch roles mid-split while Prewarming is held, then commit the hold
	// import and drive split completion on the promoted primary (replica).
	require.NoError(t, updateTopology(t.Context(), reversed, primary, &replica))
	_, err = replica.do(t.Context(), "jobs/import/commit", object{"jobId": holdJob.ID}, "")
	require.NoError(t, err)

	peer := replica.await(t, 1, nil)[0]
	local := primary.await(t, 1, nil)[0]
	require.Equal(t, held.TaskId, peer.TaskId)
	require.Equal(t, local.TaskId, peer.TaskId)
	localModulus, localResidues := primary.collectionRouting(t)
	peerModulus, peerResidues := replica.collectionRouting(t)
	require.Equal(t, localModulus, peerModulus)
	for i, tgt := range local.TargetVchannels {
		require.Equal(t, localResidues[tgt], peerResidues[peer.TargetVchannels[i]])
	}

	afterSwitch := replica.autoIDs(t, 5)
	replica.flush(t)
	wantIDs := slices.Concat(before, afterSwitch)
	for _, clusterView := range []*cluster{&replica, primary} {
		require.Eventually(t, func() bool {
			rows, qErr := clusterView.query(t.Context(), "version == -1", "id")
			return qErr == nil && len(rows) == len(wantIDs)
		}, 2*time.Minute, 500*time.Millisecond)
		rows, qErr := clusterView.query(t.Context(), "version == -1", "id")
		require.NoError(t, qErr)
		ids := make([]json.Number, 0, len(rows))
		for _, r := range rows {
			ids = append(ids, r["id"].(json.Number))
		}
		require.ElementsMatch(t, wantIDs, ids)
	}
	raw, err := replica.do(t.Context(), "collections/get_stats", object{}, "")
	require.NoError(t, err)
	var stats struct {
		RowCount json.Number `json:"rowCount"`
	}
	require.NoError(t, json.Unmarshal(raw, &stats))
	require.EqualValues(t, fmt.Sprint(total+len(afterSwitch)), stats.RowCount.String())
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
