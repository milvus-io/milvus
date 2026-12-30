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

package replication

import (
	"context"
	"os"
	"os/exec"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	datacatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	rootcatalog "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster"
)

type snapshotReplica struct {
	*cluster.MiniClusterV3
	config  *commonpb.MilvusCluster
	catalog *datacatalog.Catalog
}

func newSnapshotReplica(t *testing.T, ctx context.Context) *snapshotReplica {
	t.Helper()
	// The second DataNode falls back to :0 while the first owns its default
	// port. Keep the three fixed listeners out of the runner's ephemeral
	// range so DataNode cannot claim a probed port before they bind.
	var ports []string
	for p := 19530; p < 19630 && len(ports) < 3; p++ {
		if funcutil.CheckPortAvailable(p) {
			ports = append(ports, strconv.Itoa(p))
		}
	}
	require.Len(t, ports, 3)
	port := ports[0]
	c := cluster.NewMiniClusterV3(ctx, cluster.WithMetricsPorts(), cluster.WithQueryAndStreamingOnProxy(), cluster.WithExtraEnv(map[string]string{
		"PROXY_PORT": port, "PROXY_INTERNALPORT": ports[1],
		"ROOTCOORD_PORT":        ports[2],
		"DATACOORD_GC_INTERVAL": "2", "COMMON_SESSION_TTL": "10",
		"DATACOORD_SNAPSHOT_BATCHCREATEENABLED":                             "true",
		"STREAMING_WALBALANCER_BALANCEPOLICY_MINREBALANCEINTERVALTHRESHOLD": "1ms",
	}))
	t.Cleanup(c.Stop)
	root := c.RootPath()
	// #nosec G204 -- the only variable argument is the test cluster's generated UUID.
	cmd := exec.CommandContext(ctx, "./bin/milvus", "run", "cdc", "-alias", root)
	cmd.Dir = os.Getenv(cluster.MilvusWorkDirEnvKey)
	cmd.Env = append(os.Environ(), "ETCD_ROOTPATH="+root, "ETCD_ENDPOINTS="+strings.Join(c.EtcdCli.Endpoints(), ","),
		"MSGCHANNEL_CHANNAMEPREFIX_CLUSTER="+root, "MINIO_ROOTPATH="+root, "MQ_TYPE=pulsar",
		"METRICS_PORT="+strconv.Itoa(funcutil.GetAvailablePort()))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
	})
	t.Logf("snapshot CDC cluster %s port %s", root, port)
	return &snapshotReplica{
		MiniClusterV3: c,
		config: &commonpb.MilvusCluster{
			ClusterId:       root,
			Pchannels:       replicationPChannels(root),
			ConnectionParam: &commonpb.ConnectionParam{Uri: "http://127.0.0.1:" + port},
		},
		catalog: datacatalog.NewCatalog(etcdkv.NewEtcdKV(c.EtcdCli, path.Join(root, "meta")), ""),
	}
}

func configureSnapshotReplication(t *testing.T, ctx context.Context, source, target *snapshotReplica) {
	t.Helper()
	config := &commonpb.ReplicateConfiguration{
		Clusters:             []*commonpb.MilvusCluster{source.config, target.config},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: source.RootPath(), TargetClusterId: target.RootPath()}},
	}
	var g errgroup.Group
	for _, c := range []*snapshotReplica{source, target} {
		g.Go(func() error {
			resp, err := c.MilvusClient.UpdateReplicateConfiguration(ctx, &milvuspb.UpdateReplicateConfigurationRequest{
				ReplicateConfiguration: proto.Clone(config).(*commonpb.ReplicateConfiguration),
			})
			return merr.CheckRPCCall(resp, err)
		})
	}
	require.NoError(t, g.Wait())
}

func (r *snapshotReplica) waitForGeneration(t *testing.T, ctx context.Context, id int64, state datapb.SnapshotState) *datapb.SnapshotInfo {
	t.Helper()
	var result *datapb.SnapshotInfo
	require.Eventually(t, func() bool {
		rows, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, r.catalog, metastore.SnapshotType, nil)
		if err != nil {
			return false
		}
		for _, row := range rows {
			if id == 0 && row.GetState() != state || id != 0 && row.GetId() != id {
				continue
			}
			result = row
			return row.GetState() == state
		}
		return state == datapb.SnapshotState_SnapshotStateUnknown
	}, time.Minute, 100*time.Millisecond, "cluster %s snapshot %d state %s", r.RootPath(), id, state)
	return result
}

// Crash only the test's replica coordinator once a shard checkpoint has
// actually reached etcd. Recovery must reattach it before the first GC pass.
func (r *snapshotReplica) restartAtSnapshotBarrier(t *testing.T, ctx context.Context, create func() error) {
	t.Helper()
	watchCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	prefix := path.Join(r.RootPath(), "meta", streamingcatalog.BroadcastTaskPrefix) + "/"
	watch := r.EtcdCli.Watch(watchCtx, prefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	require.True(t, (<-watch).Created)
	var request errgroup.Group
	request.Go(create)
	for response := range watch {
		require.NoError(t, response.Err())
		for _, event := range response.Events {
			task := &streamingpb.BroadcastTask{}
			require.NoError(t, proto.Unmarshal(event.Kv.Value, task))
			if task.GetState() != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED {
				continue
			}
			msg := message.NewBroadcastMutableMessageBeforeAppend(task.Message.Payload, task.Message.Properties)
			if msg.MessageType() != message.MessageTypeCreateSnapshot {
				continue
			}
			require.True(t, message.IsAckBarrier(msg))
			for _, checkpoint := range task.GetAckedCheckpoints() {
				if checkpoint.GetAckDataVersion() == nil {
					continue
				}
				_ = r.DefaultMixCoord().Kill()
				require.False(t, r.DefaultMixCoord().IsWorking())
				persisted, err := r.EtcdCli.Get(ctx, string(event.Kv.Key))
				require.NoError(t, err)
				require.Len(t, persisted.Kvs, 1)
				require.NoError(t, proto.Unmarshal(persisted.Kvs[0].Value, task))
				require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, task.GetState())
				t.Logf("restarting %s with persisted CreateSnapshot ACK %v", r.RootPath(), checkpoint.GetAckDataVersion())
				r.replaceKilledMixCoord(t, ctx)
				require.NoError(t, request.Wait())
				return
			}
		}
	}
	require.NoError(t, request.Wait())
	t.Fatal("no replicated snapshot checkpoint observed")
}

func (r *snapshotReplica) replaceKilledMixCoord(t *testing.T, ctx context.Context) {
	t.Helper()
	// Kill leaves a lease behind. Process discovery dials the first
	// address it sees, so wait for the dead coordinator to disappear.
	session := path.Join(r.RootPath(), "meta/session/mixcoord")
	require.Eventually(t, func() bool {
		resp, err := r.EtcdCli.Get(ctx, session)
		return err == nil && len(resp.Kvs) == 0
	}, time.Minute, 100*time.Millisecond)
	replacement := r.AddMixCoord(cluster.WithoutWaitForReady())
	readyCtx, cancelReady := context.WithTimeout(ctx, time.Minute)
	defer cancelReady()
	_, err := replacement.GetClient(readyCtx)
	require.NoError(t, err)
}

// Physical channels, manifests and segment IDs belong to the local cluster.
// The logical shard index identifies the matching cut on the other cluster.
func (r *snapshotReplica) readCut(t *testing.T, ctx context.Context, info *datapb.SnapshotInfo) [2]int64 {
	t.Helper()
	data, err := snapshotstorage.NewSnapshotReader(r.ChunkManager).ReadSnapshot(ctx, info.GetS3Location(), true)
	require.NoError(t, err)
	require.Equal(t, info.GetId(), data.SnapshotInfo.GetId())
	require.True(t, data.SnapshotInfo.GetReplicable())
	require.NotEmpty(t, data.Segments)
	var rows [2]int64
	shards := make(map[string]int)
	for _, cut := range data.SnapshotInfo.GetChannelSeekPositions() {
		_, collection, shard, err := funcutil.ParseVChannel(cut.GetChannelName())
		require.NoError(t, err)
		require.Equal(t, info.GetCollectionId(), collection)
		require.Positive(t, cut.GetTimestamp())
		require.GreaterOrEqual(t, shard, 0)
		require.Less(t, shard, len(rows))
		shards[cut.GetChannelName()] = shard
	}
	require.Len(t, shards, len(rows))
	for _, seg := range data.Segments {
		require.Contains(t, seg.GetManifestPath(), r.RootPath())
		require.Contains(t, shards, seg.GetChannelName())
		rows[shards[seg.GetChannelName()]] += seg.GetNumOfRows()
	}
	t.Logf("cluster %s snapshot %d rows by shard %v", r.RootPath(), info.GetId(), rows)
	return rows
}

func (r *snapshotReplica) waitForBatch(t *testing.T, ctx context.Context, id, total int64) {
	t.Helper()
	var result *milvuspb.BatchSnapshotJobInfo
	require.Eventually(t, func() bool {
		resp, err := r.MilvusClient.GetCreateAllSnapshotsState(ctx, &milvuspb.GetCreateAllSnapshotsStateRequest{JobId: id})
		if merr.CheckRPCCall(resp, err) != nil {
			return false
		}
		result = resp.GetInfo()
		return result.GetState() == milvuspb.BatchSnapshotJobState_BatchSnapshotJobCompleted ||
			result.GetState() == milvuspb.BatchSnapshotJobState_BatchSnapshotJobFailed
	}, 2*time.Minute, 200*time.Millisecond, "cluster %s batch %d", r.RootPath(), id)
	require.Equal(t, milvuspb.BatchSnapshotJobState_BatchSnapshotJobCompleted, result.GetState(), result.GetReason())
	require.Equal(t, id, result.GetJobId())
	require.EqualValues(t, 100, result.GetProgress())
	require.Equal(t, total, result.GetTotalCollections())
	require.Equal(t, total, result.GetSucceededCollections())
	require.Zero(t, result.GetSkippedCollections())
	require.Zero(t, result.GetFailedCollections())
}

func TestCreateAllSnapshotsReplication(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	t.Cleanup(cancel)
	a, b := newSnapshotReplica(t, ctx), newSnapshotReplica(t, ctx)
	configureSnapshotReplication(t, ctx, a, b)
	both := []*snapshotReplica{a, b}
	const source, other, restored, name = "batch_source", "batch_other", "batch_restored", "nightly"
	request := &milvuspb.CreateAllSnapshotsRequest{Name: name, Description: "daily cut", CompactionProtectionSeconds: 30}
	denied, err := b.MilvusClient.CreateAllSnapshots(ctx, request)
	require.Error(t, merr.CheckRPCCall(denied, err))
	require.Zero(t, denied.GetJobId())
	empty, err := a.MilvusClient.CreateAllSnapshots(ctx, request)
	require.NoError(t, merr.CheckRPCCall(empty, err))
	for _, r := range both {
		r.waitForBatch(t, ctx, empty.GetJobId(), 0)
	}
	// Include cross-partition deletes and a growing segment in the same page.
	// A later insert must never enter either cluster's frozen cut.
	seed := a.createRestoreSource(t, ctx, source, "seed")
	schema, err := proto.Marshal(integration.ConstructSchema(other, 8, false))
	require.NoError(t, err)
	status, err := a.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: other, Schema: schema, ShardsNum: 2})
	require.NoError(t, merr.CheckRPCCall(status, err))
	a.insertRestoreRows(t, ctx, other, "_default", 1, 256)
	created, err := a.MilvusClient.CreateAllSnapshots(ctx, request)
	require.NoError(t, merr.CheckRPCCall(created, err))
	require.Positive(t, created.GetJobId())
	require.NotEqual(t, empty.GetJobId(), created.GetJobId())
	a.insertRestoreRows(t, ctx, other, "_default", 257, 256)
	a.insertRestoreRows(t, ctx, source, "extra", 513, 10)
	for _, r := range both {
		r.waitForBatch(t, ctx, created.GetJobId(), 2)
	}
	rows, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, a.catalog, metastore.SnapshotType, nil)
	require.NoError(t, err)
	var sourceGeneration int64
	generations := make(map[int64]bool)
	for _, row := range rows {
		if row.GetName() != name {
			continue
		}
		require.Positive(t, row.GetId())
		require.True(t, row.GetReplicable())
		require.Equal(t, request.GetDescription(), row.GetDescription())
		generations[row.GetId()] = true
		replica := b.waitForGeneration(t, ctx, row.GetId(), datapb.SnapshotState_SnapshotStateCommitted)
		require.True(t, replica.GetReplicable())
		require.Equal(t, row.GetCollectionId(), replica.GetCollectionId())
		require.Equal(t, name, replica.GetName())
		require.NotEqual(t, row.GetS3Location(), replica.GetS3Location())
		if row.GetCollectionId() == seed.GetCollectionId() {
			sourceGeneration = row.GetId()
			continue
		}
		counts := a.readCut(t, ctx, row)
		require.EqualValues(t, 256, counts[0]+counts[1])
		require.Equal(t, counts, b.readCut(t, ctx, replica))
	}
	require.Len(t, generations, 2)
	require.Positive(t, sourceGeneration)
	configureSnapshotReplication(t, ctx, b, a)
	id := b.restore(t, ctx, source, name, restored)
	for _, r := range both {
		job := r.waitRestoreJob(t, ctx, id, datapb.CopySegmentJobState_CopySegmentJobCompleted)
		require.Equal(t, sourceGeneration, job.GetSnapshotId())
		r.waitRestorePin(t, ctx, sourceGeneration, id, false)
	}
	status, err = b.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: restored})
	require.NoError(t, merr.CheckRPCCall(status, err))
	for _, r := range both {
		r.waitRestoreRows(t, ctx, restored, 508)
		r.waitVectorIndex(t, ctx, restored, 508)
	}
	for _, collection := range []string{source, other} {
		status, err = b.MilvusClient.DropSnapshot(ctx, &milvuspb.DropSnapshotRequest{CollectionName: collection, Name: name})
		require.NoError(t, merr.CheckRPCCall(status, err))
	}
	// Reuse the name with fresh generations after switching roles. The
	// previously restored target is now part of the new admission.
	successor, err := b.MilvusClient.CreateAllSnapshots(ctx, request)
	require.NoError(t, merr.CheckRPCCall(successor, err))
	require.NotEqual(t, created.GetJobId(), successor.GetJobId())
	for _, r := range both {
		r.waitForBatch(t, ctx, successor.GetJobId(), 3)
		for old := range generations {
			r.waitForGeneration(t, ctx, old, datapb.SnapshotState_SnapshotStateUnknown)
		}
	}
}

func TestCreateAllSnapshotsDuringRestoreAndForcePromote(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	t.Cleanup(cancel)
	a, b := newSnapshotReplica(t, ctx), newSnapshotReplica(t, ctx)
	configureSnapshotReplication(t, ctx, a, b)
	const source, target, name = "batch_origin", "slow_restore", "batch_after_restore"
	seed := a.createRestoreSource(t, ctx, source, "seed")
	b.waitForGeneration(t, ctx, seed.GetId(), datapb.SnapshotState_SnapshotStateCommitted)
	// Fill the first CDC page before allocating the restore target. Only the
	// second page should block on the secondary's unfinished restore.
	const firstPageSize = 64
	for i := 1; i < firstPageSize; i++ {
		collection := "batch_page_" + strconv.Itoa(i)
		schema, err := proto.Marshal(integration.ConstructSchema(collection, 8, false))
		require.NoError(t, err)
		status, err := a.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: collection, Schema: schema, ShardsNum: 1})
		require.NoError(t, merr.CheckRPCCall(status, err))
	}
	// Stop only the test clusters' copy workers. Streaming runs on the proxies.
	for _, r := range []*snapshotReplica{a, b} {
		require.NoError(t, r.DefaultDataNode().Stop())
	}
	restoreID := a.restore(t, ctx, source, "seed", target)
	active := b.waitRestoreJob(t, ctx, restoreID, datapb.CopySegmentJobState_CopySegmentJobExecuting)
	a.waitRestoreJob(t, ctx, restoreID, datapb.CopySegmentJobState_CopySegmentJobExecuting)
	private, err := a.MilvusClient.CreateAllSnapshots(ctx, &milvuspb.CreateAllSnapshotsRequest{Name: "before_restore"})
	require.NoError(t, merr.CheckRPCCall(private, err))
	for _, r := range []*snapshotReplica{a, b} {
		r.waitForBatch(t, ctx, private.GetJobId(), firstPageSize)
	}
	a.AddDataNode()
	a.waitRestoreJob(t, ctx, restoreID, datapb.CopySegmentJobState_CopySegmentJobCompleted)
	a.waitRestoreCollection(t, ctx, active.GetCollectionId(), etcdpb.CollectionState_CollectionCreated)
	created, err := a.MilvusClient.CreateAllSnapshots(ctx, &milvuspb.CreateAllSnapshotsRequest{Name: name})
	require.NoError(t, merr.CheckRPCCall(created, err))
	a.waitForBatch(t, ctx, created.GetJobId(), firstPageSize+1)
	// Wait for the actual durable page, so the restart cannot race admission.
	catalog := streamingcatalog.NewCataLog(etcdkv.NewEtcdKV(b.EtcdCli, path.Join(b.RootPath(), "meta")))
	waitTask := func(matches func(message.BroadcastMutableMessage) bool) {
		t.Helper()
		require.Eventually(t, func() bool {
			tasks, err := catalog.ListBroadcastTask(ctx)
			if err != nil {
				return false
			}
			for _, task := range tasks {
				if task.GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE || task.GetMessage() == nil {
					continue
				}
				if matches(message.NewBroadcastMutableMessageBeforeAppend(task.Message.Payload, task.Message.Properties)) {
					return true
				}
			}
			return false
		}, time.Minute, 100*time.Millisecond)
	}
	var generation int64
	waitTask(func(msg message.BroadcastMutableMessage) bool {
		if msg.MessageType() != message.MessageTypeCreateAllSnapshots || msg.IsPChannelLevel() {
			return false
		}
		page := message.MustAsBroadcastCreateAllSnapshotsMessageV2(msg)
		chunk := page.MustBody().GetChunk()
		if page.Header().GetJobId() != created.GetJobId() || !slices.Equal(chunk.GetCollectionIds(), []int64{active.GetCollectionId()}) {
			return false
		}
		generation = chunk.GetFirstSnapshotId()
		return true
	})
	require.Positive(t, generation)
	a.waitForGeneration(t, ctx, generation, datapb.SnapshotState_SnapshotStateCommitted)
	firstPageCommitted := func() bool {
		state, err := b.MilvusClient.GetCreateAllSnapshotsState(ctx, &milvuspb.GetCreateAllSnapshotsStateRequest{JobId: created.GetJobId()})
		return merr.CheckRPCCall(state, err) == nil && state.GetInfo().GetState() == milvuspb.BatchSnapshotJobState_BatchSnapshotJobExecuting &&
			state.GetInfo().GetSucceededCollections() == firstPageSize && state.GetInfo().GetTotalCollections() == firstPageSize+1
	}
	require.Eventually(t, firstPageCommitted, time.Minute, 200*time.Millisecond)
	// Queue a destructive DDL behind the page. After recovery the live
	// collection must lose this partition, but the snapshot must retain it.
	dropped, err := a.MilvusClient.DropPartition(ctx, &milvuspb.DropPartitionRequest{CollectionName: target, PartitionName: "extra"})
	require.NoError(t, merr.CheckRPCCall(dropped, err))
	waitTask(func(msg message.BroadcastMutableMessage) bool {
		return msg.MessageType() == message.MessageTypeDropPartition &&
			message.MustAsBroadcastDropPartitionMessageV1(msg).Header().GetCollectionId() == active.GetCollectionId()
	})
	_ = b.DefaultMixCoord().Kill()
	require.False(t, b.DefaultMixCoord().IsWorking())
	b.replaceKilledMixCoord(t, ctx)
	require.Eventually(t, firstPageCommitted, time.Minute, 200*time.Millisecond, "recover the cursor before promotion")
	// ForcePromote must drain that page. Its exclusive admission lock must
	// allow the local restore to publish and unblock the waiting callback.
	var promotion errgroup.Group
	promotion.Go(func() error { return b.requestForcePromotion(ctx) })
	waitTask(func(msg message.BroadcastMutableMessage) bool {
		return msg.MessageType() == message.MessageTypeAlterReplicateConfig &&
			message.MustAsBroadcastAlterReplicateConfigMessageV2(msg).Header().GetForcePromote()
	})
	b.AddDataNode()
	require.NoError(t, promotion.Wait())
	b.waitRestoreJob(t, ctx, restoreID, datapb.CopySegmentJobState_CopySegmentJobCompleted)
	b.waitForBatch(t, ctx, created.GetJobId(), firstPageSize+1)
	snapshot := b.waitForGeneration(t, ctx, generation, datapb.SnapshotState_SnapshotStateCommitted)
	require.Equal(t, name, snapshot.GetName())
	require.True(t, snapshot.GetReplicable())
	require.Len(t, snapshot.GetPartitionIds(), 2)
	partitions, err := b.MilvusClient.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{CollectionName: target})
	require.NoError(t, merr.CheckRPCCall(partitions, err))
	require.Equal(t, []string{"_default"}, partitions.GetPartitionNames())
	// Read the generation built on the promoted replica, including its L0 data.
	resumed := b.restore(t, ctx, target, name, "restored_again")
	b.waitRestoreJob(t, ctx, resumed, datapb.CopySegmentJobState_CopySegmentJobCompleted)
	status, err := b.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: "restored_again"})
	require.NoError(t, merr.CheckRPCCall(status, err))
	b.waitRestoreRows(t, ctx, "restored_again", 508)
}

func TestSnapshotReplicationWithPinnedSecondary(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	t.Cleanup(cancel)
	a, b := newSnapshotReplica(t, ctx), newSnapshotReplica(t, ctx)
	configureSnapshotReplication(t, ctx, a, b)
	const collection = "snapshot_cdc"
	const name = "replicated_cut"
	schema, err := proto.Marshal(integration.ConstructSchema(collection, 8, false))
	require.NoError(t, err)
	status, err := a.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: collection, Schema: schema, ShardsNum: 2})
	require.NoError(t, merr.CheckRPCCall(status, err))
	insert := func(start int64) error {
		result, err := a.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: collection, NumRows: 256,
			FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(integration.Int64Field, 256, start),
				integration.NewFloatVectorFieldData(integration.FloatVecField, 256, 8),
			},
		})
		return merr.CheckRPCCall(result, err)
	}
	require.NoError(t, insert(1))
	description, err := a.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: collection})
	require.NoError(t, merr.CheckRPCCall(description, err))
	flush, err := a.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{collection}})
	require.NoError(t, merr.CheckRPCCall(flush, err))
	require.NoError(t, insert(257))
	create := &milvuspb.CreateSnapshotRequest{CollectionName: collection, Name: name}
	drop := &milvuspb.DropSnapshotRequest{CollectionName: collection, Name: name}
	var group errgroup.Group
	group.Go(func() error { return insert(513) })
	group.Go(func() error {
		resp, err := a.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
			CollectionName: collection, FieldName: integration.FloatVecField, IndexName: "v",
			ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIDMap, metric.L2),
		})
		return merr.CheckRPCCall(resp, err)
	})
	group.Go(func() error {
		resp, err := a.MilvusClient.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: description.GetCollectionID()})
		return merr.CheckRPCCall(resp, err)
	})
	group.Go(func() error {
		resp, err := a.MilvusClient.CreateSnapshot(ctx, create)
		return merr.CheckRPCCall(resp, err)
	})
	require.NoError(t, group.Wait())
	first := a.waitForGeneration(t, ctx, 0, datapb.SnapshotState_SnapshotStateCommitted)
	require.Positive(t, first.GetId())
	second := b.waitForGeneration(t, ctx, first.GetId(), datapb.SnapshotState_SnapshotStateCommitted)
	require.Equal(t, first.GetCollectionId(), second.GetCollectionId())
	require.NotEqual(t, first.GetS3Location(), second.GetS3Location())
	for _, info := range []*datapb.SnapshotInfo{first, second} {
		require.True(t, info.GetReplicable())
		require.Equal(t, name, info.GetName())
	}
	rows := a.readCut(t, ctx, first)
	require.GreaterOrEqual(t, rows[0]+rows[1], int64(512))
	require.LessOrEqual(t, rows[0]+rows[1], int64(768))
	require.Equal(t, rows, b.readCut(t, ctx, second))

	// Pin on the current primary, then switch roles. The new primary has no
	// local pin and its Drop must not wait for the old primary's reader.
	pin, err := a.MilvusClient.PinSnapshotData(ctx, &milvuspb.PinSnapshotDataRequest{CollectionName: collection, Name: name})
	require.NoError(t, merr.CheckRPCCall(pin, err))
	require.Positive(t, pin.GetPinId())
	status, err = a.MilvusClient.DropSnapshot(ctx, drop)
	require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrSnapshotPinned)
	configureSnapshotReplication(t, ctx, b, a)
	status, err = b.MilvusClient.DropSnapshot(ctx, drop)
	require.NoError(t, merr.CheckRPCCall(status, err))
	retired := a.waitForGeneration(t, ctx, first.GetId(), datapb.SnapshotState_SnapshotStateDeleting)
	require.Equal(t, []int64{pin.GetPinId()}, retired.GetPinIds())
	require.Equal(t, rows, a.readCut(t, ctx, retired))
	desc, err := a.MilvusClient.DescribeSnapshot(ctx, &milvuspb.DescribeSnapshotRequest{CollectionName: collection, Name: name})
	require.ErrorIs(t, merr.CheckRPCCall(desc, err), merr.ErrSnapshotNotFound)
	a.restartAtSnapshotBarrier(t, ctx, func() error {
		result, err := b.MilvusClient.CreateSnapshot(ctx, create)
		return merr.CheckRPCCall(result, err)
	})
	successor := b.waitForGeneration(t, ctx, 0, datapb.SnapshotState_SnapshotStateCommitted)
	require.NotEqual(t, first.GetId(), successor.GetId())
	replicated := a.waitForGeneration(t, ctx, successor.GetId(), datapb.SnapshotState_SnapshotStateCommitted)
	latest := b.readCut(t, ctx, successor)
	require.Equal(t, int64(768), latest[0]+latest[1])
	require.Equal(t, latest, a.readCut(t, ctx, replicated))
	retired = a.waitForGeneration(t, ctx, first.GetId(), datapb.SnapshotState_SnapshotStateDeleting)
	require.Equal(t, []int64{pin.GetPinId()}, retired.GetPinIds())
	require.Equal(t, rows, a.readCut(t, ctx, retired))
	status, err = a.MilvusClient.UnpinSnapshotData(ctx, &milvuspb.UnpinSnapshotDataRequest{PinId: pin.GetPinId()})
	require.NoError(t, merr.CheckRPCCall(status, err))
	a.waitForGeneration(t, ctx, first.GetId(), datapb.SnapshotState_SnapshotStateUnknown)
	exists, err := a.ChunkManager.Exist(ctx, first.GetS3Location())
	require.NoError(t, err)
	require.False(t, exists)
	a.waitForGeneration(t, ctx, successor.GetId(), datapb.SnapshotState_SnapshotStateCommitted)
	status, err = b.MilvusClient.DropSnapshot(ctx, drop)
	require.NoError(t, merr.CheckRPCCall(status, err))
	a.waitForGeneration(t, ctx, successor.GetId(), datapb.SnapshotState_SnapshotStateUnknown)
}

func (r *snapshotReplica) insertRestoreRows(t *testing.T, ctx context.Context, collection, partition string, start int64, count int) {
	t.Helper()
	response, err := r.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: collection, PartitionName: partition, NumRows: uint32(count),
		FieldsData: []*schemapb.FieldData{integration.NewInt64FieldDataWithStart(integration.Int64Field, count, start), integration.NewFloatVectorFieldData(integration.FloatVecField, count, 8)},
	})
	require.NoError(t, merr.CheckRPCCall(response, err))
	require.EqualValues(t, count, response.GetInsertCnt())
}

func (r *snapshotReplica) waitVectorIndex(t *testing.T, ctx context.Context, collection string, minRows int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		indexes, err := r.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: collection, IndexName: "by_vector"})
		if merr.CheckRPCCall(indexes, err) != nil || len(indexes.GetIndexDescriptions()) != 1 {
			return false
		}
		idx := indexes.GetIndexDescriptions()[0]
		return idx.GetState() == commonpb.IndexState_Finished && idx.GetTotalRows() >= minRows && idx.GetIndexedRows() == idx.GetTotalRows()
	}, time.Minute, 200*time.Millisecond, "cluster %s did not finish indexing %s", r.RootPath(), collection)
}

func (r *snapshotReplica) createRestoreSource(t *testing.T, ctx context.Context, collection, name string) *datapb.SnapshotInfo {
	t.Helper()
	schema, err := proto.Marshal(integration.ConstructSchema(collection, 8, false))
	require.NoError(t, err)
	status, err := r.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: collection, Schema: schema, ShardsNum: 2})
	require.NoError(t, merr.CheckRPCCall(status, err))
	status, err = r.MilvusClient.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{CollectionName: collection, PartitionName: "extra"})
	require.NoError(t, merr.CheckRPCCall(status, err))
	status, err = r.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{CollectionName: collection, FieldName: integration.FloatVecField, IndexName: "by_vector", ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIDMap, metric.L2)})
	require.NoError(t, merr.CheckRPCCall(status, err))
	r.insertRestoreRows(t, ctx, collection, "_default", 1, 256)
	r.insertRestoreRows(t, ctx, collection, "extra", 257, 256)
	flushed, err := r.MilvusClient.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{collection}})
	require.NoError(t, merr.CheckRPCCall(flushed, err))
	require.Eventually(t, func() bool {
		resp, err := r.MilvusClient.GetFlushState(ctx, &milvuspb.GetFlushStateRequest{CollectionName: collection, SegmentIDs: flushed.GetFlushCollSegIDs()[collection].GetData(), FlushTs: flushed.GetCollFlushTs()[collection]})
		return merr.CheckRPCCall(resp, err) == nil && resp.GetFlushed()
	}, time.Minute, 200*time.Millisecond)
	r.waitVectorIndex(t, ctx, collection, 512)
	deleted, err := r.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: collection, Expr: integration.Int64Field + " in [3, 4, 301, 302]"})
	require.NoError(t, merr.CheckRPCCall(deleted, err))
	require.EqualValues(t, 4, deleted.GetDeleteCnt())
	created, err := r.MilvusClient.CreateSnapshot(ctx, &milvuspb.CreateSnapshotRequest{CollectionName: collection, Name: name})
	require.NoError(t, merr.CheckRPCCall(created, err))
	info := r.waitForGeneration(t, ctx, 0, datapb.SnapshotState_SnapshotStateCommitted)
	require.Equal(t, name, info.GetName())
	return info
}

func (r *snapshotReplica) verifyRestoreRecipe(t *testing.T, ctx context.Context, snapshotID int64) *datapb.SnapshotInfo {
	t.Helper()
	info := r.waitForGeneration(t, ctx, snapshotID, datapb.SnapshotState_SnapshotStateCommitted)
	data, err := snapshotstorage.NewSnapshotReader(r.ChunkManager).ReadSnapshot(ctx, info.GetS3Location(), true)
	require.NoError(t, err)
	require.True(t, info.GetReplicable())
	require.Len(t, data.Collection.GetPartitions(), 2)
	require.Len(t, data.Collection.GetVirtualChannelNames(), 2)
	require.Len(t, data.Indexes, 1)
	var deletes, baseRows int64
	for _, segment := range data.Segments {
		require.Contains(t, segment.GetChannelName(), r.RootPath())
		if segment.GetSegmentLevel() == datapb.SegmentLevel_L0 {
			require.NotEmpty(t, segment.GetDeltalogs())
			deletes++
		} else {
			require.NotEmpty(t, segment.GetManifestPath())
			for _, files := range segment.GetIndexFiles() {
				require.NotEqual(t, data.Indexes[0].GetIndexID(), files.GetIndexID(), "the FLAT index has no files to copy")
			}
			baseRows += segment.GetNumOfRows()
		}
	}
	require.Positive(t, deletes)
	require.EqualValues(t, 512, baseRows)
	t.Logf("cluster %s generation %d has %d base rows and %d L0 segments", r.RootPath(), snapshotID, baseRows, deletes)
	return info
}

func (r *snapshotReplica) restore(t *testing.T, ctx context.Context, source, snapshot, target string) int64 {
	t.Helper()
	response, err := r.MilvusClient.RestoreSnapshot(ctx, &milvuspb.RestoreSnapshotRequest{Name: snapshot, CollectionName: source, TargetCollectionName: target})
	require.NoError(t, merr.CheckRPCCall(response, err))
	require.Positive(t, response.GetJobId())
	t.Logf("cluster %s restore %s into %s job %d", r.RootPath(), snapshot, target, response.GetJobId())
	return response.GetJobId()
}

func (r *snapshotReplica) waitRestoreJob(t *testing.T, ctx context.Context, jobID int64, want datapb.CopySegmentJobState) *datapb.CopySegmentJob {
	t.Helper()
	var result *datapb.CopySegmentJob
	require.Eventually(t, func() bool {
		rows, err := metastore.ListValues[*datapb.CopySegmentJob](ctx, r.catalog, metastore.CopySegmentJobType, nil)
		if err != nil {
			return false
		}
		for _, job := range rows {
			if job.GetJobId() == jobID {
				result = job
				return job.GetState() == want || job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed
			}
		}
		return false
	}, 90*time.Second, 200*time.Millisecond, "cluster %s job %d expected %s", r.RootPath(), jobID, want)
	require.Equal(t, want, result.GetState(), result.GetReason())
	require.True(t, result.GetCreatesCollection())
	require.Equal(t, jobID, result.GetPinId())
	for source, target := range result.GetChannelMapping() {
		require.Contains(t, source, r.RootPath())
		require.Contains(t, target, r.RootPath())
		_, _, sourceIdx, err := funcutil.ParseVChannel(source)
		require.NoError(t, err)
		_, _, targetIdx, err := funcutil.ParseVChannel(target)
		require.NoError(t, err)
		require.Equal(t, sourceIdx, targetIdx)
	}
	t.Logf("cluster %s restore job %d snapshot %d collection %d %s %s", r.RootPath(), jobID, result.GetSnapshotId(), result.GetCollectionId(), want, result.GetReason())
	return result
}

func (r *snapshotReplica) waitRestoreCollection(t *testing.T, ctx context.Context, id int64, state etcdpb.CollectionState) {
	t.Helper()
	key := path.Join(r.RootPath(), "meta", rootcatalog.BuildCollectionKey(util.DefaultDBID, id))
	require.Eventually(t, func() bool {
		response, err := r.EtcdCli.Get(ctx, key)
		if err != nil {
			return false
		}
		if len(response.Kvs) == 0 {
			return state == etcdpb.CollectionState_CollectionDropping
		}
		info := &etcdpb.CollectionInfo{}
		if proto.Unmarshal(response.Kvs[0].Value, info) != nil {
			return false
		}
		// DropCollection publishes a tombstone immediately. The periodic
		// sweeper may remove it only after segment GC confirms retirement.
		if state == etcdpb.CollectionState_CollectionDropping && info.GetState() == etcdpb.CollectionState_CollectionDropped {
			return true
		}
		return info.GetState() == state
	}, time.Minute, 200*time.Millisecond, "cluster %s collection %d expected %s", r.RootPath(), id, state)
}

func (r *snapshotReplica) waitRestoreRows(t *testing.T, ctx context.Context, collection string, count int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		resp, err := r.MilvusClient.Query(ctx, &milvuspb.QueryRequest{CollectionName: collection, OutputFields: []string{"count(*)"}, ConsistencyLevel: commonpb.ConsistencyLevel_Eventually})
		if merr.CheckRPCCall(resp, err) != nil || len(resp.GetFieldsData()) != 1 {
			return false
		}
		return slices.Equal(resp.GetFieldsData()[0].GetScalars().GetLongData().GetData(), []int64{count})
	}, 90*time.Second, 500*time.Millisecond, "cluster %s collection %s expected %d rows", r.RootPath(), collection, count)
	resp, err := r.MilvusClient.Query(ctx, &milvuspb.QueryRequest{CollectionName: collection, Expr: integration.Int64Field + " in [2, 3, 4, 301, 302, 303]", OutputFields: []string{integration.Int64Field}, ConsistencyLevel: commonpb.ConsistencyLevel_Eventually})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.Len(t, resp.GetFieldsData(), 1)
	require.ElementsMatch(t, []int64{2, 303}, resp.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	t.Logf("cluster %s query %s verified %d rows and cross-partition deletes", r.RootPath(), collection, count)
}

func TestRestoreSnapshotReplication(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	t.Cleanup(cancel)
	a, b := newSnapshotReplica(t, ctx), newSnapshotReplica(t, ctx)
	configureSnapshotReplication(t, ctx, a, b)
	const source, name, target = "restore_source", "restore_cut", "restore_target"
	info := a.createRestoreSource(t, ctx, source, name)
	both := []*snapshotReplica{a, b}
	for _, r := range both {
		local := r.verifyRestoreRecipe(t, ctx, info.GetId())
		rejected, err := r.MilvusClient.RestoreExternalSnapshot(ctx, &milvuspb.RestoreExternalSnapshotRequest{
			TargetCollectionName: target, SnapshotMetadataUri: local.GetS3Location(),
		})
		reason := merr.CheckRPCCall(rejected, err)
		require.ErrorIs(t, reason, merr.ErrOperationNotSupported)
		require.ErrorContains(t, reason, "external snapshot restore is not supported on a replicating cluster")
		require.Zero(t, rejected.GetJobId())
	}
	a.insertRestoreRows(t, ctx, source, "extra", 513, 10)
	id := a.restore(t, ctx, source, name, target)
	var collectionID int64
	for _, r := range both {
		job := r.waitRestoreJob(t, ctx, id, datapb.CopySegmentJobState_CopySegmentJobCompleted)
		require.Equal(t, info.GetId(), job.GetSnapshotId())
		require.Len(t, job.GetChannelMapping(), 2)
		if collectionID == 0 {
			collectionID = job.GetCollectionId()
		}
		require.Equal(t, collectionID, job.GetCollectionId())
		r.waitRestoreCollection(t, ctx, collectionID, etcdpb.CollectionState_CollectionCreated)
		indexes, err := r.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: target, IndexName: "by_vector"})
		require.NoError(t, merr.CheckRPCCall(indexes, err))
		require.Len(t, indexes.GetIndexDescriptions(), 1)
		partitions, err := r.MilvusClient.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{CollectionName: target})
		require.NoError(t, merr.CheckRPCCall(partitions, err))
		require.ElementsMatch(t, []string{"_default", "extra"}, partitions.GetPartitionNames())
	}
	status, err := a.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: target})
	require.NoError(t, merr.CheckRPCCall(status, err))
	for _, r := range both {
		r.waitRestoreRows(t, ctx, target, 508)
		r.waitVectorIndex(t, ctx, target, 508)
	}
	status, err = a.MilvusClient.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{CollectionName: target, PartitionName: "after_restore"})
	require.NoError(t, merr.CheckRPCCall(status, err))
	a.insertRestoreRows(t, ctx, target, "after_restore", 600, 8)
	for _, r := range both {
		r.waitRestoreRows(t, ctx, target, 516)
	}
	configureSnapshotReplication(t, ctx, b, a)
	status, err = b.MilvusClient.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{CollectionName: target, PartitionName: "after_switch"})
	require.NoError(t, merr.CheckRPCCall(status, err))
	b.insertRestoreRows(t, ctx, target, "after_switch", 700, 4)
	for _, r := range both {
		r.waitRestoreRows(t, ctx, target, 520)
	}
	status, err = b.MilvusClient.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: target})
	require.NoError(t, merr.CheckRPCCall(status, err))
	for _, r := range both {
		r.waitRestoreCollection(t, ctx, collectionID, etcdpb.CollectionState_CollectionDropping)
	}

	// After switchover the new primary can restore the same generation.
	// Leave the replica mid-copy when DropSnapshot retires that generation,
	// then force-promote it. The job must finish using its local pin alone.
	const resumed = "restore_after_switch"
	require.NoError(t, a.DefaultDataNode().Stop())
	next := b.restore(t, ctx, source, name, resumed)
	active := a.waitRestoreJob(t, ctx, next, datapb.CopySegmentJobState_CopySegmentJobExecuting)
	require.Equal(t, info.GetId(), active.GetSnapshotId())
	a.waitRestorePin(t, ctx, info.GetId(), next, true)
	b.waitRestoreJob(t, ctx, next, datapb.CopySegmentJobState_CopySegmentJobCompleted)
	b.waitRestorePin(t, ctx, info.GetId(), next, false)
	status, err = b.MilvusClient.DropSnapshot(ctx, &milvuspb.DropSnapshotRequest{CollectionName: source, Name: name})
	require.NoError(t, merr.CheckRPCCall(status, err))
	retired := a.waitForGeneration(t, ctx, info.GetId(), datapb.SnapshotState_SnapshotStateDeleting)
	require.Equal(t, []int64{next}, retired.GetPinIds())
	a.forcePromote(t, ctx)
	a.Reset() // Restart the copy worker while retaining the colocated Proxy roles.
	a.waitRestoreJob(t, ctx, next, datapb.CopySegmentJobState_CopySegmentJobCompleted)
	a.waitForGeneration(t, ctx, info.GetId(), datapb.SnapshotState_SnapshotStateUnknown)
	status, err = a.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: resumed})
	require.NoError(t, merr.CheckRPCCall(status, err))
	a.waitRestoreRows(t, ctx, resumed, 508)
}

func (r *snapshotReplica) forcePromote(t *testing.T, ctx context.Context) {
	t.Helper()
	require.NoError(t, r.requestForcePromotion(ctx))
}

func (r *snapshotReplica) requestForcePromotion(ctx context.Context) error {
	status, err := r.MilvusClient.UpdateReplicateConfiguration(ctx, &milvuspb.UpdateReplicateConfigurationRequest{
		ReplicateConfiguration: &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{r.config}}, ForcePromote: true,
	})
	return merr.CheckRPCCall(status, err)
}

func (r *snapshotReplica) waitRestorePin(t *testing.T, ctx context.Context, generation, jobID int64, pinned bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		snapshots, err := metastore.ListValues[*datapb.SnapshotInfo](ctx, r.catalog, metastore.SnapshotType, nil)
		if err != nil {
			return false
		}
		for _, info := range snapshots {
			if info.GetId() == generation {
				return slices.Contains(info.GetPinIds(), jobID) == pinned
			}
		}
		return false
	}, time.Minute, 200*time.Millisecond, "cluster %s generation %d job %d pinned=%v", r.RootPath(), generation, jobID, pinned)
}

func (r *snapshotReplica) waitRestoreAbort(t *testing.T, ctx context.Context, job *datapb.CopySegmentJob) {
	t.Helper()
	require.Eventually(t, func() bool {
		tasks, err := metastore.ListValues[*datapb.CopySegmentTask](ctx, r.catalog, metastore.CopySegmentTaskType, nil)
		if err != nil {
			return false
		}
		for _, task := range tasks {
			if task.GetJobId() == job.GetJobId() && task.GetState() != datapb.CopySegmentTaskState_CopySegmentTaskFailed {
				return false
			}
		}
		segments, err := metastore.ListValues[*datapb.SegmentInfo](ctx, r.catalog, metastore.SegmentType, nil)
		if err != nil {
			return false
		}
		for _, seg := range segments {
			if seg.GetCollectionID() == job.GetCollectionId() && (seg.GetState() != commonpb.SegmentState_Dropped || seg.GetIsImporting()) {
				return false
			}
		}
		return true
	}, time.Minute, 200*time.Millisecond, "cluster %s job %d abandoned work is still live", r.RootPath(), job.GetJobId())
	r.waitRestorePin(t, ctx, job.GetSnapshotId(), job.GetJobId(), false)
}

func TestRestoreSnapshotDropAndReuse(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	t.Cleanup(cancel)
	a, b := newSnapshotReplica(t, ctx), newSnapshotReplica(t, ctx)
	configureSnapshotReplication(t, ctx, a, b)
	const source, name, target = "abort_source", "abort_cut", "reusable"
	info := a.createRestoreSource(t, ctx, source, name)
	both := []*snapshotReplica{a, b}
	// Stop only the copy workers owned by these temporary clusters. Wait for
	// durable tasks on both sides before dropping the still-invisible target.
	for _, r := range both {
		r.verifyRestoreRecipe(t, ctx, info.GetId())
		require.NoError(t, r.DefaultDataNode().Stop())
	}
	original := a.restore(t, ctx, source, name, target)
	for _, r := range both {
		job := r.waitRestoreJob(t, ctx, original, datapb.CopySegmentJobState_CopySegmentJobExecuting)
		r.waitRestorePin(t, ctx, info.GetId(), original, true)
		r.waitRestoreCollection(t, ctx, job.GetCollectionId(), etcdpb.CollectionState_CollectionRestoring)
		visible, err := r.MilvusClient.HasCollection(ctx, &milvuspb.HasCollectionRequest{CollectionName: target})
		require.NoError(t, merr.CheckRPCCall(visible, err))
		require.False(t, visible.GetValue())
	}
	status, err := a.MilvusClient.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: target})
	require.NoError(t, merr.CheckRPCCall(status, err))
	replacement := a.restore(t, ctx, source, name, target)
	require.NotEqual(t, original, replacement)
	for _, r := range both {
		terminated := r.waitRestoreJob(t, ctx, original, datapb.CopySegmentJobState_CopySegmentJobFailed)
		require.Contains(t, terminated.GetReason(), "target collection dropped")
		r.waitRestoreAbort(t, ctx, terminated)
		next := r.waitRestoreJob(t, ctx, replacement, datapb.CopySegmentJobState_CopySegmentJobExecuting)
		require.NotEqual(t, terminated.GetCollectionId(), next.GetCollectionId())
		r.waitRestorePin(t, ctx, info.GetId(), replacement, true)
	}
	// Both jobs are already durable, but neither copy has yet completed.
	configureSnapshotReplication(t, ctx, b, a)
	for _, r := range both {
		r.AddDataNode()
	}
	for _, r := range both {
		r.waitRestoreJob(t, ctx, replacement, datapb.CopySegmentJobState_CopySegmentJobCompleted)
		r.waitRestorePin(t, ctx, info.GetId(), replacement, false)
	}
	status, err = b.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: target})
	require.NoError(t, merr.CheckRPCCall(status, err))
	for _, r := range both {
		r.waitRestoreRows(t, ctx, target, 508)
	}
}

// Corrupt only the test replica's top-level snapshot metadata. Restore the
// original bytes immediately after the callback has persisted its failed job.
func (r *snapshotReplica) corruptRestoreRecipe(t *testing.T, ctx context.Context, info *datapb.SnapshotInfo) func() {
	t.Helper()
	key := snapshotstorage.NormalizeSnapshotObjectPath(info.GetS3Location())
	require.True(t, strings.HasPrefix(key, r.RootPath()+"/"), "unexpected test object %q", key)
	original, err := r.ChunkManager.Read(ctx, key)
	require.NoError(t, err)
	restored := false
	restore := func() {
		if !restored {
			require.NoError(t, r.ChunkManager.Write(ctx, key, original))
			restored = true
		}
	}
	t.Cleanup(restore)
	require.NoError(t, r.ChunkManager.Write(ctx, key, []byte("invalid snapshot metadata")))
	return restore
}

func TestRestoreSnapshotFailedSecondary(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	t.Cleanup(cancel)
	a, b := newSnapshotReplica(t, ctx), newSnapshotReplica(t, ctx)
	configureSnapshotReplication(t, ctx, a, b)
	const source, name, target = "failure_source", "failure_cut", "failed_target"
	info := a.createRestoreSource(t, ctx, source, name)
	secondary := b.verifyRestoreRecipe(t, ctx, info.GetId())
	require.NotEqual(t, info.GetS3Location(), secondary.GetS3Location())
	failSecondary := func() int64 {
		repair := b.corruptRestoreRecipe(t, ctx, secondary)
		jobID := a.restore(t, ctx, source, name, target)
		failed := b.waitRestoreJob(t, ctx, jobID, datapb.CopySegmentJobState_CopySegmentJobFailed)
		require.NotEmpty(t, failed.GetReason())
		repair()
		b.waitRestorePin(t, ctx, info.GetId(), jobID, false)
		b.waitRestoreCollection(t, ctx, failed.GetCollectionId(), etcdpb.CollectionState_CollectionRestoreFailed)
		visible, err := b.MilvusClient.HasCollection(ctx, &milvuspb.HasCollectionRequest{CollectionName: target})
		require.NoError(t, merr.CheckRPCCall(visible, err))
		require.False(t, visible.GetValue())
		primary := a.waitRestoreJob(t, ctx, jobID, datapb.CopySegmentJobState_CopySegmentJobCompleted)
		require.Equal(t, primary.GetCollectionId(), failed.GetCollectionId())
		return jobID
	}
	id := failSecondary()
	failed := b.waitRestoreJob(t, ctx, id, datapb.CopySegmentJobState_CopySegmentJobFailed)
	status, err := a.MilvusClient.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{CollectionName: target, PartitionName: "post_failure"})
	require.NoError(t, merr.CheckRPCCall(status, err))
	status, err = a.MilvusClient.DropPartition(ctx, &milvuspb.DropPartitionRequest{CollectionName: target, PartitionName: "post_failure"})
	require.NoError(t, merr.CheckRPCCall(status, err))
	snap, err := a.MilvusClient.CreateSnapshot(ctx, &milvuspb.CreateSnapshotRequest{CollectionName: target, Name: "post_failure_barrier"})
	require.NoError(t, merr.CheckRPCCall(snap, err))
	status, err = a.MilvusClient.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: target})
	require.NoError(t, merr.CheckRPCCall(status, err))
	for _, r := range []*snapshotReplica{a, b} {
		r.waitRestoreCollection(t, ctx, failed.GetCollectionId(), etcdpb.CollectionState_CollectionDropping)
	}
	// A second failed target must remain hidden and droppable even if the
	// secondary loses its primary and takes over without a planned switch.
	id = failSecondary()
	failed = b.waitRestoreJob(t, ctx, id, datapb.CopySegmentJobState_CopySegmentJobFailed)
	b.forcePromote(t, ctx)
	state, err := b.MilvusClient.GetRestoreSnapshotState(ctx, &milvuspb.GetRestoreSnapshotStateRequest{JobId: id})
	require.NoError(t, merr.CheckRPCCall(state, err))
	require.Equal(t, milvuspb.RestoreSnapshotState_RestoreSnapshotFailed, state.GetInfo().GetState())
	description, err := b.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: target})
	require.ErrorIs(t, merr.CheckRPCCall(description, err), merr.ErrCollectionNotFound)
	status, err = b.MilvusClient.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: target})
	require.NoError(t, merr.CheckRPCCall(status, err))
	b.waitRestoreCollection(t, ctx, failed.GetCollectionId(), etcdpb.CollectionState_CollectionDropping)
}
