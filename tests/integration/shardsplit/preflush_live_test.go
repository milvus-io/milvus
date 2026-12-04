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
	"fmt"
	"os"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestLiveSplitWaitsForPreflushBatchAndWarmViews(t *testing.T) {
	collection, blocked, release := startSplitL0Relay(t)
	c := connect(t, false, true)
	t.Cleanup(release)
	ctx := t.Context()
	n := c.threshold + c.threshold/2
	c.write(t, 0, n, false)
	c.flush(t)
	// Both mutations occur after Prepare and before the source flush.
	var task *datapb.ShardSplitTaskInfo
	require.Eventually(t, func() bool {
		tasks, err := c.tasks(ctx)
		if err != nil || len(tasks) == 0 || tasks[0].GetState() != datapb.ShardSplitTaskState_ShardSplitPreSplitCompacting {
			return false
		}
		task = tasks[0]
		return true
	}, time.Minute, 50*time.Millisecond)
	c.write(t, n, n+12, false)
	collection.Store(c.id)
	_, err := c.do(ctx, "entities/delete", object{"filter": "id == 0"}, "")
	require.NoError(t, err)
	select {
	case obj := <-blocked:
		t.Logf("held preflush L0 PUT %s", obj)
	case <-time.After(45 * time.Second):
		t.Fatal("preflush delete did not reach the local object store")
	}
	sourceKey := path.Join(c.root, "streamingnode-meta/wal", funcutil.ToPhysicalChannel(task.SourceVchannel), "vchannel", task.SourceVchannel)
	taskKey := path.Join(c.root, metautil.ShardSplitTaskKey(c.id, task.TaskId))
	read := func(key string, m proto.Message, opts ...clientv3.OpOption) int64 {
		t.Helper()
		r, err := c.etcd.Get(ctx, key, opts...)
		require.NoError(t, err)
		require.Len(t, r.Kvs, 1, "metadata %s", key)
		require.NoError(t, proto.Unmarshal(r.Kvs[0].Value, m))
		return r.Header.Revision
	}
	var source streamingpb.VChannelMeta
	require.Eventually(t, func() bool {
		read(sourceKey, &source)
		return source.GetSplit().GetPreflush().GetRound() == 1
	}, time.Minute, 100*time.Millisecond)
	receipt := proto.CloneOf(source.GetSplit().GetPreflush())
	cut := receipt.GetTimeTick()
	require.NotZero(t, cut)
	require.NotEmpty(t, receipt.GetSealedSegmentIds())
	require.Less(t, source.GetTransformMaterializedTimeTick(), cut)
	// New source writes stay available after the immutable cut while its delete
	// artifact remains blocked. They must not become members of this batch.
	c.write(t, n+12, n+32, false)
	var held datapb.ShardSplitTaskInfo
	for i := 0; i < 6; i++ {
		read(taskKey, &held)
		require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, held.GetState())
		require.Zero(t, held.GetFenceTimeTick())
		require.Nil(t, held.GetPreflushDataviewVersion())
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("source cut %d held with W=%d, sealed IDs=%v; 20 new rows accepted before Fence", cut, source.GetTransformMaterializedTimeTick(), receipt.GetSealedSegmentIds())
	if held.GetReplicateTopologyVersion() != 0 {
		// Only the primary object store is held. Keep the already-ready peer
		// connected beyond the entire secondary confirmation deadline.
		deadline := time.UnixMilli(held.GetSecondaryWaitDeadlineUnixMillis()).Add(1200 * time.Millisecond)
		require.Less(t, time.Until(deadline), time.Minute, "use a short secondaryWaitTimeout for this fixture")
		for time.Now().Before(deadline) {
			read(taskKey, &held)
			require.Equal(t, datapb.ShardSplitTaskState_ShardSplitSyncingSecondary, held.GetState())
			time.Sleep(200 * time.Millisecond)
		}
		t.Logf("ready replica stayed connected past deadline %d while the primary batch was held", held.GetSecondaryWaitDeadlineUnixMillis())
	}
	startRevision := read(taskKey, &held)
	release()
	var fenceRev int64
	watchCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
watch:
	for batch := range c.etcd.Watch(watchCtx, taskKey, clientv3.WithRev(startRevision+1)) {
		require.NoError(t, batch.Err())
		for _, event := range batch.Events {
			require.NoError(t, proto.Unmarshal(event.Kv.Value, &held))
			if held.GetState() == datapb.ShardSplitTaskState_ShardSplitFencing {
				fenceRev = event.Kv.ModRevision
				break watch
			}
		}
	}
	require.Positive(t, fenceRev)
	require.Equal(t, cut, held.GetPreflushTimeTick())
	pinned := held.GetPreflushDataviewVersion()
	require.NotNil(t, pinned)
	atFence := clientv3.WithRev(fenceRev)
	// Inspect the catalog at the revision that authorized Fencing, before any
	// final fence bake or adoption can update these manifests and QV states.
	var dv viewpb.DataViewOfCollection
	read(path.Join(c.root, fmt.Sprintf("coord/dv/%d/versions/%d/%d", c.id, pinned.GetStreamingVersion(), pinned.GetCompactVersion())), &dv, atFence)
	covered := map[int64]string{}
	for _, sh := range dv.GetShards() {
		if !sh.GetSplitPrewarm() {
			continue
		}
		require.Contains(t, task.TargetVchannels, sh.GetVchannel())
		for _, p := range sh.GetPartitions() {
			for i, id := range p.GetSegmentIds() {
				require.GreaterOrEqual(t, p.GetSegmentTransformStartAfterTimeticks()[i], cut)
				covered[id] = sh.GetVchannel()
			}
		}
	}
	require.GreaterOrEqual(t, len(covered), 2)
	// A normal sort can replace a sealed ID before it becomes loadable. Trace
	// the published bases through their actual physical input lineage.
	segments, err := c.etcd.Get(ctx, path.Join(c.root, "datacoord-meta/s", strconv.FormatInt(c.id, 10))+"/", clientv3.WithPrefix(), atFence)
	require.NoError(t, err)
	parents := map[int64][]int64{}
	for _, kv := range segments.Kvs {
		var seg datapb.SegmentInfo
		require.NoError(t, proto.Unmarshal(kv.Value, &seg))
		parents[seg.GetID()] = seg.GetCompactionFrom()
	}
	lineage := map[int64]bool{}
	var visit func(int64)
	visit = func(id int64) {
		if lineage[id] {
			return
		}
		lineage[id] = true
		for _, parent := range parents[id] {
			visit(parent)
		}
	}
	for id := range covered {
		visit(id)
	}
	for _, id := range receipt.GetSealedSegmentIds() {
		require.True(t, lineage[id], "sealed input %d missing from prewarm", id)
	}
	r, err := c.etcd.Get(ctx, path.Join(c.root, "coord/qv", strconv.FormatInt(c.id, 10))+"/", clientv3.WithPrefix(), atFence)
	require.NoError(t, err)
	up := map[string]bool{}
	for _, kv := range r.Kvs {
		var qv viewpb.QueryViewOfShard
		require.NoError(t, proto.Unmarshal(kv.Value, &qv))
		m := qv.GetMeta()
		if m.GetSplitPrewarm() && m.GetState() == viewpb.QueryViewState_QueryViewStateUp && qviews.FromProtoDataVersion(m.GetVersion().GetDataVersion()).GTE(qviews.FromProtoDataVersion(pinned)) {
			up[m.GetVchannel()] = true
		}
	}
	for _, target := range task.TargetVchannels {
		require.True(t, up[target], target)
	}
	t.Logf("Fencing authorized at etcd revision %d after prewarm %d/%d with %d baked bases and both targets Up", fenceRev, pinned.GetStreamingVersion(), pinned.GetCompactVersion(), len(covered))
	done := c.await(t, 1, nil)[0]
	require.Greater(t, done.GetFenceTimeTick(), cut)
	rows, err := c.query(ctx, fmt.Sprintf("id == 0 or (id >= %d and id < %d)", n, n+32), "id")
	require.NoError(t, err)
	require.Len(t, rows, 32)
	keys := map[string]bool{}
	for _, r := range rows {
		keys[fmt.Sprint(r["id"])] = true
	}
	for id := n; id < n+32; id++ {
		require.True(t, keys[strconv.Itoa(id)], "PK %d", id)
	}
	if held.GetReplicateTopologyVersion() != 0 {
		replica := *c
		replica.uri, replica.root = os.Getenv("MILVUS_SPLIT_REPLICA_URI"), os.Getenv("MILVUS_SPLIT_REPLICA_META_ROOT")
		require.NotEmpty(t, replica.uri)
		require.NotEmpty(t, replica.root)
		replica.token = os.Getenv("MILVUS_SPLIT_REPLICA_TOKEN")
		replica.etcd, err = clientv3.New(clientv3.Config{Endpoints: []string{os.Getenv("MILVUS_SPLIT_REPLICA_ETCD")}, DialTimeout: 5 * time.Second})
		require.NoError(t, err)
		defer replica.etcd.Close()
		local := replica.await(t, 1, nil)[0]
		require.Equal(t, task.TaskId, local.GetTaskId())
		require.Zero(t, local.GetPreflushCount())
		require.NotZero(t, local.GetFenceTimeTick())
		t.Logf("standby completed local adoption at fence %d without a replica preflush", local.GetFenceTimeTick())
	}
}
