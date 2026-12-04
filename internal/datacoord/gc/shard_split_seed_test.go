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

package gc

import (
	"context"
	"path"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snkv "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitseed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestShardSplitSeedGCWithWALCheckpointsAndMinIO(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	root := path.Join("unittest/shard-split-seed-gc", funcutil.RandomString(16))
	cli, err := clientv3.New(clientv3.Config{Endpoints: Params.EtcdCfg.Endpoints.GetAsStrings(), DialTimeout: 3 * time.Second})
	require.NoError(t, err)
	kv := etcdkv.NewEtcdKV(cli, root)
	cfg := &Params.MinioCfg
	cm, err := storage.NewRemoteChunkManager(ctx, &objectstorage.Config{Address: cfg.Address.GetValue(), BucketName: cfg.BucketName.GetValue(), AccessKeyID: cfg.AccessKeyID.GetValue(), SecretAccessKeyID: cfg.SecretAccessKey.GetValue(), UseSSL: cfg.UseSSL.GetAsBool(), CloudProvider: cfg.CloudProvider.GetValue(), CreateBucket: true, RootPath: root})
	require.NoError(t, err)
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, cm.RemoveWithPrefix(clean, root+"/"))
		require.NoError(t, kv.RemoveWithPrefix(clean, ""))
		require.NoError(t, cli.Close())
	})
	mt := meta.NewEmptyTestMeta()
	mt.Catalog = dckv.NewCatalog(kv, root, root)
	sn := snkv.NewCataLog(kv)
	g := NewGarbageCollector(mt, nil, GcOption{Cli: cm, StreamingNodeCatalog: sn})
	t.Cleanup(g.Close)
	source := "s_31v0"
	targets := []string{"t_31v1", "u_31v2"}
	writers := make(map[string]metastore.StreamingNodeCataLog)
	for _, ch := range []string{source, targets[0], targets[1]} {
		pch := funcutil.ToPhysicalChannel(ch)
		writers[ch], err = sn.ClaimRecoveryWriter(ctx, pch, 1)
		require.NoError(t, err)
	}
	checkpoint := func(ch string, tick uint64, base *streamingpb.VChannelMeta) {
		t.Helper()
		snapshot := &metastore.WALRecoverySnapshot{}
		if tick != 0 {
			snapshot.ConsumeCheckpoint = &streamingpb.WALCheckpoint{TimeTick: tick}
		}
		if base != nil {
			snapshot.VChannelBaseMetas = map[string]*streamingpb.VChannelMeta{ch: base}
		}
		require.NoError(t, writers[ch].SaveRecoverySnapshot(ctx, funcutil.ToPhysicalChannel(ch), snapshot))
	}
	task := &datapb.ShardSplitTaskInfo{TaskId: 101, CollectionId: 31, SourceVchannel: source, TargetVchannels: targets, State: datapb.ShardSplitTaskState_ShardSplitFencing, FenceTimeTick: 60}
	saveSeed := func(id int64, src string, tick uint64) string {
		t.Helper()
		b, err := proto.Marshal(&streamingpb.IdempotencySeed{CollectionId: 31, TaskId: id, SourceVchannel: src, FenceTimeTick: tick})
		require.NoError(t, err)
		key := splitseed.Key(cm.RootPath(), 31, id)
		require.NoError(t, cm.Write(ctx, key, b))
		return key
	}
	gcAndCheck := func(key string, want bool) {
		t.Helper()
		g.recycleShardSplitSeeds(ctx, nil)
		got, err := cm.Exist(ctx, key)
		require.NoError(t, err)
		require.Equal(t, want, got, key)
	}
	countReceipts := func(want int) {
		t.Helper()
		rs, err := mt.Catalog.ListShardSplitSeedGC(ctx, 31)
		require.NoError(t, err)
		require.Len(t, rs, want)
	}
	base := func(ch string) *streamingpb.VChannelMeta {
		return &streamingpb.VChannelMeta{Vchannel: ch, State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 31}, CheckpointTimeTick: 75, Split: &streamingpb.VChannelSplitState{SplitTaskId: 101, SourceVchannel: source, TargetVchannels: targets, ActivateTimeTick: 70, State: etcdpb.ShardState_ShardNormal}}
	}

	// This seed is already uploaded, but Fencing still needs it.
	require.NoError(t, mt.SaveShardSplitTask(ctx, nil, task))
	key := saveSeed(101, source, 60)
	gcAndCheck(key, true)
	done := proto.CloneOf(task)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	done.ActivateTimeTick = 70
	require.NoError(t, mt.SaveShardSplitTask(ctx, task, done))
	countReceipts(1)
	checkpoint(source, 59, nil)
	gcAndCheck(key, true)
	checkpoint(source, 60, nil)
	gcAndCheck(key, true) // Done ACK preceded the target checkpoint
	a, b := base(targets[0]), base(targets[1])
	a.IdempotencySeedRef = &streamingpb.IdempotencySeedRef{TaskId: 101, ExpireTs: 75}
	b.IdempotencySeedRef = proto.CloneOf(a.IdempotencySeedRef)
	checkpoint(a.Vchannel, 75, a)
	checkpoint(b.Vchannel, 69, b)
	a.IdempotencySeedRef = nil
	checkpoint(a.Vchannel, 76, a)
	gcAndCheck(key, true)
	b.IdempotencySeedRef = nil
	checkpoint(b.Vchannel, 0, b)
	gcAndCheck(key, true) // durable component delta, WAL replay can still see Activate
	child := &datapb.ShardSplitTaskInfo{TaskId: 102, CollectionId: 31, SourceVchannel: a.Vchannel, TargetVchannels: []string{"v_31v3", "w_31v4"}, State: datapb.ShardSplitTaskState_ShardSplitFencing}
	require.NoError(t, mt.SaveShardSplitTask(ctx, nil, child))
	checkpoint(b.Vchannel, 75, nil)
	gcAndCheck(key, true) // a later export is still admitted on this collection
	aborted := proto.CloneOf(child)
	aborted.State = datapb.ShardSplitTaskState_ShardSplitAborted
	require.NoError(t, mt.SaveShardSplitTask(ctx, child, aborted))
	a.Split = &streamingpb.VChannelSplitState{SplitTaskId: 102, SourceVchannel: a.Vchannel, PrepareTimeTick: 80, State: etcdpb.ShardState_ShardNormal}
	a.CheckpointTimeTick = 85
	checkpoint(a.Vchannel, 85, a)
	// An unreadable target snapshot prevents deletion even after both references expired.
	baseKey := path.Join(snkv.MetaPrefix, snkv.DirectoryWAL, funcutil.ToPhysicalChannel(b.Vchannel), snkv.DirectoryVChannel, b.Vchannel)
	valid, err := kv.Load(ctx, baseKey)
	require.NoError(t, err)
	require.NoError(t, kv.Save(ctx, baseKey, "corrupt WAL base"))
	gcAndCheck(key, true)
	countReceipts(1)
	require.NoError(t, kv.Save(ctx, baseKey, valid))
	b.Split.ActivateTimeTick = 0
	checkpoint(b.Vchannel, 0, b)
	gcAndCheck(key, true) // a component delta without local Activate cannot authorize reclamation
	b.Split.ActivateTimeTick = 70
	checkpoint(b.Vchannel, 0, b)
	pause := NewGCPauseRecords()
	_, err = pause.Insert("collection snapshot", time.Now().Add(time.Hour))
	require.NoError(t, err)
	g.PausedCollection.Insert(31, pause)
	gcAndCheck(key, true)
	g.PausedCollection.Remove(31)
	other := saveSeed(999, source, 60)
	saveSeed(101, "foreign_31v0", 60)
	gcAndCheck(key, true) // object identity must agree with the local WAL
	require.NoError(t, cm.Write(ctx, key, []byte("invalid local seed")))
	gcAndCheck(key, true)
	saveSeed(101, source, 60)
	gcAndCheck(key, false)
	gcAndCheck(other, true)
	countReceipts(0)

	// Drop preempts an ambiguous Fence. Its actual source WAL Drop position
	// bounds any delayed Export, even though the task never recorded a fence.
	task = proto.CloneOf(task)
	task.TaskId, task.FenceTimeTick, task.CollectionDropping = 103, 0, true
	require.NoError(t, mt.SaveShardSplitTask(ctx, nil, task))
	drop := map[string]uint64{source: 100, targets[0]: 120, targets[1]: 130}
	require.NoError(t, mt.CompleteDroppedShardSplit(ctx, 31, nil))
	gcAndCheck(splitseed.Key(cm.RootPath(), 31, 103), false)
	countReceipts(1) // no evidence on the local source yet
	require.NoError(t, mt.CompleteDroppedShardSplit(ctx, 31, drop))
	countReceipts(1)
	gcAndCheck(splitseed.Key(cm.RootPath(), 31, 103), false)
	countReceipts(1) // retain receipt until a possibly delayed PUT finishes
	key = saveSeed(103, source, 98)
	require.NoError(t, mt.CompleteDroppedShardSplit(ctx, 31, drop)) // duplicate ACK after removal of the active root
	checkpoint(source, 100, nil)
	a, b = base(targets[0]), base(targets[1])
	a.State, b.State = streamingpb.VChannelState_VCHANNEL_STATE_DROPPED, streamingpb.VChannelState_VCHANNEL_STATE_DROPPED
	a.IdempotencySeedRef = &streamingpb.IdempotencySeedRef{TaskId: 103, ExpireTs: 170}
	checkpoint(a.Vchannel, 120, a)
	checkpoint(b.Vchannel, 129, b)
	gcAndCheck(key, true)
	a.IdempotencySeedRef = nil
	checkpoint(a.Vchannel, 121, a)
	gcAndCheck(key, true)
	checkpoint(b.Vchannel, 130, nil)
	// Simulate GC retry after a process restart by reconstructing Meta/catalog.
	recovered := meta.NewEmptyTestMeta()
	recovered.Catalog = dckv.NewCatalog(kv, root, root)
	g = NewGarbageCollector(recovered, nil, GcOption{Cli: cm, StreamingNodeCatalog: snkv.NewCataLog(kv)})
	t.Cleanup(g.Close)
	gcAndCheck(key, false)
	countReceipts(0)

	// The task root is gone and the object is already removed, but Drop
	// failed to remove its adoption pages. GC must finish the outstanding
	// work before retiring the last receipt.
	done = proto.CloneOf(done)
	done.TaskId, done.State = 104, datapb.ShardSplitTaskState_ShardSplitCleaning
	require.NoError(t, mt.SaveShardSplitTask(ctx, nil, done))
	cat := mt.Catalog.(*dckv.Catalog)
	_, err = cat.StageAdoption(ctx, done, []*datapb.ShardSplitAdoptChunk{{}})
	require.NoError(t, err)
	key = saveSeed(done.TaskId, source, 60)
	failure := merr.WrapErrServiceUnavailableMsg("interrupted adoption page removal")
	fault := mockey.Mock((*dckv.Catalog).DropAdoption).Return(failure).Build()
	func() {
		defer fault.UnPatch()
		require.ErrorIs(t, mt.CompleteDroppedShardSplit(ctx, 31, drop), failure)
	}()
	require.NoError(t, cm.Remove(ctx, key))
	prefix := metautil.ShardSplitTaskKey(done.CollectionId, done.TaskId) + "/adopt-chunk/"
	hasPages, err := kv.HasPrefix(ctx, prefix)
	require.NoError(t, err)
	require.True(t, hasPages)
	gcAndCheck(key, false)
	countReceipts(0)
	hasPages, err = kv.HasPrefix(ctx, prefix)
	require.NoError(t, err)
	require.False(t, hasPages)
}
