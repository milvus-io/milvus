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

package datacoord

import (
	"context"
	"net/url"
	"path"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestShardSplitCASAndPagedRecovery(t *testing.T) {
	ctx := context.Background()
	c, _ := newEtcdRecordCatalog(t)
	task := &datapb.ShardSplitTaskInfo{CollectionId: 73, TaskId: 10, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}
	require.NoError(t, c.SaveShardSplitTask(ctx, nil, task, nil))
	other := proto.Clone(task).(*datapb.ShardSplitTaskInfo)
	other.TaskId++
	require.Error(t, c.SaveShardSplitTask(ctx, nil, other, nil))
	latest, err := c.ActiveShardSplit(ctx, 73)
	require.NoError(t, err)
	require.True(t, proto.Equal(task, latest))
	activating := proto.Clone(task).(*datapb.ShardSplitTaskInfo)
	activating.State = datapb.ShardSplitTaskState_ShardSplitSwitching
	require.NoError(t, c.SaveShardSplitTask(ctx, task, activating, nil))
	version := &viewpb.DataVersion{StreamingVersion: 8, CompactVersion: 2}
	draining := proto.Clone(activating).(*datapb.ShardSplitTaskInfo)
	draining.State = datapb.ShardSplitTaskState_ShardSplitDraining
	draining.SwitchTimeTick = 15
	view := &viewpb.DataViewOfCollection{CollectionId: 73, DataVersion: version, Shards: []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("x", 700000)}}}
	require.Error(t, c.SaveShardSplitTask(ctx, task, draining, view))
	// CAS failure must clean up orphan chunk pages staged by prepareDataView.
	dvKeys, _, err := c.MetaKv.LoadWithPrefix(ctx, metastore.DataViewType.Root+"/73/")
	require.NoError(t, err)
	require.Empty(t, dvKeys)
	chunkKeys, _, err := c.MetaKv.LoadWithPrefix(ctx, viewChunkRoot+"/73/")
	require.NoError(t, err)
	require.Empty(t, chunkKeys)
	views, err := metastore.ListValues[*viewpb.DataViewOfCollection](ctx, c, metastore.DataViewType, []string{"73"})
	require.NoError(t, err)
	require.Empty(t, views)
	require.NoError(t, c.SaveShardSplitTask(ctx, activating, draining, view))
	require.NoError(t, c.SaveShardSplitTask(ctx, activating, draining, view))
	views, err = metastore.ListValues[*viewpb.DataViewOfCollection](ctx, c, metastore.DataViewType, []string{"73"})
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(view, views[0]))
	all, err := c.ListShardSplitTasks(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	done := proto.Clone(draining).(*datapb.ShardSplitTaskInfo)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, c.SaveShardSplitTask(ctx, draining, done, nil))
	latest, err = c.ActiveShardSplit(ctx, 73)
	require.NoError(t, err)
	require.Nil(t, latest)
	require.NoError(t, c.SaveShardSplitTask(ctx, nil, other, nil))
}

func TestShardSplitPagedViewIntegrityAndCleanup(t *testing.T) {
	ctx := context.Background()
	c, _ := newEtcdRecordCatalog(t)
	v := &viewpb.DataViewOfCollection{CollectionId: 19, DataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1}, Shards: []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("x", 800000)}}}
	require.NoError(t, c.Update(ctx, metastore.SaveDataView(v)))
	// Root prefix coord/dv/ holds only the 1 root pointer; chunks live under sibling coord/dv-chunk/.
	dvKeys, _, err := c.MetaKv.LoadWithPrefix(ctx, metastore.DataViewType.Root+"/19/")
	require.NoError(t, err)
	require.Len(t, dvKeys, 1)
	chunkKeys, _, err := c.MetaKv.LoadWithPrefix(ctx, viewChunkRoot+"/19/")
	require.NoError(t, err)
	require.Greater(t, len(chunkKeys), 1)
	root := rootPrefix(c.metaRootpath)
	require.NoError(t, c.MetaKv.Save(ctx, strings.TrimPrefix(chunkKeys[0], root), "corrupt"))
	_, err = metastore.ListDataViews(ctx, c)
	require.Error(t, err)
	require.NoError(t, c.Update(ctx, metastore.DropDataView(19, v.DataVersion)))
	dvKeys, _, err = c.MetaKv.LoadWithPrefix(ctx, metastore.DataViewType.Root+"/19/")
	require.NoError(t, err)
	require.Empty(t, dvKeys)
	chunkKeys, _, err = c.MetaKv.LoadWithPrefix(ctx, viewChunkRoot+"/19/")
	require.NoError(t, err)
	require.Empty(t, chunkKeys)
}

func TestRetiredPagedViewAfterInterruptedGC(t *testing.T) {
	c, _ := newEtcdRecordCatalog(t)
	ctx := t.Context()
	v := &viewpb.DataViewOfCollection{CollectionId: 73, DataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1}, Shards: []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("x", 800000)}}}
	neighbor := proto.CloneOf(v)
	neighbor.DataVersion.CompactVersion = 10
	require.NoError(t, c.Update(ctx, metastore.SaveDataView(v)))
	require.NoError(t, c.Update(ctx, metastore.SaveDataView(neighbor)))
	key, err := recordKey(metastore.DataViewType, metastore.DataViewType.Coordinate(v))
	require.NoError(t, err)
	// Stop after the first durable transaction, before its final acknowledgement.
	require.NoError(t, c.MetaKv.MultiSaveAndRemoveWithPrefix(ctx, map[string]string{key: retiredViewRoot}, []string{viewChunkKeyPrefix(key)}))
	views, err := metastore.ListValues[*viewpb.DataViewOfCollection](ctx, c, metastore.DataViewType, []string{"73"})
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(neighbor, views[0]))
	_, err = c.MetaKv.Load(ctx, key)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	require.NoError(t, c.Update(ctx, metastore.DropDataViews(73)))
	chunkKeys, _, err := c.MetaKv.LoadWithPrefix(ctx, viewChunkRoot+"/73/")
	require.NoError(t, err)
	require.Empty(t, chunkKeys)
}

func TestPagedViewMultiDigitChunksRevisionPinnedAndEmbedEtcdRemover(t *testing.T) {
	var _ txn.KeysAndPrefixesRemover = (*etcdkv.EmbedEtcdKV)(nil)
	ctx := t.Context()
	c, _ := newEtcdRecordCatalog(t)

	// >= 12 pages (> 6 MB) exercises lexicographic vs numeric page index ordering ("10", "11" vs "2")
	// and revision-pinned reads even after DropDataView deletes the latest keys.
	var shards []*viewpb.DataViewOfShard
	for i := 0; i < 12; i++ {
		shards = append(shards, &viewpb.DataViewOfShard{
			Vchannel: strings.Repeat(string(rune('a'+i)), viewPageBytes+1024),
		})
	}
	big := &viewpb.DataViewOfCollection{
		CollectionId: 88,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 3, CompactVersion: 4},
		Shards:       shards,
	}
	require.NoError(t, c.Update(ctx, metastore.SaveDataView(big)))

	gotVal, rev, err := c.Get(ctx, metastore.DataViewType, []string{"88", "versions", "3", "4"})
	require.NoError(t, err)
	require.Positive(t, rev)
	require.True(t, proto.Equal(big, gotVal.(*viewpb.DataViewOfCollection)))

	// Delete the view and its coord/dv-chunk/ pages at rev+1, then list at pinned rev:
	// readViewPagesAt must read all 12 chunks from etcd MVCC at rev!
	require.NoError(t, c.Update(ctx, metastore.DropDataView(88, big.DataVersion)))
	pinnedList, err := c.List(ctx, metastore.DataViewType, []string{"88"}, metastore.ListOptions{Revision: rev})
	require.NoError(t, err)
	require.Len(t, pinnedList.Values, 1)
	require.True(t, proto.Equal(big, pinnedList.Values[0].(*viewpb.DataViewOfCollection)))

	// Exercise EmbedEtcdKV.MultiSaveAndRemoveKeysAndPrefixes directly.
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenPeerUrls = cfg.ListenClientUrls
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	ekv, err := etcdkv.NewEmbededEtcdKV(cfg, path.Join("unittest/embed-kv", "m2"))
	require.NoError(t, err)
	t.Cleanup(ekv.Close)

	embedCat := NewCatalog(ekv, "unittest/embed-kv/m2")
	smallPaged := &viewpb.DataViewOfCollection{
		CollectionId: 91,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1},
		Shards:       []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("z", viewPageBytes+4096)}},
	}
	require.NoError(t, embedCat.Update(ctx, metastore.SaveDataView(smallPaged)))
	require.NoError(t, ekv.Save(ctx, "guard", "ok"))
	txnErr := ekv.MultiSaveAndRemoveKeysAndPrefixes(ctx, map[string]string{"x": "1"}, nil, nil, predicates.ValueEqual("guard", "wrong"))
	require.True(t, errors.Is(txnErr, predicates.ErrNotMet))
	// Atomic delete via EmbedEtcdKV's KeysAndPrefixesRemover removes root and chunks in 1 txn without leaving retiredViewRoot.
	require.NoError(t, embedCat.Update(ctx, metastore.DropDataView(91, smallPaged.DataVersion)))
	remDV, _, err := ekv.LoadWithPrefix(ctx, metastore.DataViewType.Root+"/91/")
	require.NoError(t, err)
	require.Empty(t, remDV)
	remChunks, _, err := ekv.LoadWithPrefix(ctx, viewChunkRoot+"/91/")
	require.NoError(t, err)
	require.Empty(t, remChunks)

	// Exercise pageScanner chunk integrity checks (unexpected extra key, wrong page length, missing page).
	integView := &viewpb.DataViewOfCollection{
		CollectionId: 92,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1},
		Shards:       []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("q", viewPageBytes+2048)}},
	}
	require.NoError(t, c.Update(ctx, metastore.SaveDataView(integView)))
	c92Chunks, _, err := c.MetaKv.LoadWithPrefix(ctx, viewChunkRoot+"/92/")
	require.NoError(t, err)
	require.Len(t, c92Chunks, 2)
	root := rootPrefix(c.metaRootpath)
	page1Rel := strings.TrimPrefix(c92Chunks[1], root)
	page1Orig, err := c.MetaKv.Load(ctx, page1Rel)
	require.NoError(t, err)
	extraKey := page1Rel + "x"
	require.NoError(t, c.MetaKv.Save(ctx, extraKey, "unexpected"))
	_, _, err = c.Get(ctx, metastore.DataViewType, []string{"92", "versions", "1", "1"})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, c.MetaKv.Remove(ctx, extraKey))

	require.NoError(t, c.MetaKv.Save(ctx, page1Rel, "short"))
	_, _, err = c.Get(ctx, metastore.DataViewType, []string{"92", "versions", "1", "1"})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	require.NoError(t, c.MetaKv.Remove(ctx, page1Rel))
	_, _, err = c.Get(ctx, metastore.DataViewType, []string{"92", "versions", "1", "1"})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	require.NoError(t, c.MetaKv.Save(ctx, page1Rel, page1Orig))
	restored, _, err := c.Get(ctx, metastore.DataViewType, []string{"92", "versions", "1", "1"})
	require.NoError(t, err)
	require.True(t, proto.Equal(integView, restored.(*viewpb.DataViewOfCollection)))

	// Exercise non-pageScanner fallback in readViewPagesAt using memory KV.
	memKV := newCatalogCompactionTargetMemoryKV()
	memCat := NewCatalog(memKV, "")
	memPaged := &viewpb.DataViewOfCollection{
		CollectionId: 93,
		DataVersion:  &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1},
		Shards:       []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("m", viewPageBytes+4096)}},
	}
	require.NoError(t, memCat.Update(ctx, metastore.SaveDataView(memPaged)))
	memGot, _, err := memCat.Get(ctx, metastore.DataViewType, []string{"93", "versions", "2", "1"})
	require.NoError(t, err)
	require.True(t, proto.Equal(memPaged, memGot.(*viewpb.DataViewOfCollection)))
	memChunks, _, err := memKV.LoadWithPrefix(ctx, viewChunkRoot+"/93/")
	require.NoError(t, err)
	require.Len(t, memChunks, 2)
	require.NoError(t, memKV.Save(ctx, memChunks[1], "badlen"))
	_, _, err = memCat.Get(ctx, metastore.DataViewType, []string{"93", "versions", "2", "1"})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, memKV.Remove(ctx, memChunks[1]))
	_, _, err = memCat.Get(ctx, metastore.DataViewType, []string{"93", "versions", "2", "1"})
	require.Error(t, err)
}

func TestActiveSplitRecoveryRejectsInvalidPointer(t *testing.T) {
	c, _ := newEtcdRecordCatalog(t)
	ctx := t.Context()
	require.NoError(t, c.MetaKv.Save(ctx, splitActiveKey(8), "invalid-task-id"))
	_, err := c.ActiveShardSplit(ctx, 8)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, c.MetaKv.Save(ctx, splitActiveKey(8), "9"))
	_, err = c.ActiveShardSplit(ctx, 8)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
}
