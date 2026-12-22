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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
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
	chunkKeys, _, err := c.MetaKv.LoadWithPrefix(ctx, metastore.DataViewType.Root+"/73/")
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
	keys, _, err := c.MetaKv.LoadWithPrefix(ctx, metastore.DataViewType.Root+"/19/")
	require.NoError(t, err)
	require.Greater(t, len(keys), 1)
	root := rootPrefix(c.metaRootpath)
	for _, k := range keys {
		if strings.Contains(k, "/chunk/") {
			require.NoError(t, c.MetaKv.Save(ctx, strings.TrimPrefix(k, root), "corrupt"))
			break
		}
	}
	_, err = metastore.ListDataViews(ctx, c)
	require.Error(t, err)
	require.NoError(t, c.Update(ctx, metastore.DropDataView(19, v.DataVersion)))
	keys, _, err = c.MetaKv.LoadWithPrefix(ctx, metastore.DataViewType.Root+"/19/")
	require.NoError(t, err)
	require.Empty(t, keys)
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
	require.NoError(t, c.MetaKv.MultiSaveAndRemoveWithPrefix(ctx, map[string]string{key: retiredViewRoot}, []string{key + "/chunk/"}))
	views, err := metastore.ListValues[*viewpb.DataViewOfCollection](ctx, c, metastore.DataViewType, []string{"73"})
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(neighbor, views[0]))
	_, err = c.MetaKv.Load(ctx, key)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	require.NoError(t, c.Update(ctx, metastore.DropDataView(73, neighbor.DataVersion)))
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
