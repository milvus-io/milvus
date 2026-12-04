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

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (m *dataViewMetaKV) Load(_ context.Context, key string) (string, error) {
	v, ok := m.values[key]
	if !ok {
		return "", merr.ErrIoKeyNotFound
	}
	return v, nil
}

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
	fencing := proto.Clone(task).(*datapb.ShardSplitTaskInfo)
	fencing.State = datapb.ShardSplitTaskState_ShardSplitFencing
	fencing.FenceTimeTick = 15
	require.NoError(t, c.SaveShardSplitTask(ctx, task, fencing, nil))
	version := &viewpb.DataVersion{StreamingVersion: 8, CompactVersion: 2}
	activating := proto.Clone(fencing).(*datapb.ShardSplitTaskInfo)
	activating.State = datapb.ShardSplitTaskState_ShardSplitActivating
	activating.TargetDataviewVersion = version
	view := &viewpb.DataViewOfCollection{CollectionId: 73, DataVersion: version, Shards: []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("x", 700000)}}}
	require.Error(t, c.SaveShardSplitTask(ctx, task, activating, view))
	views, err := c.ListDataViews(ctx, 73)
	require.NoError(t, err)
	require.Empty(t, views)
	require.NoError(t, c.SaveShardSplitTask(ctx, fencing, activating, view))
	require.NoError(t, c.SaveShardSplitTask(ctx, fencing, activating, view))
	views, err = c.ListDataViews(ctx, 73)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(view, views[0]))
	all, err := c.ListShardSplitTasks(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	done := proto.Clone(activating).(*datapb.ShardSplitTaskInfo)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, c.SaveShardSplitTask(ctx, activating, done, nil))
	latest, err = c.ActiveShardSplit(ctx, 73)
	require.NoError(t, err)
	require.Nil(t, latest)
	require.NoError(t, c.SaveShardSplitTask(ctx, nil, other, nil))
}

func TestShardSplitPagedViewIntegrityAndCleanup(t *testing.T) {
	ctx := context.Background()
	store := newDataViewMetaKV()
	c := NewCatalog(store, "", "")
	v := &viewpb.DataViewOfCollection{CollectionId: 19, DataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1}, Shards: []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("x", 800000)}}}
	require.NoError(t, c.SaveDataView(ctx, v))
	require.Greater(t, len(store.values), 1)
	for k := range store.values {
		if strings.Contains(k, "/chunk/") {
			store.values[k] = "corrupt"
			break
		}
	}
	_, err := c.ListAllDataViews(ctx)
	require.Error(t, err)
	require.NoError(t, c.DropDataView(ctx, 19, v.DataVersion))
	require.Empty(t, store.values)
}

func TestRetiredPagedViewAfterInterruptedGC(t *testing.T) {
	c, _ := newEtcdRecordCatalog(t)
	ctx := t.Context()
	v := &viewpb.DataViewOfCollection{CollectionId: 73, DataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1}, Shards: []*viewpb.DataViewOfShard{{Vchannel: strings.Repeat("x", 800000)}}}
	neighbor := proto.CloneOf(v)
	neighbor.DataVersion.CompactVersion = 10
	require.NoError(t, c.SaveDataView(ctx, v))
	require.NoError(t, c.SaveDataView(ctx, neighbor))
	key := buildDataViewVersionKey(73, 2, 1)
	// Stop after the first durable transaction, before its final acknowledgement.
	require.NoError(t, c.MetaKv.MultiSaveAndRemoveWithPrefix(ctx, map[string]string{key: retiredViewRoot}, []string{key + "/chunk/"}))
	views, err := c.ListDataViews(ctx, 73)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(neighbor, views[0]))
	_, err = c.MetaKv.Load(ctx, key)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	require.NoError(t, c.DropDataView(ctx, 73, neighbor.DataVersion))
}

func TestAdoptionRecoveryValidatesCommittedPagesAndSegmentBase(t *testing.T) {
	ctx := t.Context()
	c, _ := newEtcdRecordCatalog(t)
	task := &datapb.ShardSplitTaskInfo{CollectionId: 73, TaskId: 10, SourceVchannel: "source", TargetVchannels: []string{"left", "right"}}
	require.NoError(t, c.SaveShardSplitTask(ctx, nil, task, nil))
	before := &datapb.SegmentInfo{ID: 31, CollectionID: 73, PartitionID: 9, InsertChannel: "source", SplitTargetVchannel: "right", DataVersion: 3, ManifestPath: "manifest-v3"}
	chunk := &datapb.ShardSplitAdoptChunk{
		AdoptedSegmentIds: map[string]*datapb.Int64List{"right": {Values: []int64{31}}},
		SegmentBases:      map[int64]*datapb.ShardSplitSegmentBase{31: {DataVersion: 3, ManifestPath: "manifest-v3"}},
	}
	sum, err := c.StageAdoption(ctx, task, []*datapb.ShardSplitAdoptChunk{chunk})
	require.NoError(t, err)
	next := proto.CloneOf(task)
	next.State = datapb.ShardSplitTaskState_ShardSplitActivating
	next.AdoptChunkCount, next.AdoptManifestChecksum = 1, sum
	version := &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 1}
	next.TargetDataviewVersion = version
	require.NoError(t, c.SaveShardSplitTask(ctx, task, next, &viewpb.DataViewOfCollection{CollectionId: 73, DataVersion: version}))
	recovered := proto.CloneOf(before)
	require.NoError(t, c.restoreAdoption(ctx, 73, []*datapb.SegmentInfo{recovered}))
	require.Equal(t, "right", recovered.GetInsertChannel())
	require.Empty(t, recovered.GetSplitTargetVchannel())
	// A stale cleanup cannot replace a manifest change that happened after staging.
	advanced := proto.CloneOf(before)
	advanced.ManifestPath = "manifest-v4"
	require.ErrorIs(t, c.restoreAdoption(ctx, 73, []*datapb.SegmentInfo{advanced}), merr.ErrDataIntegrity)
	require.Equal(t, "source", advanced.GetInsertChannel())
	require.Equal(t, "manifest-v4", advanced.GetManifestPath())
	pageKey := adoptionChunkPrefix(task) + sum + "/0"
	for _, test := range []struct {
		name   string
		change func(*datapb.ShardSplitAdoptChunk)
	}{
		{"wrong ordinal", func(p *datapb.ShardSplitAdoptChunk) { p.ChunkIndex++ }},
		{"different valid payload", func(p *datapb.ShardSplitAdoptChunk) { p.DroppedL0SegmentIds = []int64{7} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := proto.CloneOf(chunk)
			test.change(p)
			bytes, err := proto.Marshal(p)
			require.NoError(t, err)
			require.NoError(t, c.MetaKv.Save(ctx, pageKey, string(bytes)))
			_, err = c.ReadAdoption(ctx, next)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
	require.NoError(t, c.MetaKv.Remove(ctx, pageKey))
	_, err = c.ReadAdoption(ctx, next)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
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
