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

package meta

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type interruptSplitCleanup struct {
	metastore.DataCoordCatalog
	remaining int
}

func (c *interruptSplitCleanup) PatchAdoptionSegment(ctx context.Context, task *datapb.ShardSplitTaskInfo, id, partition int64, target string, base *datapb.ShardSplitSegmentBase) error {
	if c.remaining == 0 {
		return context.Canceled
	}
	c.remaining--
	return c.DataCoordCatalog.PatchAdoptionSegment(ctx, task, id, partition, target, base)
}

func TestShardSplitLargeAdoptionRestart(t *testing.T) {
	ctx := t.Context()
	m, task := splitFixture(t)
	catalog := m.Catalog.(*catalogkv.Catalog)
	var bases []dataview.LoadableSegment
	owners := map[int64]string{31: "a", 32: "b"}
	// The object key fits S3's 1 KiB limit. JSON escapes each '<' in the
	// root, so its stored manifest pointer is nearly 3 KiB.
	root := strings.Repeat(strings.Repeat("<", 120)+"/", 4)
	pathFor := func(id, version int64) string {
		return packed.MarshalManifestPath(fmt.Sprintf("%sinsert_log/19/%d/%d", root, id%7+1, id), version)
	}
	for i := int64(0); i < 600; i++ {
		id := 1000 + i
		target := task.TargetVchannels[i%2]
		seg := &datapb.SegmentInfo{
			ID: id, CollectionID: 19, PartitionID: id%7 + 1, InsertChannel: "s", SplitTargetVchannel: target,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, DataVersion: 2,
			StorageVersion: storage.StorageV3, ManifestPath: pathFor(id, 2), TransformStartAfterTimetick: 60,
		}
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(seg)))
		owners[id] = target
		bases = append(bases, dataview.LoadableSegment{SegmentID: id, PartitionID: seg.PartitionID, VChannel: "s", ManifestVersion: 2, TransformStartAfterTimetick: 60})
	}
	view, commit, abort, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{CollectionID: 19, Segments: bases})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, catalog.SaveDataView(ctx, view))
	commit()
	fence := proto.CloneOf(task)
	fence.State = datapb.ShardSplitTaskState_ShardSplitFencing
	fence.FenceTimeTick = 60
	require.NoError(t, m.SaveShardSplitTask(ctx, task, fence))
	require.NoError(t, m.UpdateChannelCheckpoint(ctx, "s", &msgpb.MsgPosition{ChannelName: "s", Timestamp: 60, MsgID: []byte{1}}))
	wal := mock_metastore.NewMockStreamingNodeCataLog(t)
	wal.EXPECT().GetVChannelBase(ctx, "s", "s").Return(&streamingpb.VChannelMeta{Split: &streamingpb.VChannelSplitState{SplitTaskId: fence.TaskId, FenceTimeTick: 60}, TransformMaterializedTimeTick: 60}, nil)
	m.StreamingNodeCatalog = wal
	require.NoError(t, m.AdoptShardSplit(ctx, fence))
	active, err := m.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	chunks, err := catalog.ReadAdoption(ctx, active)
	require.NoError(t, err)
	require.Greater(t, len(chunks), 3)
	selected := make(map[int64]string)
	var advanced []int64
	for _, page := range chunks {
		require.LessOrEqual(t, proto.Size(page), 512<<10)
		require.LessOrEqual(t, len(page.GetSegmentBases()), 256)
		for owner, ids := range page.GetAdoptedSegmentIds() {
			for _, id := range ids.Values {
				require.NotContains(t, selected, id)
				selected[id] = owner
			}
		}
		// Advance a distinct target-owned segment in every durable chunk.
		ids := page.GetAdoptedSegmentIds()[task.TargetVchannels[page.GetChunkIndex()%2]].GetValues()
		require.NotEmpty(t, ids)
		advanced = append(advanced, ids[len(ids)-1])
	}
	require.Equal(t, owners, selected)
	targetView, err := m.DataViewManager.Get(ctx, 19, active.TargetDataviewVersion)
	require.NoError(t, err)
	published := map[int64]string{}
	for _, shard := range targetView.DataView().GetShards() {
		for _, part := range shard.Partitions {
			for _, id := range part.SegmentIds {
				require.NotContains(t, published, id)
				published[id] = shard.Vchannel
				if id >= 1000 {
					require.EqualValues(t, id%7+1, part.PartitionId)
				}
			}
		}
	}
	targetView.Deref()
	require.Equal(t, owners, published)
	for _, id := range advanced {
		require.NoError(t, m.CommitSegmentManifest(ctx, SegmentManifestCommit{
			SegmentID: id, ExpectedManifest: pathFor(id, 2),
			Mutation:        ManifestMutation{Type: ManifestMutationNoop, ManifestPath: pathFor(id, 3)},
			CatalogMutation: SegmentCatalogMutation{Operators: []UpdateOperator{AdvanceL0TransformCursor(id, 85)}},
		}))
	}
	cleaning := proto.CloneOf(active)
	cleaning.State = datapb.ShardSplitTaskState_ShardSplitCleaning
	require.NoError(t, m.SaveShardSplitTask(ctx, active, cleaning))
	m.Catalog = &interruptSplitCleanup{DataCoordCatalog: catalog, remaining: 160}
	require.ErrorIs(t, m.CleanShardSplitAdoption(ctx, cleaning), context.Canceled)
	_, rawRows, err := catalog.MetaKv.LoadWithPrefix(ctx, fmt.Sprintf("%s/%d/", catalogkv.SegmentPrefix, task.CollectionId))
	require.NoError(t, err)
	require.Len(t, rawRows, len(owners))
	var stillOnSource int
	for _, raw := range rawRows {
		var row datapb.SegmentInfo
		require.NoError(t, proto.Unmarshal([]byte(raw), &row))
		if row.GetInsertChannel() == task.SourceVchannel {
			stillOnSource++
		}
	}
	require.Positive(t, stillOnSource)
	require.Less(t, stillOnSource, len(owners)-len(advanced))
	// NewMeta loads segment rows through the real catalog, restoring remaining
	// source rows from the committed root before any background mutation.
	restarted := BootMetaWithLoader(t, catalog, 19, withoutDomainMetas)
	require.NoError(t, restarted.RecoverShardSplits(ctx))
	liveTask, err := restarted.ActiveShardSplit(ctx, 19)
	require.NoError(t, err)
	require.True(t, proto.Equal(cleaning, liveTask))
	for id, owner := range owners {
		seg := restarted.GetSegment(ctx, id)
		require.Equal(t, owner, seg.GetInsertChannel())
		require.Empty(t, seg.GetSplitTargetVchannel())
	}
	verifyAdvanced := func(segments map[int64]*datapb.SegmentInfo) {
		t.Helper()
		for _, id := range advanced {
			require.Equal(t, pathFor(id, 3), segments[id].GetManifestPath())
			require.EqualValues(t, 85, segments[id].GetTransformStartAfterTimetick())
		}
	}
	recovered := map[int64]*datapb.SegmentInfo{}
	for _, id := range advanced {
		recovered[id] = restarted.GetSegment(ctx, id).SegmentInfo
	}
	verifyAdvanced(recovered)
	require.NoError(t, restarted.CleanShardSplitAdoption(ctx, liveTask))
	require.NoError(t, restarted.CleanShardSplitAdoption(ctx, liveTask))
	done := proto.CloneOf(liveTask)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, restarted.SaveShardSplitTask(ctx, liveTask, done))
	keys, _, err := catalog.MetaKv.LoadWithPrefix(ctx, metautil.ShardSplitTaskKey(19, task.TaskId)+"/adopt-chunk/")
	require.NoError(t, err)
	require.Empty(t, keys)
	rows, err := catalog.ListSegments(ctx, 19)
	require.NoError(t, err)
	require.Len(t, rows, len(owners))
	persisted := make(map[int64]*datapb.SegmentInfo)
	for _, s := range rows {
		require.Equal(t, owners[s.ID], s.GetInsertChannel())
		require.Empty(t, s.GetSplitTargetVchannel())
		persisted[s.ID] = s
	}
	verifyAdvanced(persisted)
}
