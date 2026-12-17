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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestTransformBoundsCoverUnpublishedPartitions(t *testing.T) {
	ctx := context.Background()
	metadata := meta.NewEmptyTestMeta()
	metadata.Ctx = ctx
	metadata.MetaStore.PutCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"v1", "v2"}})
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"v1": {Timestamp: 200}})
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"v2": {Timestamp: 20}})
	for _, segment := range []*datapb.SegmentInfo{
		{ID: 1, CollectionID: 100, PartitionID: 1, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, TransformStartAfterTimetick: 150},
		{ID: 2, CollectionID: 100, PartitionID: 2, InsertChannel: "v1", State: commonpb.SegmentState_Sealed, TransformStartAfterTimetick: 100},
		{ID: 3, CollectionID: 100, PartitionID: 3, InsertChannel: "v1", State: commonpb.SegmentState_Growing, TransformStartAfterTimetick: 60},
		{ID: 4, CollectionID: 100, PartitionID: 4, InsertChannel: "v1", State: commonpb.SegmentState_Dropped, TransformStartAfterTimetick: 10},
	} {
		metadata.Segments.SetSegment(segment.ID, meta.NewSegmentInfo(segment))
	}
	bounds, err := transformFrontierBounds(ctx, metadata, nil, 100)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 60, "v2": 20}, bounds)
	// Durable but unpublished output still constrains the next DataView.
	metadata.Segments.SetSegment(3, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 3, CollectionID: 100, PartitionID: 3, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, TransformStartAfterTimetick: 60}))
	bounds, err = transformFrontierBounds(ctx, metadata, nil, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(60), bounds["v1"])
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"v2": nil})
	_, err = transformFrontierBounds(ctx, metadata, nil, 100)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

func TestTransformBoundsSkipRetiredAndUncheckpointedPreparingTargets(t *testing.T) {
	ctx := t.Context()
	metadata := meta.NewEmptyTestMeta()
	metadata.Ctx = ctx
	metadata.MetaStore.PutCollection(&meta.CollectionInfo{
		ID:            100,
		VChannelNames: []string{"retired", "prep_src", "prep_tgt", "normal"},
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardRetired},
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing},
			{State: etcdpb.ShardState_ShardNormal},
		},
	})
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{
		"retired":  {ChannelName: "retired", Timestamp: funcutil.DroppedChannelCheckpointTimestamp},
		"prep_src": {Timestamp: 200},
		"normal":   {Timestamp: 120},
	})
	metadata.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 100, PartitionID: 1, InsertChannel: "prep_src",
		State: commonpb.SegmentState_Flushed, TransformStartAfterTimetick: 90,
	}))
	bounds, err := transformFrontierBounds(ctx, metadata, nil, 100)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"prep_src": 90, "normal": 120}, bounds)
}

func TestSegmentTransformCoverageDoesNotUseCompactedRowMinimum(t *testing.T) {
	ordinary := meta.NewSegmentInfo(&datapb.SegmentInfo{StartPosition: &msgpb.MsgPosition{Timestamp: 10}})
	imported := meta.NewSegmentInfo(&datapb.SegmentInfo{StartPosition: &msgpb.MsgPosition{Timestamp: 1}, CommitTimestamp: 30})
	compacted := meta.NewSegmentInfo(&datapb.SegmentInfo{StartPosition: &msgpb.MsgPosition{Timestamp: 25}, CreatedByCompaction: true})
	require.Equal(t, uint64(10), meta.SegmentTransformStart(ordinary))
	require.Equal(t, uint64(30), meta.SegmentTransformStart(imported))
	require.Zero(t, meta.SegmentTransformStart(compacted), "surviving rows do not prove parent coverage")
	require.Equal(t, uint64(10), meta.MinSegmentTransformStart([]*meta.SegmentInfo{ordinary, imported}))
	require.Zero(t, meta.MinSegmentTransformStart([]*meta.SegmentInfo{ordinary, compacted}), "unknown parent must not be skipped")
	compacted.TransformStartAfterTimetick = 10
	require.Equal(t, uint64(10), meta.SegmentTransformStart(compacted))
}

func TestLoadableProjectionKeepsPublishedSortInputs(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	metadata := &meta.Meta{MetaStore: store, Segments: meta.NewSegmentsInfo(store)}
	for _, id := range []int64{1, 2} {
		info := &datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: 1, InsertChannel: "v1",
			State: commonpb.SegmentState_Flushed, IsInvisible: true, TransformStartAfterTimetick: 50,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100}},
		}
		if id == 1 {
			info.SealedAtDataVersion = &viewpb.DataVersion{StreamingVersion: 2}
		}
		metadata.Segments.SetSegment(id, meta.NewSegmentInfo(info))
	}
	projection, err := metadata.LoadableProjection(context.Background(), 100, nil)
	require.NoError(t, err)
	require.Len(t, projection, 1)
	require.Equal(t, int64(1), projection[0].SegmentID, "published Flush input stays queryable until its replacement retires it")
}

func TestTransformBoundsRequireEveryImportCommitFence(t *testing.T) {
	ctx := context.Background()
	metadata := meta.NewEmptyTestMeta()
	metadata.Ctx = ctx
	metadata.MetaStore.PutCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"v1", "v2"}})
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"v1": {Timestamp: 300}})
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"v2": {Timestamp: 400}})
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 100, Vchannels: []string{"v1", "v2"}, State: internalpb.ImportJobState_Committing,
		TransformCommitTimeticks: map[string]uint64{"v1": 100},
	}}
	imports := bulkimport.NewMetaForTest(nil, job)
	_, err := transformFrontierBounds(ctx, metadata, imports, 100)
	require.ErrorIs(t, err, merr.ErrServiceNotReady, "one shard's ack cannot establish another shard's coverage")
	job.TransformCommitTimeticks["v2"] = 200
	bounds, err := transformFrontierBounds(ctx, metadata, imports, 100)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 100, "v2": 200}, bounds)

	// Commit publication transfers the pin to Segment metadata before the
	// completed job is excluded. The first shard must never jump to K=300.
	metadata.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed,
		TransformStartAfterTimetick: 100,
	}))
	job.State = internalpb.ImportJobState_Completed
	imports.SetJobForTest(job)
	bounds, err = transformFrontierBounds(ctx, metadata, imports, 100)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 100, "v2": 400}, bounds)
}

func TestTransformBoundsRejectUnknownDataButAllowEmptyAllocation(t *testing.T) {
	ctx := context.Background()
	metadata := meta.NewEmptyTestMeta()
	metadata.Ctx = ctx
	metadata.MetaStore.PutCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"v1"}})
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"v1": {Timestamp: 300}})
	segment := &datapb.SegmentInfo{
		ID: 10, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Growing,
		StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("segment-10", packed.ManifestEarliest),
	}
	metadata.Segments.SetSegment(10, meta.NewSegmentInfo(segment))
	bounds, err := transformFrontierBounds(ctx, metadata, nil, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(300), bounds["v1"])
	segment.NumOfRows = 1
	for _, state := range []commonpb.SegmentState{commonpb.SegmentState_Growing, commonpb.SegmentState_Sealed} {
		segment.State = state
		bounds, err = transformFrontierBounds(ctx, metadata, nil, 100)
		require.NoError(t, err)
		require.Equal(t, uint64(300), bounds["v1"], "unregistered first packs remain protected by K even after row-count reports or sealing")
	}
	segment.ManifestPath = packed.MarshalManifestPath("segment-10", 1)
	_, err = transformFrontierBounds(ctx, metadata, nil, 100)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	segment.StartPosition = &msgpb.MsgPosition{Timestamp: 400}
	bounds, err = transformFrontierBounds(ctx, metadata, nil, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(300), bounds["v1"], "new data beyond captured K cannot pull the frontier past K")
}

func TestSegmentTransformCursorKeepsFirstInsertAndImportCommit(t *testing.T) {
	ordinary := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1})
	imported := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 2, IsImporting: true})
	pack := &meta.UpdateSegmentPack{Segments: map[int64]*meta.SegmentInfo{1: ordinary, 2: imported}}
	for _, tick := range []uint64{20, 30} {
		require.True(t, meta.UpdateStartPosition([]*datapb.SegmentStartPosition{
			{SegmentID: 1, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1}, Timestamp: tick}},
			{SegmentID: 2, StartPosition: &msgpb.MsgPosition{MsgID: []byte{1}, Timestamp: tick}},
		})(pack))
		require.Equal(t, uint64(20), ordinary.GetTransformStartAfterTimetick())
		require.Zero(t, imported.GetTransformStartAfterTimetick(), "imported row timestamps cannot establish commit visibility")
	}
	require.True(t, meta.UpdateCommitTimestamp(2, 100)(pack))
	require.Equal(t, uint64(100), imported.GetTransformStartAfterTimetick())
	require.True(t, meta.UpdateCommitTimestamp(2, 0)(pack))
	require.Equal(t, uint64(100), imported.GetTransformStartAfterTimetick(), "removing the MVCC override cannot erase base coverage")
}

func TestPendingTransformBoundsWithoutCollectionCacheOrCheckpoint(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	metadata := &meta.Meta{MetaStore: store, Ctx: t.Context(), Segments: meta.NewSegmentsInfo(store)}
	view := &viewpb.DataViewOfCollection{CollectionId: 100, Shards: []*viewpb.DataViewOfShard{{Vchannel: "v1", Partitions: []*viewpb.DataViewOfPartition{{SegmentIds: []int64{1}}}}}}
	for _, segment := range []*datapb.SegmentInfo{
		{ID: 1, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, TransformStartAfterTimetick: 10},
		{ID: 2, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Growing},
		{ID: 3, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, CreatedByCompaction: true, TransformStartAfterTimetick: 50},
		{ID: 4, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Dropped, TransformStartAfterTimetick: 5},
		{ID: 5, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0},
	} {
		metadata.Segments.SetSegment(segment.ID, meta.NewSegmentInfo(segment))
	}
	bounds, err := pendingTransformBounds(t.Context(), metadata, nil, view)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 50}, bounds)
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 100, Vchannels: []string{"v1", "v2"}, State: internalpb.ImportJobState_Committing, TransformCommitTimeticks: map[string]uint64{"v1": 40}}}
	imports := bulkimport.NewMetaForTest(nil, job)
	_, err = pendingTransformBounds(t.Context(), metadata, imports, view)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	job.TransformCommitTimeticks["v2"] = 60
	bounds, err = pendingTransformBounds(t.Context(), metadata, imports, view)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 40, "v2": 60}, bounds)
	metadata.Segments.SetSegment(6, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 6, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, CreatedByCompaction: true}))
	_, err = pendingTransformBounds(t.Context(), metadata, nil, view)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

func TestPendingImportFreezesWWithoutBlockingPublication(t *testing.T) {
	ctx := t.Context()
	store := metacache.NewMetaStore(nil)
	metadata := &meta.Meta{MetaStore: store, Ctx: ctx, Segments: meta.NewSegmentsInfo(store)}
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 100, Vchannels: []string{"v1", "v2"}, State: internalpb.ImportJobState_Importing,
	}}
	imports := bulkimport.NewMetaForTest(nil, job)
	view := &viewpb.DataViewOfCollection{CollectionId: 100, Shards: []*viewpb.DataViewOfShard{
		{Vchannel: "v1", GrowingTransformStartAfterTimetick: 100, CompactedTransformStartAfterTimetick: 50},
		{Vchannel: "v2", GrowingTransformStartAfterTimetick: 200, CompactedTransformStartAfterTimetick: 200},
	}}
	metadata.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, InsertChannel: "v1", State: commonpb.SegmentState_Flushed, IsImporting: true,
	}))
	bounds, err := pendingTransformBounds(ctx, metadata, imports, view)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 100, "v2": 200}, bounds, "missing commit fences must freeze W, not wait for a future broadcast")
	// One Ack must not invent a fence for another channel. Its accepted W stays
	// protected until that channel's Ack durably installs its own commit fence.
	job.TransformCommitTimeticks = map[string]uint64{"v1": 300}
	bounds, err = pendingTransformBounds(ctx, metadata, imports, view)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 300, "v2": 200}, bounds)
	job.TransformCommitTimeticks["v2"] = 400
	bounds, err = pendingTransformBounds(ctx, metadata, imports, view)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"v1": 300, "v2": 400}, bounds)
}

func TestImportTransformBoundsAcrossAckAll(t *testing.T) {
	ctx := t.Context()
	metadata := meta.NewEmptyTestMeta()
	metadata.Ctx = ctx
	metadata.MetaStore.PutCollection(&meta.CollectionInfo{ID: 100, VChannelNames: []string{"v1", "v2"}})
	metadata.MetaStore.LoadChannelCheckpoints(map[string]*msgpb.MsgPosition{"v1": {Timestamp: 500}, "v2": {Timestamp: 600}})
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{
		JobID: 10, CollectionID: 100, Vchannels: []string{"v1", "v2"}, State: internalpb.ImportJobState_Uncommitted,
	}}
	imports := bulkimport.NewMetaForTest(nil, job)
	view := &viewpb.DataViewOfCollection{CollectionId: 100}
	acks := map[string]uint64{"v1": 200, "v2": 300}
	defer mockey.Mock(broadcast.PendingCommitImportAckTimeTick).To(func(collectionID, jobID int64, channel string) uint64 {
		require.EqualValues(t, 100, collectionID)
		require.EqualValues(t, 10, jobID)
		return acks[channel]
	}).Build().UnPatch()
	check := func(want map[string]uint64) {
		t.Helper()
		pending, err := pendingTransformBounds(ctx, metadata, imports, view)
		require.NoError(t, err)
		require.Equal(t, want, pending)
		frontier, err := transformFrontierBounds(ctx, metadata, imports, 100)
		require.NoError(t, err)
		require.Equal(t, want, frontier)
	}
	check(map[string]uint64{"v1": 200, "v2": 300})
	job.State = internalpb.ImportJobState_Committing
	job.TransformCommitTimeticks = map[string]uint64{"v1": 180, "v2": 310}
	imports.SetJobForTest(job)
	check(map[string]uint64{"v1": 180, "v2": 300})
	job.TransformCommitTimeticks["v2"] = 300
	acks = nil
	check(map[string]uint64{"v1": 180, "v2": 300})
}
