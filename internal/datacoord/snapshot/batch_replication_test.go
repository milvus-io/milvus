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

package snapshot

import (
	"context"
	"math"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

func batchReplicaCollection(id int64) *meta.CollectionInfo {
	name := "c" + strconv.FormatInt(id, 10)
	return &meta.CollectionInfo{
		ID: id, CreatedAt: 1, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: name},
		VChannelNames: []string{"local_" + strconv.FormatInt(id, 10) + "v0"},
	}
}

func newBatchReplica(t *testing.T, cat metastore.GenericCatalog, ids ...int64) (*BatchSnapshotManager, *datapb.BatchSnapshotJob) {
	t.Helper()
	paramtable.Init()
	jobs, err := NewBatchSnapshotMeta(t.Context(), cat)
	require.NoError(t, err)
	collections := meta.NewMetaWithCollections()
	for _, id := range ids {
		collections.AddCollection(batchReplicaCollection(id))
	}
	m := NewBatchSnapshotManager(t.Context(), jobs, collections, &Manager{})
	t.Cleanup(m.Close)
	m.Replication = BatchReplication{
		Role:          func(context.Context) (replicateutil.Role, bool, error) { return replicateutil.RolePrimary, true, nil },
		ValidateBases: func(context.Context, int64) error { return nil },
		PinView: func(_ context.Context, _ int64, positions []*msgpb.MsgPosition) (map[string]*message.AppendResult, func(), error) {
			pos := positions[0]
			return map[string]*message.AppendResult{pos.ChannelName: {TimeTick: pos.Timestamp}}, func() {}, nil
		},
	}
	return m, &datapb.BatchSnapshotJob{
		JobId: 42, State: batchPending, Replicated: true, SnapshotName: "nightly", Description: "daily",
		CompactionProtectionSeconds: 120, DeadlineTime: uint64(time.Now().Add(time.Minute).UnixMilli()),
		CchannelFreezeTs: 100, TotalCollections: int64(len(ids)),
		PchannelFences: []*datapb.BatchSnapshotPChannelFence{{Pchannel: "local", TimeTick: 140, MsgId: []byte("local-id")}},
	}
}

func TestBatchSnapshotPrimaryPagesAndPromotion(t *testing.T) {
	ctx := t.Context()
	// Two full pages and a final failure. The excluded restore is offset by
	// one collection dropped between admission and enumeration.
	const lastID = 2*maxReplicatedBatchChunk + 2
	ids := make([]int64, lastID)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	m, job := newBatchReplica(t, &batchCheckpointCatalog{}, ids...)
	publishedLater := batchReplicaCollection(10)
	publishedLater.RestoreCompletedTs = 130
	m.collections.AddCollection(publishedLater)
	postCut := batchReplicaCollection(lastID + 1)
	postCut.CreatedAt = 100
	m.collections.AddCollection(postCut)
	dropped := batchReplicaCollection(lastID + 2)
	dropped.State = etcdpb.CollectionState_CollectionDropping
	m.collections.AddCollection(dropped)
	job.ExcludedRestoreIds = []int64{20}
	require.NoError(t, m.SubmitJob(ctx, job))
	require.True(t, m.IsCollectionProtected(10, 130))
	require.False(t, m.IsCollectionProtected(20, 1))
	require.NoError(t, m.InvalidateCollection(ctx, 20, 1, "TruncateCollection"))
	require.NoError(t, m.checkCollection(job.SnapshotName, 20))
	require.NoError(t, m.InvalidateCollection(ctx, 100, 130, "DropPartition"))
	require.NoError(t, m.InvalidateCollection(ctx, 110, 20, DropCollectionOperation))
	var roleErr error
	role := replicateutil.RoleSecondary
	m.Replication.Role = func(context.Context) (replicateutil.Role, bool, error) { return role, true, roleErr }
	require.ErrorIs(t, m.execute(job), broadcast.ErrNotPrimary)
	role, roleErr = replicateutil.RolePrimary, context.Canceled
	require.ErrorIs(t, m.execute(job), context.Canceled)
	roleErr = nil
	m.Replication.ValidateBases = func(_ context.Context, id int64) error {
		switch id {
		case 10, 30:
			return nil
		case lastID:
			return merr.WrapErrOperationNotSupportedMsg("legacy base")
		default:
			return merr.WrapErrCollectionNotFound(id)
		}
	}
	var pages []*messagespb.BatchSnapshotChunk
	keys := make([][]message.ResourceKey, 0)
	defer mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, locked ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		keys = append(keys, locked)
		return &meta.CaptureBroadcastAPI{}, nil
	}).Build().UnPatch()
	defer mockey.Mock(allocator.AllocNWithContext).To(func(_ context.Context, _ allocator.Allocator, n int64) (int64, int64, error) {
		require.EqualValues(t, 2, n)
		return 1000, 1000 + n, nil
	}).Build().UnPatch()
	defer mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).To(func(_ *meta.CaptureBroadcastAPI, ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		require.False(t, msg.IsPChannelLevel())
		require.False(t, msg.IsUnreplicable())
		require.False(t, message.IsAckBarrier(msg))
		require.Empty(t, msg.BroadcastHeader().VChannels)
		page := message.MustAsBroadcastCreateAllSnapshotsMessageV2(msg)
		require.Equal(t, job.JobId, page.Header().GetJobId())
		chunk := page.MustBody().GetChunk()
		pages = append(pages, chunk)
		return &types.BroadcastAppendResult{}, m.ApplyChunk(ctx, job.JobId, chunk)
	}).Build().UnPatch()
	defer mockey.Mock((*Manager).CreateSnapshotFromAck).To(func(_ *Manager, _ context.Context, header *message.CreateSnapshotMessageHeader, positions []*msgpb.MsgPosition, acks map[string]*message.AppendResult, replicable bool) (int64, error) {
		expected := map[int64]int64{10: 1000, 30: 1001}
		if !replicable || expected[header.CollectionId] != header.SnapshotId || header.Name != job.SnapshotName ||
			header.Description != job.Description || header.CompactionProtectionSeconds != 120 || len(positions) != 1 ||
			positions[0].Timestamp != 140 || string(positions[0].MsgID) != "local-id" || acks[positions[0].ChannelName].TimeTick != 140 {
			return 0, merr.WrapErrDataIntegrityMsg("wrong identity or local cut")
		}
		return header.SnapshotId, nil
	}).Build().UnPatch()
	require.NoError(t, m.execute(job))
	require.Len(t, pages, 3)
	require.Equal(t, []int64{10, 30}, pages[0].CollectionIds)
	require.EqualValues(t, 1000, pages[0].FirstSnapshotId)
	require.EqualValues(t, maxReplicatedBatchChunk+2, pages[0].NextCursor)
	require.False(t, pages[0].Last)
	require.EqualValues(t, maxReplicatedBatchChunk+2, pages[1].ExpectedCursor)
	require.Empty(t, pages[1].CollectionIds)
	require.EqualValues(t, maxReplicatedBatchChunk-1, pages[1].Skipped)
	require.EqualValues(t, 1, pages[1].Failed)
	require.True(t, pages[2].Last)
	require.EqualValues(t, 1, pages[2].Failed)
	for _, locked := range keys {
		require.Contains(t, locked, message.NewExclusiveSnapshotNameResourceKey(0, job.SnapshotName))
	}
	require.Contains(t, keys[0], message.NewSharedDBNameResourceKey("db"))
	require.Contains(t, keys[0], message.NewExclusiveCollectionNameResourceKey("db", "c10"))
	require.Contains(t, keys[0], message.NewExclusiveSnapshotNameResourceKey(30, "nightly"))
	result := m.GetJob(42)
	require.Equal(t, batchFailed, result.State)
	require.EqualValues(t, 2, result.SucceededCollections)
	require.EqualValues(t, lastID-4, result.SkippedCollections)
	require.EqualValues(t, 2, result.FailedCollections)
	require.Contains(t, result.Reason, "DropPartition")
	require.Zero(t, m.ActiveCount())
	require.NoError(t, m.execute(result))
}

func TestBatchSnapshotPageReplayUsesDurableIDs(t *testing.T) {
	ctx := t.Context()
	catalog := &batchCheckpointCatalog{failCursor: 21}
	m, job := newBatchReplica(t, catalog, 10, 20, 30)
	require.NoError(t, m.SubmitJob(ctx, job))
	chunk := &messagespb.BatchSnapshotChunk{CollectionIds: []int64{10, 20}, NextCursor: 21, FirstSnapshotId: 1000}
	var attempts, releases atomic.Int32
	pin := m.Replication.PinView
	m.Replication.PinView = func(ctx context.Context, id int64, positions []*msgpb.MsgPosition) (map[string]*message.AppendResult, func(), error) {
		result, _, err := pin(ctx, id, positions)
		return result, func() { releases.Add(1) }, err
	}
	defer mockey.Mock((*Manager).CreateSnapshotFromAck).To(func(_ *Manager, _ context.Context, header *message.CreateSnapshotMessageHeader, _ []*msgpb.MsgPosition, _ map[string]*message.AppendResult, _ bool) (int64, error) {
		if header.SnapshotId != 999+header.CollectionId/10 {
			return 0, merr.ErrDataIntegrity
		}
		if header.CollectionId == 20 && attempts.Add(1) == 1 {
			return 0, errors.Mark(merr.ErrOperationNotSupported, errAmbiguousSnapshotCommit)
		}
		return header.SnapshotId, nil
	}).Build().UnPatch()
	// The catalog uses cockroachdb/errors.Mark for uncertain writes.
	require.True(t, errors.Is(m.ApplyChunk(ctx, 42, chunk), errAmbiguousSnapshotCommit))
	require.EqualValues(t, 2, releases.Load())
	require.True(t, proto.Equal(job, m.GetJob(42)))
	require.ErrorIs(t, m.ApplyChunk(ctx, 42, chunk), merr.ErrServiceUnavailable)
	require.EqualValues(t, 4, releases.Load())
	require.True(t, proto.Equal(job, m.GetJob(42)))
	require.True(t, m.IsCollectionProtected(10, 2))
	catalog.failCursor = 0
	restarted, _ := newBatchReplica(t, catalog, 10, 20, 30)
	require.NoError(t, restarted.ApplyChunk(ctx, 42, chunk))
	require.False(t, restarted.IsCollectionProtected(10, 2))
	require.True(t, restarted.IsCollectionProtected(30, 2))
	require.EqualValues(t, 2, restarted.GetJob(42).SucceededCollections)
	require.NoError(t, restarted.ApplyChunk(ctx, 42, chunk))
	require.EqualValues(t, 3, attempts.Load())
	last := &messagespb.BatchSnapshotChunk{ExpectedCursor: 21, NextCursor: 31, CollectionIds: []int64{30}, FirstSnapshotId: 1002, Last: true}
	require.NoError(t, restarted.ApplyChunk(ctx, 42, last))
	require.NoError(t, restarted.ApplyChunk(ctx, 42, last))
	done := restarted.GetJob(42)
	require.Equal(t, batchCompleted, done.State)
	require.EqualValues(t, 3, done.SucceededCollections)
	require.EqualValues(t, 100, done.Progress)
}

func TestBatchSnapshotLostResponseAtPageLimit(t *testing.T) {
	ctx := t.Context()
	ids := make([]int64, maxReplicatedBatchChunk+1)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	m, job := newBatchReplica(t, &batchCheckpointCatalog{}, ids...)
	require.NoError(t, m.SubmitJob(ctx, job))
	defer mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(&meta.CaptureBroadcastAPI{}, nil).Build().UnPatch()
	next := int64(1000)
	defer mockey.Mock(allocator.AllocNWithContext).To(func(_ context.Context, _ allocator.Allocator, n int64) (int64, int64, error) {
		next += n
		return next - n, next, nil
	}).Build().UnPatch()
	defer mockey.Mock((*Manager).CreateSnapshotFromAck).To(func(_ *Manager, _ context.Context, h *message.CreateSnapshotMessageHeader, _ []*msgpb.MsgPosition, _ map[string]*message.AppendResult, _ bool) (int64, error) {
		if h.SnapshotId != 999+h.CollectionId {
			return 0, merr.ErrDataIntegrity
		}
		return h.SnapshotId, nil
	}).Build().UnPatch()
	var pages []*messagespb.BatchSnapshotChunk
	defer mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).To(func(_ *meta.CaptureBroadcastAPI, ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		page := message.MustAsBroadcastCreateAllSnapshotsMessageV2(msg)
		chunk := page.MustBody().GetChunk()
		pages = append(pages, chunk)
		if err := m.ApplyChunk(ctx, page.Header().JobId, chunk); err != nil {
			return nil, err
		}
		if len(pages) == 1 {
			return nil, context.DeadlineExceeded
		}
		return &types.BroadcastAppendResult{}, nil
	}).Build().UnPatch()

	require.ErrorIs(t, m.execute(job), context.DeadlineExceeded)
	require.Len(t, pages, 1)
	require.Equal(t, ids[:maxReplicatedBatchChunk], pages[0].CollectionIds)
	require.False(t, pages[0].Last)
	checkpoint := m.GetJob(job.JobId)
	require.EqualValues(t, maxReplicatedBatchChunk, checkpoint.SucceededCollections)
	require.Equal(t, ids[maxReplicatedBatchChunk], checkpoint.CursorCollectionId)
	require.NoError(t, m.execute(checkpoint))
	require.Len(t, pages, 2)
	require.Equal(t, checkpoint.CursorCollectionId, pages[1].ExpectedCursor)
	require.Equal(t, ids[maxReplicatedBatchChunk:], pages[1].CollectionIds)
	require.True(t, pages[1].Last)
	require.EqualValues(t, 1000+len(ids), next)
	done := m.GetJob(job.JobId)
	require.Equal(t, batchCompleted, done.State)
	require.EqualValues(t, len(ids), done.SucceededCollections)
}

func TestBatchSnapshotTakeoverAfterCheckpoint(t *testing.T) {
	ctx := t.Context()
	cat := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	secondary, admission := newBatchReplica(t, cat, 10, 30)
	admission.ExcludedRestoreIds = []int64{20}
	require.NoError(t, secondary.SubmitJob(ctx, admission))
	defer mockey.Mock((*Manager).CreateSnapshotFromAck).To(func(_ *Manager, _ context.Context, h *message.CreateSnapshotMessageHeader, _ []*msgpb.MsgPosition, _ map[string]*message.AppendResult, _ bool) (int64, error) {
		return h.SnapshotId, nil
	}).Build().UnPatch()
	require.NoError(t, secondary.ApplyChunk(ctx, admission.JobId, &messagespb.BatchSnapshotChunk{
		CollectionIds: []int64{10}, FirstSnapshotId: 1000, NextCursor: 11,
	}))
	// No page for the remaining collections was issued before promotion.
	// Both restore targets are visible here, but only 30 was visible on the
	// primary at admission. Reconstruct membership from the durable record.
	resumed, _ := newBatchReplica(t, cat, 10, 20, 30)
	late := batchReplicaCollection(30)
	late.RestoreCompletedTs = 160
	resumed.collections.AddCollection(late)
	after := batchReplicaCollection(40)
	after.CreatedAt = 120
	resumed.collections.AddCollection(after)
	role := replicateutil.RoleSecondary
	resumed.Replication.Role = func(context.Context) (replicateutil.Role, bool, error) { return role, true, nil }
	capture := &meta.CaptureBroadcastAPI{}
	start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(capture, nil).Build()
	defer start.UnPatch()
	alloc := mockey.Mock(allocator.AllocNWithContext).Return(int64(2000), int64(2001), nil).Build()
	defer alloc.UnPatch()
	current := resumed.GetJob(admission.JobId)
	require.ErrorIs(t, resumed.execute(current), broadcast.ErrNotPrimary)
	require.Zero(t, start.Times())
	role = replicateutil.RolePrimary
	require.NoError(t, resumed.publishChunk(admission, []int64{10}, false))
	require.Zero(t, alloc.Times(), "a stale cursor cannot allocate a second generation")
	defer mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).To(func(_ *meta.CaptureBroadcastAPI, ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		page := message.MustAsBroadcastCreateAllSnapshotsMessageV2(msg)
		chunk := page.MustBody().GetChunk()
		require.EqualValues(t, 11, chunk.ExpectedCursor)
		require.Equal(t, []int64{30}, chunk.CollectionIds)
		require.EqualValues(t, 2000, chunk.FirstSnapshotId)
		require.True(t, chunk.Last)
		return nil, resumed.ApplyChunk(ctx, page.Header().JobId, chunk)
	}).Build().UnPatch()
	require.NoError(t, resumed.execute(current))
	require.Equal(t, 1, alloc.Times())
	done := resumed.GetJob(admission.JobId)
	require.Equal(t, batchCompleted, done.State)
	require.EqualValues(t, 2, done.SucceededCollections)
	require.EqualValues(t, 31, done.CursorCollectionId)
	require.Zero(t, resumed.ActiveCount())
}

func TestBatchSnapshotAdmissionAfterTerminalGC(t *testing.T) {
	ctx := t.Context()
	cat := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	m, job := newBatchReplica(t, cat)
	job.State = batchCompleted
	require.NoError(t, m.SubmitJob(ctx, job))
	patch := mockey.Mock((*kvdatacoord.Catalog).Update).Return(merr.ErrServiceUnavailable).Build()
	require.ErrorIs(t, m.drop(ctx, 42), merr.ErrServiceUnavailable)
	patch.UnPatch()
	require.NotNil(t, m.GetJob(42))
	require.Zero(t, m.recycledThrough.Load())
	require.NoError(t, m.drop(ctx, 42))
	require.Nil(t, m.GetJob(42))
	restarted, _ := newBatchReplica(t, cat)
	require.Equal(t, job.CchannelFreezeTs, restarted.recycledThrough.Load())
	require.Nil(t, restarted.GetJob(batchSnapshotWatermarkJobID))
	require.NoError(t, restarted.SubmitJob(ctx, job))
	require.NoError(t, restarted.ApplyChunk(ctx, 42, &messagespb.BatchSnapshotChunk{Last: true}))
	require.Nil(t, restarted.GetJob(42))
	job.JobId, job.CchannelFreezeTs = 43, 101
	require.NoError(t, restarted.SubmitJob(ctx, job))
	require.NotNil(t, restarted.GetJob(43))
}

func TestBatchSnapshotPendingProtectionAndPrivateRestore(t *testing.T) {
	paramtable.Init()
	sm := CreateTestSnapshotMetaLoaded(t)
	defer sm.Close()
	defer mockey.Mock(broadcast.HasPendingBroadcast).To(func(id int64, kinds ...message.MessageType) bool {
		return id == 0 && len(kinds) == 1 && kinds[0] == message.MessageTypeCreateAllSnapshots
	}).Build().UnPatch()
	sm.BatchCollectionCreatedAt = func(id int64) uint64 {
		if id == 1 {
			return math.MaxUint64
		}
		return 1
	}
	require.True(t, sm.IsCollectionCompactionBlocked(1))
	require.False(t, sm.IsCollectionL0CompactionBlocked(1))
	require.True(t, sm.IsCollectionL0CompactionBlocked(2))
	require.True(t, sm.IsCollectionCompactionBlocked(2))
}

func TestBatchSnapshotChunkValidation(t *testing.T) {
	ctx := t.Context()
	m, job := newBatchReplica(t, &batchCheckpointCatalog{}, 10, 11)
	job.ExcludedRestoreIds = []int64{12}
	require.NoError(t, m.SubmitJob(ctx, job))
	for _, invalid := range []*messagespb.BatchSnapshotChunk{
		nil,
		{},
		{ExpectedCursor: 3, NextCursor: 4},
		{NextCursor: 12, TimedOut: true},
		{Skipped: -1, Last: true},
		{Failed: math.MaxInt64, Skipped: 2, Last: true},
		{Skipped: math.MaxInt64, Last: true},
		{Failed: 1, Skipped: 1, CollectionIds: []int64{10}, NextCursor: 11, FirstSnapshotId: 4},
		{CollectionIds: []int64{12}, NextCursor: 13, FirstSnapshotId: 4},
		{CollectionIds: []int64{10}, NextCursor: 11},
		{CollectionIds: []int64{10, 9}, NextCursor: 11, FirstSnapshotId: 1},
		{CollectionIds: []int64{10, 11}, NextCursor: 12, FirstSnapshotId: math.MaxInt64},
		{CollectionIds: []int64{11}, NextCursor: 11, FirstSnapshotId: 4},
	} {
		require.ErrorIs(t, m.ApplyChunk(ctx, 42, invalid), merr.ErrDataIntegrity)
		require.True(t, proto.Equal(job, m.GetJob(42)))
	}
	coll := batchReplicaCollection(10)
	coll.State = etcdpb.CollectionState_CollectionRestoring
	m.collections.AddCollection(coll)
	require.ErrorIs(t, m.validateChunkMember(job, coll), merr.ErrServiceNotReady)
	chunk := &messagespb.BatchSnapshotChunk{NextCursor: 11, FirstSnapshotId: 1, CollectionIds: []int64{10}, Last: true}
	require.ErrorIs(t, m.ApplyChunk(ctx, 42, chunk), merr.ErrServiceNotReady)
	coll = batchReplicaCollection(10)
	coll.State = etcdpb.CollectionState_CollectionRestoreFailed
	m.collections.AddCollection(coll)
	require.ErrorIs(t, m.validateChunkMember(job, coll), merr.ErrCollectionNotFound)
	require.NoError(t, m.ApplyChunk(ctx, 42, chunk))
	require.EqualValues(t, 2, m.GetJob(42).SkippedCollections)
	require.Equal(t, batchCompleted, m.GetJob(42).State)
}

func TestBatchSnapshotJoiningTopologyPreservesLocalReservation(t *testing.T) {
	ctx := t.Context()
	m, job := newBatchReplica(t, &batchCheckpointCatalog{}, 10)
	local := proto.CloneOf(job)
	local.Replicated, local.JobId = false, 41
	require.NoError(t, m.SubmitJob(ctx, local))
	require.ErrorIs(t, m.SubmitJob(ctx, job), merr.ErrServiceNotReady)
	require.True(t, proto.Equal(local, m.GetActiveJobByName(job.SnapshotName)))
	require.Nil(t, m.GetJob(42))
	local.State = batchCompleted
	require.NoError(t, m.save(ctx, local, false))
	require.NoError(t, m.SubmitJob(ctx, job))
	require.True(t, proto.Equal(job, m.GetActiveJobByName(job.SnapshotName)))
}

func TestBatchSnapshotChunkMemberFailureBoundaries(t *testing.T) {
	ctx := t.Context()
	m, job := newBatchReplica(t, &batchCheckpointCatalog{}, 10, 20, 30, 40)
	require.NoError(t, m.SubmitJob(ctx, job))
	fences := map[string]*datapb.BatchSnapshotPChannelFence{"local": job.PchannelFences[0]}
	_, err := m.applyChunkMember(ctx, job, 10, 50, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	pin := m.Replication.PinView
	m.Replication.PinView = func(context.Context, int64, []*msgpb.MsgPosition) (map[string]*message.AppendResult, func(), error) {
		return nil, nil, merr.ErrServiceNotReady
	}
	chunk := &messagespb.BatchSnapshotChunk{CollectionIds: []int64{10}, FirstSnapshotId: 50, NextCursor: 11}
	require.ErrorIs(t, m.ApplyChunk(ctx, 42, chunk), merr.ErrServiceNotReady)
	require.True(t, proto.Equal(job, m.GetJob(42)))
	m.Replication.PinView = pin
	require.NoError(t, m.InvalidateCollection(ctx, 20, 1, DropCollectionOperation))
	require.NoError(t, m.InvalidateCollection(ctx, 30, 1, "TruncateCollection"))
	skipped, err := m.applyChunkMember(ctx, job, 20, 51, fences)
	require.NoError(t, err)
	require.Equal(t, batchOutcomeSkipped, skipped.outcome)
	failed, err := m.applyChunkMember(ctx, job, 30, 52, fences)
	require.NoError(t, err)
	require.Equal(t, batchOutcomeFailed, failed.outcome)
	require.Contains(t, failed.reason, "TruncateCollection")
	defer mockey.Mock((*Manager).CreateSnapshotFromAck).Return(int64(0), merr.ErrOperationNotSupported).Build().UnPatch()
	chunk.Last = true
	require.NoError(t, m.ApplyChunk(ctx, 42, chunk))
	require.Equal(t, batchFailed, m.GetJob(42).State)
	require.EqualValues(t, 1, m.GetJob(42).FailedCollections)
}

func TestBatchSnapshotDropAfterEnumeration(t *testing.T) {
	ctx := t.Context()
	m, job := newBatchReplica(t, &batchCheckpointCatalog{}, 10, 20)
	require.NoError(t, m.SubmitJob(ctx, job))
	capture := &meta.CaptureBroadcastAPI{}
	start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(capture, nil).Build()
	defer start.UnPatch()

	// Drop wins after enumeration but before the first page acquires its keys.
	m.collections.DropCollection(10)
	require.NoError(t, m.publishChunk(job, []int64{10}, false))
	page := message.MustAsBroadcastCreateAllSnapshotsMessageV2(capture.Captured).MustBody().GetChunk()
	require.Empty(t, page.CollectionIds)
	require.Zero(t, page.FirstSnapshotId)
	require.EqualValues(t, 1, page.Skipped)
	require.NoError(t, m.ApplyChunk(ctx, job.JobId, page))
	current := m.GetJob(job.JobId)
	require.EqualValues(t, 11, current.CursorCollectionId)
	require.EqualValues(t, 1, current.SkippedCollections)
	require.True(t, m.IsCollectionProtected(20, 1))

	// Shutdown preserves the unvisited suffix for the next coordinator.
	m.cancel()
	require.ErrorIs(t, m.execute(current), context.Canceled)
	require.Equal(t, 1, start.Times())
	require.True(t, proto.Equal(current, m.GetJob(job.JobId)))
}

func TestBatchSnapshotChunkPublicationErrorsAndTimeout(t *testing.T) {
	ctx := t.Context()
	m, job := newBatchReplica(t, &batchCheckpointCatalog{}, 10)
	require.NoError(t, m.SubmitJob(ctx, job))
	capture := &meta.CaptureBroadcastAPI{}
	denied := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(nil, broadcast.ErrNotPrimary).Build()
	require.ErrorIs(t, m.execute(job), broadcast.ErrNotPrimary)
	denied.UnPatch()
	defer mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(capture, nil).Build().UnPatch()
	m.Replication.ValidateBases = func(_ context.Context, id int64) error { return merr.ErrServiceUnavailable }
	require.ErrorIs(t, m.execute(job), merr.ErrServiceUnavailable)
	m.Replication.ValidateBases = func(_ context.Context, id int64) error { return nil }
	bad := mockey.Mock(allocator.AllocNWithContext).Return(int64(0), int64(0), merr.ErrServiceUnavailable).Build()
	require.ErrorIs(t, m.execute(job), merr.ErrServiceUnavailable)
	bad.UnPatch()
	bad = mockey.Mock(allocator.AllocNWithContext).Return(int64(100), int64(102), nil).Build()
	require.ErrorIs(t, m.execute(job), merr.ErrServiceInternal)
	bad.UnPatch()
	pk := mockey.Mock(index.HasLivePKIndex).Return(true).Build()
	capture.Closed.Store(false)
	// The transport succeeds without an AckAll checkpoint. Never infer
	// completion from the response or issue a second page on this attempt.
	require.ErrorIs(t, m.execute(job), merr.ErrServiceNotReady)
	require.True(t, proto.Equal(job, m.GetJob(42)))
	skipped, err := m.applyChunkMember(ctx, job, 10, 100, nil)
	pk.UnPatch()
	require.NoError(t, err)
	require.Equal(t, batchOutcomeSkipped, skipped.outcome)
	require.True(t, capture.Closed.Load())
	page := message.MustAsBroadcastCreateAllSnapshotsMessageV2(capture.Captured).MustBody().GetChunk()
	require.EqualValues(t, 1, page.Skipped)
	require.Empty(t, page.CollectionIds)
	job.DeadlineTime = 1
	require.NoError(t, m.publishChunk(job, []int64{10}, false))
	final := message.MustAsBroadcastCreateAllSnapshotsMessageV2(capture.Captured).MustBody().GetChunk()
	require.True(t, final.Last)
	require.True(t, final.TimedOut)
	require.NoError(t, m.ApplyChunk(ctx, 42, final))
	require.Equal(t, batchFailed, m.GetJob(42).State)
	require.Equal(t, context.DeadlineExceeded.Error(), m.GetJob(42).Reason)
	require.Zero(t, m.ActiveCount())
}
