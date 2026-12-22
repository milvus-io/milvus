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
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/rootcoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func restoreRecipe() *snapshotstorage.SnapshotData {
	return &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 9001, Name: "snap", CollectionId: 10, Replicable: true},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}, VirtualChannelNames: []string{"p_10v0"}, NumShards: 1, Partitions: map[string]int64{"p1": 1}},
		Segments:     []*datapb.SegmentDescription{{SegmentId: 41, PartitionId: 1, ChannelName: "p_10v0", SegmentLevel: datapb.SegmentLevel_L1, StorageVersion: 3, ManifestPath: "manifest"}},
	}
}

func TestRestoreSnapshotAdmission(t *testing.T) {
	mockey.PatchConvey("the source and target remain locked from admission to WAL handoff", t, func() {
		source := &meta.CollectionInfo{ID: 10, DatabaseName: "sourceDB", Schema: &schemapb.CollectionSchema{Name: "source"}}
		replicating := true
		var roleErr error
		sm := &Manager{meta: meta.NewMetaWithCollections(source), snapshotMeta: &SnapshotMeta{}, CollectionRestorer: &rootcoord.Core{}, Allocator: &restoreAllocatorTarget{}, IsReplicatingCluster: func(context.Context) (bool, error) { return replicating, roleErr }}
		ctx := t.Context()
		start := func(ctx context.Context, id int64, name, db, target string) (broadcaster.BroadcastAPI, error) {
			return StartRestoreSnapshotLock(ctx, sm.meta, id, name, db, target)
		}
		do := func() (int64, error) {
			return sm.RestoreSnapshot(ctx, 10, "snap", "target", "targetDB", start, nil, nil, nil)
		}
		_, err := sm.RestoreSnapshot(ctx, 11, "snap", "target", "targetDB", start, nil, nil, nil)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		capture := &meta.CaptureBroadcastAPI{}
		held, renamed := false, false
		locks, closed := 0, 0
		var lockErr error
		mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			require.False(t, held)
			require.ElementsMatch(t, []message.ResourceKey{
				message.NewSharedDBNameResourceKey("targetDB"), message.NewExclusiveCollectionNameResourceKey("targetDB", "target"),
				message.NewSharedDBNameResourceKey("sourceDB"), message.NewSharedCollectionNameResourceKey("sourceDB", "source"),
				message.NewSharedSnapshotNameResourceKey(10, "snap"),
			}, keys)
			if lockErr != nil {
				return nil, lockErr
			}
			if renamed {
				sm.meta.AddCollection(&meta.CollectionInfo{ID: 10, DatabaseName: "renamed", Schema: source.Schema})
			}
			locks++
			held = true
			return capture, nil
		}).Build()
		mockey.Mock((*meta.CaptureBroadcastAPI).Close).To(func(*meta.CaptureBroadcastAPI) {
			require.True(t, held)
			held = false
			closed++
		}).Build()
		data := restoreRecipe()
		info := cloneSnapshotInfo(data.SnapshotInfo)
		target := mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(nil).Build()
		get := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(info, nil).Build()
		read := mockey.Mock((*SnapshotMeta).ReadSnapshotDataByID).To(func(_ *SnapshotMeta, _ context.Context, id int64, name string, withSegments bool, generation int64) (*snapshotstorage.SnapshotData, error) {
			require.True(t, held)
			require.True(t, withSegments)
			require.EqualValues(t, 10, id)
			require.Equal(t, "snap", name)
			require.EqualValues(t, 9001, generation)
			return data, nil
		}).Build()
		cmek := mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
		mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{Channels: []string{"dst"}}).Build()
		body := &messagespb.RestoreSnapshotMessageBody{CollectionHeader: &message.CreateCollectionMessageHeader{CollectionId: 100}, Collection: &message.CreateCollectionRequest{VirtualChannelNames: []string{"dst_100v0"}}}
		prepare := mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).Return(body, func() {}, nil).Build()
		mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(77), nil).Build()
		wal := mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).To(func(_ *meta.CaptureBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			require.True(t, held)
			h := message.MustAsBroadcastRestoreSnapshotMessageV2(msg).Header()
			require.Zero(t, h.GetPinId())
			require.EqualValues(t, 9001, h.GetSnapshotId())
			require.False(t, msg.IsUnreplicable())
			return &types.BroadcastAppendResult{BroadcastID: 1}, nil
		}).Build()
		lockErr = merr.ErrServiceUnavailable
		_, err = do()
		require.ErrorIs(t, err, lockErr)
		lockErr = nil
		renamed = true
		_, err = do()
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.Zero(t, target.Times())
		renamed = false
		sm.meta.AddCollection(source)
		target.Return(merr.ErrParameterInvalid)
		_, err = do()
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Zero(t, get.Times())
		target.Return(nil)
		get.Return(nil, merr.ErrSnapshotNotFound)
		_, err = do()
		require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		get.Return(info, nil)
		roleErr = merr.ErrServiceUnavailable
		_, err = do()
		require.ErrorIs(t, err, roleErr)
		roleErr = nil
		info.Replicable = false
		_, err = do()
		require.ErrorIs(t, err, merr.ErrOperationNotSupported)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.Zero(t, read.Times())
		info.Replicable = true
		data.SnapshotInfo.Id = 9002
		_, err = do()
		require.ErrorIs(t, err, merr.ErrOperationNotSupported)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.ErrorContains(t, err, "restoring local-only snapshot snap is not supported on a replicating cluster")
		replicating = false
		_, err = do()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		data.SnapshotInfo.Id = 9001
		cmek.Return(merr.ErrServiceUnavailable)
		_, err = do()
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		cmek.Return(nil)
		require.Zero(t, prepare.Times())
		require.Zero(t, wal.Times())
		for _, cdc := range []bool{false, true} {
			info.Replicable, replicating = cdc, cdc
			before := locks
			id, err := do()
			require.NoError(t, err)
			require.EqualValues(t, 77, id)
			require.Equal(t, before+1, locks)
			require.Equal(t, locks, closed)
		}
		require.Equal(t, 2, wal.Times())
	})
}

func TestRestoreExternalBoundary(t *testing.T) {
	mockey.PatchConvey("external restore stays local and rejects CDC before foreign I/O", t, func() {
		replicating := true
		sm := &Manager{snapshotMeta: &SnapshotMeta{}, CollectionRestorer: &rootcoord.Core{}, Allocator: &restoreAllocatorTarget{}, IsReplicatingCluster: func(context.Context) (bool, error) { return replicating, nil }}
		const uri = "s3://bucket/source-root/snapshots/100/metadata/1.json"
		run := func() (int64, error) {
			return sm.RestoreExternalSnapshot(t.Context(), uri, "target", "db", "", func(context.Context, string, string) (broadcaster.BroadcastAPI, error) {
				return &meta.CaptureBroadcastAPI{}, nil
			}, nil, nil, nil)
		}
		data := restoreRecipe()
		resolver := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{}, nil).Build()
		mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(data, nil).Build()
		mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
		mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(nil).Build()
		_, err := run()
		require.ErrorIs(t, err, merr.ErrOperationNotSupported)
		require.ErrorContains(t, err, "external snapshot restore is not supported on a replicating cluster")
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		require.Zero(t, resolver.Times())
		replicating = false
		body := &messagespb.RestoreSnapshotMessageBody{CollectionHeader: &message.CreateCollectionMessageHeader{CollectionId: 100}, Collection: &message.CreateCollectionRequest{VirtualChannelNames: []string{"dst_100v0"}}}
		cleaned := 0
		mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).Return(body, func() { cleaned++ }, nil).Build()
		mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(77), nil).Build()
		available := mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{}).Build()
		wal := mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).To(func(_ *meta.CaptureBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			h := message.MustAsBroadcastRestoreSnapshotMessageV2(msg).Header()
			require.True(t, msg.IsUnreplicable())
			require.True(t, h.GetExternal())
			require.Equal(t, uri, h.GetSnapshotS3Location())
			require.Zero(t, h.GetSnapshotId())
			require.Zero(t, h.GetPinId())
			require.NotEmpty(t, h.GetSnapshotFingerprint())
			return &types.BroadcastAppendResult{BroadcastID: 2}, nil
		}).Build()
		_, err = run()
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		require.Equal(t, 1, cleaned)
		require.Zero(t, wal.Times())
		available.Return(message.ClusterChannels{Channels: []string{"dst"}})
		jobID, err := run()
		require.NoError(t, err)
		require.EqualValues(t, 77, jobID)
		require.Equal(t, 1, wal.Times())
		require.Equal(t, 1, cleaned)
		_, err = sm.broadcastRestoreCollection(t.Context(), nil, data, "snap", 10, "target", "db", true, "no-root", "")
		require.Error(t, err)
	})
}

func TestRestoreRecipePreflight(t *testing.T) {
	data := restoreRecipe()
	require.NoError(t, validateRestoreSnapshotRecipe(data))
	for name, mutate := range map[string]func(*snapshotstorage.SnapshotData){
		"duplicate partition": func(d *snapshotstorage.SnapshotData) { d.Collection.Partitions["p2"] = 1 },
		"no channels":         func(d *snapshotstorage.SnapshotData) { d.Collection.VirtualChannelNames = nil },
		"empty channel":       func(d *snapshotstorage.SnapshotData) { d.Collection.VirtualChannelNames[0] = "" },
		"repeated channel":    func(d *snapshotstorage.SnapshotData) { d.Collection.VirtualChannelNames = []string{"a", "a"} },
		"shard mismatch":      func(d *snapshotstorage.SnapshotData) { d.Collection.NumShards = 2 },
		"missing partition":   func(d *snapshotstorage.SnapshotData) { d.Segments[0].PartitionId = 2 },
		"foreign channel":     func(d *snapshotstorage.SnapshotData) { d.Segments[0].ChannelName = "unknown" },
		"no data":             func(d *snapshotstorage.SnapshotData) { d.Segments[0].ManifestPath = "" },
	} {
		t.Run(name, func(t *testing.T) {
			data := restoreRecipe()
			mutate(data)
			require.ErrorIs(t, validateRestoreSnapshotRecipe(data), merr.ErrDataIntegrity)
		})
	}
	data.Segments[0].SegmentLevel = datapb.SegmentLevel_L0
	data.Segments[0].PartitionId = -1
	data.Segments[0].ManifestPath = ""
	data.Segments[0].Deltalogs = []*datapb.FieldBinlog{{FieldID: 1}}
	require.NoError(t, validateRestoreSnapshotRecipe(data))
	mockey.PatchConvey("invalid target cannot enter the WAL", t, func() {
		mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{Channels: []string{"x", "y"}}).Build()
		src := []string{"p_10v0", "p_10v1"}
		for _, dst := range [][]string{nil, {"bad", "x_100v1"}, {"x_10v0", "y_100v1"}, {"x_100v1", "y_100v1"}, {"x_100v0", "z_100v1"}} {
			require.Error(t, validateRestoreTargetChannels(src, dst, 100), dst)
		}
		require.NoError(t, validateRestoreTargetChannels(src, []string{"y_100v1", "x_100v0"}, 100))
	})
}

func TestRestoreChannelMappingByShard(t *testing.T) {
	data := restoreRecipe()
	const shards = 13
	src := make([]string, shards)
	dst := make([]meta.RWChannel, shards)
	expected := map[string]string{}
	for i := range shards {
		src[i] = fmt.Sprintf("first_%02d_10v%d", i%3, i)
		name := fmt.Sprintf("remote_%02d_100v%d", shards-i, i)
		dst[shards-i-1] = &meta.ChannelMeta{Name: name}
		expected[src[i]] = name
	}
	data.Collection.VirtualChannelNames = append([]string(nil), src...)
	sm := &Manager{getChannelsByCollectionID: func(context.Context, int64) ([]meta.RWChannel, error) { return dst, nil }}
	mapping, err := sm.buildChannelMapping(t.Context(), data, 100)
	require.NoError(t, err)
	require.Equal(t, expected, mapping)
	require.Equal(t, src, data.Collection.VirtualChannelNames)
	legacy := []string{"x_10v2", "x", "x_10v10"}
	sortRestoreChannels(legacy)
	require.Equal(t, []string{"x", "x_10v10", "x_10v2"}, legacy)
}

func newRestoreReplayManager(t *testing.T) (*Manager, *snapshotstorage.SnapshotData) {
	t.Helper()
	ctx := t.Context()
	data := restoreRecipe()
	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
	m := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, State: etcdpb.CollectionState_CollectionRestoring, Partitions: []int64{11}, PartitionIDsByName: map[string]int64{"p1": 11}})
	m.Catalog = catalog
	m.Segments = meta.NewSegmentsInfo(m.MetaStore)
	copies, err := copysegment.NewCopySegmentMeta(ctx, catalog, m, nil, nil, nil)
	require.NoError(t, err)
	snapshots := &SnapshotMeta{catalog: catalog, SnapshotID2Info: typeutil.NewConcurrentMap[UniqueID, *datapb.SnapshotInfo](), SnapshotName2ID: typeutil.NewConcurrentMap[UniqueID, *typeutil.ConcurrentMap[string, UniqueID]]()}
	snapshots.SnapshotID2Info.Insert(9001, cloneSnapshotInfo(data.SnapshotInfo))
	names := typeutil.NewConcurrentMap[string, UniqueID]()
	names.Insert("snap", 9001)
	snapshots.SnapshotName2ID.Insert(10, names)
	return &Manager{
		meta:               m,
		snapshotMeta:       snapshots,
		copySegmentMeta:    copies,
		Allocator:          &restoreAllocatorTarget{},
		handler:            meta.NewMockHandler(),
		CollectionRestorer: &rootcoord.Core{},
		getChannelsByCollectionID: func(context.Context, int64) ([]meta.RWChannel, error) {
			return []meta.RWChannel{&meta.ChannelMeta{Name: "dst_100v0"}}, nil
		},
	}, data
}

func restoreWALResult(generation, pin int64, indexes ...*indexpb.FieldIndex) message.BroadcastResultRestoreSnapshotMessageV2 {
	msg := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{SnapshotName: "snap", CollectionId: 100, SourceCollectionId: 10, JobId: 77, SnapshotId: generation, PinId: pin}).
		WithBody(&messagespb.RestoreSnapshotMessageBody{
			CollectionHeader: &message.CreateCollectionMessageHeader{CollectionId: 100},
			Collection:       &message.CreateCollectionRequest{CollectionID: 100, VirtualChannelNames: []string{"dst_100v0"}},
			Indexes:          indexes,
		}).WithBroadcast([]string{"dst_100v0"}).MustBuildBroadcast()
	return message.BroadcastResultRestoreSnapshotMessageV2{Message: message.MustAsBroadcastRestoreSnapshotMessageV2(msg), Results: map[string]*message.AppendResult{"dst_100v0": {TimeTick: 123}}}
}

func TestRestoreCallbackPinReplay(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mockey.PatchConvey(fmt.Sprintf("pin and AddJob replay, legacy=%v", legacy), t, func() {
			ctx := t.Context()
			sm, data := newRestoreReplayManager(t)
			snapshots := sm.snapshotMeta
			generation, pin, expected := int64(9001), int64(0), int64(77)
			if legacy {
				generation, pin, expected = 0, 66, 66
				_, _, err := snapshots.PinSnapshotWithID(ctx, 10, 9001, "snap", 0, pin)
				require.NoError(t, err)
			}
			result := restoreWALResult(generation, pin)
			mockey.Mock((*SnapshotMeta).readSnapshotData).Return(data, nil).Build()
			apply := mockey.Mock((*rootcoord.Core).ApplyRestoreCollection).Return(nil).Build()
			mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(2001), int64(2002), nil).Build()
			mockey.Mock((*meta.MockHandler).GetCollection).Return(&meta.CollectionInfo{}, nil).Build()
			mockey.Mock((*meta.Meta).UpdateChannelCheckpoint).Return(nil).Build()
			fail := mockey.Mock((*copysegment.Meta).AddJob).Return(merr.ErrServiceUnavailable).Build()
			require.ErrorIs(t, sm.ApplyRestoreCollection(ctx, result), merr.ErrServiceUnavailable)
			require.Nil(t, sm.copySegmentMeta.GetJob(ctx, 77))
			require.Equal(t, []int64{expected}, snapshots.activePinSnapshot(expected).GetPinIds())
			require.NotContains(t, snapshots.activePinSnapshot(expected).GetPinExpireAtMs(), expected)
			fail.UnPatch()
			require.NoError(t, sm.ApplyRestoreCollection(ctx, result))
			require.Equal(t, []int64{expected}, snapshots.activePinSnapshot(expected).GetPinIds())
			job := sm.copySegmentMeta.GetJob(ctx, 77)
			require.Equal(t, generation, job.GetSnapshotId())
			require.Equal(t, expected, job.GetPinId())
			require.True(t, job.GetCreatesCollection())
			require.Equal(t, map[string]uint64{"dst_100v0": 123}, job.(*copysegment.Job).GetTransformStartAfterTimeticks())
			require.EqualValues(t, 2001, job.GetIdMappings()[0].GetTargetSegmentId())
			require.EqualValues(t, 11, job.GetIdMappings()[0].GetPartitionId())
			require.NoError(t, sm.ApplyRestoreCollection(ctx, result))
			require.Equal(t, 2, apply.Times(), "durable replay must not recreate the collection")
			info := cloneSnapshotInfo(snapshots.activePinSnapshot(expected))
			info.State = datapb.SnapshotState_SnapshotStateDeleting
			snapshots.SnapshotID2Info.Insert(9001, info)
			snapshots.SnapshotName2ID.Remove(10)
			_, err := snapshots.ReadSnapshotDataByID(ctx, 10, "snap", true, 9001)
			require.NoError(t, err)
			_, _, err = snapshots.PinSnapshotWithID(ctx, 10, 9001, "snap", 0, 88)
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
			require.NoError(t, sm.UnpinSnapshotData(ctx, expected))
			_, err = snapshots.ReadSnapshotDataByID(ctx, 10, "snap", true, 9001)
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		})
	}
}

func TestRestoreCallbackPermanentSourceFailure(t *testing.T) {
	mockey.PatchConvey("failed job releases the pin after persistence even across a crash", t, func() {
		sm, _ := newRestoreReplayManager(t)
		ctx := t.Context()
		result := restoreWALResult(9001, 0)
		apply := mockey.Mock((*rootcoord.Core).ApplyRestoreCollection).Return(nil).Build()
		read := mockey.Mock((*SnapshotMeta).readSnapshotData).Return(nil, merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, sm.ApplyRestoreCollection(ctx, result), merr.ErrServiceUnavailable)
		require.Nil(t, sm.copySegmentMeta.GetJob(ctx, 77))
		read.Return(nil, merr.ErrIoKeyNotFound)
		unpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, sm.ApplyRestoreCollection(ctx, result), merr.ErrServiceUnavailable)
		job := sm.copySegmentMeta.GetJob(ctx, 77)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, job.GetState())
		require.EqualValues(t, 9001, job.GetSnapshotId())
		require.True(t, job.GetCreatesCollection())
		require.NotNil(t, sm.snapshotMeta.activePinSnapshot(77))
		unpin.UnPatch()
		require.NoError(t, sm.ApplyRestoreCollection(ctx, result))
		require.NoError(t, sm.ApplyRestoreCollection(ctx, result))
		require.Nil(t, sm.snapshotMeta.activePinSnapshot(77))
		require.Equal(t, 2, apply.Times())
	})
	mockey.PatchConvey("missing generation fails locally without pinning a same-name replacement", t, func() {
		sm, _ := newRestoreReplayManager(t)
		mockey.Mock((*rootcoord.Core).ApplyRestoreCollection).Return(nil).Build()
		require.NoError(t, sm.ApplyRestoreCollection(t.Context(), restoreWALResult(9999, 0)))
		job := sm.copySegmentMeta.GetJob(t.Context(), 77)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, job.GetState())
		require.Zero(t, job.GetPinId())
		require.EqualValues(t, 9999, job.GetSnapshotId())
		require.Nil(t, sm.snapshotMeta.activePinSnapshot(77))
	})
}

func TestPinSnapshotWithIDOwnership(t *testing.T) {
	sm, _ := newRestoreReplayManager(t)
	snapshots := sm.snapshotMeta
	for _, tc := range []struct {
		collection int64
		name       string
		pin        int64
		err        error
	}{
		{11, "snap", 77, merr.ErrSnapshotNotFound}, {10, "other", 77, merr.ErrSnapshotNotFound}, {10, "snap", 0, merr.ErrDataIntegrity},
	} {
		_, _, err := snapshots.PinSnapshotWithID(t.Context(), tc.collection, 9001, tc.name, 0, tc.pin)
		require.ErrorIs(t, err, tc.err)
	}
	pin, active, err := snapshots.PinSnapshotWithID(t.Context(), 10, 9001, "snap", 60, 77)
	require.NoError(t, err)
	require.EqualValues(t, 77, pin)
	require.Equal(t, 1, active)
	require.Positive(t, snapshots.activePinSnapshot(77).GetPinExpireAtMs()[77])
	snapshots.SnapshotID2Info.Insert(9002, &datapb.SnapshotInfo{Id: 9002, CollectionId: 10, Name: "next"})
	_, _, err = snapshots.PinSnapshotWithID(t.Context(), 10, 9002, "next", 0, 77)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

// Use the real Broadcaster lock manager. Only the allocation, control channel
// and cluster role lookup are isolated from the streaming service.
func TestRestoreSnapshotConcurrentTargetAdmission(t *testing.T) {
	mockey.PatchConvey("source DDL and same-name restore wait for the admission lock", t, func() {
		ctx := t.Context()
		resource.InitForTest(resource.OptStreamingCatalog(streamingcatalog.NewCataLog(meta.NewMetaMemoryKV())))
		alloc := idalloc.NewIDAllocator(nil)
		mockey.Mock(mockey.GetMethod(resource.Resource(), "IDAllocator")).Return(alloc).Build()
		mockey.Mock(mockey.GetMethod(alloc, "Allocate")).Return(uint64(100), nil).Build()
		mockey.Mock(cchannel.Get).Return("local_0_vcchan", nil).Build()
		bc, err := broadcaster.RecoverBroadcaster(ctx)
		require.NoError(t, err)
		defer bc.Close()
		// Both WithResourceKeys entry points use the same locker. Skip the
		// live balancer lookup here; the WAL tests verify replication mode.
		mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return bc.WithUnreplicableResourceKeys(ctx, keys...)
		}).Build()
		m := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 10, DatabaseName: "src", Schema: &schemapb.CollectionSchema{Name: "source"}})
		start := func(target string) (broadcaster.BroadcastAPI, error) {
			return StartRestoreSnapshotLock(ctx, m, 10, "snap", "dst", target)
		}
		for name, key := range map[string]message.ResourceKey{
			"drop or rename source":         message.NewExclusiveCollectionNameResourceKey("src", "source"),
			"drop source database":          message.NewExclusiveDBNameResourceKey("src"),
			"drop snapshot":                 message.NewExclusiveSnapshotNameResourceKey(10, "snap"),
			"drop target database":          message.NewExclusiveDBNameResourceKey("dst"),
			"external restore of same name": message.NewExclusiveCollectionNameResourceKey("dst", "target"),
		} {
			held, err := start("target")
			require.NoError(t, err)
			started := make(chan struct{})
			finished := make(chan error, 1)
			go func() {
				close(started)
				other, err := bc.WithUnreplicableResourceKeys(ctx, key)
				if err == nil {
					other.Close()
				}
				finished <- err
			}()
			<-started
			select {
			case err := <-finished:
				held.Close()
				t.Fatalf("%s bypassed admission: %v", name, err)
			case <-time.After(35 * time.Millisecond):
				held.Close()
			}
			select {
			case err := <-finished:
				require.NoError(t, err, name)
			case <-time.After(5 * time.Second):
				t.Fatalf("%s stayed blocked after Close", name)
			}
		}
		held, err := start("target")
		require.NoError(t, err)
		defer held.Close()
		finished := make(chan error, 1)
		go func() {
			parallel, err := start("different")
			if err == nil {
				parallel.Close()
			}
			finished <- err
		}()
		select {
		case err := <-finished:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("two restores sharing the source snapshot must not block each other")
		}
	})
}

// No submission-side pin or separately visible collection is created. The
// reservation passes to AckAll even if the client stops waiting for its reply.
func TestRestoreSnapshotBroadcastFailureBoundary(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		prepareErr, allocErr, broadcastErr error
		expectCleanup, expectWAL, accepted bool
	}{
		{name: "reservation unavailable", prepareErr: merr.ErrServiceUnavailable},
		{name: "job allocation failure", allocErr: merr.ErrServiceUnavailable, expectCleanup: true},
		{name: "WAL rejected", broadcastErr: broadcaster.ErrBroadcastTaskNotCreated, expectCleanup: true, expectWAL: true},
		{name: "accepted before timeout", broadcastErr: context.DeadlineExceeded, expectWAL: true, accepted: true},
		{name: "acknowledged", expectWAL: true, accepted: true},
	} {
		mockey.PatchConvey(tc.name, t, func() {
			m := &Manager{
				snapshotMeta:         &SnapshotMeta{},
				CollectionRestorer:   &rootcoord.Core{},
				Allocator:            &restoreAllocatorTarget{},
				IsReplicatingCluster: func(context.Context) (bool, error) { return false, nil },
			}
			data := restoreRecipe()
			capture := &meta.CaptureBroadcastAPI{}
			closed, cleaned := false, false
			mockey.Mock((*meta.CaptureBroadcastAPI).Close).To(func(*meta.CaptureBroadcastAPI) {
				require.False(t, closed)
				closed = true
			}).Build()
			start := func(context.Context, int64, string, string, string) (broadcaster.BroadcastAPI, error) {
				return capture, nil
			}
			mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(nil).Build()
			mockey.Mock((*SnapshotMeta).GetSnapshot).Return(data.SnapshotInfo, nil).Build()
			mockey.Mock((*SnapshotMeta).ReadSnapshotDataByID).Return(data, nil).Build()
			mockey.Mock((*Manager).validateCMEKCompatibility).Return(nil).Build()
			body := &messagespb.RestoreSnapshotMessageBody{
				CollectionHeader: &message.CreateCollectionMessageHeader{CollectionId: 100},
				Collection:       &message.CreateCollectionRequest{VirtualChannelNames: []string{"dst_100v0"}},
			}
			mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).Return(body, func() {
				require.False(t, closed, "release resources while the target name is still locked")
				require.False(t, cleaned)
				cleaned = true
			}, tc.prepareErr).Build()
			mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{Channels: []string{"dst"}}).Build()
			mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(77), tc.allocErr).Build()
			wal := mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).Return(&types.BroadcastAppendResult{}, tc.broadcastErr).Build()
			pin := mockey.Mock((*SnapshotMeta).PinSnapshot).Return(int64(0), 0, merr.ErrServiceUnavailable).Build()
			id, err := m.RestoreSnapshot(t.Context(), 10, "snap", "target", "db", start, nil, nil, nil)
			if tc.accepted {
				require.NoError(t, err)
				require.EqualValues(t, 77, id)
			} else {
				require.Error(t, err)
				require.Zero(t, id)
			}
			require.Equal(t, tc.expectCleanup, cleaned)
			require.Equal(t, tc.expectWAL, wal.Times() == 1)
			require.Zero(t, pin.Times())
			require.True(t, closed)
		})
	}
}

func TestRestoreExternalSnapshotPreflight(t *testing.T) {
	const uri = "s3://foreign-bucket/root/snapshots/100/metadata/1.json"
	const spec = "{\"extfs\":{\"region\":\"us-west-2\"}}"
	mockey.PatchConvey("invalid URI and unsupported spec never reach metadata or WAL", t, func() {
		m := &Manager{CollectionRestorer: &rootcoord.Core{}, IsReplicatingCluster: func(context.Context) (bool, error) { return false, nil }}
		mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(nil).Build()
		reader := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(nil, merr.ErrServiceUnavailable).Build()
		api := &meta.CaptureBroadcastAPI{}
		lock := func(context.Context, string, string) (broadcaster.BroadcastAPI, error) { return api, nil }
		_, err := m.RestoreExternalSnapshot(t.Context(), "root/snapshots/100/metadata/1.json", "target", "db", "", lock, nil, nil, nil)
		require.ErrorContains(t, err, "complete URI")
		_, err = m.RestoreExternalSnapshot(t.Context(), uri, "target", "db", "{\"extfs\":{\"cloud_provider\":\"aws\",\"role_arn\":\"arn:aws:iam::1:role/snapshot\"}}", lock, nil, nil, nil)
		require.Error(t, err)
		require.Zero(t, reader.Times())
		require.Nil(t, api.Captured)
	})
	mockey.PatchConvey("the same lock protects external preparation and submission", t, func() {
		var roleErr, lockErr error
		m := &Manager{
			snapshotMeta:         &SnapshotMeta{},
			CollectionRestorer:   &rootcoord.Core{},
			Allocator:            &restoreAllocatorTarget{},
			IsReplicatingCluster: func(context.Context) (bool, error) { return false, roleErr },
		}
		data := restoreRecipe()
		data.SnapshotInfo.Name = ""
		api := &meta.CaptureBroadcastAPI{}
		locked := false
		lock := func(_ context.Context, db, name string) (broadcaster.BroadcastAPI, error) {
			require.False(t, locked)
			require.Equal(t, "target", name)
			require.Equal(t, "db", db)
			locked = lockErr == nil
			return api, lockErr
		}
		mockey.Mock((*meta.CaptureBroadcastAPI).Close).To(func(*meta.CaptureBroadcastAPI) {
			require.True(t, locked)
			locked = false
		}).Build()
		absent := mockey.Mock((*rootcoord.Core).CheckRestoreTargetAbsent).Return(merr.ErrParameterInvalid).Build()
		run := func(location string) error {
			_, err := m.RestoreExternalSnapshot(t.Context(), location, "target", "db", spec, lock, nil, nil, nil)
			require.False(t, locked)
			return err
		}
		require.ErrorIs(t, run(""), merr.ErrParameterInvalid)
		lockErr = merr.ErrServiceUnavailable
		require.ErrorIs(t, run(uri), lockErr)
		lockErr, roleErr = nil, merr.ErrServiceNotReady
		require.ErrorIs(t, run(uri), roleErr)
		roleErr = nil
		require.ErrorIs(t, run(uri), merr.ErrParameterInvalid)
		absent.Return(nil)
		mockey.Mock(snapshotstorage.ResolveForeignStorage).To(func(_ context.Context, _ *objectstorage.Config, direction snapshotstorage.Direction, location, externalSpec string) (*snapshotstorage.ResolvedForeignStorage, error) {
			require.True(t, locked)
			require.Equal(t, snapshotstorage.DirectionRestore, direction)
			require.Equal(t, uri, location)
			require.Equal(t, spec, externalSpec)
			return &snapshotstorage.ResolvedForeignStorage{}, nil
		}).Build()
		reader := mockey.Mock((*SnapshotMeta).ReadAndValidateExternalSnapshotDataWithChunkManager).Return(nil, merr.ErrDataIntegrity).Build()
		require.ErrorIs(t, run(uri), merr.ErrDataIntegrity)
		reader.Return(data, nil)
		cmek := mockey.Mock((*Manager).validateCMEKCompatibility).Return(merr.ErrParameterInvalid).Build()
		require.ErrorIs(t, run(uri), merr.ErrParameterInvalid)
		require.Nil(t, api.Captured)
		cmek.Return(nil)
		mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).Return(&messagespb.RestoreSnapshotMessageBody{
			CollectionHeader: &message.CreateCollectionMessageHeader{CollectionId: 100},
			Collection:       &message.CreateCollectionRequest{VirtualChannelNames: []string{"dst_100v0"}},
		}, func() { t.Error("submitted recipe must keep its reservation") }, nil).Build()
		mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(77), nil).Build()
		mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{Channels: []string{"dst"}}).Build()
		require.NoError(t, run(uri))
		require.True(t, api.Captured.IsUnreplicable())
		h := message.MustAsBroadcastRestoreSnapshotMessageV2(api.Captured).Header()
		require.Equal(t, uri, h.GetSnapshotName())
		require.Equal(t, uri, h.GetSnapshotS3Location())
		require.Equal(t, spec, h.GetExternalSpec())
		for _, secret := range []string{"secret_access_key", "credential_json", "sas", "role_arn"} {
			require.NotContains(t, protojson.Format(h), secret)
		}
		require.Zero(t, h.GetPinId())
		fingerprint, err := snapshotstorage.SnapshotFingerprint(data)
		require.NoError(t, err)
		require.Equal(t, fingerprint, h.GetSnapshotFingerprint())
	})
}

func TestRestoreCallbackFailureBoundaries(t *testing.T) {
	mockey.PatchConvey("collection and index creation precede the local pin and job", t, func() {
		ctx := t.Context()
		sm, data := newRestoreReplayManager(t)
		sm.IndexMeta = &index.IndexMeta{}
		result := restoreWALResult(9001, 0, &indexpb.FieldIndex{IndexInfo: &indexpb.IndexInfo{CollectionID: 100, IndexID: 701, FieldID: 101}})
		apply := mockey.Mock((*rootcoord.Core).ApplyRestoreCollection).Return(merr.ErrServiceUnavailable).Build()
		create := mockey.Mock((*index.IndexMeta).CreateIndex).Return(merr.ErrServiceUnavailable).Build()
		read := mockey.Mock((*SnapshotMeta).readSnapshotData).Return(data, nil).Build()
		require.ErrorIs(t, sm.ApplyRestoreCollection(ctx, result), merr.ErrServiceUnavailable)
		require.Zero(t, create.Times())
		apply.Return(nil)
		require.ErrorIs(t, sm.ApplyRestoreCollection(ctx, result), merr.ErrServiceUnavailable)
		require.Nil(t, sm.snapshotMeta.activePinSnapshot(77))
		require.Zero(t, read.Times())
		create.Return(nil)
		data.SnapshotInfo.Id = 9002
		save := mockey.Mock((*copysegment.Meta).AddJob).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, sm.ApplyRestoreCollection(ctx, result), merr.ErrServiceUnavailable)
		require.Nil(t, sm.copySegmentMeta.GetJob(ctx, 77))
		require.NotNil(t, sm.snapshotMeta.activePinSnapshot(77))
		save.UnPatch()
		require.NoError(t, sm.ApplyRestoreCollection(ctx, result))
		job := sm.copySegmentMeta.GetJob(ctx, 77)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, job.GetState())
		require.EqualValues(t, 9001, job.GetSnapshotId())
		require.Contains(t, job.GetReason(), "identity mismatch")
		require.Nil(t, sm.snapshotMeta.activePinSnapshot(77))
		require.NoError(t, sm.ApplyRestoreCollection(ctx, result))
		require.Equal(t, 2, create.Times(), "the failed job fences collection and index replay")
	})
	mockey.PatchConvey("only L0 may omit a partition, and checkpoints must be durable before job admission", t, func() {
		ctx := t.Context()
		sm, data := newRestoreReplayManager(t)
		mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(2001), int64(2002), nil).Build()
		lookup := mockey.Mock((*meta.MockHandler).GetCollection).Return(nil, merr.ErrServiceNotReady).Build()
		cp := mockey.Mock((*meta.Meta).UpdateChannelCheckpoint).Return(merr.ErrServiceUnavailable).Build()
		channels := map[string]string{}
		run := func() error {
			return sm.createRestoreJob(ctx, 100, channels, nil, data, 77, 77, false, "", "", "", &restorePublication{createsCollection: true, snapshotID: 9001})
		}
		require.ErrorContains(t, run(), "partition mapping not found")
		data.Segments[0].SegmentLevel = datapb.SegmentLevel_L0
		require.ErrorContains(t, run(), "channel mapping missing")
		require.Zero(t, lookup.Times())
		channels["p_10v0"] = "dst_100v0"
		require.ErrorIs(t, run(), merr.ErrServiceNotReady)
		lookup.Return(&meta.CollectionInfo{}, nil)
		require.ErrorIs(t, run(), merr.ErrServiceUnavailable)
		require.Nil(t, sm.copySegmentMeta.GetJob(ctx, 77))
		cp.Return(nil)
		require.NoError(t, run())
		job := sm.copySegmentMeta.GetJob(ctx, 77)
		require.Len(t, job.GetIdMappings(), 1)
		require.EqualValues(t, -1, job.GetIdMappings()[0].GetPartitionId())
		require.EqualValues(t, 9001, job.GetSnapshotId())
	})
}
