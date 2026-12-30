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

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/rootcoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestRestoreCollectionUsesOneBroadcast(t *testing.T) {
	mockey.PatchConvey("one durable creation recipe", t, func() {
		body := &messagespb.RestoreSnapshotMessageBody{
			CollectionHeader: &message.CreateCollectionMessageHeader{CollectionId: 100, DbId: 1, PartitionIds: []int64{201, 202}},
			Collection: &message.CreateCollectionRequest{
				CollectionID: 100, PartitionIDs: []int64{201, 202}, PartitionNames: []string{"_default", "p1"},
				CollectionSchema: &schemapb.CollectionSchema{Name: "target"}, VirtualChannelNames: []string{"target_0_100v0", "target_1_100v1"},
			},
		}
		mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{Channels: []string{"target_0", "target_1"}}).Build()
		cleaned := false

		mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).To(func(_ *rootcoord.Core, _ context.Context, request *milvuspb.CreateCollectionRequest, partitions []string, external bool) (*messagespb.RestoreSnapshotMessageBody, func(), error) {
			require.Equal(t, "target", request.GetCollectionName())
			require.ElementsMatch(t, []string{"_default", "p1"}, partitions)
			require.False(t, external)
			return body, func() { cleaned = true }, nil
		}).Build()
		mockey.Mock((*restoreAllocatorTarget).AllocID).Return(int64(77), nil).Build()
		capture := &meta.CaptureBroadcastAPI{}

		calls := 0
		mockey.Mock((*meta.CaptureBroadcastAPI).Broadcast).To(func(_ *meta.CaptureBroadcastAPI, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			calls++
			require.Equal(t, message.MessageTypeRestoreSnapshot, msg.MessageType())
			restore := message.MustAsBroadcastRestoreSnapshotMessageV2(msg)
			require.Equal(t, int64(100), restore.Header().GetCollectionId())
			require.Equal(t, int64(77), restore.Header().GetJobId())
			require.EqualValues(t, 999, restore.Header().GetSnapshotId())
			require.Zero(t, restore.Header().GetPinId())
			require.False(t, msg.IsUnreplicable())
			require.Equal(t, message.BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode)
			require.True(t, proto.Equal(body, restore.MustBody()))
			require.ElementsMatch(t, []string{"target_0_100v0", "target_1_100v1"}, msg.BroadcastHeader().VChannels)
			return &types.BroadcastAppendResult{BroadcastID: 1}, nil
		}).Build()
		legacy := mockey.Mock((*Manager).RestoreCollection).Return(int64(0), merr.ErrServiceInternal).Build()
		sm := &Manager{CollectionRestorer: &rootcoord.Core{}, Allocator: &restoreAllocatorTarget{}}
		job, err := sm.broadcastRestoreCollection(t.Context(), capture, &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{Id: 999},
			Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}, VirtualChannelNames: []string{"source_0_10v0", "source_1_10v1"}, Partitions: map[string]int64{"_default": 1, "p1": 2}},
		}, "snapshot", 10, "target", "default", false, "", "")
		require.NoError(t, err)
		require.Equal(t, int64(77), job)
		require.Equal(t, 1, calls)
		require.Zero(t, legacy.Times())
		require.False(t, cleaned, "durable broadcast owns creation resources")
	})
}

func TestRestoreCallbackPersistsJobBeforeSegments(t *testing.T) {
	mockey.PatchConvey("callback owns segment allocation; retries reuse durable Job", t, func() {
		ctx := t.Context()
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		store := metacache.NewMetaStore(nil)
		m := &meta.Meta{MetaStore: store, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
		copies, err := copysegment.NewCopySegmentMeta(ctx, catalog, m, nil, nil, nil)
		require.NoError(t, err)
		allocated := mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(2001), int64(2002), nil).Build()
		mockey.Mock((*meta.MockHandler).GetCollection).Return(&meta.CollectionInfo{}, nil).Build()
		mockey.Mock((*meta.Meta).UpdateChannelCheckpoint).Return(nil).Build()
		sm := &Manager{meta: m, copySegmentMeta: copies, Allocator: &restoreAllocatorTarget{}, handler: meta.NewMockHandler()}
		snapshot := &snapshotstorage.SnapshotData{
			SnapshotInfo: &datapb.SnapshotInfo{Name: "snapshot", CollectionId: 1},
			Segments:     []*datapb.SegmentDescription{{SegmentId: 1, PartitionId: 1, ChannelName: "source", SegmentLevel: datapb.SegmentLevel_L1}},
		}
		require.NoError(t, sm.createRestoreJob(ctx, 100, map[string]string{"source": "target"}, map[int64]int64{1: 10}, snapshot, 77, 0, false, "", "", "", &restorePublication{starts: map[string]uint64{"target": 123}, createsCollection: true}))
		require.Nil(t, m.GetSegment(ctx, 2001), "registration must follow durable Job creation")
		job := copies.GetJob(ctx, 77)
		require.EqualValues(t, 2001, job.GetIdMappings()[0].GetTargetSegmentId())
		// WAL callback replay after restart resolves the original JobID first.
		sm.copySegmentMeta, err = copysegment.NewCopySegmentMeta(ctx, catalog, m, nil, nil, nil)
		require.NoError(t, err)
		id, err := sm.restoreData(ctx, 1, "snapshot", "", 100, 77, 0, false, "", "")
		require.NoError(t, err)
		require.EqualValues(t, 77, id)
		require.Equal(t, 1, allocated.Times())
	})
}

func TestRestoreCollectionEnforcesMultiIndexGateAndCap(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "source",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "scalar", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
	}
	twoScalar := []*indexpb.IndexInfo{
		{IndexName: "idx_inv", FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}}},
		{IndexName: "idx_sort", FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "STL_SORT"}}},
	}

	t.Run("production broadcastRestoreCollection refuses when switch is off", func(t *testing.T) {
		setMultiScalarIndex(t, "false")
		mockey.PatchConvey("switch off", t, func() {
			capture := &meta.CaptureBroadcastAPI{}

			prepare := mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).Return(nil, func() {}, nil).Build()

			sm := &Manager{CollectionRestorer: &rootcoord.Core{}}
			_, err := sm.broadcastRestoreCollection(t.Context(), capture, &snapshotstorage.SnapshotData{
				Collection: &datapb.CollectionDescription{Schema: schema, VirtualChannelNames: []string{"v1"}},
				Indexes:    twoScalar,
			}, "snapshot", 10, "target", "default", false, "", "")
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Contains(t, err.Error(), "creating multiple indexes on same field is not supported")
			require.Zero(t, prepare.Times())
		})
	})

	t.Run("production broadcastRestoreCollection refuses when software upgrade gate is pending (auto)", func(t *testing.T) {
		setMultiScalarIndex(t, "auto")
		mockey.PatchConvey("auto gate pending", t, func() {
			capture := &meta.CaptureBroadcastAPI{}

			prepare := mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).Return(nil, func() {}, nil).Build()

			sm := &Manager{CollectionRestorer: &rootcoord.Core{}}
			_, err := sm.broadcastRestoreCollection(t.Context(), capture, &snapshotstorage.SnapshotData{
				Collection: &datapb.CollectionDescription{Schema: schema, VirtualChannelNames: []string{"v1"}},
				Indexes:    twoScalar,
			}, "snapshot", 10, "target", "default", false, "", "")
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Contains(t, err.Error(), "creating multiple indexes on same field is not supported")
			require.Zero(t, prepare.Times())
		})
	})

	t.Run("production broadcastRestoreCollection refuses exceeding per-field scalar index cap", func(t *testing.T) {
		setMultiScalarIndex(t, "true")
		capLimit := paramtable.Get().DataCoordCfg.MultiScalarIndexMaxNumPerField.GetAsInt()
		tooMany := make([]*indexpb.IndexInfo, 0, capLimit+1)
		for i := 0; i <= capLimit; i++ {
			tooMany = append(tooMany, &indexpb.IndexInfo{
				IndexName: fmt.Sprintf("idx_%d", i),
				FieldID:   101,
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "NGRAM"},
					{Key: "min_gram", Value: "2"},
					{Key: "max_gram", Value: fmt.Sprint(2 + i)},
				},
			})
		}
		mockey.PatchConvey("cap exceeded", t, func() {
			capture := &meta.CaptureBroadcastAPI{}

			prepare := mockey.Mock((*rootcoord.Core).PrepareRestoreCollection).Return(nil, func() {}, nil).Build()

			sm := &Manager{CollectionRestorer: &rootcoord.Core{}}
			_, err := sm.broadcastRestoreCollection(t.Context(), capture, &snapshotstorage.SnapshotData{
				Collection: &datapb.CollectionDescription{Schema: schema, VirtualChannelNames: []string{"v1"}},
				Indexes:    tooMany,
			}, "snapshot", 10, "target", "default", false, "", "")
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Contains(t, err.Error(), "the limit is")
			require.Zero(t, prepare.Times())
		})
	})
}

func TestRestoreLegacyWALAfterUpgrade(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	copies, err := copysegment.NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)
	sm := &Manager{meta: m, copySegmentMeta: copies, CollectionRestorer: &rootcoord.Core{}, snapshotMeta: &SnapshotMeta{}}
	// Once the job is durable, replay must only resume the pin release.
	func() {
		unpin := mockey.Mock((*SnapshotMeta).UnpinSnapshot).Return(int64(0), "", 0, merr.ErrServiceUnavailable).Build()
		defer unpin.UnPatch()
		_, err := sm.RestoreData(ctx, 1, "snapshot", 100, 77, 7)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	}()
	sm.copySegmentMeta, err = copysegment.NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)
	id, err := sm.RestoreData(ctx, 1, "snapshot", 100, 77, 7)
	require.NoError(t, err)
	require.EqualValues(t, 77, id)
	require.EqualValues(t, 7, sm.copySegmentMeta.GetJob(ctx, id).GetPinId())
	for range 2 {
		id, err = sm.RestoreExternalData(ctx, 1, "snapshot", "s3://bucket/snapshot", 200, 78, "", "")
		require.NoError(t, err)
		require.EqualValues(t, 78, id)
	}
	for _, jobID := range []int64{77, 78} {
		job := sm.copySegmentMeta.GetJob(ctx, jobID)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, job.GetState())
		require.Contains(t, job.GetReason(), copysegment.LegacyRestoreFailure)
		require.Empty(t, job.GetIdMappings())
		require.Empty(t, sm.copySegmentMeta.GetTasksByJobID(ctx, jobID))
	}
}
