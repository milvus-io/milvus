package datacoord

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func backfillServer(t *testing.T) (*Server, *etcdpb.MaterializedViewInfo) {
	t.Helper()
	paramtable.Init()
	ctx := t.Context()
	catalog := &catalogkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}
	m := meta.NewEmptyTestMeta()
	m.Ctx, m.Catalog = ctx, catalog
	info := materializedview.NewTestDefinition(11, 22, 111, 222)
	info.Meta.Shards = []*etcdpb.MaterializedViewShard{{PhysicalChannel: "p", CreateTimetick: 70}}
	m.MetaStore.PutCollection(&meta.CollectionInfo{ID: 11, State: etcdpb.CollectionState_CollectionCreated, Schema: info.Schema, VChannelNames: []string{"p_11v0"}, Partitions: []int64{111}})
	manager := dataview.NewManager(catalog, m.LoadableProjection, dataview.WithPendingTransformProjector(func(ctx context.Context, v *viewpb.DataViewOfCollection) (map[string]uint64, error) {
		return pendingTransformBounds(ctx, m, nil, v)
	}))
	m.DataViewManager = manager
	_, err := manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 11, VChannels: []string{"p_11v0"}, TransformStarts: map[string]uint64{"p_11v0": 10}})
	require.NoError(t, err)
	s := &Server{ctx: ctx, meta: m, catalog: catalog, dataViewManager: manager}
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	return s, info
}

func addBackfillSource(s *Server, id, revision int64) {
	seg := &datapb.SegmentInfo{ID: id, CollectionID: 11, PartitionID: 111, InsertChannel: "p_11v0", Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, NumOfRows: 10, TransformStartAfterTimetick: 30, StorageVersion: storage.StorageV2}
	if revision > 0 {
		seg.StorageVersion = storage.StorageV3
		seg.ManifestPath = packed.MarshalManifestPath("insert_log/11/111/501", revision)
	} else {
		seg.Binlogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 90}}}}
		seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 91}}}}
	}
	s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(seg))
}

func captureBackfill(t *testing.T, s *Server, info *etcdpb.MaterializedViewInfo) (*message.AppendResult, func()) {
	t.Helper()
	ref, err := s.BroadcastDataViews().Refresh(t.Context(), 11)
	require.NoError(t, err)
	v, release := ref.Version(), ref.Deref
	msg := message.NewCreateMaterializedViewMessageBuilderV1().WithHeader(&message.CreateMaterializedViewMessageHeader{MaterializedViewId: 22}).WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: info}).WithBroadcast([]string{"p_11v0"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(10)
	var result *message.AppendResult
	for _, part := range msg.SplitIntoMutableMessage() {
		copy := message.MustAsImmutableCreateMaterializedViewMessageV1(part.WithTimeTick(70).WithLastConfirmed(walimplstest.NewTestMessageID(1)).IntoImmutableMessage(walimplstest.NewTestMessageID(2)))
		ack := message.AckResult[*message.CreateMaterializedViewMessageHeader, *message.CreateMaterializedViewMessageBody]{Message: copy}
		if part.VChannel() == "p_11v0" {
			ack.AckDataVersion = v
		}
		data, err := s.captureMaterializedViewShard(t.Context(), ack)
		require.NoError(t, err)
		if ack.AckDataVersion == nil {
			require.Nil(t, data)
			continue
		}
		stored, err := anypb.New(data)
		require.NoError(t, err)
		result = &message.AppendResult{TimeTick: 70, AckDataVersion: v, AckOnceMeta: stored}
	}
	require.NotNil(t, result)
	return result, release
}

func TestMaterializedViewBackfillFrozenInput(t *testing.T) {
	ctx := t.Context()
	s, info := backfillServer(t)
	addBackfillSource(s, 501, 3)
	addBackfillSource(s, 502, 0)
	ack, release := captureBackfill(t, s, info)
	defer release()
	shard := &datapb.MaterializedViewBackfillShard{}
	require.NoError(t, ack.AckOnceMeta.UnmarshalTo(shard))
	ref, err := s.dataViewManager.Get(ctx, 11, shard.DataVersion)
	require.NoError(t, err)
	defer ref.Deref()
	v3 := s.meta.GetSegment(ctx, 501).Clone()
	v3.ManifestPath = packed.MarshalManifestPath("insert_log/11/111/501", 4)
	s.meta.Segments.SetSegment(501, v3)
	old := s.meta.GetSegment(ctx, 502).Clone()
	old.Deltalogs = nil
	s.meta.Segments.SetSegment(502, old)
	bases, err := s.pinnedMaterializedViewBases(ctx, 22, ref.DataView(), shard)
	require.NoError(t, err)
	require.Len(t, bases, 2)
	for _, base := range bases {
		in, err := s.materializedViewInput(ctx, 11, 22, base, false)
		require.NoError(t, err)
		if base.id == 501 {
			require.Equal(t, packed.MarshalManifestPath("insert_log/11/111/501", 3), in.Base.Manifest)
			_, err = s.materializedViewInput(ctx, 11, 22, base, true)
			require.ErrorIs(t, err, merr.ErrServiceNotReady)
		} else {
			require.EqualValues(t, 91, in.Base.Deltalogs[0].Binlogs[0].LogID)
		}
	}
	invalid := proto.CloneOf(shard)
	invalid.InputDigest = nil
	_, err = s.pinnedMaterializedViewBases(ctx, 22, ref.DataView(), invalid)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.True(t, s.meta.MaterializedViews.RetainsFile(502))
	require.NoError(t, s.catalog.Update(ctx, metastore.DropMaterializedViewBackfillRecords(22)...))
	_, err = s.pinnedMaterializedViewBases(ctx, 22, ref.DataView(), shard)
	require.Error(t, err)
}

func TestMaterializedViewBackfillCoverageProof(t *testing.T) {
	ctx := t.Context()
	s, _ := backfillServer(t)
	addBackfillSource(s, 501, 3)
	b := materializedViewBase{id: 501, partition: 111, version: 3, channel: "p_11v0", cursor: 30}
	parent := s.meta.GetSegment(ctx, 501).Clone()
	parent.State = commonpb.SegmentState_Dropped
	parent.Compacted = true
	s.meta.Segments.SetSegment(501, parent)
	_, err := s.materializedViewInput(ctx, 11, 22, b, true)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	parent = parent.Clone()
	parent.RetainedL0OnCompaction = true
	s.meta.Segments.SetSegment(501, parent)
	_, err = s.materializedViewInput(ctx, 11, 22, b, true)
	require.NoError(t, err)
	for _, change := range []func(*materializedViewBase){
		func(b *materializedViewBase) { b.cursor = 0 },
		func(b *materializedViewBase) { b.cursor++ },
		func(b *materializedViewBase) { b.version = 0 },
		func(b *materializedViewBase) { b.partition++ },
		func(b *materializedViewBase) { b.id++ },
		func(b *materializedViewBase) { b.channel = "q_11v1" },
	} {
		invalid := b
		change(&invalid)
		_, err = s.materializedViewInput(ctx, 11, 22, invalid, true)
		require.Error(t, err)
	}
	view := &viewpb.DataViewOfCollection{CollectionId: 11, Shards: []*viewpb.DataViewOfShard{{Vchannel: b.channel, Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 111, SegmentIds: []int64{501}}}}}}
	for _, channel := range []string{b.channel, "other"} {
		_, err = s.walkMaterializedViewShard(ctx, 22, view, channel, true, nil)
		require.Error(t, err)
	}
	view.Shards = append(view.Shards, view.Shards[0])
	_, err = s.walkMaterializedViewShard(ctx, 22, view, b.channel, true, nil)
	require.Error(t, err)
}
