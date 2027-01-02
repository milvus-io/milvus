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
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	datacatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const admissionChannel = "v1"

func anchorFixture(t *testing.T) (*ServerHandler, *msgpb.MsgPosition) {
	t.Helper()
	m := compactionAdmissionMeta(t)
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	s := &Server{meta: m, domainMetas: domainMetas{indexMeta: m.IndexCatalog.(*index.IndexMeta)}, dataViewManager: m.DataViewManager}
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	s.SetCollectionDroppedChecker(func(context.Context, int64) (bool, error) { return false, nil })
	m.AddCollection(&meta.CollectionInfo{ID: 1, Schema: readinessVectorSchema(), VChannelNames: []string{admissionChannel}, Partitions: []int64{1}, PartitionIDsByName: map[string]int64{"p": 1}})
	return &ServerHandler{s: s}, &msgpb.MsgPosition{ChannelName: admissionChannel, Timestamp: 100}
}

func snapshotAt(t *testing.T, h *ServerHandler, cut *msgpb.MsgPosition, ref dataview.DataViewRef) (*snapshotstorage.SnapshotData, error) {
	t.Helper()
	return h.GenSnapshotFromDataViews(t.Context(), 1, []*msgpb.MsgPosition{cut}, map[string]*message.AppendResult{cut.ChannelName: {DataView: ref.DataView}})
}

func anchorL0(id int64, start, end uint64) *meta.SegmentInfo {
	return meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 1, PartitionID: 1, InsertChannel: admissionChannel, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, StartPosition: &msgpb.MsgPosition{Timestamp: start}, DmlPosition: &msgpb.MsgPosition{Timestamp: end}, Deltalogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: id, LogSize: 2}}}}})
}

func TestSnapshotCallbackCompatibility(t *testing.T) {
	const channel = "p_1v0"
	for _, tc := range []struct {
		name           string
		id             int64
		barrier, local bool
	}{
		{name: "legacy SYNC_UP", local: true},
		{name: "zero ID BARRIER", barrier: true},
		{name: "stable ID SYNC_UP", id: 42},
		{name: "local stable ID", id: 43, local: true},
		{name: "incomplete BARRIER", id: 44, barrier: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			h, _ := anchorFixture(t)
			sm, err := snapshot.NewSnapshotMeta(ctx, datacatalog.NewCatalog(meta.NewMetaMemoryKV(), ""), h.s.meta.ChunkManager)
			require.NoError(t, err)
			t.Cleanup(sm.Close)
			manager := snapshot.NewSnapshotManager(h.s.meta, sm, nil, snapshotTestAllocator(t), h, nil, nil, nil)
			callbacks := &ddl.Callbacks{Deps: ddl.Deps{Meta: meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 1}), SnapshotManager: manager}}
			legacy := mockey.Mock((*ServerHandler).GenSnapshot).Return(&snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 1},
				Collection:   &datapb.CollectionDescription{Schema: readinessVectorSchema()},
			}, nil).Build()
			defer legacy.UnPatch()
			mode := message.OptBuildBroadcastAckSyncUp()
			if tc.barrier {
				mode = message.OptBuildBroadcastAckBarrier()
			}
			builder := message.NewCreateSnapshotMessageBuilderV2().
				WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: tc.id, Name: "cut"}).
				WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{channel}, mode)
			if tc.local {
				builder.WithUnreplicable()
			}
			result := message.BroadcastResultCreateSnapshotMessageV2{
				Message: message.MustAsBroadcastCreateSnapshotMessageV2(builder.MustBuildBroadcast()),
				Results: map[string]*message.AppendResult{channel: {TimeTick: 100, LastConfirmedMessageID: rmq.NewRmqID(10)}},
			}
			err = callbacks.CreateSnapshotV2AckCallback(ctx, result)
			if tc.barrier && tc.id != 0 {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Zero(t, legacy.Times())
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, legacy.Times())
			info, err := sm.GetSnapshot(ctx, 1, "cut")
			require.NoError(t, err)
			require.Equal(t, !tc.local && tc.id != 0, info.GetReplicable())
			if tc.id == 0 {
				require.EqualValues(t, 7001, info.GetId())
			} else {
				require.Equal(t, tc.id, info.GetId())
			}
			drop := func(id int64) error {
				msg := message.NewDropSnapshotMessageBuilderV2().
					WithHeader(&message.DropSnapshotMessageHeader{CollectionId: 1, Name: "cut", SnapshotId: id}).
					WithBody(&message.DropSnapshotMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
				return callbacks.DropSnapshotV2AckCallback(ctx, message.BroadcastResultDropSnapshotMessageV2{Message: message.MustAsBroadcastDropSnapshotMessageV2(msg)})
			}
			require.NoError(t, drop(99))
			_, err = sm.GetSnapshot(ctx, 1, "cut")
			require.NoError(t, err)
			require.NoError(t, drop(tc.id))
			_, err = sm.GetSnapshot(ctx, 1, "cut")
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		})
	}
}

func TestBatchSnapshotViewUsesOriginalFence(t *testing.T) {
	h, cut := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	base := func(id int64, start, commit uint64) *meta.SegmentInfo {
		segment := admissionSegment(id)
		segment.ManifestPath = packed.MarshalManifestPath("base", id)
		segment.StorageVersion = storage.StorageV3
		segment.StartPosition = &msgpb.MsgPosition{Timestamp: start}
		segment.CommitTimestamp = commit
		return segment
	}
	// The page runs after two more flushes and an import. A segment that
	// started before the cut but committed at the cut is also too new.
	m.Segments.PublishSegments([]*meta.SegmentInfo{
		base(1, 10, 0), base(2, 100, 0), base(3, 101, 0),
		base(4, 15, 100), base(5, 15, 99),
		anchorL0(6, 60, 80), anchorL0(7, 100, 110),
	})
	positions := []*msgpb.MsgPosition{cut}
	acks, release, err := h.s.pinBatchSnapshotView(ctx, 1, positions)
	require.NoError(t, err)
	defer release()
	require.Equal(t, cut.Timestamp, acks[cut.ChannelName].TimeTick)
	pinned := proto.CloneOf(acks[cut.ChannelName].DataView())
	data, err := h.GenSnapshotFromDataViews(ctx, 1, positions, acks)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{1, 5, 6}, data.SegmentIDs)
	require.EqualValues(t, 100, data.SnapshotInfo.CreateTs)
	require.True(t, proto.Equal(pinned, acks[cut.ChannelName].DataView()), "filtering a late view must not mutate the shared projection")
	_, _, err = h.s.pinBatchSnapshotView(ctx, 99, positions)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

func TestBatchSnapshotReplicatedGenerationAcrossStores(t *testing.T) {
	client, err := clientv3.New(clientv3.Config{Endpoints: Params.EtcdCfg.Endpoints.GetAsStrings(), DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	defer client.Close()
	for _, tc := range []struct {
		name   string
		inline string
		mode   datapb.SnapshotStorageMode
	}{
		{name: "MetaKV", inline: "true", mode: datapb.SnapshotStorageMode_SnapshotStorageModeMetaKV},
		{name: "object storage", inline: "false", mode: datapb.SnapshotStorageMode_SnapshotStorageModeObjectStorage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, cut := anchorFixture(t)
			ctx, m := t.Context(), h.s.meta
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SnapshotEnableSmallSnapshotOptimize, tc.inline)
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SnapshotSmallSnapshotMaxBytes, "524288")
			base := admissionSegment(10)
			base.StorageVersion = storage.StorageV3
			base.ManifestPath = packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/1/1/10"), 4)
			base.StartPosition = &msgpb.MsgPosition{Timestamp: 5}
			m.Segments.SetSegment(base.ID, base)
			// The inline writer requires real transaction predicates.
			kv := etcdkv.NewEtcdKV(client, "batch-generation-"+uuid.NewString()+"/meta")
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				require.NoError(t, kv.RemoveWithPrefix(cleanup, ""))
			})
			cat := datacatalog.NewCatalog(kv, "")
			open := func() (*snapshot.SnapshotMeta, *snapshot.BatchSnapshotManager) {
				sm, err := snapshot.NewSnapshotMeta(ctx, cat, m.ChunkManager)
				require.NoError(t, err)
				t.Cleanup(sm.Close)
				jobs, err := snapshot.NewBatchSnapshotMeta(ctx, cat)
				require.NoError(t, err)
				sm.BatchJobs = jobs
				manager := snapshot.NewSnapshotManager(m, sm, nil, nil, h, nil, nil, nil)
				batch := snapshot.NewBatchSnapshotManager(ctx, jobs, m, manager)
				t.Cleanup(batch.Close)
				batch.Replication.PinView = h.s.pinBatchSnapshotView
				return sm, batch
			}
			sm, batch := open()
			// Preserve a local reader of the generation being superseded.
			require.NoError(t, sm.SaveSnapshot(ctx, &snapshotstorage.SnapshotData{
				SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 1, Name: "nightly", Id: 41},
				Collection:   &datapb.CollectionDescription{Schema: readinessVectorSchema()},
			}))
			pin, _, err := sm.PinSnapshot(ctx, 1, "nightly", 0)
			require.NoError(t, err)
			require.NoError(t, batch.SubmitJob(ctx, &datapb.BatchSnapshotJob{
				JobId: 100, SnapshotName: "nightly", State: datapb.BatchSnapshotJobState_BatchSnapshotJobPending,
				Replicated: true, TotalCollections: 1, CchannelFreezeTs: 100,
				PchannelFences: []*datapb.BatchSnapshotPChannelFence{{Pchannel: cut.ChannelName, TimeTick: cut.Timestamp}},
			}))
			page := &messagespb.BatchSnapshotChunk{NextCursor: 2, FirstSnapshotId: 42, CollectionIds: []int64{1}, Last: true}
			// Lose only the cursor write after the generation CAS has succeeded.
			fail := mockey.Mock((*datacatalog.Catalog).Update).When(func(c *datacatalog.Catalog, _ context.Context, actions ...metastore.UpdateAction) bool {
				if c != cat || len(actions) != 1 {
					return false
				}
				_, checkpoint := actions[0].Entry.(*datapb.BatchSnapshotJob)
				return checkpoint
			}).Return(merr.ErrServiceUnavailable).Build()
			err = batch.ApplyChunk(ctx, 100, page)
			fail.UnPatch()
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			committed, err := sm.GetSnapshot(ctx, 1, "nightly")
			require.NoError(t, err)
			require.EqualValues(t, 42, committed.GetId())
			require.Equal(t, tc.mode, committed.GetStorageMode())
			require.True(t, committed.GetReplicable())
			require.Zero(t, batch.GetJob(100).SucceededCollections)
			reopened, resumed := open()
			require.NoError(t, resumed.ApplyChunk(ctx, 100, page))
			require.EqualValues(t, 1, resumed.GetJob(100).SucceededCollections)
			require.Zero(t, resumed.ActiveCount())
			data, err := reopened.ReadSnapshotDataByID(ctx, 1, "nightly", true, 42)
			require.NoError(t, err)
			require.True(t, data.SnapshotInfo.GetReplicable())
			require.Len(t, data.Segments, 1)
			require.Equal(t, base.ManifestPath, data.Segments[0].GetManifestPath())
			old, ok := reopened.SnapshotID2Info.Get(41)
			require.True(t, ok)
			require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, old.GetState())
			require.Equal(t, []int64{pin}, old.GetPinIds())
			_, _, _, err = reopened.UnpinSnapshot(ctx, pin)
			require.NoError(t, err)
			_, err = reopened.ReadSnapshotDataByID(ctx, 1, "nightly", false, 41)
			require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
		})
	}
}

func TestSnapshotAnchorL0PublicationInterleavings(t *testing.T) {
	h, c := anchorFixture(t)
	m := h.s.meta
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath("base", 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{parent, anchorL0(2, 60, 80), anchorL0(3, 100, 110), anchorL0(4, 20, 50)})
	v, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	version := v.Version()
	result, err := snapshotAt(t, h, c, v)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.SegmentIDs)
	require.Equal(t, parent.ManifestPath, result.Segments[0].ManifestPath)
	admissionRetire(m, 2)
	result, err = snapshotAt(t, h, c, v)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.SegmentIDs, "retired L0 must survive until AckAll")
	updated := parent.Clone()
	updated.ManifestPath = packed.MarshalManifestPath("base", 2)
	updated.TransformStartAfterTimetick = 80
	m.Segments.SetSegment(1, updated)
	fresh, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	defer fresh.Deref()
	require.False(t, proto.Equal(version, fresh.Version()))
	result, err = snapshotAt(t, h, c, fresh)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.SegmentIDs, "W=50 still needs the L0 after A advances to 80")
	view, publish, abort, err := m.DataViewManager.PrepareFlush(t.Context(), dataview.FlushDataViewEvent{
		CollectionID: 1, GrowingTransformStarts: map[string]uint64{admissionChannel: 80},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, m.Catalog.Update(t.Context(), metastore.SaveDataView(view)))
	publish()
	advanced, err := m.DataViewManager.Latest(t.Context(), 1)
	require.NoError(t, err)
	defer advanced.Deref()
	result, err = snapshotAt(t, h, c, advanced)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, result.SegmentIDs)
	// Reacquisition during recovery keeps the old version past the first sweep.
	exact, err := h.s.DataViewProvider().Get(t.Context(), 1, version)
	require.NoError(t, err)
	v.Deref()
	require.NoError(t, m.DataViewManager.GarbageCollect(t.Context(), 1, 1))
	ref, err := m.DataViewManager.Get(t.Context(), 1, version)
	require.NoError(t, err)
	require.NotNil(t, ref)
	ref.Deref()
	exact.Deref()
	require.NoError(t, m.DataViewManager.GarbageCollect(t.Context(), 1, 1))
	exact, err = h.s.DataViewProvider().Get(t.Context(), 1, version)
	require.NoError(t, err)
	require.Nil(t, exact)
}

func TestSnapshotRestoreExcludesImplicitPKLookup(t *testing.T) {
	lookup := model.UnmarshalIndexModel(&indexpb.FieldIndex{IndexInfo: indexparams.PKLookupIndex(1, 100)})
	user := &model.Index{CollectionID: 1, FieldID: 100, IndexID: 11, IndexName: "by_pk", IndexParams: lookup.IndexParams}
	definitions := snapshotIndexDefinitions([]*model.Index{lookup, user})
	require.Len(t, definitions, 1)
	require.Equal(t, user.IndexName, definitions[user.IndexID].GetIndexName())

	// Both indexes can be present on the same PK field in a pinned manifest.
	seg := &datapb.SegmentInfo{
		ID: 7, CollectionID: 1, ManifestPath: "pinned", ManifestHasIndex: true,
		IndexSummaries: []*datapb.SegmentIndexSummary{
			{IndexId: lookup.IndexID, FieldId: 100, BuildId: 42, IndexType: common.PKIndexTypeSTLSort, HasArtifact: true},
			{IndexId: user.IndexID, FieldId: 100, BuildId: 43, IndexType: common.PKIndexTypeSTLSort, HasArtifact: true},
		},
	}
	files, builds, err := collectSnapshotIndexSummaries(seg, definitions, nil, "")
	require.NoError(t, err)
	require.Empty(t, files)
	require.Equal(t, []int64{43}, builds)

	// A catalog-only lookup must also stay out of the explicit file list.
	seg.IndexSummaries = nil
	tasks := map[int64]*model.SegmentIndex{
		lookup.IndexID: {IndexID: lookup.IndexID, BuildID: 44, IndexState: commonpb.IndexState_Finished},
	}
	files, builds, err = collectSnapshotIndexSummaries(seg, definitions, tasks, "")
	require.NoError(t, err)
	require.Empty(t, files)
	require.Empty(t, builds)
}

func TestRewindSnapshotClearsLiveDeltaCounts(t *testing.T) {
	h, _ := anchorFixture(t)
	defer mockey.Mock((*meta.Meta).ReadManifestIndexesWithIO).Return(nil, nil).Build().UnPatch()
	defer mockey.Mock(packed.ReadManifestColumnGroups).Return(nil, nil).Build().UnPatch()
	defer mockey.Mock(packed.ReadManifestStatsPlaceholders).Return(nil, nil, nil).Build().UnPatch()

	info := &datapb.SegmentInfo{ManifestPath: "latest", Stats: &datapb.Statistics{
		InsertBinlogCount: 1, DeleteNumRows: 3, UpdateNumRows: 40, DeltaBinlogCount: 2,
	}}
	_, err := h.rewindSnapshotBase(t.Context(), info, "older", nil, nil)
	require.NoError(t, err)
	require.True(t, proto.Equal(&datapb.Statistics{InsertBinlogCount: 1}, info.GetStats()))
}

func TestSnapshotAnchorOldManifestAndDroppedInputs(t *testing.T) {
	h, c := anchorFixture(t)
	m := h.s.meta
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: m.ChunkManager.RootPath()}
	defer mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build().UnPatch()
	base := filepath.Join(cfg.RootPath, "insert_log", "1", "1", "1")
	entry := packed.ManifestIndexInfo{ColumnName: "2", FieldID: 2, IndexID: 10, BuildID: 56, IndexName: "vec", IndexType: "FLAT", IndexVersion: 1, Path: "56/1", IndexFileKeys: []string{"index.bin"}, IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED}
	columns := []packed.ColumnGroupEntry{{
		Columns: []string{"2", "3", "5"}, Format: "parquet",
		Files: []packed.ColumnGroupFileEntry{{Path: filepath.Join(base, "_data/first.parquet"), EndIndex: 2000}},
	}}
	old, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{ColumnGroups: columns, Indexes: []packed.ManifestIndexInfo{entry}})
	require.NoError(t, err)
	p := admissionSegment(1)
	p.ManifestPath = old
	p.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{p, anchorL0(2, 60, 70)})
	sm, err := snapshot.NewSnapshotMeta(t.Context(), m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	h.s.snapshotMeta = sm
	source := h.s.BroadcastDataViews()
	v, err := source.Refresh(t.Context(), 1)
	require.NoError(t, err)
	defer v.Deref()
	version := v.Version()
	entry.BuildID = 57
	entry.Path = "57/1"
	postCutDelete := filepath.Join(base, "delta", "post-cut")
	current, err := packed.CommitManifestUpdates(old, cfg, &packed.ManifestUpdates{
		Indexes:   []packed.ManifestIndexInfo{entry},
		DeltaLogs: []packed.DeltaLogEntry{{Path: postCutDelete, NumEntries: 1}},
	})
	require.NoError(t, err)
	updated := p.Clone()
	updated.ManifestPath = current
	sizes := &datapb.FieldLogicalSizes{Version: 1, RowCount: 2000, Fields: map[int64]*datapb.FieldLogicalSize{3: {PayloadBytes: 8000}}}
	updated.FieldLogicalSizesManifest = current //nolint:staticcheck
	updated.Stats = &datapb.Statistics{
		InsertBinlogSize: 8192, InsertBinlogCount: 1, StatsBinlogSize: 100, TimestampTo: 50, FieldLogicalSizes: sizes, //nolint:staticcheck
		NullCounts: map[int64]int64{3: 1, 5: 0}, ValidElementCounts: map[int64]int64{3: 30, 5: 20},
		DeleteNumRows: 1, DeltaBinlogCount: 1, DeltaBinlogSize: 300, DeltaTimestampFrom: 150, DeltaTimestampTo: 160,
	}
	updated.IndexSummaries = []*datapb.SegmentIndexSummary{{FieldId: 3, IndexId: 12, BuildId: 60, HasArtifact: true}}
	tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
	h.s.indexMeta.SegmentIndexes.Insert(1, tasks)
	for id, build := range map[int64]int64{10: 58, 11: 59, 12: 60} {
		tasks.Insert(id, &model.SegmentIndex{
			CollectionID: 1, PartitionID: 1, SegmentID: 1, IndexID: id, BuildID: build,
			IndexVersion: 1, IndexType: "HNSW", IndexFileKeys: []string{"index.bin"}, IndexState: commonpb.IndexState_Finished, ManifestPublished: id == 12,
		})
	}
	updated.Deltalogs = anchorL0(8, 150, 160).Deltalogs
	updated.State = commonpb.SegmentState_Dropped
	updated.Compacted = true
	l0 := m.GetSegment(t.Context(), 2).Clone()
	l0.State = commonpb.SegmentState_Dropped
	l0.Compacted = true
	m.Segments.PublishSegments([]*meta.SegmentInfo{updated, l0, admissionSegment(7, 1), anchorL0(8, 150, 160)})
	result, err := snapshotAt(t, h, c, v)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{1, 2}, result.SegmentIDs)
	require.Equal(t, []int64{56}, result.BuildIDs)
	require.True(t, result.IndexFilesFromManifest)
	require.True(t, result.Segments[0].GetManifestHasIndex())
	require.True(t, packed.SameManifestPath(old, result.Segments[0].ManifestPath))
	require.Empty(t, result.Segments[0].GetDeltalogs())
	deltas, err := packed.GetDeltaLogPathsFromManifest(current, cfg)
	require.NoError(t, err)
	require.Len(t, deltas, 1)
	deltas, err = packed.GetDeltaLogPathsFromManifest(result.Segments[0].ManifestPath, cfg)
	require.NoError(t, err)
	require.Empty(t, deltas)
	require.Equal(t, datapb.SegmentLevel_L0, result.Segments[1].GetSegmentLevel())
	require.Contains(t, result.Segments[1].GetDeltalogs()[0].GetBinlogs()[0].LogPath, "/2")
	t.Run("only insert statistics survive", func(t *testing.T) {
		require.True(t, proto.Equal(&datapb.Statistics{
			InsertBinlogSize: 8192, InsertBinlogCount: 1, StatsBinlogSize: 100, TimestampTo: 50,
			NullCounts: map[int64]int64{3: 1, 5: 0}, ValidElementCounts: map[int64]int64{3: 30, 5: 20},
		}, result.Segments[0].Stats))
		require.Nil(t, result.Segments[0].GetFieldLogicalSizes()) //nolint:staticcheck
		require.EqualValues(t, 300, updated.Stats.DeltaBinlogSize)
		require.NotNil(t, updated.Stats.FieldLogicalSizes) //nolint:staticcheck
	})
	t.Run("historical manifest wins alongside catalog files", func(t *testing.T) {
		files := result.Segments[0].IndexFiles
		require.Len(t, files, 1)
		require.EqualValues(t, 59, files[0].BuildID)
		require.Equal(t, "HNSW", files[0].IndexType)
		require.Equal(t, []string{filepath.Join(cfg.RootPath, "index_files/59/1/1/1/index.bin")}, files[0].IndexFilePaths)
		result.SnapshotInfo = &datapb.SnapshotInfo{Id: 42, CollectionId: 1, Name: "historical"}

		minimum, found, busy := m.DataViewManager.MinManifestVersion(1, 1)
		require.True(t, found && !busy)
		require.EqualValues(t, 1, minimum)
		require.NoError(t, sm.SaveSnapshot(t.Context(), result))
		require.Equal(t, []int64{56, 59}, result.BuildIDs)
		sm.SetManifestIndexReader(m.ReadManifestIndexesWithIO)
		saved, err := sm.ReadSnapshotDataByID(t.Context(), 1, "historical", true, 42)
		require.NoError(t, err)
		require.Len(t, saved.Segments[0].IndexFiles, 2)
		for _, id := range []int64{56, 57, 58, 59, 60} {
			require.Equal(t, id == 56 || id == 59, sm.IsBuildIDGCBlocked(1, id))
		}
	})
	// Now pin the revision with a delete, then replace the indexed column.
	columns[0].Columns = []string{"3", "4"}
	columns[0].Files[0].Path = filepath.Join(base, "_data/replaced.parquet")
	replaced, err := packed.CommitManifestUpdates(current, cfg, &packed.ManifestUpdates{
		DropColumns: []string{"3"}, ColumnGroups: columns,
		DeltaLogs: []packed.DeltaLogEntry{{Path: filepath.Join(base, "delta/later"), NumEntries: 2}},
	})
	require.NoError(t, err)
	newer := updated.Clone()
	newer.ManifestPath = replaced
	newer.FieldLogicalSizesManifest = replaced //nolint:staticcheck
	newer.Stats.DeleteNumRows = 3
	newer.Stats.InsertBinlogSize, newer.Stats.InsertBinlogCount, newer.Stats.StatsBinlogSize = 12000, 2, 200
	newer.Stats.NullCounts[4], newer.Stats.ValidElementCounts[4] = 2, 40
	newer.Stats.Formats = []string{"parquet"}
	newer.Stats.LoadResource = &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{3, 4}}}}
	_, revision, err := packed.UnmarshalManifestPath(current)
	require.NoError(t, err)
	earlier := &snapshotstorage.SnapshotData{}
	indexes := h.s.indexMeta.GetIndexesForCollection(1, "")
	catalog, _ := tasks.Get(11)
	require.NoError(t, h.appendSnapshotBase(t.Context(), earlier, newer.SegmentInfo, revision, snapshotIndexDefinitions(indexes), map[int64]*model.SegmentIndex{11: catalog}))
	require.Empty(t, earlier.Segments[0].IndexFiles)
	require.Nil(t, earlier.Segments[0].GetFieldLogicalSizes()) //nolint:staticcheck
	require.False(t, snapshotstorage.HasDeltaSegmentStats(earlier.Segments[0].Stats))
	deltas, err = packed.GetDeltaLogPathsFromManifest(earlier.Segments[0].ManifestPath, cfg)
	require.NoError(t, err)
	require.Equal(t, []string{postCutDelete}, deltas)
	want := &datapb.Statistics{TimestampTo: 50, NullCounts: map[int64]int64{5: 0}, ValidElementCounts: map[int64]int64{5: 20}}
	t.Run("replaced and new columns", func(t *testing.T) {
		require.True(t, proto.Equal(want, earlier.Segments[0].Stats), earlier.Segments[0].Stats)
	})
	t.Run("no catalog tasks or logical sizes", func(t *testing.T) {
		seg := newer.Clone()
		meta.ClearFieldLogicalSizes(seg.SegmentInfo)
		data := &snapshotstorage.SnapshotData{}
		require.NoError(t, h.appendSnapshotBase(t.Context(), data, seg.SegmentInfo, revision, nil, nil))
		require.Empty(t, data.BuildIDs)
		require.True(t, proto.Equal(want, data.Segments[0].Stats), data.Segments[0].Stats)
		require.EqualValues(t, 12000, seg.Stats.InsertBinlogSize)
		require.Contains(t, seg.Stats.NullCounts, int64(4))
	})
	// Neither an unreadable pinned revision nor a failed column comparison
	// may publish a segment with the latest statistics.
	newer.ManifestPath = packed.MarshalManifestPath(base, revision+10)
	missing := &snapshotstorage.SnapshotData{}
	require.Error(t, h.appendSnapshotBase(t.Context(), missing, newer.SegmentInfo, revision+9, nil, nil))
	require.Empty(t, missing.Segments)
	m.Segments.SetSegment(1, newer)
	recovered, err := source.Get(t.Context(), 1, version)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	defer recovered.Deref()
	_, err = snapshotAt(t, h, c, recovered)
	require.Error(t, err)
}

func TestSnapshotAnchorL0Window(t *testing.T) {
	h, cut := anchorFixture(t)
	m := h.s.meta
	v, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	defer v.Deref()
	result, err := snapshotAt(t, h, cut, v)
	require.NoError(t, err)
	require.Empty(t, result.Segments)
	for id := int64(1); id <= 12; id++ {
		seg := anchorL0(id, 40, 80)
		switch id {
		case 1:
			seg.State = commonpb.SegmentState_Dropped
		case 2:
			seg.State = commonpb.SegmentState_Importing
		case 3:
			seg.IsImporting = true
		case 4:
			seg.PartitionID = 2
			seg.State = commonpb.SegmentState_Dropped
			seg.Compacted = true
		case 5:
			seg.CommitTimestamp = 100
		case 6:
			seg.CommitTimestamp = 50
		case 7:
			seg.InsertChannel = "other"
		case 8:
			seg.Deltalogs = nil
		case 9:
			seg.PartitionID = common.AllPartitionsID
		case 10:
			seg.DmlPosition = nil
		case 11:
			seg.State = commonpb.SegmentState_Dropped
			seg.Compacted = true
		case 12:
			seg.CommitTimestamp = 90
		}
		m.Segments.SetSegment(id, seg)
	}
	require.NoError(t, h.s.validateSnapshotBases(t.Context(), 1))
	result, err = snapshotAt(t, h, cut, v)
	require.NoError(t, err)
	require.Equal(t, []int64{9, 10, 11, 12}, result.SegmentIDs)
	m.Segments.SetSegment(13, anchorL0(13, 80, 110))
	_, err = snapshotAt(t, h, cut, v)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotAnchorEmptyAndImportOnlyShards(t *testing.T) {
	h, cut := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	_, err := m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 2, VChannels: []string{"a", "b"}, TransformStarts: map[string]uint64{"a": 50, "b": 50}})
	require.NoError(t, err)
	coll := &meta.CollectionInfo{ID: 2, Schema: readinessVectorSchema(), VChannelNames: []string{"a", "b"}, Partitions: []int64{1}, State: etcdpb.CollectionState_CollectionRestoring}
	m.AddCollection(coll)
	_, err = h.s.refreshBroadcastDataView(ctx, 2)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	published := *coll
	published.State = etcdpb.CollectionState_CollectionCreated
	m.AddCollection(&published)
	v1, err := h.s.refreshBroadcastDataView(ctx, 2)
	require.NoError(t, err)
	defer v1.Deref()
	for id, ch := range map[int64]string{21: "a", 22: "b"} {
		imported := admissionSegment(id)
		imported.CollectionID = 2
		imported.InsertChannel = ch
		imported.CommitTimestamp = 80
		imported.TransformStartAfterTimetick = 80
		imported.ManifestPath = packed.MarshalManifestPath("imported", 1)
		imported.StorageVersion = storage.StorageV3
		m.Segments.SetSegment(id, imported)
	}
	v2, err := h.s.refreshBroadcastDataView(ctx, 2)
	require.NoError(t, err)
	defer v2.Deref()
	require.False(t, proto.Equal(v1.Version(), v2.Version()))
	positions := []*msgpb.MsgPosition{{ChannelName: "a", Timestamp: 70}, {ChannelName: "b", Timestamp: 90}}
	result, err := h.GenSnapshotFromDataViews(ctx, 2, positions, map[string]*message.AppendResult{"a": {DataView: v1.DataView}, "b": {DataView: v2.DataView}})
	require.NoError(t, err)
	require.Equal(t, []int64{22}, result.SegmentIDs)
	require.EqualValues(t, 70, result.SnapshotInfo.CreateTs)
	_, err = h.GenSnapshotFromDataViews(ctx, 2, positions[:1], nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	cut.ChannelName = "missing"
	_, err = snapshotAt(t, h, cut, v1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = h.GenSnapshotFromDataViews(ctx, 2, positions, map[string]*message.AppendResult{"a": {}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotAnchorMixedShardAndIntegrityErrors(t *testing.T) {
	h, c := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	legacy, versioned := admissionSegment(1), admissionSegment(2)
	versioned.ManifestPath = packed.MarshalManifestPath("base", 2)
	versioned.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{legacy, versioned})
	v, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer v.Deref()
	require.ErrorIs(t, h.s.validateSnapshotBases(ctx, 1), merr.ErrOperationNotSupported)
	_, err = snapshotAt(t, h, c, v)
	require.ErrorIs(t, err, merr.ErrOperationNotSupported)
	m.Segments.DropSegment(1)
	require.NoError(t, h.s.validateSnapshotBases(ctx, 1))
	v2, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer v2.Deref()
	older := versioned.Clone()
	older.ManifestPath = packed.MarshalManifestPath("base", 1)
	m.Segments.SetSegment(2, older)
	_, err = snapshotAt(t, h, c, v2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	m.Segments.DropSegment(2)
	_, err = snapshotAt(t, h, c, v2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotAnchorAcceptsMixFallbackParent(t *testing.T) {
	h, c := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath("parent", 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(1, parent)
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	ref.Deref()

	admissionRetire(m, 1)
	child := admissionSegment(3, 1)
	child.ManifestPath = packed.MarshalManifestPath("child", 2)
	child.StorageVersion = storage.StorageV3
	child.TransformStartAfterTimetick = 80
	consumed := anchorL0(2, 60, 80)
	consumed.State = commonpb.SegmentState_Dropped
	consumed.Compacted = true
	m.Segments.PublishSegments([]*meta.SegmentInfo{child, consumed})

	version, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer version.Deref()
	result, err := snapshotAt(t, h, c, version)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.SegmentIDs)
	require.Equal(t, parent.ManifestPath, result.Segments[0].ManifestPath)
}

func TestSnapshotAdmissionChecksRetiredFallback(t *testing.T) {
	h, _ := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	parent := admissionSegment(1)
	parent.StorageVersion = storage.StorageV1
	m.Segments.SetSegment(1, parent)
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	ref.Deref()
	admissionRetire(m, 1)
	child := admissionSegment(2, 1)
	child.StorageVersion = storage.StorageV3
	child.ManifestPath = packed.MarshalManifestPath("child", 1)
	m.Segments.SetSegment(2, child)
	require.ErrorIs(t, h.s.validateSnapshotBases(ctx, 1), merr.ErrOperationNotSupported)
	admissionFinishIndexes(m, 2, 10, 11, 12)
	require.NoError(t, h.s.validateSnapshotBases(ctx, 1))
	h.s.UpdateStateCode(commonpb.StateCode_Abnormal)
	require.Error(t, h.s.validateSnapshotBases(ctx, 1))
	ref, err = h.s.refreshBroadcastDataView(ctx, 1)
	require.Error(t, err)
	require.Nil(t, ref)
}

func TestSnapshotPinsBeforeCommitImportAckAll(t *testing.T) {
	ctx := t.Context()
	s, catalog, commit := newLegacyImportCommitCallbackTest(t)
	m := s.meta
	channels := []string{"v1", "v2"}
	m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: readinessVectorSchema(), VChannelNames: channels, Partitions: []int64{1}, PartitionIDsByName: map[string]int64{"p": 1}})
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	s.indexMeta = index.NewSegmentIndexMeta(catalog)
	m.IndexCatalog = s.indexMeta
	sm, err := snapshot.NewSnapshotMeta(ctx, catalog, m.ChunkManager)
	require.NoError(t, err)
	defer sm.Close()
	s.snapshotMeta = sm
	s.snapshotManager = snapshot.NewSnapshotManager(m, sm, nil, nil, &ServerHandler{s: s}, nil, nil, nil)
	s.ddl = newDDLCallbacks(s)
	// v1 finishes a private Sort before CommitImport. v2 commits its original segment.
	m.Segments.DropSegment(11)
	for _, id := range []int64{10, 20} {
		seg := m.GetSegment(ctx, id).Clone()
		seg.Level, seg.StorageVersion, seg.IsSorted = datapb.SegmentLevel_L1, storage.StorageV3, id == 20
		seg.ManifestPath = packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log", metautil.JoinIDPath(100, 1, id)), 2)
		m.Segments.SetSegment(id, seg)
	}
	_, err = m.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID: 50, Type: datapb.CompactionType_SortCompaction, CollectionID: 100, Schema: readinessVectorSchema(), InputSegments: []int64{10},
	}, &datapb.CompactionPlanResult{
		PlanID: 50, Segments: []*datapb.CompactionSegment{{
			SegmentID: 11, NumOfRows: 1, IsSorted: true, InsertLogs: m.GetSegment(ctx, 10).GetBinlogs(),
			StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/100/1/11"), 2),
		}},
	})
	require.NoError(t, err)
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 10).GetState())
	require.Zero(t, m.GetSegment(ctx, 11).GetCommitTimestamp())

	// One shard already has a committed import. The other has no pinned bases.
	old := admissionSegment(5)
	old.CollectionID, old.InsertChannel = 100, "v1"
	old.StorageVersion, old.ManifestPath = storage.StorageV3, packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/100/1/5"), 1)
	old.CommitTimestamp, old.TransformStartAfterTimetick = 140, 140
	m.Segments.SetSegment(old.ID, old)
	for i, ch := range channels {
		tick := commit.Results[ch].TimeTick
		l0 := anchorL0(int64(30+i), tick+1, tick+10)
		l0.CollectionID, l0.InsertChannel = 100, ch
		m.Segments.SetSegment(l0.ID, l0)
	}

	// Only the durable shard ACKs exist. The flush certificates would otherwise
	// advance the empty shard past its delete before CommitImport can publish.
	pending := mockey.Mock(broadcast.PendingCommitImportAckTimeTick).To(func(collectionID, jobID int64, channel string) uint64 {
		require.EqualValues(t, 100, collectionID)
		require.EqualValues(t, 1, jobID)
		return commit.Results[channel].TimeTick
	}).Build()
	defer pending.UnPatch()
	before, err := s.refreshImportDataView(ctx, 100)
	require.NoError(t, err)
	before.Deref()
	view, publish, abort, err := s.dataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: 100, GrowingTransformStarts: map[string]uint64{"v1": 250, "v2": 350},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(view)))
	publish()
	acks := make(map[string]*message.AppendResult)
	for _, ch := range channels {
		ref, err := s.BroadcastDataViews().Refresh(ctx, 100)
		require.NoError(t, err)
		defer ref.Deref()
		tick := commit.Results[ch].TimeTick
		for _, shard := range ref.DataView().GetShards() {
			if shard.Vchannel != ch {
				continue
			}
			require.Equal(t, tick, shard.GetGrowingTransformStartAfterTimetick())
			require.LessOrEqual(t, shard.GetCompactedTransformStartAfterTimetick(), tick)
			if ch == "v1" {
				require.Len(t, shard.Partitions, 1)
				require.Equal(t, []int64{5}, shard.Partitions[0].SegmentIds)
			} else {
				require.Empty(t, shard.Partitions)
				require.Equal(t, tick, shard.GetCompactedTransformStartAfterTimetick())
			}
		}
		acks[ch] = &message.AppendResult{TimeTick: tick + 50, LastConfirmedMessageID: rmq.NewRmqID(int64(tick)), AckDataVersion: ref.Version(), DataView: ref.DataView}
	}
	require.True(t, m.GetSegment(ctx, 11).GetIsImporting())
	require.True(t, m.GetSegment(ctx, 20).GetIsImporting())
	require.NoError(t, s.ddl.CommitImportV2AckCallback(ctx, commit))
	sorted := m.GetSegment(ctx, 11)
	require.Equal(t, commonpb.SegmentState_Flushed, sorted.GetState())
	require.False(t, sorted.GetIsImporting())
	require.False(t, sorted.GetIsInvisible())
	require.False(t, sorted.GetCreatedByCompaction())
	require.Equal(t, commit.Results["v1"].TimeTick, sorted.GetCommitTimestamp())
	require.Equal(t, []int64{10}, sorted.GetCompactionFrom())
	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 100, Name: "after_import", SnapshotId: 42}).
		WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
	require.NoError(t, s.ddl.CreateSnapshotV2AckCallback(ctx, message.BroadcastResultCreateSnapshotMessageV2{
		Message: message.MustAsBroadcastCreateSnapshotMessageV2(msg), Results: acks,
	}))
	data, err := sm.ReadSnapshotDataByID(ctx, 100, "after_import", true, 42)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{5, 11, 20, 30, 31}, data.SegmentIDs)
	info, err := sm.GetSnapshot(ctx, 100, "after_import")
	require.NoError(t, err)
	require.True(t, info.GetReplicable())
	// A committed generation replays even after the callback's original inputs change.
	require.NoError(t, s.ddl.CreateSnapshotV2AckCallback(ctx, message.BroadcastResultCreateSnapshotMessageV2{
		Message: message.MustAsBroadcastCreateSnapshotMessageV2(msg), Results: acks,
	}))
	_, err = s.snapshotManager.CreateSnapshotFromAck(ctx, &message.CreateSnapshotMessageHeader{CollectionId: 100, Name: "after_import", SnapshotId: 43}, nil, nil, true)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	for _, seg := range data.Segments {
		if seg.GetSegmentLevel() == datapb.SegmentLevel_L0 {
			require.NotEmpty(t, seg.GetDeltalogs())
		} else if seg.GetSegmentId() != 5 {
			require.Equal(t, commit.Results[seg.GetChannelName()].TimeTick, seg.GetCommitTimestamp())
		}
	}
}

func TestSnapshotLateImportEligibility(t *testing.T) {
	ctx := t.Context()
	h, cut := anchorFixture(t)
	m := h.s.meta
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer ref.Deref()
	add := func(id int64, edit func(*meta.SegmentInfo)) {
		seg := admissionSegment(id)
		seg.CommitTimestamp, seg.StorageVersion, seg.ManifestPath = 80, storage.StorageV3, packed.MarshalManifestPath("import", 3)
		edit(seg)
		m.Segments.SetSegment(id, seg)
	}
	add(11, func(seg *meta.SegmentInfo) { seg.Binlogs = nil })
	add(10, func(seg *meta.SegmentInfo) {})
	add(13, func(seg *meta.SegmentInfo) { seg.State = commonpb.SegmentState_Flushing })
	for i, edit := range []func(*meta.SegmentInfo){
		func(seg *meta.SegmentInfo) { seg.CommitTimestamp = cut.Timestamp },
		func(seg *meta.SegmentInfo) { seg.CommitTimestamp = cut.Timestamp + 1 },
		func(seg *meta.SegmentInfo) { seg.IsImporting = true },
		func(seg *meta.SegmentInfo) { seg.IsFake = true },
		func(seg *meta.SegmentInfo) { seg.IsInvisible = true },
		func(seg *meta.SegmentInfo) { seg.CreatedByCompaction = true },
		// Public Sort and Mix both normalize the commit fence into row timestamps.
		func(seg *meta.SegmentInfo) { seg.CommitTimestamp, seg.CompactionFrom = 0, []int64{4} },
		func(seg *meta.SegmentInfo) {
			seg.CommitTimestamp, seg.CompactionFrom, seg.CreatedByCompaction = 0, []int64{4, 5}, true
		},
		func(seg *meta.SegmentInfo) { seg.PartitionID = 2 },
		func(seg *meta.SegmentInfo) { seg.InsertChannel = "other" },
		func(seg *meta.SegmentInfo) { seg.CollectionID = 2 },
		func(seg *meta.SegmentInfo) { seg.Binlogs, seg.ManifestPath = nil, "" },
		func(seg *meta.SegmentInfo) { seg.State, seg.Compacted = commonpb.SegmentState_Dropped, true },
	} {
		add(int64(i+20), edit)
	}
	data, err := snapshotAt(t, h, cut, ref)
	require.NoError(t, err)
	require.Equal(t, []int64{10, 11}, data.SegmentIDs)
	t.Run("candidate changes before locked read", func(t *testing.T) {
		changed := m.GetSegment(ctx, 10).Clone()
		changed.CommitTimestamp = cut.Timestamp
		defer mockey.Mock((*meta.Meta).GetSegment).To(func(mt *meta.Meta, _ context.Context, id int64) *meta.SegmentInfo {
			if id == 10 {
				return changed
			}
			return mt.Segments.GetSegment(id)
		}).Build().UnPatch()
		_, err := snapshotAt(t, h, cut, ref)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
	for _, edit := range []func(*meta.SegmentInfo){
		func(seg *meta.SegmentInfo) { seg.StorageVersion = storage.StorageV2 },
		func(seg *meta.SegmentInfo) { seg.StorageVersion, seg.ManifestPath = storage.StorageV2, "" },
		func(seg *meta.SegmentInfo) { seg.StorageVersion, seg.ManifestPath = storage.StorageV2, "bad" },
		func(seg *meta.SegmentInfo) { seg.ManifestPath = "" },
		func(seg *meta.SegmentInfo) { seg.ManifestPath = packed.MarshalManifestPath("import", 0) },
	} {
		add(12, edit)
		_, err = snapshotAt(t, h, cut, ref)
		require.ErrorIs(t, err, merr.ErrOperationNotSupported)
	}
	add(12, func(seg *meta.SegmentInfo) { seg.ManifestPath = "bad" })
	_, err = snapshotAt(t, h, cut, ref)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotLateImportSkipsPinnedLineage(t *testing.T) {
	h, cut := anchorFixture(t)
	m := h.s.meta
	add := func(id int64, parents ...int64) {
		seg := admissionSegment(id)
		seg.CommitTimestamp, seg.CompactionFrom = 80, parents
		seg.StorageVersion, seg.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("import", 1)
		m.Segments.SetSegment(id, seg)
	}
	add(5)
	ref, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	defer ref.Deref()
	require.Equal(t, []int64{5}, ref.DataView().GetShards()[0].Partitions[0].SegmentIds)

	// The pinned revision wins over both the current ID and its replacements.
	add(6, 5)
	add(7, 5)
	admissionRetire(m, 7)
	add(8, 7)
	add(9, 4) // An unrelated import whose original segment was collected.
	data, err := snapshotAt(t, h, cut, ref)
	require.NoError(t, err)
	require.Equal(t, []int64{5, 9}, data.SegmentIDs)
}

func TestSnapshotLateImportRetirement(t *testing.T) {
	for _, operation := range []string{"DropPartition", "Truncate", "CompactedBeforePin"} {
		t.Run(operation, func(t *testing.T) {
			ctx := t.Context()
			h, cut := anchorFixture(t)
			m := h.s.meta
			seg := admissionSegment(10)
			seg.IsImporting = true
			seg.StorageVersion, seg.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("import", 1)
			m.Segments.SetSegment(10, seg)
			commit := func() {
				require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.UpdateCommitTimestamp(10, 70), meta.UpdateIsImporting(10, false)))
			}
			if operation == "CompactedBeforePin" {
				commit()
				admissionRetire(m, 10)
			}
			ref, err := h.s.refreshBroadcastDataView(ctx, 1)
			require.NoError(t, err)
			defer ref.Deref()
			if operation != "CompactedBeforePin" {
				commit()
				if operation == "Truncate" {
					require.NoError(t, m.TruncateChannelByTime(ctx, admissionChannel, 80))
				} else {
					require.NoError(t, m.DropPartitionSegmentsInChannel(ctx, admissionChannel, []int64{1}))
				}
			}
			require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 10).GetState())
			data, err := snapshotAt(t, h, cut, ref)
			require.NoError(t, err)
			require.Empty(t, data.SegmentIDs)
		})
	}
}

func TestSnapshotL0UsesMinimumTransformFrontier(t *testing.T) {
	for _, tc := range []struct {
		name               string
		growing, compacted uint64
	}{{"growing lags", 50, 95}, {"compaction lags", 95, 50}} {
		t.Run(tc.name, func(t *testing.T) {
			h, cut := anchorFixture(t)
			m := h.s.meta
			for _, seg := range []*meta.SegmentInfo{
				anchorL0(1, 40, 50), anchorL0(2, 50, 75), anchorL0(3, 50, 100), anchorL0(4, 100, 101), anchorL0(5, 60, 70),
			} {
				if seg.GetID() == 5 {
					seg.State = commonpb.SegmentState_Flushing
				}
				m.Segments.SetSegment(seg.GetID(), seg)
			}
			admissionRetire(m, 2)
			shard := &viewpb.DataViewOfShard{Vchannel: cut.ChannelName, GrowingTransformStartAfterTimetick: tc.growing, CompactedTransformStartAfterTimetick: tc.compacted}
			view := &viewpb.DataViewOfCollection{CollectionId: 1, Shards: []*viewpb.DataViewOfShard{shard}}
			acks := map[string]*message.AppendResult{cut.ChannelName: {DataView: func() *viewpb.DataViewOfCollection { return view }}}
			data, err := h.GenSnapshotFromDataViews(t.Context(), 1, []*msgpb.MsgPosition{cut}, acks)
			require.NoError(t, err)
			require.Equal(t, []int64{2, 3}, data.SegmentIDs)
			shard.Partitions = []*viewpb.DataViewOfPartition{{PartitionId: 99, SegmentIds: []int64{19}}}
			_, err = h.GenSnapshotFromDataViews(t.Context(), 1, []*msgpb.MsgPosition{cut}, acks)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			shard.Partitions[0].PartitionId = 1
			_, err = h.GenSnapshotFromDataViews(t.Context(), 1, []*msgpb.MsgPosition{cut}, acks)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			view.Shards = nil
			_, err = h.GenSnapshotFromDataViews(t.Context(), 1, []*msgpb.MsgPosition{cut}, acks)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
}

func TestSnapshotShardRetirementOrder(t *testing.T) {
	for _, op := range []string{"DropPartition", "Truncate"} {
		t.Run(op, func(t *testing.T) {
			h, cut := anchorFixture(t)
			ctx, m := t.Context(), h.s.meta
			base := admissionSegment(1)
			base.StorageVersion, base.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("base", 1)
			all := anchorL0(3, 60, 80)
			all.PartitionID = common.AllPartitionsID
			m.Segments.PublishSegments([]*meta.SegmentInfo{base, anchorL0(2, 60, 80), all})
			ref, err := h.s.refreshBroadcastDataView(ctx, 1)
			require.NoError(t, err)
			defer ref.Deref()
			// The earlier DDL's AckAll has retired these segments since the pin.
			admissionRetire(m, 1, 2, 3)
			coll := *m.GetCollection(1)
			var expected []int64
			if op == "Truncate" {
				coll.LastTruncateTimeTicks = map[string]uint64{cut.ChannelName: 85}
				coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionOnTruncatingKey, Value: "true"}, {Key: "keep", Value: "value"}}
				coll.Schema = proto.CloneOf(coll.Schema)
				coll.Schema.Properties = coll.Properties
			} else {
				coll.Partitions = nil
				coll.DroppingPartitions = []int64{1}
				expected = []int64{3}
			}
			m.AddCollection(&coll)
			result, err := snapshotAt(t, h, cut, ref)
			require.NoError(t, err)
			require.Equal(t, expected, result.SegmentIDs)
			if op == "DropPartition" {
				require.Empty(t, result.SnapshotInfo.PartitionIds)
				require.Empty(t, result.Collection.Partitions)
			} else {
				// A transient truncate flag must not enter the restored schema.
				require.Equal(t, coll.Properties[1:], result.Collection.Properties)
				require.Len(t, result.Collection.Schema.Properties, 2)
				require.Equal(t, "keep", result.Collection.Schema.Properties[0].Key)
				require.Equal(t, common.ConsistencyLevel, result.Collection.Schema.Properties[1].Key)
				require.Equal(t, common.CollectionOnTruncatingKey, coll.Schema.Properties[0].Key)
			}
		})
	}
}

func TestSnapshotRecoveredAnchorSurvivesFirstGC(t *testing.T) {
	h, _ := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	const channel = "p_1v0"
	m.Catalog = datacatalog.NewCatalog(meta.NewMetaMemoryKV(), "")
	m.AddCollection(&meta.CollectionInfo{ID: 1, Schema: readinessVectorSchema(), VChannelNames: []string{channel}, Partitions: []int64{1}})
	m.DataViewManager = dataview.NewManager(m.Catalog, nil)
	h.s.dataViewManager = m.DataViewManager
	_, err := m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 1, VChannels: []string{channel}, TransformStarts: map[string]uint64{channel: 50},
	})
	require.NoError(t, err)
	id := rmq.NewRmqID(10)
	parent := admissionSegment(1)
	parent.InsertChannel = channel
	parent.ManifestPath = packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/1/1/1"), 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(1, parent)
	original, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	version := original.Version()
	original.Deref()
	// Publish a newer view so a retention-one sweep can remove the durable ACK's version.
	newer := admissionSegment(2)
	newer.InsertChannel = channel
	newer.StorageVersion = storage.StorageV3
	newer.ManifestPath = packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/1/1/2"), 1)
	m.Segments.SetSegment(2, newer)
	latest, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	require.False(t, proto.Equal(version, latest.Version()))
	latest.Deref()
	catalog := streamingcatalog.NewCataLog(meta.NewMetaMemoryKV())
	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: 42, Name: "recovered"}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{channel, "x_vcchan"}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(42)
	row := &streamingpb.BroadcastTask{
		Message: msg.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED,
		AckedCheckpoints: make([]*streamingpb.AckedCheckpoint, 2), AckedVchannelBitmap: make([]byte, 2),
	}
	i := slices.Index(msg.BroadcastHeader().VChannels, channel)
	row.AckedCheckpoints[i] = &streamingpb.AckedCheckpoint{MessageId: id.IntoProto(), LastConfirmedMessageId: id.IntoProto(), TimeTick: 100, AckDataVersion: version}
	row.AckedVchannelBitmap[i] = 1
	require.NoError(t, catalog.SaveBroadcastTask(ctx, 42, row))
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	bc, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	closeBC := sync.OnceFunc(bc.Close)
	t.Cleanup(closeBC)
	require.True(t, bc.HasPendingBroadcast(1, message.MessageTypeCreateSnapshot))
	manager, err := dataview.RecoverManager(ctx, m.Catalog, func(context.Context, int64) (bool, error) { return true, nil }, m.LoadableProjection, []int64{1}, map[int64][]string{1: {channel}})
	require.NoError(t, err)
	h.s.dataViewManager = manager
	m.DataViewManager = manager
	sm, err := snapshot.NewSnapshotMeta(ctx, m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	h.s.snapshotMeta = sm
	missing := mockey.Mock(mockey.GetMethod(manager, "Get")).Return(nil, nil).Build()
	err = bc.AttachDataViews(ctx, h.s.BroadcastDataViews())
	missing.UnPatch()
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "uncommitted snapshot requires its original version")
	require.NoError(t, bc.AttachDataViews(ctx, h.s.BroadcastDataViews()))
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	attached, err := manager.Get(ctx, 1, version)
	require.NoError(t, err)
	require.NotNil(t, attached)
	attached.Deref()
	callbacks := &ddl.Callbacks{Deps: ddl.Deps{Meta: m, SnapshotManager: snapshot.NewSnapshotManager(m, sm, nil, nil, h, nil, nil, nil)}}
	callbacks.RegisterSnapshotCallbacks()
	// Fail the TOMBSTONE save after the real AckAll has committed. The original
	// checkpoint stays pinned until shutdown and must be reattached before GC.
	saving := make(chan struct{})
	save := mockey.Mock(mockey.GetMethod(catalog, "SaveBroadcastTask")).When(func(_ context.Context, _ uint64, task *streamingpb.BroadcastTask) bool {
		return task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
	}).To(func(ctx context.Context, _ uint64, _ *streamingpb.BroadcastTask) error {
		close(saving)
		<-ctx.Done()
		return ctx.Err()
	}).Build()
	unpatch := sync.OnceFunc(func() { save.UnPatch() })
	defer unpatch()
	defer closeBC()
	get := mockey.Mock(mockey.GetMethod(manager, "Get")).Return(nil, merr.ErrDataIntegrity).Build()
	unpatchGet := sync.OnceFunc(func() { get.UnPatch() })
	defer unpatchGet()
	control := msg.SplitIntoMutableMessage()[slices.Index(msg.BroadcastHeader().VChannels, "x_vcchan")]
	require.NoError(t, bc.Ack(ctx, control.WithTimeTick(101).WithLastConfirmed(id).IntoImmutableMessage(id), nil))
	select {
	case <-saving:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not reach TOMBSTONE save")
	}
	require.Zero(t, get.Times(), "AckAll must borrow the recovered ref")
	require.True(t, bc.HasPendingBroadcast(1, message.MessageTypeCreateSnapshot))
	unpatchGet()
	published, err := sm.ReadSnapshotDataByID(ctx, 1, "recovered", true, 42)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, published.SegmentIDs)
	// A failed TOMBSTONE save retains the version and file pin until shutdown.
	require.True(t, sm.IsSegmentGCBlocked(1, 1))
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	pinned, err := manager.Get(ctx, 1, version)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	pinned.Deref()
	closeBC()
	unpatch()
	require.True(t, sm.IsSegmentGCBlocked(1, 1))

	rows, err := catalog.ListBroadcastTask(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, rows[0].State)
	require.Equal(t, []byte{1, 1}, rows[0].AckedVchannelBitmap)
	reloaded, err := snapshot.NewSnapshotMeta(ctx, m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	defer reloaded.Close()
	h.s.snapshotMeta = reloaded
	registry.ResetRegistration()
	callbacks.SnapshotManager = snapshot.NewSnapshotManager(m, reloaded, nil, nil, h, nil, nil, nil)
	callbacks.RegisterSnapshotCallbacks()
	reopened, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer reopened.Close()
	require.NoError(t, reopened.AttachDataViews(ctx, h.s.BroadcastDataViews()))
	require.Eventually(t, func() bool {
		rows, err := catalog.ListBroadcastTask(ctx)
		return err == nil && len(rows) == 1 && rows[0].GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
	}, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		if reopened.HasPendingBroadcast(1, message.MessageTypeCreateSnapshot) || manager.GarbageCollect(ctx, 1, 1) != nil {
			return false
		}
		ref, err := manager.Get(ctx, 1, version)
		if ref != nil {
			ref.Deref()
			return false
		}
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
}

func TestSnapshotEmptyCollectionRequiresStorageV3(t *testing.T) {
	h, _ := anchorFixture(t)
	setSegmentChangeTestParam(t, &Params.CommonCfg.UseLoonFFI, "false")
	require.ErrorIs(t, h.s.validateSnapshotBases(t.Context(), 1), merr.ErrOperationNotSupported)
}

func TestSnapshotUnsupportedPinnedBaseAck(t *testing.T) {
	ctx := t.Context()
	h, cut := anchorFixture(t)
	h.s.meta.Segments.SetSegment(1, admissionSegment(1))
	v, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer v.Deref()
	_, err = snapshotAt(t, h, cut, v)
	require.ErrorIs(t, err, merr.ErrOperationNotSupported)
	sm, err := snapshot.NewSnapshotMeta(ctx, datacatalog.NewCatalog(meta.NewMetaMemoryKV(), ""), h.s.meta.ChunkManager)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	manager := snapshot.NewSnapshotManager(h.s.meta, sm, nil, nil, h, nil, nil, nil)
	cb := &ddl.Callbacks{Deps: ddl.Deps{Meta: h.s.meta, SnapshotManager: manager}}
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: 42, Name: "cut"}).
		WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{cut.ChannelName}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
	result := message.BroadcastResultCreateSnapshotMessageV2{Message: message.MustAsBroadcastCreateSnapshotMessageV2(msg), Results: map[string]*message.AppendResult{
		cut.ChannelName: {TimeTick: cut.Timestamp, LastConfirmedMessageID: rmq.NewRmqID(10), AckDataVersion: v.Version(), DataView: v.DataView},
	}}
	require.NoError(t, cb.CreateSnapshotV2AckCallback(ctx, result))
	_, err = sm.GetSnapshot(ctx, 1, "cut")
	require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
	for _, failure := range []error{merr.ErrIoFailed, merr.ErrDataIntegrity} {
		patch := mockey.Mock((*ServerHandler).GenSnapshotFromDataViews).Return(nil, failure).Build()
		err = cb.CreateSnapshotV2AckCallback(ctx, result)
		patch.UnPatch()
		require.ErrorIs(t, err, failure)
	}
}

func TestSnapshotSupersedesLegacyGeneration(t *testing.T) {
	for _, scenario := range []string{"unpinned", "pinned"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			h, _ := anchorFixture(t)
			catalog := datacatalog.NewCatalog(meta.NewMetaMemoryKV(), "")
			open := func() *snapshot.SnapshotMeta {
				sm, err := snapshot.NewSnapshotMeta(ctx, catalog, h.s.meta.ChunkManager)
				require.NoError(t, err)
				t.Cleanup(sm.Close)
				return sm
			}
			sm := open()
			manager := snapshot.NewSnapshotManager(h.s.meta, sm, nil, nil, h, nil, nil, nil)
			data := func() *snapshotstorage.SnapshotData {
				return &snapshotstorage.SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 1, Name: "cut", Id: 41}, Collection: &datapb.CollectionDescription{Schema: readinessVectorSchema()}}
			}
			require.NoError(t, sm.SaveSnapshot(ctx, data()))
			var pin int64
			if scenario == "pinned" {
				var err error
				pin, _, err = sm.PinSnapshot(ctx, 1, "cut", 0)
				require.NoError(t, err)
			}
			gen := mockey.Mock((*ServerHandler).GenSnapshot).To(func(context.Context, int64, []*msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
				return data(), nil
			}).Build()
			defer gen.UnPatch()
			header := &message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: 42, Name: "cut"}
			_, err := manager.CreateSnapshotFromAck(ctx, header, nil, nil, false)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			fail := mockey.Mock((*datacatalog.Catalog).ReplaceSnapshotCAS).Return(merr.ErrServiceUnavailable).Build()
			_, err = manager.CreateSnapshotFromAck(ctx, header, nil, nil, true)
			fail.UnPatch()
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			old, err := sm.GetSnapshot(ctx, 1, "cut")
			require.NoError(t, err)
			require.EqualValues(t, 41, old.GetId())
			id, err := manager.CreateSnapshotFromAck(ctx, header, nil, nil, true)
			require.NoError(t, err)
			require.EqualValues(t, 42, id)
			for _, store := range []*snapshot.SnapshotMeta{sm, open()} {
				for _, collectionID := range []int64{0, 1} {
					items, err := store.ListSnapshots(ctx, collectionID, 0)
					require.NoError(t, err)
					require.Len(t, items, 1)
					require.Equal(t, "cut", items[0].GetName())
				}
				current, err := store.GetSnapshot(ctx, 1, "cut")
				require.NoError(t, err)
				require.EqualValues(t, 42, current.GetId())
				require.True(t, current.GetReplicable())
				_, err = store.ReadSnapshotDataByID(ctx, 1, "cut", false, 41)
				if pin == 0 {
					require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
					_, ok := store.SnapshotID2Info.Get(41)
					require.False(t, ok)
				} else {
					require.NoError(t, err)
					old, ok := store.SnapshotID2Info.Get(41)
					require.True(t, ok)
					require.Equal(t, datapb.SnapshotState_SnapshotStateDeleting, old.GetState())
				}
				manager = snapshot.NewSnapshotManager(h.s.meta, store, nil, nil, h, nil, nil, nil)
				_, err = manager.CreateSnapshotFromAck(ctx, header, nil, nil, true)
				require.NoError(t, err)
				sm = store
			}
			require.Equal(t, 2, gen.Times())
			if pin != 0 {
				_, _, _, err = sm.UnpinSnapshot(ctx, pin)
				require.NoError(t, err)
				_, err = sm.ReadSnapshotDataByID(ctx, 1, "cut", false, 41)
				require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
			}
		})
	}
}
