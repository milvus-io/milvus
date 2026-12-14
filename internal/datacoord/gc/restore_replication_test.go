// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReplicatedSnapshotPendingGCDoesNotDeletePublishedRetry(t *testing.T) {
	m := snapshot.NewReplicaSnapshotTestMeta(t)
	stale := &datapb.SnapshotInfo{Id: 9001, CollectionId: 100, Name: "snapshot", State: datapb.SnapshotState_SnapshotStatePending}
	require.NoError(t, snapshot.SnapshotCatalogForTest(m).Update(t.Context(), metastore.SaveSnapshot(stale)))
	// The GC list captured stale before the callback retried and committed.
	require.NoError(t, m.SaveSnapshot(t.Context(), snapshot.ReplicaSnapshotTestData()))
	gc := &GarbageCollector{Meta: meta.NewEmptyTestMeta(), Option: GcOption{SnapshotMeta: m, Cli: nil}}
	cleaned, err := gc.recyclePendingSnapshot(t.Context(), stale)
	require.NoError(t, err)
	require.False(t, cleaned)
	data, err := m.ReadSnapshotData(t.Context(), 100, "snapshot", false)
	require.NoError(t, err)
	require.EqualValues(t, 9001, data.SnapshotInfo.GetId())
	persisted, err := metastore.ListValues[*datapb.SnapshotInfo](t.Context(), snapshot.SnapshotCatalogForTest(m), metastore.SnapshotType, nil)
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.Equal(t, datapb.SnapshotState_SnapshotStateCommitted, persisted[0].GetState())
}

func TestReplicatedSnapshotPendingGCRetry(t *testing.T) {
	for _, failure := range []string{"", "manifests", "metadata", "catalog"} {
		t.Run(failure, func(t *testing.T) {
			mockey.PatchConvey("pending cleanup preserves retryability", t, func() {
				m := snapshot.NewReplicaSnapshotTestMeta(t)
				cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
				pending := &datapb.SnapshotInfo{Id: 9001, CollectionId: 100, Name: "snapshot", State: datapb.SnapshotState_SnapshotStatePending}
				require.NoError(t, snapshot.SnapshotCatalogForTest(m).Update(t.Context(), metastore.SaveSnapshot(pending)))
				manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(cli.RootPath(), 100, 9001)
				require.NoError(t, cli.Write(t.Context(), manifestDir+"segment.avro", []byte("manifest")))
				require.NoError(t, cli.Write(t.Context(), metadataPath, []byte("metadata")))
				var patch *mockey.Mocker
				switch failure {
				case "manifests":
					patch = mockey.Mock((*storage.LocalChunkManager).RemoveWithPrefix).Return(merr.ErrServiceUnavailable).Build()
				case "metadata":
					patch = mockey.Mock((*storage.LocalChunkManager).Remove).Return(merr.ErrServiceUnavailable).Build()
				case "catalog":
					patch = mockey.Mock((*kvdatacoord.Catalog).Update).When(func(_ context.Context, actions ...metastore.UpdateAction) bool {
						_, ok := actions[0].Entry.(*datapb.SnapshotInfo)
						return ok && actions[0].Type == metastore.ActionDelete
					}).Return(merr.ErrServiceUnavailable).Build()
				}
				gc := &GarbageCollector{Meta: meta.NewEmptyTestMeta(), Option: GcOption{SnapshotMeta: m, Cli: cli}}
				// Exercise the real sweep as well as retrying the failed entry.
				mockey.Mock((*snapshot.SnapshotMeta).GetPendingSnapshots).Return([]*datapb.SnapshotInfo{pending}, nil).Build()
				gc.recycleSnapshots(t.Context(), nil)
				persisted, err := metastore.ListValues[*datapb.SnapshotInfo](t.Context(), snapshot.SnapshotCatalogForTest(m), metastore.SnapshotType, nil)
				require.NoError(t, err)
				if patch != nil {
					require.Len(t, persisted, 1, "failed cleanup must retain its durable retry record")
					patch.UnPatch()
					cleaned, err := gc.recyclePendingSnapshot(t.Context(), pending)
					require.NoError(t, err)
					require.True(t, cleaned)
				} else {
					require.Empty(t, persisted)
				}
				persisted, err = metastore.ListValues[*datapb.SnapshotInfo](t.Context(), snapshot.SnapshotCatalogForTest(m), metastore.SnapshotType, nil)
				require.NoError(t, err)
				require.Empty(t, persisted)
				exists, err := cli.Exist(t.Context(), metadataPath)
				require.NoError(t, err)
				require.False(t, exists)
			})
		})
	}
}

func TestRestoreL0RetirementProofIsRetained(t *testing.T) {
	collector := &GarbageCollector{Meta: meta.NewEmptyTestMeta()}
	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Dropped, Compacted: true, IsImporting: true})
	require.False(t, collector.checkDroppedSegmentGC(segment, nil, nil, 0))
}

type restoreGCTarget struct {
	snapshot.RestoreCollectionManager
}

func TestRestoreTargetSurvivesGCWhilePublicationRetries(t *testing.T) {
	ctx := t.Context()
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	cli := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	snapshots, err := snapshot.NewSnapshotMeta(ctx, m.Catalog, cli)
	require.NoError(t, err)
	t.Cleanup(snapshots.LoaderCancel)
	require.NoError(t, snapshots.SaveSnapshot(ctx, snapshot.ReplicaSnapshotTestData()))
	_, err = snapshot.EnsureRestorePinByIDForTest(snapshots, ctx, 100, "snapshot", 42, 9001)
	require.NoError(t, err)

	views := dataview.NewManager(m.Catalog, nil)
	m.DataViewManager = views
	_, err = views.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 200, VChannels: []string{"p_200v0"}})
	require.NoError(t, err)
	base := path.Join(cli.RootPath(), "insert_log/200/10/2001")
	file := path.Join(base, "_data/1")
	require.NoError(t, cli.Write(ctx, file, []byte("data")))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2001, CollectionID: 200, PartitionID: 10, InsertChannel: "p_200v0", NumOfRows: 100,
		Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsSorted: true, IsImporting: true,
		StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(base, 1),
	})))
	copies, err := copysegment.NewCopySegmentMeta(ctx, m.Catalog, m, dm.IndexMeta, snapshots, nil)
	require.NoError(t, err)
	task := copysegment.CreateTestCopyTask(200, 2001)
	copysegment.UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskCompleted)(task)
	job := copysegment.NewTestCopyJob(task.GetJobId(), datapb.CopySegmentJobState_CopySegmentJobExecuting).(*copysegment.Job)
	job.CollectionId, job.CreatesCollection, job.IdMappings = 200, true, task.GetIdMappings()
	job.SourceCollectionId, job.SnapshotName, job.SnapshotId, job.PinId = 100, "snapshot", 9001, 42
	require.NoError(t, copies.AddJob(ctx, job))
	require.NoError(t, copies.AddTask(ctx, task))

	// The collection became visible but the job's terminal write failed.
	defer mockey.Mock((*restoreGCTarget).IsCollectionDropped).Return(false, nil).Build().UnPatch()
	defer mockey.Mock((*restoreGCTarget).CompleteRestoreCollection).Return(nil).Build().UnPatch()
	checker := &copysegment.Checker{Ctx: ctx, Meta: m, CopyMeta: copies, CollectionRestorer: &restoreGCTarget{}}
	fail := mockey.Mock((*kvdatacoord.Catalog).Update).When(
		func(_ context.Context, actions ...metastore.UpdateAction) bool {
			job, ok := actions[0].Entry.(*datapb.CopySegmentJob)
			return ok && job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted
		}).Return(merr.ErrServiceUnavailable).Build()
	copysegment.CheckCopyingJobForTest(checker, job)
	assert.Equal(t, 1, fail.MockTimes())
	fail.UnPatch()
	m.AddCollection(&meta.CollectionInfo{ID: 200, State: etcdpb.CollectionState_CollectionCreated})
	require.False(t, m.GetSegment(ctx, 2001).GetIsImporting())
	require.Contains(t, views.ReferencedSegments(), int64(2001))

	_, err = m.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		Type: datapb.CompactionType_MixCompaction, CollectionID: 200, Channel: "p_200v0",
		InputSegments: []int64{2001}, Schema: &schemapb.CollectionSchema{},
	}, &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{{
		SegmentID: 2002, NumOfRows: 100, IsSorted: true, StorageVersion: storage.StorageV3,
		Manifest: packed.MarshalManifestPath(path.Join(cli.RootPath(), "insert_log/200/10/2002"), 1),
	}}})
	require.NoError(t, err)
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 2001).GetState())
	_, err = views.RecomputeNow(ctx, 200, m.LoadableProjection)
	require.NoError(t, err)
	require.NoError(t, views.GarbageCollect(ctx, 200, 1))
	require.NotContains(t, views.ReferencedSegments(), int64(2001))
	require.Contains(t, views.ReferencedSegments(), int64(2002))

	// Neither an ordinary copy nor a failed restore retains its target.
	for id, state := range map[int64]datapb.CopySegmentJobState{
		2003: datapb.CopySegmentJobState_CopySegmentJobExecuting,
		2004: datapb.CopySegmentJobState_CopySegmentJobFailed,
	} {
		other := copysegment.NewTestCopyJob(id, state).(*copysegment.Job)
		other.CollectionId, other.CreatesCollection = 200, id == 2004
		other.IdMappings = copysegment.CreateTestCopyTask(200, id).GetIdMappings()
		require.NoError(t, copies.AddJob(ctx, other))
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 200, InsertChannel: "p_200v0", State: commonpb.SegmentState_Dropped,
		})))
	}
	recovered, err := copysegment.NewCopySegmentMeta(ctx, m.Catalog, m, dm.IndexMeta, snapshots, nil)
	require.NoError(t, err)
	checker.CopyMeta = recovered
	collector := NewGarbageCollector(m, meta.NewMockHandlerWithMeta(m), GcOption{
		StreamingNodeCatalog: MockCheckpointCatalog(t, 1000), Cli: cli, IndexMeta: dm.IndexMeta, SnapshotMeta: snapshots, CopyMeta: recovered,
	})
	t.Cleanup(collector.Close)
	collector.RecycleDroppedSegments(ctx, nil)
	require.Nil(t, m.GetSegment(ctx, 2003))
	require.Nil(t, m.GetSegment(ctx, 2004))
	require.True(t, snapshots.IsPinActive(42))
	pending := recovered.GetJob(ctx, job.GetJobId())
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, pending.GetState())
	assert.NotNil(t, m.GetSegment(ctx, 2001))
	assert.FileExists(t, file)

	copysegment.CheckCopyingJobForTest(checker, pending)
	assert.Equal(t, datapb.CopySegmentJobState_CopySegmentJobCompleted, recovered.GetJob(ctx, job.GetJobId()).GetState())
	assert.False(t, snapshots.IsPinActive(42))
	collector.RecycleDroppedSegments(ctx, nil)
	require.Nil(t, m.GetSegment(ctx, 2001))
	require.NoFileExists(t, file)
	require.Contains(t, views.ReferencedSegments(), int64(2002))
}

func TestRestoreCollectionGCUsesLifecycleState(t *testing.T) {
	for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionCreated, etcdpb.CollectionState_CollectionRestoring, etcdpb.CollectionState_CollectionDropping} {
		t.Run(state.String(), func(t *testing.T) {
			snapshots := snapshot.NewReplicaSnapshotTestMeta(t)
			require.NoError(t, snapshots.SaveSnapshot(t.Context(), snapshot.ReplicaSnapshotTestData()))
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
			m := &meta.Meta{Ctx: t.Context(), MetaStore: metacache.NewMetaStore(catalog), Catalog: catalog, ChannelSync: meta.NewChannelSync()}
			m.AddCollection(&meta.CollectionInfo{ID: 100, State: state})
			m.Segments = meta.NewSegmentsInfo(m.MetaStore)
			channel := "pchan_100v0"
			require.NoError(t, catalog.Update(t.Context(), metastore.SaveChannelCheckpoint(channel, &msgpb.MsgPosition{ChannelName: channel, Timestamp: 123})))
			collector := NewGarbageCollector(m, meta.NewMockHandlerWithMeta(m), GcTestDomainOption(&snapshot.SnapshotTestMetas{SnapshotMeta: snapshots}, GcOption{}))
			collector.recycleSnapshots(t.Context(), nil)
			collector.RecycleChannelCPMeta(t.Context(), nil)
			_, snapshotRetained := snapshots.SnapshotID2Info.Get(int64(9001))
			checkpoints, err := metastore.ListChannelCheckpoints(t.Context(), catalog)
			require.NoError(t, err)
			if state == etcdpb.CollectionState_CollectionDropping {
				require.False(t, snapshotRetained)
				require.NotContains(t, checkpoints, channel)
			} else {
				require.True(t, snapshotRetained)
				require.Contains(t, checkpoints, channel)
			}
		})
	}
}
