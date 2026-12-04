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

package copysegment

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/snapshotio"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestRestoreL0MaterializationResumesFixedPlans(t *testing.T) {
	mockey.PatchConvey("durable per-partition coverage gates publication", t, func() {
		paramtable.Init()
		ctx := t.Context()
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
		store := metacache.NewMetaStore(nil)
		source := &restoreSnapshotSource{}
		m := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		copies, err := NewCopySegmentMeta(ctx, catalog, m, nil, source, nil)
		require.NoError(t, err)
		job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.CreatesCollection = true
		job.SnapshotCache = &CopySegmentSnapshotCache{}
		job.CollectionId = 200
		job.IdMappings = nil
		for _, s := range []*datapb.SegmentInfo{
			{ID: 1, Level: datapb.SegmentLevel_L0, PartitionID: -1, InsertChannel: "v1"},
			{ID: 2, Level: datapb.SegmentLevel_L1, PartitionID: 10, InsertChannel: "v1", CommitTimestamp: 300},
			{ID: 3, Level: datapb.SegmentLevel_L1, PartitionID: 20, InsertChannel: "v1"},
			{ID: 4, Level: datapb.SegmentLevel_L1, PartitionID: 10, InsertChannel: "v2"},
			{ID: 5, Level: datapb.SegmentLevel_L0, PartitionID: 10, InsertChannel: "v1"},
		} {
			s.CollectionID = 200
			s.State = commonpb.SegmentState_Flushed
			s.IsImporting = true
			m.Segments.SetSegment(s.ID, meta.NewSegmentInfo(s))
			job.IdMappings = append(job.IdMappings, &datapb.CopySegmentIDMapping{SourceSegmentId: s.ID + 100, TargetSegmentId: s.ID, PartitionId: s.PartitionID})
		}
		require.NoError(t, copies.AddJob(ctx, job))
		snapshot := &snapshotstorage.SnapshotData{Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "snapshot"}}}
		mockey.Mock((*restoreSnapshotSource).ReadSnapshotData).Return(snapshot, nil).Build()
		allocations := mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(1000), int64(1002), nil).Build()
		mockey.Mock((*compaction.Inspector).HasCompactionTask).Return(true).Build()
		submissions := 0
		mockey.Mock((*compaction.Inspector).EnqueueCompaction).To(func(_ *compaction.Inspector, plan *datapb.CompactionTask) error {
			submissions++
			require.NotZero(t, copies.GetJob(ctx, 100).(*Job).GetRestoreCompactionPlans()["v1/-1"])
			return taskMeta.SaveCompactionTask(ctx, proto.Clone(plan).(*datapb.CompactionTask))
		}).Build()
		c := &Checker{CompactionTasks: taskMeta, SnapshotSource: source, Ctx: ctx, Meta: m, CopyMeta: copies, alloc: &restoreAllocatorTarget{}, Compactions: &compaction.Inspector{}}
		ready, err := c.materializeRestoreDeletes(copies.GetJob(ctx, 100))
		require.NoError(t, err)
		require.False(t, ready)
		require.Equal(t, 2, submissions)
		plans := taskMeta.GetCompactionTasksByTriggerID(100)
		require.Len(t, plans, 2)
		for _, plan := range plans {
			task := ctask.NewL0CompactionTask(plan, nil, m, taskMeta)
			task.LookupRestoreJob = func(ctx context.Context, id int64) *datapb.CopySegmentJob {
				return copies.GetJob(ctx, id).(*Job).CopySegmentJob
			}
			targets, binlogs, err := task.SelectFlushedSegment()
			require.NoError(t, err)
			ids := make([]int64, 0, len(targets))
			for _, segment := range targets {
				ids = append(ids, segment.GetID())
			}
			if plan.PartitionID == -1 {
				require.ElementsMatch(t, []int64{2, 3}, ids)
			} else {
				require.Equal(t, []int64{2}, ids)
			}
			require.EqualValues(t, 300, binlogs[0].CommitTimestamp)
		}
		// Restart between submission and completion: no duplicate plan allocation.
		copies, err = NewCopySegmentMeta(ctx, catalog, m, nil, source, nil)
		require.NoError(t, err)
		c.CopyMeta = copies
		taskMeta, err = ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		c.CompactionTasks = taskMeta
		ready, err = c.materializeRestoreDeletes(copies.GetJob(ctx, 100))
		require.NoError(t, err)
		require.False(t, ready)
		require.Equal(t, 2, submissions)
		require.Equal(t, 1, allocations.Times())
		first := proto.Clone(plans[0]).(*datapb.CompactionTask)
		first.State = datapb.CompactionTaskState_cleaned
		first.TerminalState = datapb.CompactionTaskState_completed
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, first))
		ready, err = c.materializeRestoreDeletes(copies.GetJob(ctx, 100))
		require.NoError(t, err)
		require.False(t, ready)
		last := proto.Clone(plans[1]).(*datapb.CompactionTask)
		last.State = datapb.CompactionTaskState_cleaned
		last.TerminalState = datapb.CompactionTaskState_failed
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, last))
		ready, err = c.materializeRestoreDeletes(copies.GetJob(ctx, 100))
		require.NoError(t, err)
		require.False(t, ready)
		require.Equal(t, 3, submissions, "failed cleaned attempt retries its stable plan")
		var retried *datapb.CompactionTask
		for _, plan := range taskMeta.GetCompactionTasksByTriggerID(100) {
			if plan.GetPlanID() == last.GetPlanID() {
				retried = plan
			}
		}
		require.NotNil(t, retried)
		require.Equal(t, datapb.CompactionTaskState_unknown, retried.GetTerminalState(), "a new attempt must not inherit the failed terminal state")
		retryTask := ctask.NewL0CompactionTask(retried, nil, m, taskMeta)
		require.NoError(t, retryTask.UpdateAndSaveTaskMeta(ctask.SetState(datapb.CompactionTaskState_meta_saved)))
		require.True(t, retryTask.Process())
		require.True(t, retryTask.Clean())
		taskMeta, err = ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		c.CompactionTasks = taskMeta
		copies, err = NewCopySegmentMeta(ctx, catalog, m, nil, source, nil)
		require.NoError(t, err)
		c.CopyMeta = copies
		ready, err = c.materializeRestoreDeletes(copies.GetJob(ctx, 100))
		require.NoError(t, err)
		require.True(t, ready)
		require.True(t, m.GetSegment(ctx, 2).GetIsImporting(), "materialization does not itself publish data")
	})
}

func TestRestoreL0RequiresSuccessfulTerminalState(t *testing.T) {
	for _, test := range []struct {
		name     string
		state    datapb.CompactionTaskState
		terminal datapb.CompactionTaskState
		ready    bool
		retry    bool
	}{
		{name: "legacy cleaned", state: datapb.CompactionTaskState_cleaned, retry: true},
		{name: "cleaned failure", state: datapb.CompactionTaskState_cleaned, terminal: datapb.CompactionTaskState_failed, retry: true},
		{name: "cleaned timeout", state: datapb.CompactionTaskState_cleaned, terminal: datapb.CompactionTaskState_timeout, retry: true},
		{name: "meta saved", state: datapb.CompactionTaskState_meta_saved},
		{name: "failed before cleanup", state: datapb.CompactionTaskState_failed, terminal: datapb.CompactionTaskState_failed},
		{name: "completed", state: datapb.CompactionTaskState_completed, terminal: datapb.CompactionTaskState_completed, ready: true},
		{name: "cleaned success", state: datapb.CompactionTaskState_cleaned, terminal: datapb.CompactionTaskState_completed, ready: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			mockey.PatchConvey("only a durable success permits restore publication", t, func() {
				ctx := t.Context()
				catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
				store := metacache.NewMetaStore(nil)
				m := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
				taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
				require.NoError(t, err)
				copies, err := NewCopySegmentMeta(ctx, catalog, m, nil, nil, nil)
				require.NoError(t, err)
				job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
				job.CollectionId = 200
				job.CreatesCollection = true
				job.IdMappings = []*datapb.CopySegmentIDMapping{{TargetSegmentId: 1}}
				job.RestoreCompactionPlans = map[string]int64{"v1/-1": 77}
				require.NoError(t, copies.AddJob(ctx, job))
				m.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1, CollectionID: 200, InsertChannel: "v1", PartitionID: -1, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, IsImporting: true}))
				require.NoError(t, taskMeta.SaveCompactionTask(ctx, &datapb.CompactionTask{PlanID: 77, TriggerID: 100, Type: datapb.CompactionType_RestoreLevel0DeleteCompaction, State: test.state, TerminalState: test.terminal}))
				mockey.Mock(loadCopySnapshot).Return(&snapshotstorage.SnapshotData{Collection: &datapb.CollectionDescription{}}, nil).Build()
				submit := mockey.Mock((*compaction.Inspector).EnqueueCompaction).To(func(_ *compaction.Inspector, plan *datapb.CompactionTask) error {
					require.EqualValues(t, 77, plan.GetPlanID())
					require.Equal(t, datapb.CompactionTaskState_unknown, plan.GetTerminalState())
					return taskMeta.SaveCompactionTask(ctx, plan)
				}).Build()
				checker := &Checker{Ctx: ctx, Meta: m, CopyMeta: copies, Compactions: &compaction.Inspector{}, CompactionTasks: taskMeta}
				ready, err := checker.materializeRestoreDeletes(copies.GetJob(ctx, 100))
				require.NoError(t, err)
				require.Equal(t, test.ready, ready)
				require.Equal(t, test.retry, submit.Times() != 0)
				require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copies.GetJob(ctx, 100).GetState())
				require.True(t, m.GetSegment(ctx, 1).GetIsImporting())
			})
		})
	}
}

func TestRestoreL0AdmissionRetry(t *testing.T) {
	mockey.PatchConvey("rejected admission reuses its durable plan ID", t, func() {
		ctx := t.Context()
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
		store := metacache.NewMetaStore(nil)
		source := &restoreSnapshotSource{}
		m := &meta.Meta{MetaStore: store, Ctx: ctx, Catalog: catalog, Segments: meta.NewSegmentsInfo(store)}
		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		copies, err := NewCopySegmentMeta(ctx, catalog, m, nil, nil, nil)
		require.NoError(t, err)
		job := NewTestCopyJob(100, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
		job.IdMappings = []*datapb.CopySegmentIDMapping{{TargetSegmentId: 1}}
		require.NoError(t, copies.AddJob(ctx, job))
		c := &Checker{CompactionTasks: taskMeta, SnapshotSource: source, Ctx: ctx, Meta: m, CopyMeta: copies, alloc: &restoreAllocatorTarget{}}
		_, err = c.materializeRestoreDeletes(job)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		m.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1, Level: datapb.SegmentLevel_L1}))
		ready, err := c.materializeRestoreDeletes(job)
		require.NoError(t, err)
		require.True(t, ready, "a snapshot without L0 needs no materialization")
		m.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1, Level: datapb.SegmentLevel_L0, InsertChannel: "v1"}))
		snapshotRead := mockey.Mock(loadCopySnapshot).Return(nil, merr.ErrServiceUnavailable).Build()
		_, err = c.materializeRestoreDeletes(job)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		snapshotRead.UnPatch()
		mockey.Mock(loadCopySnapshot).Return(&snapshotstorage.SnapshotData{Collection: &datapb.CollectionDescription{}}, nil).Build()
		allocation := mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(0), int64(0), merr.ErrServiceUnavailable).Build()
		_, err = c.materializeRestoreDeletes(job)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		allocation.UnPatch()
		allocation = mockey.Mock((*restoreAllocatorTarget).AllocN).Return(int64(1000), int64(1001), nil).Build()
		_, err = c.materializeRestoreDeletes(job)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable, "plan identity persists before scheduler becomes available")
		c.Compactions = &compaction.Inspector{}
		tracked := mockey.Mock((*compaction.Inspector).HasCompactionTask).Return(false).Build()
		rejected := true
		submissions := 0
		mockey.Mock((*compaction.Inspector).EnqueueCompaction).To(func(_ *compaction.Inspector, plan *datapb.CompactionTask) error {
			submissions++
			require.EqualValues(t, 1000, plan.PlanID)
			require.NoError(t, taskMeta.SaveCompactionTask(ctx, proto.Clone(plan).(*datapb.CompactionTask)))
			if rejected {
				return merr.ErrServiceUnavailable
			}
			return nil
		}).Build()
		_, err = c.materializeRestoreDeletes(copies.GetJob(ctx, 100))
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		rejected = false
		ready, err = c.materializeRestoreDeletes(copies.GetJob(ctx, 100))
		require.NoError(t, err)
		require.False(t, ready)
		require.Equal(t, 2, submissions)
		require.Equal(t, 1, allocation.Times())
		require.Equal(t, 1, tracked.Times())
	})
}

func TestRestoreSegmentRetainsEffectiveInsertTime(t *testing.T) {
	source := &datapb.SegmentDescription{
		SegmentId: 1, SegmentLevel: datapb.SegmentLevel_L1, CommitTimestamp: 300,
		StartPosition: &msgpb.MsgPosition{Timestamp: 100, ChannelName: "source"}, DmlPosition: &msgpb.MsgPosition{Timestamp: 100},
	}
	data, err := proto.Marshal(source)
	require.NoError(t, err)
	decoded := &datapb.SegmentDescription{}
	require.NoError(t, proto.Unmarshal(data, decoded))
	target := RestoredSegmentInfo(decoded, 20, 30, 40, "target", 500, decoded.GetStats())
	require.EqualValues(t, 300, meta.SegmentEffectiveTs(target.SegmentInfo))
	require.EqualValues(t, 300, target.GetCommitTimestamp())
	require.EqualValues(t, 100, target.GetStartPosition().GetTimestamp())
	require.EqualValues(t, 500, target.GetTransformStartAfterTimetick())
	require.Equal(t, "source", source.GetStartPosition().GetChannelName())
}

func TestLoadCopySnapshotPreservesLegacyFingerprintAfterRestart(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		version int64
		origin  string
	}{{2, "source"}, {3, "source"}, {2, "old"}, {3, "old"}} {
		version, origin := tc.version, tc.origin
		t.Run(fmt.Sprintf("v%d/origin_%s", version, origin), func(t *testing.T) {
			ctx := t.Context()
			uri := "s3://source/root/snapshots/1/metadata/2.json"
			manifest := "s3://source/root/snapshots/1/manifests/20.avro"
			metadata := &datapb.SnapshotMetadata{
				FormatVersion: 6, Layout: datapb.SnapshotLayout_SnapshotLayoutSelfContained,
				SnapshotInfo: &datapb.SnapshotInfo{Id: 2, CollectionId: 1, S3Location: "s3://" + origin + "/root/snapshots/1/metadata/2.json"},
				Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{}},
				ManifestList: []string{manifest}, SegmentIds: []int64{20},
			}
			segment := &datapb.SegmentDescription{
				SegmentId: 20, StorageVersion: version, SegmentLevel: datapb.SegmentLevel_L1,
				Statslogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "s3://source/root/files/stats"}}}},
			}
			if version == 2 {
				segment.Binlogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "s3://source/root/files/insert"}}}}
			} else {
				segment.ManifestPath = packed.MarshalManifestPath("s3://source/root/files/segment", 7)
				metadata.Storagev2ManifestList = []*datapb.StorageV2SegmentManifest{{SegmentId: 20, Manifest: segment.ManifestPath}}
			}
			raw, err := protojson.Marshal(metadata)
			require.NoError(t, err)
			avro, err := snapshotio.MarshalSegmentManifest(segment)
			require.NoError(t, err)
			cm := storage.NewLocalChunkManager()
			read := mockey.Mock((*storage.LocalChunkManager).Read).To(func(_ *storage.LocalChunkManager, _ context.Context, key string) ([]byte, error) {
				switch key {
				case "root/snapshots/1/metadata/2.json":
					return raw, nil
				case "root/snapshots/1/manifests/20.avro":
					return avro, nil
				default:
					return nil, merr.WrapErrDataIntegrityMsg("unexpected object key: %s", key)
				}
			}).Build()
			defer read.UnPatch()
			reader := snapshotstorage.NewSnapshotReader(cm)
			// Legacy same-prefix reads retained destination URI fields even with an old origin.
			legacySegment, err := reader.ReadSegmentManifest(ctx, manifest, 6)
			require.NoError(t, err)
			legacySegment.ManifestPath = segment.ManifestPath
			legacy := &snapshotstorage.SnapshotData{
				SnapshotInfo: proto.Clone(metadata.SnapshotInfo).(*datapb.SnapshotInfo), Collection: metadata.Collection,
				Segments: []*datapb.SegmentDescription{legacySegment}, ManifestPaths: metadata.ManifestList,
				SegmentIDs: metadata.SegmentIds, Layout: metadata.Layout,
			}
			legacy.SnapshotInfo.S3Location = uri
			fingerprint, err := snapshotstorage.SnapshotFingerprint(legacy)
			require.NoError(t, err)
			catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
			require.NoError(t, catalog.SaveCopySegmentJob(ctx, &datapb.CopySegmentJob{
				JobId: 100, External: true, SnapshotS3Location: uri, SnapshotFingerprint: fingerprint,
				State: datapb.CopySegmentJobState_CopySegmentJobExecuting,
			}))
			resolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{ForeignCM: cm}, nil).Build()
			defer resolve.UnPatch()
			source := &restoreSnapshotSource{}
			externalRead := mockey.Mock((*restoreSnapshotSource).ReadExternalSnapshotDataWithChunkManager).To(
				func(_ *restoreSnapshotSource, ctx context.Context, cm storage.ChunkManager, location string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
					return snapshotstorage.NewSnapshotReader(cm).ReadSnapshot(ctx, location, includeSegments)
				}).Build()
			defer externalRead.UnPatch()
			restored, err := NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
			require.NoError(t, err)
			job := restored.GetJob(ctx, 100)
			require.Nil(t, job.(*Job).SnapshotCache.data)
			got, err := loadCopySnapshot(ctx, job, source, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(legacySegment, got.Segments[0]))

			// Real content changes must still fail after another restart.
			segment.NumOfRows = 42
			avro, err = snapshotio.MarshalSegmentManifest(segment)
			require.NoError(t, err)
			restored, err = NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
			require.NoError(t, err)
			_, err = loadCopySnapshot(ctx, restored.GetJob(ctx, 100), source, nil)
			require.ErrorContains(t, err, "external snapshot changed after restore job creation")
		})
	}
}

func TestResolveRestoreSegmentStats(t *testing.T) {
	// Schema row size: Int64 (8B) + FloatVector dim=128 (512B) = 520 B/row.
	schema := &schemapb.CollectionSchema{
		Name: "v3_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	t.Run("authoritative snapshot Stats win", func(t *testing.T) {
		src := &datapb.SegmentDescription{
			SegmentId: 1, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
			Stats: &datapb.Statistics{InsertBinlogSize: 12345, DeleteNumRows: 3},
		}
		got := ResolveRestoreSegmentStats(src, nil, schema)
		assert.Equal(t, int64(12345), got.GetInsertBinlogSize())
		assert.Equal(t, int64(3), got.GetDeleteNumRows())

		v2Src := &datapb.SegmentDescription{
			SegmentId: 2, StorageVersion: storage.StorageV2, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 10,
			Stats: &datapb.Statistics{InsertBinlogSize: 55},
		}
		got = ResolveRestoreSegmentStats(v2Src, nil, schema)
		assert.Equal(t, int64(55), got.GetInsertBinlogSize())
	})

	t.Run("same-cluster local meta exact revision backfills L1 and manifest-backed V3 L0", func(t *testing.T) {
		manifest := packed.MarshalManifestPath("files/insert_log/1/10/500", 4)
		src := &datapb.SegmentDescription{
			SegmentId: 500, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 1000,
			ManifestPath: manifest,
			Stats:        &datapb.Statistics{InsertBinlogSize: 0},
		}
		local := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 500, StorageVersion: storage.StorageV3, Level: datapb.SegmentLevel_L1, NumOfRows: 1000,
			ManifestPath: manifest,
			Stats: &datapb.Statistics{
				InsertBinlogSize: 910 << 20,
				DeltaBinlogSize:  4096,
				DeleteNumRows:    102,
				DeltaBinlogCount: 3,
			},
		})
		got := ResolveRestoreSegmentStats(src, local, schema)
		assert.Equal(t, int64(910<<20), got.GetInsertBinlogSize())
		assert.Equal(t, int64(102), got.GetDeleteNumRows())
		assert.Equal(t, int64(4096), got.GetDeltaBinlogSize())

		// Different manifest revision skips local meta and falls back to schema estimate (520 * 1000).
		localDifferentRev := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 500, StorageVersion: storage.StorageV3, Level: datapb.SegmentLevel_L1, NumOfRows: 1000,
			ManifestPath: packed.MarshalManifestPath("files/insert_log/1/10/500", 99),
			Stats:        &datapb.Statistics{InsertBinlogSize: 910 << 20},
		})
		got = ResolveRestoreSegmentStats(src, localDifferentRev, schema)
		assert.Equal(t, int64(520_000), got.GetInsertBinlogSize())
		assert.Nil(t, ResolveAuthoritativeSegmentStats(src, localDifferentRev))

		// Manifest-backed V3 L0 backfills delta stats from same-revision local meta.
		l0Manifest := packed.MarshalManifestPath("files/insert_log/1/-1/701", 2)
		l0Local := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 701, StorageVersion: storage.StorageV3, Level: datapb.SegmentLevel_L0,
			ManifestPath: l0Manifest,
			Stats:        &datapb.Statistics{DeltaBinlogSize: 4096, DeleteNumRows: 33, DeltaBinlogCount: 1},
		})
		got = ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 701, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L0,
			ManifestPath: l0Manifest,
		}, l0Local, schema)
		require.NotNil(t, got)
		assert.Equal(t, int64(4096), got.GetDeltaBinlogSize())
		assert.Equal(t, int64(33), got.GetDeleteNumRows())
	})

	t.Run("legacy manifest-only V3 falls back to schema estimate and preserves non-insert binlogs", func(t *testing.T) {
		src := &datapb.SegmentDescription{
			SegmentId: 700, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
			Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, MemorySize: 128}}}},
			Deltalogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 4, MemorySize: 64}}}},
		}
		got := ResolveRestoreSegmentStats(src, nil, schema)
		// 520 B/row * 2,000 rows = 1,040,000 bytes.
		assert.Equal(t, int64(1_040_000), got.GetInsertBinlogSize())
		assert.Equal(t, int64(128), got.GetStatsBinlogSize())
		assert.Equal(t, int64(64), got.GetDeltaBinlogSize())
		assert.Equal(t, int64(4), got.GetDeleteNumRows())

		// Nil schema still preserves non-insert binlogs, while a manifest-only segment
		// with no binlogs and nil schema returns nil without failing restore.
		gotNoSchema := ResolveRestoreSegmentStats(src, nil, nil)
		require.NotNil(t, gotNoSchema)
		assert.Equal(t, int64(0), gotNoSchema.GetInsertBinlogSize())
		assert.Equal(t, int64(128), gotNoSchema.GetStatsBinlogSize())
		assert.Equal(t, int64(64), gotNoSchema.GetDeltaBinlogSize())
		assert.Equal(t, int64(4), gotNoSchema.GetDeleteNumRows())
		assert.Nil(t, ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 703, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
		}, nil, nil))
		assert.Nil(t, ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 701, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L0, NumOfRows: 0,
		}, nil, schema))
		assert.Nil(t, ResolveRestoreSegmentStats(&datapb.SegmentDescription{
			SegmentId: 702, StorageVersion: storage.StorageV2, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 100,
		}, nil, schema))

		assert.Equal(t, int64(0), estimateRestoreInsertSize(nil, 10))
		assert.Equal(t, int64(0), estimateRestoreInsertSize(schema, 0))
		assert.Equal(t, int64(0), estimateRestoreInsertSize(&schemapb.CollectionSchema{}, 10))
		assert.Equal(t, int64(math.MaxInt64), estimateRestoreInsertSize(schema, math.MaxInt64))
	})

	t.Run("legacy referenced V3 with insert binlogs preserves measured stats and estimates only missing insert size", func(t *testing.T) {
		completeSrc := &datapb.SegmentDescription{
			SegmentId: 710, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 2000, MemorySize: 16_000, TimestampFrom: 10, TimestampTo: 20}}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 2000, MemorySize: 2_000_000, FieldNullCounts: map[int64]int64{101: 15}}}},
			},
		}
		got := ResolveRestoreSegmentStats(completeSrc, nil, schema)
		require.NotNil(t, got)
		// Complete coverage keeps measured insert bytes (2,016,000) rather than schema estimate (1,040,000).
		assert.Equal(t, int64(2_016_000), got.GetInsertBinlogSize())
		assert.Equal(t, int64(15), got.GetNullCounts()[101])
		assert.Equal(t, uint64(10), got.GetTimestampFrom())
		assert.Equal(t, uint64(20), got.GetTimestampTo())

		// Partial binlogs (missing non-nullable field 100) still retain derived NullCounts while estimating insert bytes.
		partialSrc := &datapb.SegmentDescription{
			SegmentId: 711, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
			Binlogs: []*datapb.FieldBinlog{
				{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 2, EntriesNum: 2000, MemorySize: 50_000, FieldNullCounts: map[int64]int64{101: 15}}}},
			},
		}
		gotPartial := ResolveRestoreSegmentStats(partialSrc, nil, schema)
		require.NotNil(t, gotPartial)
		assert.Equal(t, int64(1_040_000), gotPartial.GetInsertBinlogSize())
		assert.Equal(t, int64(15), gotPartial.GetNullCounts()[101])
	})

	t.Run("partial authoritative Stats retains delete counters while filling missing insert size", func(t *testing.T) {
		src := &datapb.SegmentDescription{
			SegmentId: 720, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 2000,
			Stats: &datapb.Statistics{
				InsertBinlogSize:   0,
				DeleteNumRows:      50,
				DeltaBinlogSize:    2048,
				DeltaBinlogCount:   1,
				DeltaTimestampFrom: 30,
				DeltaTimestampTo:   40,
			},
		}
		gotAuth := ResolveAuthoritativeSegmentStats(src, nil)
		require.NotNil(t, gotAuth)
		assert.Equal(t, int64(50), gotAuth.GetDeleteNumRows())
		assert.Equal(t, int64(0), gotAuth.GetInsertBinlogSize())

		gotRestore := ResolveRestoreSegmentStats(src, nil, schema)
		require.NotNil(t, gotRestore)
		assert.Equal(t, int64(1_040_000), gotRestore.GetInsertBinlogSize())
		assert.Equal(t, int64(50), gotRestore.GetDeleteNumRows())
		assert.Equal(t, int64(2048), gotRestore.GetDeltaBinlogSize())
		assert.Equal(t, int64(1), gotRestore.GetDeltaBinlogCount())
	})
}

func TestRegisterRestoreSegmentsPreservesAndReconstructsV3Stats(t *testing.T) {
	mockey.PatchConvey("registerRestoreSegments resolves stats from snapshot, local meta, and schema", t, func() {
		paramtable.Init()
		ctx := t.Context()
		// Schema row size: Int64 (8B) + FloatVector dim=64 (256B) = 264 B/row.
		schema := &schemapb.CollectionSchema{
			Name: "coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "64"}},
				},
			},
		}
		catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
		store := metacache.NewMetaStore(catalog)
		mt := &meta.Meta{Ctx: ctx, Catalog: catalog, MetaStore: store, Segments: meta.NewSegmentsInfo(store)}
		manifest := packed.MarshalManifestPath("files/insert_log/1/10/11", 2)
		mt.Segments.SetSegment(11, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 11, CollectionID: 1, PartitionID: 10, StorageVersion: storage.StorageV3,
			Level: datapb.SegmentLevel_L1, NumOfRows: 1000, ManifestPath: manifest,
			Stats: &datapb.Statistics{InsertBinlogSize: 320 << 20},
		}))

		snapshot := &snapshotstorage.SnapshotData{
			Collection: &datapb.CollectionDescription{Schema: schema},
			Segments: []*datapb.SegmentDescription{
				{
					SegmentId: 10, ChannelName: "src-ch", StorageVersion: storage.StorageV3,
					SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 1000,
					Stats: &datapb.Statistics{InsertBinlogSize: 256 << 20},
				},
				{
					SegmentId: 11, ChannelName: "src-ch", StorageVersion: storage.StorageV3,
					SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 1000, ManifestPath: manifest,
				},
				{
					SegmentId: 12, ChannelName: "src-ch", StorageVersion: storage.StorageV3,
					SegmentLevel: datapb.SegmentLevel_L1, NumOfRows: 500,
				},
			},
		}
		mockey.Mock(loadCopySnapshot).Return(snapshot, nil).Build()

		job := NewTestCopyJob(200, datapb.CopySegmentJobState_CopySegmentJobPending).(*Job)
		job.CollectionId = 2
		job.ChannelMapping = map[string]string{"src-ch": "dst-ch"}
		job.IdMappings = []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 10, TargetSegmentId: 2010, PartitionId: 20},
			{SourceSegmentId: 11, TargetSegmentId: 2011, PartitionId: 20},
			{SourceSegmentId: 12, TargetSegmentId: 2012, PartitionId: 20},
		}
		checker := &Checker{Ctx: ctx, Meta: mt}
		require.NoError(t, checker.registerRestoreSegments(job))
		assert.Equal(t, int64(256<<20), mt.GetSegment(ctx, 2010).GetStats().GetInsertBinlogSize())
		assert.Equal(t, int64(320<<20), mt.GetSegment(ctx, 2011).GetStats().GetInsertBinlogSize())
		// 264 B/row * 500 rows = 132,000 bytes.
		assert.Equal(t, int64(132_000), mt.GetSegment(ctx, 2012).GetStats().GetInsertBinlogSize())
	})
}

func TestRestoredV3SegmentsCompactionPlanningMatchesSource(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	schema := &schemapb.CollectionSchema{
		Name: "compaction_v3",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	const segBytes = int64(400 << 20) // 400 MiB each
	const segRows = int64(800000)
	const maxPackSize = int64(640 << 20) // 640 MiB target compaction limit

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	store := metacache.NewMetaStore(catalog)
	mt := &meta.Meta{Ctx: ctx, Catalog: catalog, MetaStore: store, Segments: meta.NewSegmentsInfo(store)}
	mt.AddCollection(&meta.CollectionInfo{ID: 200, Schema: schema})
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
	require.NoError(t, err)
	job := NewTestCopyJob(300, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CollectionId = 200
	require.NoError(t, copyMeta.AddJob(ctx, job))
	im := index.CreateTestIndexMeta(t, 200, nil, catalog)

	sourceSegs := make([]*meta.SegmentInfo, 0, 4)
	restoredSegs := make([]*meta.SegmentInfo, 0, 4)
	brokenZeroSegs := make([]*meta.SegmentInfo, 0, 4)

	for i := int64(1); i <= 4; i++ {
		srcStats := &datapb.Statistics{
			InsertBinlogSize:  segBytes,
			StatsBinlogSize:   1 << 20,
			InsertBinlogCount: 2,
		}
		srcInfo := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 100 + i, CollectionID: 100, PartitionID: 10, InsertChannel: "ch1",
			NumOfRows: segRows, State: commonpb.SegmentState_Flushed,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
			Stats: srcStats,
		})
		sourceSegs = append(sourceSegs, srcInfo)

		// Snapshot description mimics exported V3 snapshot (empty Binlogs, preserved Stats).
		desc := &datapb.SegmentDescription{
			SegmentId: 100 + i, PartitionId: 10, ChannelName: "ch1",
			NumOfRows: segRows, SegmentLevel: datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/100/10/%d", 100+i), 1),
			Stats:          proto.Clone(srcStats).(*datapb.Statistics),
		}
		resolved := ResolveRestoreSegmentStats(desc, nil, schema)
		targetID := 2000 + i
		targetSeg := RestoredSegmentInfo(desc, 200, 20, targetID, "ch1", 0, resolved)
		require.NoError(t, mt.AddSegment(ctx, targetSeg))

		task := CreateTestCopyTask(200, targetID).(*Task)
		task.Task.Load().TaskId = 1000 + i
		task.Task.Load().JobId = 300
		require.NoError(t, copyMeta.AddTask(ctx, task))
		result := &datapb.CopySegmentResult{
			SegmentId:    targetID,
			ImportedRows: segRows,
			ManifestPath: packed.MarshalManifestPath(fmt.Sprintf("files/insert_log/200/20/%d", targetID), 1),
		}
		require.NoError(t, installCopySegmentResult(ctx, result, task, copyMeta, mt, im, nil, false))
		installed := mt.GetSegment(ctx, targetID)
		require.NotNil(t, installed)
		assert.Equal(t, srcInfo.GetSegmentSize(), installed.GetSegmentSize())
		assert.Equal(t, srcInfo.GetResidualSegmentSize(), installed.GetResidualSegmentSize())
		restoredSegs = append(restoredSegs, installed)

		// Contrast against the buggy pre-fix state where Stats.InsertBinlogSize was zeroed.
		brokenZeroSegs = append(brokenZeroSegs, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 3000 + i, CollectionID: 200, PartitionID: 20, InsertChannel: "ch1",
			NumOfRows: segRows, State: commonpb.SegmentState_Flushed,
			Level: datapb.SegmentLevel_L1, StorageVersion: storage.StorageV3,
		}))
	}

	// Pre-fix 0-byte segments get erroneously collapsed into a single 4-segment compaction plan.
	brokenPacker := view.NewSegmentPacker("broken", brokenZeroSegs, nil)
	brokenPacked, _ := brokenPacker.Pack(maxPackSize, maxPackSize, 2, 10)
	require.Len(t, brokenPacked, 4, "zero-sized V3 segments reproduce the over-packing bug")

	// Source and restored segments both refuse to pack >=2 400 MiB segments into a 640 MiB plan.
	sourcePacker := view.NewSegmentPacker("source", sourceSegs, nil)
	sourcePacked, _ := sourcePacker.Pack(maxPackSize, maxPackSize, 2, 10)
	assert.Empty(t, sourcePacked)

	restoredPacker := view.NewSegmentPacker("restored", restoredSegs, nil)
	restoredPacked, _ := restoredPacker.Pack(maxPackSize, maxPackSize, 2, 10)
	assert.Empty(t, restoredPacked)
}

func TestLegacyReferencedV3NullableVectorRestoreIndexEligibility(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()

	// Schema: non-nullable PK (100) + populated nullable FloatVector dim=128 (101).
	// Schema estimate is 520 B/row * 2,000 rows = 1,040,000 B; measured insert bytes
	// below are intentionally higher (2,016,000 B) so we prove measured stats survive.
	schema := &schemapb.CollectionSchema{
		Name: "nullable_vec_restore",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	const numRows = int64(2000)
	binlogs := []*datapb.FieldBinlog{
		{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: numRows, MemorySize: 16_000, TimestampFrom: 100, TimestampTo: 200}},
		},
		{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{
				LogID: 2, EntriesNum: numRows, MemorySize: 2_000_000,
				TimestampFrom: 100, TimestampTo: 200,
				FieldNullCounts: map[int64]int64{101: 10},
			}},
		},
	}
	legacyDesc := &datapb.SegmentDescription{
		SegmentId: 5001, PartitionId: 10, ChannelName: "ch1",
		NumOfRows: numRows, SegmentLevel: datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/100/10/5001", 2),
		Binlogs:        binlogs,
		Stats:          nil, // Legacy referenced V3 snapshot without persisted Stats.
	}

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	store := metacache.NewMetaStore(catalog)
	mt := &meta.Meta{Ctx: ctx, Catalog: catalog, MetaStore: store, Segments: meta.NewSegmentsInfo(store)}
	mt.AddCollection(&meta.CollectionInfo{ID: 200, Schema: schema})
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
	require.NoError(t, err)
	job := NewTestCopyJob(400, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CollectionId = 200
	job.External = true
	require.NoError(t, copyMeta.AddJob(ctx, job))

	im := index.CreateTestIndexMeta(t, 200, map[int64]*model.Index{
		300: {
			CollectionID: 200,
			FieldID:      101,
			IndexID:      300,
			IndexName:    "nullable_vec_idx",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
		},
	}, catalog)

	resolved := ResolveRestoreSegmentStats(legacyDesc, nil, schema)
	require.NotNil(t, resolved)
	assert.Equal(t, int64(2_016_000), resolved.GetInsertBinlogSize())
	nullCount, exists := resolved.GetNullCounts()[101]
	require.True(t, exists)
	assert.Equal(t, int64(10), nullCount)

	targetSeg := RestoredSegmentInfo(legacyDesc, 200, 20, 6001, "ch1", 0, resolved)
	require.NoError(t, mt.AddSegment(ctx, targetSeg))

	task := CreateTestCopyTask(200, 6001).(*Task)
	task.Task.Load().TaskId = 4001
	task.Task.Load().JobId = 400
	require.NoError(t, copyMeta.AddTask(ctx, task))

	result := &datapb.CopySegmentResult{
		SegmentId:    6001,
		ImportedRows: numRows,
		Binlogs:      binlogs,
		ManifestPath: packed.MarshalManifestPath("files/insert_log/200/20/6001", 2),
	}
	require.NoError(t, installCopySegmentResult(ctx, result, task, copyMeta, mt, im, nil, false))

	installed := mt.GetSegment(ctx, 6001)
	require.NotNil(t, installed)
	assert.Equal(t, int64(2_016_000), installed.GetStats().GetInsertBinlogSize(), "measured insert size from complete binlogs must not be replaced by estimate")
	gotNulls, hasEntry := installed.EnsureStats().GetNullCounts()[101]
	require.True(t, hasEntry, "nullable vector NullCounts entry must survive copy installation")
	assert.Equal(t, int64(10), gotNulls)

	segIndex := &model.SegmentIndex{
		SegmentID:    6001,
		CollectionID: 200,
		PartitionID:  20,
		NumRows:      numRows,
		IndexID:      300,
		BuildID:      9001,
		IndexState:   commonpb.IndexState_Unissued,
	}
	require.NoError(t, im.AddSegmentIndex(ctx, segIndex))
	buildTask := index.NewIndexBuildTask(segIndex, 1, mt, im, nil, nil, nil)
	assert.False(t, buildTask.CanCompleteOnCoordinator(), "segment with populated nullable vector must remain eligible for worker index build")
}

func TestReloadedV3DeleteOnlyStatsSnapshotRestoreRoundTrip(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()

	schema := &schemapb.CollectionSchema{
		Name: "reloaded_delete_only_v3",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	// Simulate a reloaded V3 segment created by pre-fix restore: InsertBinlogSize == 0,
	// protobuf Binlogs and Deltalogs empty after etcd reload, delete counters in Stats.
	srcDesc := &datapb.SegmentDescription{
		SegmentId: 7001, PartitionId: 10, ChannelName: "ch1",
		NumOfRows: 2000, SegmentLevel: datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath("files/insert_log/100/10/7001", 3),
		Stats: &datapb.Statistics{
			InsertBinlogSize:   0,
			DeltaBinlogSize:    2048,
			DeleteNumRows:      400,
			DeltaBinlogCount:   2,
			DeltaTimestampFrom: 500,
			DeltaTimestampTo:   600,
		},
	}

	ocfBytes, err := snapshotio.MarshalSegmentManifest(srcDesc)
	require.NoError(t, err)
	decoded, err := snapshotio.ParseSegmentManifest(ocfBytes, snapshotio.SnapshotFormatVersion)
	require.NoError(t, err)
	require.NotNil(t, decoded.GetStats())
	assert.Equal(t, int64(400), decoded.GetStats().GetDeleteNumRows())

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	store := metacache.NewMetaStore(catalog)
	mt := &meta.Meta{Ctx: ctx, Catalog: catalog, MetaStore: store, Segments: meta.NewSegmentsInfo(store)}
	mt.AddCollection(&meta.CollectionInfo{ID: 200, Schema: schema})
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, mt, nil, nil, nil)
	require.NoError(t, err)
	job := NewTestCopyJob(410, datapb.CopySegmentJobState_CopySegmentJobExecuting).(*Job)
	job.CollectionId = 200
	require.NoError(t, copyMeta.AddJob(ctx, job))
	im := index.CreateTestIndexMeta(t, 200, nil, catalog)

	resolved := ResolveRestoreSegmentStats(decoded, nil, schema)
	require.NotNil(t, resolved)
	// Schema estimate fills missing insert size (520 * 2000 = 1,040,000) while retaining delete counters.
	assert.Equal(t, int64(1_040_000), resolved.GetInsertBinlogSize())
	assert.Equal(t, int64(400), resolved.GetDeleteNumRows())
	assert.Equal(t, int64(2048), resolved.GetDeltaBinlogSize())

	targetSeg := RestoredSegmentInfo(decoded, 200, 20, 8001, "ch1", 0, resolved)
	require.NoError(t, mt.AddSegment(ctx, targetSeg))

	task := CreateTestCopyTask(200, 8001).(*Task)
	task.Task.Load().TaskId = 4101
	task.Task.Load().JobId = 410
	require.NoError(t, copyMeta.AddTask(ctx, task))

	result := &datapb.CopySegmentResult{
		SegmentId:    8001,
		ImportedRows: 2000,
		ManifestPath: packed.MarshalManifestPath("files/insert_log/200/20/8001", 3),
	}
	require.NoError(t, installCopySegmentResult(ctx, result, task, copyMeta, mt, im, nil, false))

	installed := mt.GetSegment(ctx, 8001)
	require.NotNil(t, installed)
	assert.Equal(t, int64(1_040_000), installed.GetStats().GetInsertBinlogSize())
	assert.Equal(t, int64(400), installed.EnsureStats().GetDeleteNumRows())
	assert.Equal(t, int64(2048), installed.EnsureStats().GetDeltaBinlogSize())
	assert.Equal(t, int64(2), installed.EnsureStats().GetDeltaBinlogCount())
	assert.Less(t, installed.GetResidualSegmentSize(), installed.GetSegmentSize(), "compaction must observe retained deleted rows")
}

func TestLoadCopySnapshotFingerprintCoversStatsAndSupportsLegacyV1(t *testing.T) {
	ctx := t.Context()
	uri := "s3://dest/root/snapshots/1/metadata/2.json"
	manifest := "s3://dest/root/snapshots/1/manifests/20.avro"
	metadata := &datapb.SnapshotMetadata{
		FormatVersion: snapshotio.SnapshotFormatVersion,
		Layout:        datapb.SnapshotLayout_SnapshotLayoutSelfContained,
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 2, CollectionId: 1, S3Location: uri},
		Collection:    &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{}},
		ManifestList:  []string{manifest},
		SegmentIds:    []int64{20},
	}
	segment := &datapb.SegmentDescription{
		SegmentId: 20, StorageVersion: storage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1,
		NumOfRows:    1000,
		ManifestPath: packed.MarshalManifestPath("s3://dest/root/files/segment", 7),
		Stats: &datapb.Statistics{
			InsertBinlogSize: 64 << 20,
			TimestampFrom:    100,
			TimestampTo:      200,
			NullCounts:       map[int64]int64{101: 5},
		},
	}
	metadata.Storagev2ManifestList = []*datapb.StorageV2SegmentManifest{{SegmentId: 20, Manifest: segment.ManifestPath}}

	raw, err := protojson.Marshal(metadata)
	require.NoError(t, err)
	avroBytes, err := snapshotio.MarshalSegmentManifest(segment)
	require.NoError(t, err)

	cm := storage.NewLocalChunkManager()
	read := mockey.Mock((*storage.LocalChunkManager).Read).To(func(_ *storage.LocalChunkManager, _ context.Context, key string) ([]byte, error) {
		switch key {
		case "root/snapshots/1/metadata/2.json":
			return raw, nil
		case "root/snapshots/1/manifests/20.avro":
			return avroBytes, nil
		default:
			return nil, merr.WrapErrDataIntegrityMsg("unexpected object key: %s", key)
		}
	}).Build()
	defer read.UnPatch()

	resolve := mockey.Mock(snapshotstorage.ResolveForeignStorage).Return(&snapshotstorage.ResolvedForeignStorage{ForeignCM: cm}, nil).Build()
	defer resolve.UnPatch()

	source := &restoreSnapshotSource{}
	externalRead := mockey.Mock((*restoreSnapshotSource).ReadExternalSnapshotDataWithChunkManager).To(
		func(_ *restoreSnapshotSource, ctx context.Context, cm storage.ChunkManager, location string, includeSegments bool) (*snapshotstorage.SnapshotData, error) {
			return snapshotstorage.NewSnapshotReader(cm).ReadSnapshot(ctx, location, includeSegments)
		}).Build()
	defer externalRead.UnPatch()

	preflightSnap, err := snapshotstorage.NewSnapshotReader(cm).ReadSnapshot(ctx, uri, true)
	require.NoError(t, err)
	v2Fingerprint, err := snapshotstorage.SnapshotFingerprint(preflightSnap)
	require.NoError(t, err)
	legacyV1Fingerprint, err := snapshotstorage.LegacySnapshotFingerprint(preflightSnap)
	require.NoError(t, err)

	catalog := kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	require.NoError(t, catalog.SaveCopySegmentJob(ctx, &datapb.CopySegmentJob{
		JobId: 501, External: true, SnapshotS3Location: uri, SnapshotFingerprint: v2Fingerprint,
		State: datapb.CopySegmentJobState_CopySegmentJobExecuting,
	}))
	require.NoError(t, catalog.SaveCopySegmentJob(ctx, &datapb.CopySegmentJob{
		JobId: 502, External: true, SnapshotS3Location: uri, SnapshotFingerprint: legacyV1Fingerprint,
		State: datapb.CopySegmentJobState_CopySegmentJobExecuting,
	}))

	// Unmodified manifest passes both new v2 job and in-flight legacy v1 job.
	copyMeta, err := NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
	require.NoError(t, err)
	_, err = loadCopySnapshot(ctx, copyMeta.GetJob(ctx, 501), source, nil)
	require.NoError(t, err)
	_, err = loadCopySnapshot(ctx, copyMeta.GetJob(ctx, 502), source, nil)
	require.NoError(t, err)

	// Mutate ONLY NullCounts between preflight and registration/reload.
	segment.Stats.NullCounts[101] = 999
	avroBytes, err = snapshotio.MarshalSegmentManifest(segment)
	require.NoError(t, err)

	copyMeta, err = NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
	require.NoError(t, err)
	_, err = loadCopySnapshot(ctx, copyMeta.GetJob(ctx, 501), source, nil)
	require.ErrorContains(t, err, "external snapshot changed after restore job creation")

	// In-flight legacy v1 job continues to verify its persisted pre-Stats digest.
	_, err = loadCopySnapshot(ctx, copyMeta.GetJob(ctx, 502), source, nil)
	require.NoError(t, err)
}
