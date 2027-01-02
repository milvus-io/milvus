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

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// TestDataCoordModelTypes pins the keys and values of the task and index
// types that moved from typed catalog methods to model types: a save writes
// the legacy key with the legacy encoding, a List decodes it back, and a
// delete removes it. A change here breaks upgrades and downgrades.
func TestDataCoordModelTypes(t *testing.T) {
	index := &model.Index{
		CollectionID: 1, FieldID: 2, IndexID: 3, IndexName: "idx", CreateTime: 4,
		TypeParams:  []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}},
		IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "HNSW"}},
	}
	segIdx := &model.SegmentIndex{CollectionID: 1, PartitionID: 2, SegmentID: 3, BuildID: 4, IndexID: 5, NumRows: 6}
	protoBytes := func(m proto.Message) string {
		b, err := proto.Marshal(m)
		require.NoError(t, err)
		return string(b)
	}
	checkpoint := &msgpb.MsgPosition{ChannelName: "ch-v0", MsgID: []byte{1}, Timestamp: 1000}
	statsInfo := &datapb.PartitionStatsInfo{CollectionID: 1, PartitionID: 2, VChannel: "ch-v0", Version: 7, SegmentIDs: []int64{3}}
	compactionTask := &datapb.CompactionTask{Type: datapb.CompactionType_MixCompaction, TriggerID: 7, PlanID: 8, CollectionID: 9}

	tests := []struct {
		typ   *metastore.ModelType
		save  metastore.UpdateAction
		drop  metastore.UpdateAction
		key   string
		value string
	}{
		{
			metastore.ImportJobType, metastore.SaveImportJob(&datapb.ImportJob{JobID: 7, CollectionID: 1}),
			metastore.DropImportJob(7), "datacoord-meta/import-job/7", protoBytes(&datapb.ImportJob{JobID: 7, CollectionID: 1}),
		},
		{
			metastore.PreImportTaskType, metastore.SavePreImportTask(&datapb.PreImportTask{TaskID: 7, JobID: 1}),
			metastore.DropPreImportTask(7), "datacoord-meta/preimport-task/7", protoBytes(&datapb.PreImportTask{TaskID: 7, JobID: 1}),
		},
		{
			metastore.ImportTaskType, metastore.SaveImportTask(&datapb.ImportTaskV2{TaskID: 7, JobID: 1}),
			metastore.DropImportTask(7), "datacoord-meta/import-task/7", protoBytes(&datapb.ImportTaskV2{TaskID: 7, JobID: 1}),
		},
		{
			metastore.ReshardTaskType, metastore.SaveReshardTask(&datapb.ReshardTask{TaskId: 7, JobId: 1}),
			metastore.DropReshardTask(7), "datacoord-meta/reshard-task/7", protoBytes(&datapb.ReshardTask{TaskId: 7, JobId: 1}),
		},
		{
			metastore.ImportTaskV3Type, metastore.SaveImportTaskV3(&datapb.ImportTaskV3{TaskId: 7, JobId: 1}),
			metastore.DropImportTaskV3(7), "datacoord-meta/import-task-v3/7", protoBytes(&datapb.ImportTaskV3{TaskId: 7, JobId: 1}),
		},
		{
			metastore.PreImportTaskV3Type, metastore.SavePreImportTaskV3(&datapb.PreImportTaskV3{TaskId: 7, JobId: 1}),
			metastore.DropPreImportTaskV3(7), "datacoord-meta/preimport-v3-task/7", protoBytes(&datapb.PreImportTaskV3{TaskId: 7, JobId: 1}),
		},
		{
			metastore.CopySegmentJobType, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{JobId: 7, CollectionId: 1}),
			metastore.DropCopySegmentJob(7), "datacoord-meta/copy-segment-job/7", protoBytes(&datapb.CopySegmentJob{JobId: 7, CollectionId: 1}),
		},
		{
			metastore.CopySegmentTaskType, metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{TaskId: 7, JobId: 1}),
			metastore.DropCopySegmentTask(7), "datacoord-meta/copy-segment-task/7", protoBytes(&datapb.CopySegmentTask{TaskId: 7, JobId: 1}),
		},
		{
			metastore.CompactionTaskType, metastore.SaveCompactionTask(compactionTask),
			metastore.DropCompactionTask(compactionTask), "datacoord-meta/compaction-task/MixCompaction/7/8", protoBytes(compactionTask),
		},
		{
			metastore.CompactionTargetType, metastore.SaveCompactionTarget(&datapb.CompactionTarget{TargetID: 7, CollectionID: 1}),
			metastore.DropCompactionTarget(7), "datacoord-meta/compaction-target/7", protoBytes(&datapb.CompactionTarget{TargetID: 7, CollectionID: 1}),
		},
		{
			metastore.StatsTaskType, metastore.SaveStatsTask(&indexpb.StatsTask{TaskID: 7, SegmentID: 1}),
			metastore.DropStatsTask(7), "datacoord-meta/stats-task/7", protoBytes(&indexpb.StatsTask{TaskID: 7, SegmentID: 1}),
		},
		{
			metastore.RefreshJobType, metastore.SaveRefreshJob(&datapb.ExternalCollectionRefreshJob{JobId: 7, CollectionId: 1}),
			metastore.DropRefreshJob(7), "datacoord-meta/external-collection-refresh-job/7",
			protoBytes(&datapb.ExternalCollectionRefreshJob{JobId: 7, CollectionId: 1}),
		},
		{
			metastore.RefreshTaskType, metastore.SaveRefreshTask(&datapb.ExternalCollectionRefreshTask{TaskId: 7, JobId: 1}),
			metastore.DropRefreshTask(7), "datacoord-meta/external-collection-refresh-task/7",
			protoBytes(&datapb.ExternalCollectionRefreshTask{TaskId: 7, JobId: 1}),
		},
		{
			metastore.SnapshotType, metastore.SaveSnapshot(&datapb.SnapshotInfo{CollectionId: 1, Id: 7, Name: "s"}),
			metastore.DropSnapshot(1, 7), "datacoord-meta/snapshot/1/7", protoBytes(&datapb.SnapshotInfo{CollectionId: 1, Id: 7, Name: "s"}),
		},
		{
			metastore.BatchSnapshotJobType, metastore.SaveBatchSnapshotJob(&datapb.BatchSnapshotJob{JobId: 7, SnapshotName: "s", State: datapb.BatchSnapshotJobState_BatchSnapshotJobPending}),
			metastore.DropBatchSnapshotJob(7), "datacoord-meta/batch-snapshot-job/7",
			protoBytes(&datapb.BatchSnapshotJob{JobId: 7, SnapshotName: "s", State: datapb.BatchSnapshotJobState_BatchSnapshotJobPending}),
		},
		{
			metastore.ExportSnapshotJobType, metastore.SaveExportSnapshotJob(&datapb.ExportSnapshotJob{JobId: 7, SnapshotName: "s"}),
			metastore.DropExportSnapshotJob(7), "datacoord-meta/export-snapshot-job/7",
			protoBytes(&datapb.ExportSnapshotJob{JobId: 7, SnapshotName: "s"}),
		},
		{
			metastore.IndexType, metastore.SaveIndex(index), metastore.DropIndex(1, 3),
			"field-index/1/3", protoBytes(model.MarshalIndexModel(index)),
		},
		{
			metastore.SegmentIndexType, metastore.SaveSegmentIndex(segIdx), metastore.DropSegmentIndex(segIdx),
			"segment-index/1/2/3/4", protoBytes(model.MarshalSegmentIndexModel(segIdx)),
		},
		{
			metastore.ChannelCheckpointType, metastore.SaveChannelCheckpoint("ch-v0", checkpoint),
			metastore.DropChannelCheckpoint("ch-v0"), "datacoord-meta/channel-cp/ch-v0", protoBytes(checkpoint),
		},
		{
			metastore.PartitionStatsInfoType, metastore.AddPartitionStats(statsInfo), metastore.DropPartitionStats(statsInfo),
			"datacoord-meta/partition-stats/1/2/ch-v0/7", protoBytes(statsInfo),
		},
		{
			metastore.PartitionStatsVersionType, metastore.SavePartitionStatsVersion(1, 2, "ch-v0", 7),
			metastore.UpdateAction{Type: metastore.ActionDelete, Entry: &metastore.PartitionStatsVersion{CollectionID: 1, PartitionID: 2, VChannel: "ch-v0"}},
			"datacoord-meta/current-partition-stats-version/1/2/ch-v0", "7",
		},
	}
	for _, tt := range tests {
		t.Run(tt.typ.Root(), func(t *testing.T) {
			ctx := context.Background()
			metakv := newCatalogCompactionTargetMemoryKV()
			catalog := NewCatalog(metakv, "")

			require.NoError(t, catalog.Update(ctx, tt.save))
			stored, err := metakv.Load(ctx, tt.key)
			require.NoError(t, err)
			require.Equal(t, tt.value, stored, "the legacy key and encoding")

			listed, err := catalog.List(ctx, tt.typ, nil, metastore.ListOptions{})
			require.NoError(t, err)
			require.Len(t, listed.Values, 1)
			relisted, err := tt.typ.Marshal(listed.Values[0])
			require.NoError(t, err)
			require.Equal(t, tt.value, string(relisted), "List decodes the stored value")

			require.NoError(t, catalog.Update(ctx, tt.drop))
			_, err = metakv.Load(ctx, tt.key)
			require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		})
	}
}

// TestGetCurrentPartitionStatsVersion covers a missing version, which reads
// as 0, and a stored value that is not a number.
func TestGetCurrentPartitionStatsVersion(t *testing.T) {
	ctx := context.Background()
	metakv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(metakv, "")

	version, err := metastore.GetCurrentPartitionStatsVersion(ctx, catalog, 1, 2, "ch-v0")
	require.NoError(t, err)
	require.Equal(t, int64(0), version)

	require.NoError(t, catalog.Update(ctx, metastore.SavePartitionStatsVersion(1, 2, "ch-v0", 7)))
	version, err = metastore.GetCurrentPartitionStatsVersion(ctx, catalog, 1, 2, "ch-v0")
	require.NoError(t, err)
	require.Equal(t, int64(7), version)

	require.NoError(t, metakv.Save(ctx, "datacoord-meta/current-partition-stats-version/1/2/ch-v0", "x"))
	_, err = metastore.GetCurrentPartitionStatsVersion(ctx, catalog, 1, 2, "ch-v0")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

// TestChannelCheckpoint_NamedAfterItsKey covers a checkpoint whose position
// names another channel: it is saved under the vchannel the caller names,
// and a stored one (as 2.2.2 wrote) loads named after its key.
func TestChannelCheckpoint_NamedAfterItsKey(t *testing.T) {
	ctx := context.Background()
	metakv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(metakv, "")

	pos := &msgpb.MsgPosition{ChannelName: "pchannel", MsgID: []byte{1}, Timestamp: 1000}
	require.NoError(t, catalog.Update(ctx, metastore.SaveChannelCheckpoint("ch-v0", pos)))
	require.Equal(t, "pchannel", pos.GetChannelName(), "the caller's position is not changed")
	positions, err := metastore.ListChannelCheckpoints(ctx, catalog)
	require.NoError(t, err)
	require.Len(t, positions, 1)
	require.Equal(t, "ch-v0", positions["ch-v0"].GetChannelName())
	require.Equal(t, uint64(1000), positions["ch-v0"].GetTimestamp())

	value, err := proto.Marshal(pos)
	require.NoError(t, err)
	require.NoError(t, metakv.Save(ctx, "datacoord-meta/channel-cp/ch-v1", string(value)))
	positions, err = metastore.ListChannelCheckpoints(ctx, catalog)
	require.NoError(t, err)
	require.Len(t, positions, 2)
	require.Equal(t, "ch-v1", positions["ch-v1"].GetChannelName())
	require.Equal(t, uint64(1000), positions["ch-v1"].GetTimestamp())
}

// TestDataCoordModelTypes_UncheckedCoordinate keeps the typed List methods'
// behavior for the migrated types: a record whose value disagrees with its
// key loads as stored.
func TestDataCoordModelTypes_UncheckedCoordinate(t *testing.T) {
	ctx := context.Background()
	metakv := newCatalogCompactionTargetMemoryKV()
	value, err := proto.Marshal(&datapb.CompactionTarget{TargetID: 11})
	require.NoError(t, err)
	require.NoError(t, metakv.Save(ctx, "datacoord-meta/compaction-target/10", string(value)))
	targets, err := metastore.ListValues[*datapb.CompactionTarget](ctx, NewCatalog(metakv, ""), metastore.CompactionTargetType, nil)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	require.Equal(t, int64(11), targets[0].GetTargetID())
}

// TestDataCoordModelTypes_CorruptValueFailsList keeps the typed List methods'
// behavior: a record that does not decode fails the List.
func TestDataCoordModelTypes_CorruptValueFailsList(t *testing.T) {
	ctx := context.Background()
	metakv := newCatalogCompactionTargetMemoryKV()
	require.NoError(t, metakv.Save(ctx, "datacoord-meta/compaction-target/10", "not-protobuf"))
	_, err := NewCatalog(metakv, "").List(ctx, metastore.CompactionTargetType, nil, metastore.ListOptions{})
	require.Error(t, err)
}

// TestExportSnapshotTasks pins the export snapshot task records: they sit at
// datacoord-meta/export-snapshot-task/{jobID}/{taskID} with the task proto as
// value, a List of one job does not see another job whose ID shares its
// prefix, a record whose key disagrees with its task ID fails the List, and
// dropping a job's tasks leaves the job and the other jobs.
func TestExportSnapshotTasks(t *testing.T) {
	ctx := context.Background()
	metakv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(metakv, "")
	list := func(jobID int64) []*datapb.SnapshotExportCopyTask {
		tasks, err := metastore.ListExportSnapshotTasks(ctx, catalog, jobID)
		require.NoError(t, err)
		return tasks
	}

	first := &datapb.SnapshotExportCopyTask{TaskId: 1, SegmentEnd: 1}
	second := &datapb.SnapshotExportCopyTask{TaskId: 2, SegmentEnd: 1}
	require.NoError(t, catalog.Update(ctx,
		metastore.SaveExportSnapshotTask(1, first),
		metastore.SaveExportSnapshotJob(&datapb.ExportSnapshotJob{JobId: 1})))
	require.NoError(t, catalog.Update(ctx, metastore.SaveExportSnapshotTask(10, second)))
	stored, err := metakv.Load(ctx, "datacoord-meta/export-snapshot-task/1/1")
	require.NoError(t, err)
	value, err := proto.Marshal(first)
	require.NoError(t, err)
	require.Equal(t, string(value), stored)
	require.Len(t, list(1), 1)

	retired := proto.Clone(first).(*datapb.SnapshotExportCopyTask)
	retired.Retired = true
	require.NoError(t, catalog.Update(ctx,
		metastore.SaveExportSnapshotTask(1, retired), metastore.SaveExportSnapshotTask(1, second)))
	tasks := list(1)
	require.Len(t, tasks, 2)
	require.True(t, tasks[0].GetRetired())
	require.NoError(t, catalog.Update(ctx, metastore.DropExportSnapshotTask(1, 1)))
	require.Len(t, list(1), 1)

	require.NoError(t, metakv.Save(ctx, "datacoord-meta/export-snapshot-task/1/3", "bad-protobuf"))
	_, err = metastore.ListExportSnapshotTasks(ctx, catalog, 1)
	require.Error(t, err)
	require.NoError(t, metakv.Save(ctx, "datacoord-meta/export-snapshot-task/1/3", string(value)))
	_, err = metastore.ListExportSnapshotTasks(ctx, catalog, 1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "the key must match the task ID")
	require.NoError(t, metakv.Remove(ctx, "datacoord-meta/export-snapshot-task/1/3"))

	require.NoError(t, catalog.Update(ctx, metastore.DropExportSnapshotTasks(1)))
	require.Empty(t, list(1))
	require.Len(t, list(10), 1, "job 1 cleanup must not remove job 10")
	jobs, err := metastore.ListValues[*datapb.ExportSnapshotJob](ctx, catalog, metastore.ExportSnapshotJobType, nil)
	require.NoError(t, err)
	require.Len(t, jobs, 1, "tasks are removed before their owning job")
}

// TestBatchSnapshotInvalidations pins the batch-snapshot invalidation key
// prefix and raw-string encoding, verifies malformed keys fail List, and
// confirms dropping one job's invalidations leaves other jobs and its own job
// record intact until explicitly dropped.
func TestBatchSnapshotInvalidations(t *testing.T) {
	ctx := context.Background()
	metakv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(metakv, "")

	require.NoError(t, catalog.Update(ctx, metastore.SaveBatchSnapshotJob(&datapb.BatchSnapshotJob{JobId: 1, SnapshotName: "daily"})))
	require.NoError(t, catalog.Update(ctx, metastore.SaveBatchSnapshotInvalidation(1, 42, "TruncateCollection")))
	require.NoError(t, catalog.Update(ctx, metastore.SaveBatchSnapshotInvalidation(10, 42, "DropPartition")))

	stored, err := metakv.Load(ctx, "datacoord-meta/batch-snapshot-invalidation/1/42")
	require.NoError(t, err)
	require.Equal(t, "TruncateCollection", stored, "invalidation value must stay raw operation string")

	markers, err := metastore.ListBatchSnapshotInvalidations(ctx, catalog, 1)
	require.NoError(t, err)
	require.Equal(t, map[int64]string{42: "TruncateCollection"}, markers)

	require.NoError(t, metakv.Save(ctx, "datacoord-meta/batch-snapshot-invalidation/1/not-an-id", "DropCollection"))
	_, err = metastore.ListBatchSnapshotInvalidations(ctx, catalog, 1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, metakv.Remove(ctx, "datacoord-meta/batch-snapshot-invalidation/1/not-an-id"))

	require.NoError(t, catalog.Update(ctx, metastore.DropBatchSnapshotInvalidations(1)))
	markers, err = metastore.ListBatchSnapshotInvalidations(ctx, catalog, 1)
	require.NoError(t, err)
	require.Empty(t, markers)

	other, err := metastore.ListBatchSnapshotInvalidations(ctx, catalog, 10)
	require.NoError(t, err)
	require.Equal(t, map[int64]string{42: "DropPartition"}, other, "job 1 cleanup must not remove job 10")

	jobs, err := metastore.ListValues[*datapb.BatchSnapshotJob](ctx, catalog, metastore.BatchSnapshotJobType, nil)
	require.NoError(t, err)
	require.Len(t, jobs, 1, "invalidations are removed before their owning job")
}

// catalogCompactionTargetMemoryKV is an in-memory MetaKv for catalog tests.
type catalogCompactionTargetMemoryKV struct {
	memkv.MemoryKV
}

var _ kv.MetaKv = (*catalogCompactionTargetMemoryKV)(nil)

func newCatalogCompactionTargetMemoryKV() *catalogCompactionTargetMemoryKV {
	return &catalogCompactionTargetMemoryKV{MemoryKV: *memkv.NewMemoryKV()}
}

func (m *catalogCompactionTargetMemoryKV) WalkWithPrefix(ctx context.Context, prefix string, paginationSize int, fn func([]byte, []byte) error) error {
	keys, values, err := m.LoadWithPrefix(ctx, prefix)
	if err != nil {
		return err
	}
	for i, key := range keys {
		if err := fn([]byte(key), []byte(values[i])); err != nil {
			return err
		}
	}
	return nil
}

func (m *catalogCompactionTargetMemoryKV) GetPath(key string) string {
	return key
}

func (m *catalogCompactionTargetMemoryKV) CompareVersionAndSwap(context.Context, string, int64, string) (bool, error) {
	panic("unexpected CompareVersionAndSwap")
}
