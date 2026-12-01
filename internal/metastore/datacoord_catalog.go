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

package metastore

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type BinlogsIncrement struct {
	Segment    *datapb.SegmentInfo
	UpdateMask BinlogsUpdateMask
	// DroppedBinlogFieldIDs lists FieldBinlog.FieldID values whose insert-binlog
	// KV entries must be removed from etcd. AlterSegments only upserts; without
	// explicit removal, a prefix scan in listBinlogs will resurrect the zombie
	// entry on restart. Used by operators (e.g. V2 column-group backfill commit)
	// that structurally drop a FieldBinlog from segment.Binlogs.
	DroppedBinlogFieldIDs []int64
}

type BinlogsUpdateMask struct {
	WithoutBinlogs       bool // if true, the binlogs will not be updated
	WithoutDeltalogs     bool // if true, the deltalogs will not be updated
	WithoutStatslogs     bool // if true, the statslogs will not be updated
	WithoutBm25Statslogs bool // if true, the bm25 statslogs will not be updated
}

// CompactionTargetCollectionVersion identifies the collection row authorized
// for a Target creation. DatabaseID is the catalog ID, including legacy 0.
type CompactionTargetCollectionVersion struct {
	DatabaseID int64
	Revision   uint64
}

func (m *BinlogsIncrement) GetUpdateBinlogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutBinlogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetBinlogs())
}

func (m *BinlogsIncrement) GetUpdateDeltalogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutDeltalogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetDeltalogs())
}

func (m *BinlogsIncrement) GetUpdateStatslogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutStatslogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetStatslogs())
}

func (m *BinlogsIncrement) GetUpdateBm25Statslogs() []*datapb.FieldBinlog {
	if m.UpdateMask.WithoutBm25Statslogs {
		return nil
	}
	return m.cloneBinlogs(m.Segment.GetBm25Statslogs())
}

func (m *BinlogsIncrement) cloneBinlogs(binlogs []*datapb.FieldBinlog) []*datapb.FieldBinlog {
	res := make([]*datapb.FieldBinlog, len(binlogs))
	for i, binlog := range binlogs {
		res[i] = proto.Clone(binlog).(*datapb.FieldBinlog)
	}
	return res
}

//go:generate mockery --name=DataCoordCatalog --with-expecter
type DataCoordCatalog interface {
	ListSegments(ctx context.Context, collectionID int64) ([]*datapb.SegmentInfo, error)
	AddSegment(ctx context.Context, segment *datapb.SegmentInfo) error
	// TODO Remove this later, we should update flush segments info for each segment separately, so far we still need transaction
	AlterSegments(ctx context.Context, newSegments []*datapb.SegmentInfo, binlogs ...BinlogsIncrement) error
	// Update applies a composite set of UpdateActions as a single atomic
	// write (or, when the op count exceeds the txn size limit, via a
	// caller-ordered chunked fallback). See kv/txn.Commit for the exact
	// atomicity contract.
	Update(ctx context.Context, actions ...UpdateAction) error
	SaveDroppedSegmentsInBatch(ctx context.Context, segments []*datapb.SegmentInfo) error
	DropSegment(ctx context.Context, segment *datapb.SegmentInfo) error

	// The channel removal flag tells dropped-segment GC whether a channel is
	// still live. MarkChannelAdded writes it when the channel is created, and
	// dropping the channel deletes it (DropChannelFlag). A missing flag reads as
	// a dropped channel.
	MarkChannelAdded(ctx context.Context, channel string) error
	// ChannelExists returns lookup errors separately from an absent channel.
	ChannelExists(ctx context.Context, channel string) (bool, error)
	// RemoveDroppedChannelFlags deletes the flags older versions left behind as
	// "removed" for dropped channels and returns how many were deleted.
	RemoveDroppedChannelFlags(ctx context.Context) (int, error)

	ListChannelCheckpoint(ctx context.Context) (map[string]*msgpb.MsgPosition, error)
	SaveChannelCheckpoint(ctx context.Context, vChannel string, pos *msgpb.MsgPosition) error
	SaveChannelCheckpoints(ctx context.Context, positions []*msgpb.MsgPosition) error
	DropChannelCheckpoint(ctx context.Context, vChannel string) error

	CreateIndex(ctx context.Context, index *model.Index) error
	ListIndexes(ctx context.Context) ([]*model.Index, error)
	AlterIndexes(ctx context.Context, newIndexes []*model.Index) error
	DropIndex(ctx context.Context, collID, dropIdxID typeutil.UniqueID) error

	CreateSegmentIndex(ctx context.Context, segIdx *model.SegmentIndex) error
	ListSegmentIndexes(ctx context.Context, collectionID int64) ([]*model.SegmentIndex, error)
	AlterSegmentIndexes(ctx context.Context, newSegIdxes []*model.SegmentIndex) error
	DropSegmentIndex(ctx context.Context, collID, partID, segID, buildID typeutil.UniqueID) error

	SaveImportJob(ctx context.Context, job *datapb.ImportJob) error
	ListImportJobs(ctx context.Context) ([]*datapb.ImportJob, error)
	DropImportJob(ctx context.Context, jobID int64) error
	SavePreImportTask(ctx context.Context, task *datapb.PreImportTask) error
	ListPreImportTasks(ctx context.Context) ([]*datapb.PreImportTask, error)
	DropPreImportTask(ctx context.Context, taskID int64) error
	SaveImportTask(ctx context.Context, task *datapb.ImportTaskV2) error
	ListImportTasks(ctx context.Context) ([]*datapb.ImportTaskV2, error)
	DropImportTask(ctx context.Context, taskID int64) error

	SaveCopySegmentJob(ctx context.Context, job *datapb.CopySegmentJob) error
	ListCopySegmentJobs(ctx context.Context) ([]*datapb.CopySegmentJob, error)
	DropCopySegmentJob(ctx context.Context, jobID int64) error

	SaveCopySegmentTask(ctx context.Context, task *datapb.CopySegmentTask) error
	SaveCopySegmentTasksBatch(ctx context.Context, tasks []*datapb.CopySegmentTask) error
	ListCopySegmentTasks(ctx context.Context) ([]*datapb.CopySegmentTask, error)
	DropCopySegmentTask(ctx context.Context, taskID int64) error

	GcConfirm(ctx context.Context, collectionID, partitionID typeutil.UniqueID) bool

	ListCompactionTask(ctx context.Context) ([]*datapb.CompactionTask, error)
	SaveCompactionTask(ctx context.Context, task *datapb.CompactionTask) error
	DropCompactionTask(ctx context.Context, task *datapb.CompactionTask) error
	// FenceCompactionTargetWrites advances the write epoch before the active
	// coordinator loads its Target snapshot. Target writes require that epoch.
	FenceCompactionTargetWrites(ctx context.Context) (uint64, error)
	ListCompactionTargets(ctx context.Context) ([]*datapb.CompactionTarget, error)
	LoadCompactionTarget(ctx context.Context, targetID int64) (*datapb.CompactionTarget, error)
	CreateCompactionTarget(ctx context.Context, record *datapb.CompactionTarget, collection *CompactionTargetCollectionVersion, epoch uint64) (mayHaveCommitted bool, err error)
	// ResolveCompactionTargetCreate returns the record if the pending Create
	// committed, or fences its transaction and returns nil.
	ResolveCompactionTargetCreate(ctx context.Context, candidate *datapb.CompactionTarget, collection CompactionTargetCollectionVersion, epoch uint64) (*datapb.CompactionTarget, error)
	UpdateStandingCompactionTarget(ctx context.Context, previous, next *datapb.CompactionTarget, epoch uint64) error
	StopCompactionTarget(ctx context.Context, record *datapb.CompactionTarget, epoch uint64) (current *datapb.CompactionTarget, changed bool, err error)
	DropCompactionTarget(ctx context.Context, record *datapb.CompactionTarget, epoch uint64) error
	// DropCompactionTargetCreateFence runs after the durable collection tombstone.
	DropCompactionTargetCreateFence(ctx context.Context, collectionID int64, epoch uint64) error

	ListAnalyzeTasks(ctx context.Context) ([]*indexpb.AnalyzeTask, error)
	SaveAnalyzeTask(ctx context.Context, task *indexpb.AnalyzeTask) error

	ListPartitionStatsInfos(ctx context.Context) ([]*datapb.PartitionStatsInfo, error)

	GetCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) (int64, error)
	DropCurrentPartitionStatsVersion(ctx context.Context, collID, partID int64, vChannel string) error

	ListStatsTasks(ctx context.Context) ([]*indexpb.StatsTask, error)
	SaveStatsTask(ctx context.Context, task *indexpb.StatsTask) error
	DropStatsTask(ctx context.Context, taskID typeutil.UniqueID) error

	// External Collection Refresh - Separated Job/Task storage
	ListExternalCollectionRefreshJobs(ctx context.Context) ([]*datapb.ExternalCollectionRefreshJob, error)
	SaveExternalCollectionRefreshJob(ctx context.Context, job *datapb.ExternalCollectionRefreshJob) error
	ListExternalCollectionRefreshTasks(ctx context.Context) ([]*datapb.ExternalCollectionRefreshTask, error)
	SaveExternalCollectionRefreshTask(ctx context.Context, task *datapb.ExternalCollectionRefreshTask) error

	// snapshot related
	SaveSnapshot(ctx context.Context, snapshot *datapb.SnapshotInfo) error
	DropSnapshot(ctx context.Context, collectionID int64, snapshotID int64) error
	ListSnapshots(ctx context.Context) ([]*datapb.SnapshotInfo, error)
	SaveExportSnapshotJob(ctx context.Context, job *datapb.ExportSnapshotJob) error
	ListExportSnapshotJobs(ctx context.Context) ([]*datapb.ExportSnapshotJob, error)
	DropExportSnapshotJob(ctx context.Context, jobID int64) error

	// SegmentChangeGroup persistence. Per-record writes go through the
	// composite Update (metastore.SaveSegmentChangeGroup / DeleteSegmentChangeGroup)
	// so they can be composed atomically with segment and DataView actions;
	// List/Drop provide recovery scanning and collection-drop cleanup.
	ListSegmentChangeGroups(ctx context.Context) ([]*model.SegmentChangeGroup, error)
	DropSegmentChangeGroups(ctx context.Context, collectionID int64) error

	// Import V3 control-plane records.
	SaveReshardTask(ctx context.Context, task *datapb.ReshardTask) error
	ListReshardTasks(ctx context.Context) ([]*datapb.ReshardTask, error)
	DropReshardTask(ctx context.Context, taskID int64) error
	SaveImportTaskV3(ctx context.Context, task *datapb.ImportTaskV3) error
	ListImportTasksV3(ctx context.Context) ([]*datapb.ImportTaskV3, error)
	DropImportTaskV3(ctx context.Context, taskID int64) error
	SavePreImportTaskV3(ctx context.Context, task *datapb.PreImportTaskV3) error
	ListPreImportTasksV3(ctx context.Context) ([]*datapb.PreImportTaskV3, error)
	DropPreImportTaskV3(ctx context.Context, taskID int64) error
}
