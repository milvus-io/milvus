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

package bulkimport

import (
	"context"
	"fmt"
	"math"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/importid"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func WrapTaskLog(task ImportTask, fields ...mlog.Field) []mlog.Field {
	res := []mlog.Field{
		mlog.FieldTaskID(task.GetTaskID()),
		mlog.FieldJobID(task.GetJobID()),
		mlog.FieldCollectionID(task.GetCollectionID()),
		mlog.String("type", task.GetType().String()),
		mlog.String("state", task.GetTaskState().String()),
		mlog.FieldNodeID(task.GetNodeID()),
	}
	res = append(res, fields...)
	return res
}

// newTaskRecorder starts a task's latency recorder at its persisted
// created_time, so a recorder rebuilt during recovery resumes the stage
// latency instead of restarting at zero. An empty or unparseable value (a
// record written before the field existed) falls back to now.
func newTaskRecorder(header, createdTime string) *timerecord.TimeRecorder {
	if ts, err := time.Parse(time.RFC3339, createdTime); err == nil {
		return timerecord.NewTimeRecorderWithStart(header, ts)
	}
	return timerecord.NewTimeRecorder(header)
}

// Bound concurrent probes across V2 and V3 jobs, including prefix expansion.
var preImportSizeSlots = make(chan struct{}, 8)

// preImportFileSizes obtains physical sizes once, before tasks are published.
// An unavailable size is left unset so admission uses the segment target.
func preImportFileSizes(ctx context.Context, mt *meta.Meta, job ImportJob, files []*internalpb.ImportFile) map[int64]int64 {
	if mt == nil || len(files) == 0 || ctx.Err() != nil {
		return nil
	}
	cm, err := importutilv2.NewSourceChunkManager(ctx, job.GetOptions(), mt.ChunkManager)
	if err != nil {
		mlog.Warn(ctx, "preimport source sizing unavailable", mlog.FieldJobID(job.GetJobID()), mlog.Err(err))
		return nil
	}
	if cm == nil {
		return nil
	}
	// Each lookup owns one result. Wait for canceled lookups to release the
	// shared client before the caller advances the job.
	results := make([]int64, len(files))
	var pending sync.WaitGroup
	options := job.GetOptions()
schedule:
	for i, file := range files {
		select {
		case <-ctx.Done():
			break schedule
		case preImportSizeSlots <- struct{}{}:
		}
		pending.Go(func() {
			defer func() { <-preImportSizeSlots }()
			if ctx.Err() != nil {
				return
			}
			size, err := importutilv2.GetImportFileSize(ctx, cm, file, options)
			if err != nil {
				mlog.Warn(ctx, "preimport file sizing unavailable", mlog.FieldJobID(job.GetJobID()), mlog.Int64("fileID", file.GetId()), mlog.Err(err))
				return
			}
			results[i] = size
		})
	}
	pending.Wait()
	sizes := make(map[int64]int64, len(files))
	for i, file := range files {
		if size := results[i]; size > 0 {
			sizes[file.GetId()] = size
		}
	}
	return sizes
}

// restoreImportTaskSizes runs once on private catalog records. Size lookups
// must stay out of GetTaskResource, which runs on the scheduling path.
func restoreImportTaskSizes(ctx context.Context, mt *meta.Meta, job ImportJob, tasks []ImportTask) {
	var sourceSizes map[int64]int64
	var jobFiles map[int64]*internalpb.ImportFile
	var missing []*internalpb.ImportFile
	destinations := make(map[int64]*int64)
	collect := func(file *internalpb.ImportFile, size *int64) {
		if file != nil && *size == 0 {
			missing = append(missing, file)
			destinations[file.GetId()] = size
		}
	}
	for _, task := range tasks {
		if task.GetState() == datapb.ImportTaskStateV2_Completed || task.GetState() == datapb.ImportTaskStateV2_Failed {
			continue
		}
		switch t := task.(type) {
		case *reshardTask:
			record := t.task.Load()
			if record.GetInputBytes() > 0 {
				continue
			}
			if sourceSizes == nil {
				completed := filterTasks(tasks, WithType(PreImportTaskV3Type), WithStates(datapb.ImportTaskStateV2_Completed))
				sourceSizes = preImportV3Sizes(completed)
			}
			record.InputBytes = sumKnownBytes(record.GetFileIds(), func(id int64) int64 { return sourceSizes[id] })
		case *PreImportTask:
			for _, stat := range t.GetFileStats() {
				if stat != nil {
					collect(stat.GetImportFile(), &stat.FileSize)
				}
			}
		case *preImportV3Task:
			if jobFiles == nil {
				jobFiles = lo.KeyBy(job.GetFiles(), (*internalpb.ImportFile).GetId)
			}
			files := preImportV3FilesByID(t, jobFiles)
			if metadataOnly, _ := importutilv2.PreImportV3Metadata(files, job.GetOptions()); metadataOnly {
				continue
			}
			for _, stat := range t.GetV3FileStats() {
				if stat != nil {
					collect(jobFiles[stat.GetFileId()], &stat.FileSize)
				}
			}
		}
	}
	for id, size := range preImportFileSizes(ctx, mt, job, missing) {
		*destinations[id] = size
	}
}

func NewPreImportTasks(fileGroups [][]*internalpb.ImportFile,
	job ImportJob, alloc allocator.Allocator, importMeta ImportMeta, segmentTargetBytes int64, fileSizes map[int64]int64,
) ([]ImportTask, error) {
	fileGroups = splitImportFileGroupsByPartition(fileGroups, func(file *internalpb.ImportFile) int64 {
		return file.GetSnapshotSource().GetTargetPartitionId()
	})
	idStart, _, err := alloc.AllocN(int64(len(fileGroups)))
	if err != nil {
		return nil, err
	}
	tasks := make([]ImportTask, 0, len(fileGroups))
	for i, files := range fileGroups {
		fileStats := lo.Map(files, func(f *internalpb.ImportFile, _ int) *datapb.ImportFileStats {
			return &datapb.ImportFileStats{
				ImportFile: f,
				FileSize:   fileSizes[f.GetId()],
			}
		})
		taskProto := &datapb.PreImportTask{
			SegmentTargetBytes: segmentTargetBytes,
			JobID:              job.GetJobID(),
			TaskID:             idStart + int64(i),
			CollectionID:       job.GetCollectionID(),
			NodeID:             meta.NullNodeID,
			State:              datapb.ImportTaskStateV2_Pending,
			FileStats:          fileStats,
			CreatedTime:        time.Now().Format(time.RFC3339),
		}
		task := &PreImportTask{
			ImportMeta: importMeta,
			Tr:         newTaskRecorder("preimport task", taskProto.GetCreatedTime()),
			times:      taskcommon.NewTimes(),
		}
		task.Task.Store(taskProto)
		tasks = append(tasks, task)
	}
	return tasks, nil
}

func NewImportTasks(fileGroups [][]*datapb.ImportFileStats,
	job ImportJob, alloc allocator.Allocator, mt *meta.Meta, importMeta ImportMeta, segmentMaxSize int,
) ([]ImportTask, error) {
	fileGroups = splitImportFileGroupsByPartition(fileGroups, func(file *datapb.ImportFileStats) int64 {
		return file.GetImportFile().GetSnapshotSource().GetTargetPartitionId()
	})
	idBegin, _, err := alloc.AllocN(int64(len(fileGroups)))
	if err != nil {
		return nil, err
	}
	tasks := make([]ImportTask, 0, len(fileGroups))
	for i, group := range fileGroups {
		taskProto := &datapb.ImportTaskV2{
			SegmentTargetBytes: int64(segmentMaxSize),
			JobID:              job.GetJobID(),
			TaskID:             idBegin + int64(i),
			CollectionID:       job.GetCollectionID(),
			NodeID:             meta.NullNodeID,
			State:              datapb.ImportTaskStateV2_Pending,
			FileStats:          group,
			CreatedTime:        time.Now().Format(time.RFC3339),
		}
		task := &Task{
			alloc:      alloc,
			meta:       mt,
			ImportMeta: importMeta,
			Tr:         newTaskRecorder("import task", taskProto.GetCreatedTime()),
			times:      taskcommon.NewTimes(),
		}
		task.Task.Store(taskProto)
		segments, err := AssignSegments(job, task, alloc, mt, int64(segmentMaxSize))
		if err != nil {
			return nil, err
		}
		taskProto.SegmentIDs = segments
		if meta.EnableSortCompaction() {
			sortedSegIDBegin, _, err := alloc.AllocN(int64(len(segments)))
			if err != nil {
				return nil, err
			}
			taskProto.SortedSegmentIDs = lo.RangeFrom(sortedSegIDBegin, len(segments))
			mlog.Info(context.TODO(), "preallocate sorted segment ids", WrapTaskLog(task, mlog.Int64s("segmentIDs", taskProto.SortedSegmentIDs))...)
		}
		tasks = append(tasks, task)
	}
	return tasks, nil
}

// Split within the existing size/count limits, without merging groups. A zero
// destination is the unchanged ordinary/partition-key routing contract. Mapped
// files retain their destination through WAL, catalog reload, and both phases.
func splitImportFileGroupsByPartition[T any](groups [][]T, destination func(T) int64) [][]T {
	result := make([][]T, 0, len(groups))
	for _, group := range groups {
		if len(group) == 0 {
			result = append(result, group)
			continue
		}
		byPartition := make(map[int64]int)
		for _, file := range group {
			id := destination(file)
			idx, ok := byPartition[id]
			if !ok {
				idx = len(result)
				byPartition[id] = idx
				result = append(result, nil)
			}
			result[idx] = append(result[idx], file)
		}
	}
	return result
}

func importTaskPartitionIDs(task ImportTask, job ImportJob) []int64 {
	files := task.GetFileStats()
	if len(files) != 0 {
		if id := files[0].GetImportFile().GetSnapshotSource().GetTargetPartitionId(); id != 0 {
			return []int64{id}
		}
	}
	return job.GetPartitionIDs()
}

// GetSegmentMaxSize resolves the collection target on DataCoord. Before a
// scan there is no measured row width to apply the row cap.
func GetSegmentMaxSize(job ImportJob, indexMeta *index.IndexMeta) int64 {
	if importutilv2.IsL0Import(job.GetOptions()) {
		return paramtable.Get().DataNodeCfg.FlushDeleteBufferBytes.GetAsInt64()
	}

	if indexMeta == nil {
		return taskresource.SegmentMaxSizeBytes()
	}
	return policy.GetExpectedSegmentSize(indexMeta, job.GetCollectionID(), job.GetSchema())
}

// CapSegmentMaxSizeByRows lowers the byte target of an import job by the row
// cap (see policy.GetSegmentMaxRows) so that a segment of that size holds
// about the row cap: min(segmentMaxSize, maxRows x row size), where the row
// size is measured from the job's own data, totalBytes / totalRows. Rows wider
// than segmentMaxSize / maxRows keep the byte target.
//
// An import job sizes its segments once from this static target, so a per-job
// measurement cannot make it disagree with itself. Row sizes that differ
// between partitions make the row count per segment approximate; compaction
// counts the rows of every segment afterwards, and a segment holding the cap
// is full to it whatever its byte size.
func CapSegmentMaxSizeByRows(job ImportJob, segmentMaxSize int64, totalBytes int64, totalRows int64) int64 {
	if importutilv2.IsL0Import(job.GetOptions()) {
		return segmentMaxSize
	}
	maxRows := policy.GetSegmentMaxRows()
	if maxRows <= 0 || totalBytes <= 0 || totalRows <= 0 {
		return segmentMaxSize
	}
	// The product is compared as a float64 and converted only when it is below
	// segmentMaxSize: a float64 outside the int64 range does not convert to a
	// defined value, and a huge maxRows would otherwise turn the target into 1.
	capped := float64(maxRows) * (float64(totalBytes) / float64(totalRows))
	if capped >= float64(segmentMaxSize) {
		return max(segmentMaxSize, 1)
	}
	return max(int64(capped), 1)
}

func importStorageVersion(isL0Import bool) int64 {
	if isL0Import {
		return storage.StorageV2
	}
	if paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool() {
		return storage.StorageV3
	}
	return storage.StorageV2
}

func importUseLoonFFI(isL0Import bool) bool {
	return !isL0Import && paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool()
}

func AssignSegments(job ImportJob, task ImportTask, alloc allocator.Allocator, mt *meta.Meta, segmentMaxSize int64) ([]int64, error) {
	pkField, err := typeutil.GetPrimaryFieldSchema(job.GetSchema())
	if err != nil {
		return nil, err
	}

	// merge hashed sizes and rows
	hashedDataSize := make(map[string]map[int64]int64) // vchannel->(partitionID->size)
	hashedRows := make(map[string]map[int64]int64)     // vchannel->(partitionID->rows)
	for _, fileStats := range task.GetFileStats() {
		for vchannel, partStats := range fileStats.GetHashedStats() {
			if hashedDataSize[vchannel] == nil {
				hashedDataSize[vchannel] = make(map[int64]int64)
				hashedRows[vchannel] = make(map[int64]int64)
			}
			for partitionID, size := range partStats.GetPartitionDataSize() {
				hashedDataSize[vchannel][partitionID] += size
			}
			for partitionID, rows := range partStats.GetPartitionRows() {
				hashedRows[vchannel][partitionID] += rows
			}
		}
	}

	isL0Import := importutilv2.IsL0Import(job.GetOptions())
	segmentLevel := datapb.SegmentLevel_L1
	if isL0Import {
		segmentLevel = datapb.SegmentLevel_L0
	}

	storageVersion := importStorageVersion(isL0Import)

	// The row cap does not apply to L0 segments.
	maxRows := int64(0)
	if !isL0Import {
		maxRows = policy.GetSegmentMaxRows()
	}

	// alloc new segments
	segments := make([]int64, 0)
	addSegment := func(vchannel string, partitionID int64, size int64) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		count := importSegmentCount(size, hashedRows[vchannel][partitionID], segmentMaxSize, maxRows)
		for ; count > 0; count-- {
			segmentInfo, err := AllocImportSegment(ctx, alloc, mt,
				task.GetJobID(), task.GetTaskID(), task.GetCollectionID(),
				partitionID, vchannel, job.GetDataTs(), segmentLevel, storageVersion, job.GetSchema().GetVersion())
			if err != nil {
				return err
			}
			segments = append(segments, segmentInfo.GetID())
		}
		return nil
	}

	for vchannel, partitionSizes := range hashedDataSize {
		for partitionID, size := range partitionSizes {
			if pkField.GetAutoID() && size == 0 {
				// When autoID is enabled, the preimport task estimates row distribution by
				// evenly dividing the total row count (numRows) across all vchannels:
				// `estimatedCount = numRows / vchannelNum`.
				//
				// However, the actual import task hashes real auto-generated IDs to determine
				// the target vchannel. This mismatch can lead to inaccurate row distribution estimation
				// in such corner cases:
				//
				// - Importing 1 row into 2 vchannels:
				//     • Preimport: 1 / 2 = 0 → both v0 and v1 are estimated to have 0 rows
				//     • Import: real autoID (e.g., 457975852966809057) hashes to v1
				//       → actual result: v0 = 0, v1 = 1
				//
				// To avoid such inconsistencies, we ensure that at least one segment is
				// allocated for each vchannel when autoID is enabled.
				size = 1
			}
			err := addSegment(vchannel, partitionID, size)
			if err != nil {
				return nil, err
			}
		}
	}
	return segments, nil
}

// importSegmentCount returns how many segments an import task preallocates for
// the data it writes to one partition of one vchannel: enough to hold size
// bytes at segmentMaxSize bytes each, and enough to hold rows rows at maxRows
// rows each when a row cap applies (maxRows > 0).
//
// The two counts are taken separately because segmentMaxSize and size are
// different measurements. CapSegmentMaxSizeByRows derives segmentMaxSize from
// the memory size of the decoded columns, which includes the validity bitmap
// and the offset mapping of nullable columns, while size sums the row sizes,
// which do not. The same rows therefore count for fewer bytes in size, and the
// byte count alone can preallocate too few segments to keep each of them
// within the row cap. The DataNode spreads the rows evenly over the
// preallocated segments, so their number decides how many rows each one gets.
func importSegmentCount(size, rows, segmentMaxSize, maxRows int64) int64 {
	count := int64(0)
	if size > 0 {
		count = (size-1)/max(segmentMaxSize, 1) + 1
	}
	if maxRows > 0 && rows > 0 {
		count = max(count, (rows-1)/maxRows+1)
	}
	return count
}

func AllocImportSegment(ctx context.Context,
	alloc allocator.Allocator,
	mt *meta.Meta,
	jobID int64, taskID int64,
	collectionID UniqueID, partitionID UniqueID,
	channelName string,
	dataTimestamp uint64,
	level datapb.SegmentLevel,
	storageVersion int64,
	schemaVersion int32,
) (*meta.SegmentInfo, error) {
	id, err := alloc.AllocID(ctx)
	if err != nil {
		mlog.Error(ctx, "failed to alloc id for import segment", mlog.Err(err))
		return nil, err
	}
	if dataTimestamp == 0 {
		_, err = alloc.AllocTimestamp(ctx)
		if err != nil {
			return nil, err
		}
	}
	return addImportSegment(ctx, mt, id, jobID, taskID, collectionID, partitionID, channelName, level, storageVersion, schemaVersion)
}

func addImportSegment(
	ctx context.Context,
	mt *meta.Meta,
	id, jobID, taskID, collectionID, partitionID int64,
	channelName string,
	level datapb.SegmentLevel,
	storageVersion int64,
	schemaVersion int32,
) (*meta.SegmentInfo, error) {
	segmentInfo := &datapb.SegmentInfo{
		ID:             id,
		CollectionID:   collectionID,
		PartitionID:    partitionID,
		InsertChannel:  channelName,
		NumOfRows:      0,
		State:          commonpb.SegmentState_Importing,
		MaxRowNum:      0,
		Level:          level,
		LastExpireTime: math.MaxUint64,
		StorageVersion: storageVersion,
		SchemaVersion:  schemaVersion,
	}
	segmentInfo.IsImporting = true
	segment := meta.NewSegmentInfo(segmentInfo)
	// A preallocated import segment has not written any binlog yet, so it must
	// not carry a zero-value Statistics object; NewSegmentInfo fills one in
	// when the caller leaves Stats nil. Reset it so import v3 result
	// validation can tell a clean preallocated segment apart from one that
	// already received output.
	segmentInfo.Stats = nil
	if err := mt.AddSegment(ctx, segment); err != nil {
		mlog.Error(ctx, "failed to add import segment", mlog.Err(err))
		return nil, err
	}
	mlog.Info(ctx, "add import segment done",
		mlog.FieldJobID(jobID),
		mlog.FieldTaskID(taskID),
		mlog.FieldCollectionID(segmentInfo.CollectionID),
		mlog.FieldSegmentID(segmentInfo.ID),
		mlog.String("channel", segmentInfo.InsertChannel),
		mlog.String("level", level.String()))

	return segment, nil
}

func AssemblePreImportRequest(task ImportTask, job ImportJob) (*datapb.PreImportRequest, error) {
	importFiles := lo.Map(task.GetFileStats(),
		func(fileStats *datapb.ImportFileStats, _ int) *internalpb.ImportFile {
			return fileStats.GetImportFile()
		})
	return assemblePreImportRequest(task, job, importFiles)
}

// AssemblePreImportV3Request builds the count-only preimport request for an
// Import V3 task. The V3 record carries only ImportV3FileStats (file IDs, no
// ImportFile), so its files are resolved against the frozen job; using the
// shared AssemblePreImportRequest would send an empty import_files list.
// Snapshot-sourced imports never reach V3, so the shared snapshot L0 lookup
// below resolves to nil for these files.
func AssemblePreImportV3Request(task *preImportV3Task, job ImportJob) (*datapb.PreImportRequest, error) {
	return assemblePreImportRequest(task, job, preImportV3Files(task, job))
}

func preImportV3Files(task *preImportV3Task, job ImportJob) []*internalpb.ImportFile {
	return preImportV3FilesByID(task, lo.KeyBy(job.GetFiles(), (*internalpb.ImportFile).GetId))
}

func preImportV3FilesByID(task *preImportV3Task, jobFiles map[int64]*internalpb.ImportFile) []*internalpb.ImportFile {
	return lo.FilterMap(task.GetV3FileStats(),
		func(stat *datapb.ImportV3FileStats, _ int) (*internalpb.ImportFile, bool) {
			file, ok := jobFiles[stat.GetFileId()]
			return file, ok
		})
}

func assemblePreImportRequest(task ImportTask, job ImportJob, importFiles []*internalpb.ImportFile) (*datapb.PreImportRequest, error) {
	l0Source, err := importutilv2.SnapshotTaskL0Source(importFiles, job.GetSnapshotL0Sources())
	if err != nil {
		return nil, err
	}
	req := &datapb.PreImportRequest{
		JobID:            task.GetJobID(),
		TaskID:           task.GetTaskID(),
		CollectionID:     task.GetCollectionID(),
		PartitionIDs:     importTaskPartitionIDs(task, job),
		Vchannels:        job.GetVchannels(),
		Schema:           job.GetSchema(),
		ImportFiles:      importFiles,
		Options:          job.GetOptions(),
		TaskSlot:         task.GetTaskSlot(),
		StorageConfig:    meta.CreateStorageConfig(),
		SnapshotL0Source: l0Source,
	}
	if err := meta.WrapPluginContext(task.GetCollectionID(), job.GetSchema().GetProperties(), req); err != nil {
		return nil, err
	}
	return req, nil
}

func AssembleImportRequest(task ImportTask, job ImportJob, mt *meta.Meta, alloc allocator.Allocator) (*datapb.ImportRequest, error) {
	importFiles := lo.Map(task.GetFileStats(), func(stat *datapb.ImportFileStats, _ int) *internalpb.ImportFile {
		return stat.GetImportFile()
	})
	l0Source, err := importutilv2.SnapshotTaskL0Source(importFiles, job.GetSnapshotL0Sources())
	if err != nil {
		return nil, err
	}
	isL0Import := importutilv2.IsL0Import(job.GetOptions())
	storageVersion := importStorageVersion(isL0Import)
	useLoonFFI := importUseLoonFFI(isL0Import)

	// Resolve source and target encryption contexts before allocating timestamps
	// or ID ranges so dispatch retries do not consume allocator resources.
	req := &datapb.ImportRequest{
		ClusterID:        Params.CommonCfg.ClusterPrefix.GetValue(),
		JobID:            task.GetJobID(),
		TaskID:           task.GetTaskID(),
		CollectionID:     task.GetCollectionID(),
		PartitionIDs:     importTaskPartitionIDs(task, job),
		Vchannels:        job.GetVchannels(),
		Schema:           job.GetSchema(),
		Files:            importFiles,
		Options:          job.GetOptions(),
		StorageConfig:    meta.CreateStorageConfig(),
		StorageVersion:   storageVersion,
		UseLoonFfi:       useLoonFFI,
		SnapshotL0Source: l0Source,
	}
	if err := meta.WrapPluginContext(task.GetCollectionID(), job.GetSchema().GetProperties(), req); err != nil {
		return nil, err
	}

	requestSegments := make([]*datapb.ImportRequestSegment, 0)
	for _, segmentID := range task.(*Task).GetSegmentIDs() {
		segment := mt.GetSegment(context.TODO(), segmentID)
		if segment == nil {
			return nil, merr.WrapErrSegmentNotFound(segmentID, "assemble import request failed")
		}
		requestSegments = append(requestSegments, &datapb.ImportRequestSegment{
			SegmentID:   segment.GetID(),
			PartitionID: segment.GetPartitionID(),
			Vchannel:    segment.GetInsertChannel(),
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ts := job.GetDataTs()
	if ts == 0 {
		ts, err = alloc.AllocTimestamp(ctx)
		if err != nil {
			if !merr.IsMilvusError(err) && !merr.IsCanceledOrTimeout(err) {
				return nil, merr.WrapErrServiceUnavailableErr(err, "allocate import timestamp")
			}
			return nil, merr.Wrap(err, "allocate import timestamp")
		}
	}

	totalRows := lo.SumBy(task.GetFileStats(), func(stat *datapb.ImportFileStats) int64 {
		return stat.GetTotalRows()
	})

	// Reserve the task-level log id range. AutoID jobs whose files carry per-file row id
	// ranges consume it only for binlog logIDs; backup/L0 and legacy no-range jobs may also
	// consume it per row for PK/RowID. ReserveLogIDs also checks every file's ID range
	// against the exact preimport count and fails terminally with ErrIDRangeTooSmall when
	// a range cannot hold its rows.
	idRange, err := importid.ReserveLogIDs(job.GetSchema(), task.GetFileStats(),
		alloc.AllocN, Params.CommonCfg.ClusterID.GetAsUint64())
	if err != nil {
		if !merr.IsMilvusError(err) && !merr.IsCanceledOrTimeout(err) {
			return nil, merr.WrapErrServiceUnavailableErr(err, "reserve import log IDs")
		}
		return nil, merr.Wrap(err, "reserve import log IDs")
	}

	mlog.Info(context.TODO(), "pre-allocate ids and ts for import task", WrapTaskLog(task,
		mlog.Int64("totalRows", totalRows),
		mlog.Int64("idBegin", idRange.GetBegin()),
		mlog.Int64("idEnd", idRange.GetEnd()),
		mlog.Uint64("ts", ts))...,
	)

	req.Ts = ts
	req.IDRange = idRange
	req.RequestSegments = requestSegments
	req.TaskSlot = task.GetTaskSlot()
	return req, nil
}

func RegroupImportFiles(job ImportJob, files []*datapb.ImportFileStats, segmentMaxSize int) [][]*datapb.ImportFileStats {
	var groups [][]*datapb.ImportFileStats
	for _, scope := range groupSnapshotImportFiles(files, func(stat *datapb.ImportFileStats) *internalpb.ImportFile { return stat.GetImportFile() }) {
		groups = append(groups, regroupImportFilesBySize(job, scope, segmentMaxSize)...)
	}
	return groups
}

// Group by the immutable source scope before applying phase-specific limits.
// Descriptors without shared L0 and ordinary files retain their existing grouping.
func groupSnapshotImportFiles[T any](files []T, getFile func(T) *internalpb.ImportFile) [][]T {
	type scope struct {
		channel     string
		partitionID int64
	}
	indices := make(map[scope]int)
	var groups [][]T
	for _, file := range files {
		key := scope{}
		if source := getFile(file).GetSnapshotSource(); importutilv2.SnapshotSourceUsesSharedL0(source) {
			key = scope{source.GetSourceChannel(), source.GetSourcePartitionId()}
		}
		idx, ok := indices[key]
		if !ok {
			idx = len(groups)
			indices[key] = idx
			groups = append(groups, nil)
		}
		groups[idx] = append(groups[idx], file)
	}
	return groups
}

func groupPreImportFiles(files []*internalpb.ImportFile, count int) [][]*internalpb.ImportFile {
	var groups [][]*internalpb.ImportFile
	for _, scope := range groupSnapshotImportFiles(files, func(file *internalpb.ImportFile) *internalpb.ImportFile { return file }) {
		groups = append(groups, lo.Chunk(scope, count)...)
	}
	return groups
}

func regroupImportFilesBySize(job ImportJob, files []*datapb.ImportFileStats, segmentMaxSize int) [][]*datapb.ImportFileStats {
	threshold := paramtable.Get().DataCoordCfg.MaxSizeInMBPerImportTask.GetAsInt() * 1024 * 1024
	partitionNum := len(job.GetPartitionIDs())
	if files[0].GetImportFile().GetSnapshotSource().GetTargetPartitionId() != 0 {
		partitionNum = 1
	}
	maxSizePerFileGroup := segmentMaxSize * partitionNum * len(job.GetVchannels())
	if maxSizePerFileGroup > threshold {
		maxSizePerFileGroup = threshold
	}

	fileGroups := make([][]*datapb.ImportFileStats, 0)
	currentGroup := make([]*datapb.ImportFileStats, 0)
	currentSum := 0
	sort.Slice(files, func(i, j int) bool {
		return files[i].GetTotalMemorySize() < files[j].GetTotalMemorySize()
	})
	for _, file := range files {
		size := int(file.GetTotalMemorySize())
		if size > maxSizePerFileGroup {
			fileGroups = append(fileGroups, []*datapb.ImportFileStats{file})
		} else if currentSum+size <= maxSizePerFileGroup {
			currentGroup = append(currentGroup, file)
			currentSum += size
		} else {
			fileGroups = append(fileGroups, currentGroup)
			currentGroup = []*datapb.ImportFileStats{file}
			currentSum = size
		}
	}
	if len(currentGroup) > 0 {
		fileGroups = append(fileGroups, currentGroup)
	}
	return fileGroups
}

func CheckDiskQuota(ctx context.Context, job ImportJob, mt *meta.Meta, importMeta ImportMeta) (int64, error) {
	if !Params.QuotaConfig.DiskProtectionEnabled.GetAsBool() {
		return 0, nil
	}
	if importutilv2.SkipDiskQuotaCheck(job.GetOptions()) {
		mlog.Info(ctx, "skip disk quota check for import", mlog.FieldJobID(job.GetJobID()))
		return 0, nil
	}

	tasks := importMeta.GetTaskByJob(ctx, job.GetJobID(), WithType(PreImportTaskType))
	var requestSize int64
	for _, task := range tasks {
		for _, file := range task.GetFileStats() {
			requestSize += file.GetTotalMemorySize()
		}
	}
	return checkImportDiskQuota(ctx, job, mt, importMeta, requestSize)
}

// CheckImportV3DiskQuota is the V3 counterpart of CheckDiskQuota. V3 has no
// PreImportTask file stats, so the planner passes the actual Reshard fragment
// bytes. The hierarchical merge writes its intermediates to the DataNode's
// local disk, so the object store only ever holds one copy of the normalized
// data: the reshard fragments, which the final segments supersede and the job
// GC then removes. The request therefore reserves the normalized data volume
// itself -- the same decoded-volume metric CheckDiskQuota reserves -- which is
// a conservative upper bound on the compressed physical bytes.
func CheckImportV3DiskQuota(ctx context.Context, job ImportJob, mt *meta.Meta, importMeta ImportMeta, fragmentBytes int64) (int64, error) {
	if !Params.QuotaConfig.DiskProtectionEnabled.GetAsBool() {
		return 0, nil
	}
	if importutilv2.SkipDiskQuotaCheck(job.GetOptions()) {
		mlog.Info(ctx, "skip disk quota check for import", mlog.FieldJobID(job.GetJobID()))
		return 0, nil
	}
	return checkImportDiskQuota(ctx, job, mt, importMeta, fragmentBytes)
}

func checkImportDiskQuota(ctx context.Context, job ImportJob, mt *meta.Meta, importMeta ImportMeta, requestSize int64) (int64, error) {
	totalDiskQuota := Params.QuotaConfig.DiskQuota.GetAsFloat()
	collectionDiskQuota := Params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat()
	needTotal := totalDiskQuota < math.MaxFloat64
	needCollection := collectionDiskQuota < math.MaxFloat64
	if !needTotal && !needCollection {
		return requestSize, nil
	}

	colID := job.GetCollectionID()
	var (
		requestedTotal      int64
		requestedCollection int64
	)
	for _, j := range importMeta.GetJobBy(ctx, WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)) {
		requested := j.GetRequestedDiskSize()
		requestedTotal += requested
		if j.GetCollectionID() == colID {
			requestedCollection += requested
		}
	}

	var usage meta.DiskQuotaUsage
	if needTotal {
		usage = mt.GetDiskQuotaUsage(colID)
	} else {
		usage.CollectionBytes = mt.GetCollectionDiskQuotaUsage(colID)
	}

	if needTotal && float64(usage.TotalBytes+requestedTotal+requestSize) > totalDiskQuota {
		mlog.Warn(ctx, "global disk quota exceeded", mlog.FieldJobID(job.GetJobID()),
			mlog.Bool("enabled", Params.QuotaConfig.DiskProtectionEnabled.GetAsBool()),
			mlog.Int64("totalUsage", usage.TotalBytes),
			mlog.Int64("requestedTotal", requestedTotal),
			mlog.Int64("requestSize", requestSize),
			mlog.Float64("totalDiskQuota", totalDiskQuota))
		return 0, merr.WrapErrServiceQuotaExceeded("disk quota exceeded, please allocate more resources")
	}
	if needCollection && float64(usage.CollectionBytes+requestedCollection+requestSize) > collectionDiskQuota {
		mlog.Warn(ctx, "collection disk quota exceeded", mlog.FieldJobID(job.GetJobID()),
			mlog.Bool("enabled", Params.QuotaConfig.DiskProtectionEnabled.GetAsBool()),
			mlog.Int64("collectionsUsage", usage.CollectionBytes),
			mlog.Int64("requestedCollection", requestedCollection),
			mlog.Int64("requestSize", requestSize),
			mlog.Float64("collectionDiskQuota", collectionDiskQuota))
		return 0, merr.WrapErrServiceQuotaExceeded("disk quota exceeded, please allocate more resources")
	}
	return requestSize, nil
}

func getPendingProgress(ctx context.Context, job ImportJob, importMeta ImportMeta) float32 {
	jobID := job.GetJobID()
	var preImportingFiles int
	if isV3Job(job) {
		// V3 creates count-only PreImportTaskV3 tasks while the job is still
		// Pending; each carries one ImportV3FileStats per covered file.
		tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(PreImportTaskV3Type))
		preImportingFiles = lo.SumBy(tasks, func(task ImportTask) int {
			return len(task.(*preImportV3Task).GetV3FileStats())
		})
	} else {
		tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(PreImportTaskType))
		preImportingFiles = lo.SumBy(tasks, func(task ImportTask) int {
			return len(task.GetFileStats())
		})
	}
	totalFiles := len(job.GetFiles())
	if totalFiles == 0 {
		return 1
	}
	return float32(preImportingFiles) / float32(totalFiles)
}

func getPreImportingProgress(ctx context.Context, job ImportJob, importMeta ImportMeta) float32 {
	taskType := PreImportTaskType
	if isV3Job(job) {
		taskType = PreImportTaskV3Type
	}
	tasks := importMeta.GetTaskByJob(ctx, job.GetJobID(), WithType(taskType))
	completedTasks := lo.Filter(tasks, func(task ImportTask, _ int) bool {
		return task.GetState() == datapb.ImportTaskStateV2_Completed
	})
	if len(tasks) == 0 {
		return 1
	}
	return float32(len(completedTasks)) / float32(len(tasks))
}

func getReshardProgress(ctx context.Context, jobID int64, importMeta ImportMeta) float32 {
	tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(ReshardTaskType))
	completedTasks := lo.Filter(tasks, func(task ImportTask, _ int) bool {
		return task.GetState() == datapb.ImportTaskStateV2_Completed
	})
	if len(tasks) == 0 {
		return 1
	}
	return float32(len(completedTasks)) / float32(len(tasks))
}

func getImportRowsInfo(ctx context.Context, job ImportJob, importMeta ImportMeta, mt *meta.Meta) (importedRows, totalRows int64) {
	jobID := job.GetJobID()
	if isV3Job(job) {
		tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskV3Type))
		segmentIDs := make([]int64, 0)
		for _, generic := range tasks {
			task := generic.(*importTaskV3)
			persisted := task.task.Load()
			if segmentID := persisted.GetSegmentId(); segmentID != 0 {
				segmentIDs = append(segmentIDs, segmentID)
			}
			totalRows += persisted.GetRows()
		}
		importedRows = mt.GetSegmentsTotalNumRows(segmentIDs)
		return importedRows, totalRows
	}
	tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskType))
	segmentIDs := make([]int64, 0)
	for _, task := range tasks {
		totalRows += lo.SumBy(task.GetFileStats(), func(file *datapb.ImportFileStats) int64 {
			return file.GetTotalRows()
		})
		segmentIDs = append(segmentIDs, task.(*Task).GetSegmentIDs()...)
	}
	importedRows = mt.GetSegmentsTotalNumRows(segmentIDs)
	return importedRows, totalRows
}

func getImportingProgress(ctx context.Context, job ImportJob, importMeta ImportMeta, mt *meta.Meta) (float32, int64, int64) {
	importedRows, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
	if totalRows == 0 {
		return 1, importedRows, totalRows
	}
	return float32(importedRows) / float32(totalRows), importedRows, totalRows
}

func getStatsProgress(ctx context.Context, jobID int64, importMeta ImportMeta, mt *meta.Meta) float32 {
	if !meta.EnableSortCompaction() {
		return 1
	}
	tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskType))
	targetSegmentIDs := lo.FlatMap(tasks, func(t ImportTask, _ int) []int64 {
		return t.(*Task).GetSortedSegmentIDs()
	})
	if len(targetSegmentIDs) == 0 {
		return 1
	}
	doneCnt := 0
	for _, segID := range targetSegmentIDs {
		seg := mt.GetHealthySegment(ctx, segID)
		if seg != nil {
			doneCnt++
		}
	}
	return float32(doneCnt) / float32(len(targetSegmentIDs))
}

func getIndexBuildingProgress(ctx context.Context, job ImportJob, importMeta ImportMeta, mt *meta.Meta, indexMeta *index.IndexMeta) float32 {
	jobID := job.GetJobID()
	if !Params.DataCoordCfg.WaitForIndex.GetAsBool() {
		return 1
	}
	if isV3Job(job) {
		tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskV3Type))
		targetSegmentIDs := make([]int64, 0)
		for _, task := range tasks {
			if segmentID := task.(*importTaskV3).task.Load().GetSegmentId(); segmentID != 0 {
				segment := mt.GetHealthySegment(ctx, segmentID)
				if segment != nil && segment.GetNumOfRows() > 0 {
					targetSegmentIDs = append(targetSegmentIDs, segmentID)
				}
			}
		}
		if len(targetSegmentIDs) == 0 {
			return 1
		}
		unindexed := indexMeta.GetUnindexedSegments(job.GetCollectionID(), targetSegmentIDs)
		return float32(len(targetSegmentIDs)-len(unindexed)) / float32(len(targetSegmentIDs))
	}
	tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskType))
	originSegmentIDs := lo.FlatMap(tasks, func(t ImportTask, _ int) []int64 {
		return t.(*Task).GetSegmentIDs()
	})
	targetSegmentIDs := lo.FlatMap(tasks, func(t ImportTask, _ int) []int64 {
		return t.(*Task).GetSortedSegmentIDs()
	})
	if len(originSegmentIDs) == 0 {
		return 1
	}
	if !meta.EnableSortCompaction() {
		targetSegmentIDs = originSegmentIDs
	}
	unindexed := indexMeta.GetUnindexedSegments(job.GetCollectionID(), targetSegmentIDs)
	return float32(len(targetSegmentIDs)-len(unindexed)) / float32(len(targetSegmentIDs))
}

// GetJobProgress calculates the importing job progress.
// The weight of each status is as follows:
// ImportVersionV2:
// 10%: Pending
// 30%: PreImporting/AssigningIDRange
// 30%: Importing
// 10%: Stats
// 10%: IndexBuilding
// 10%: Completed
// ImportVersionV3:
// 10%: Pending
// 5%: PreImporting/AssigningIDRange
// 30%: Resharding
// 5%: Planning
// 10%: Importing
// 30%: IndexBuilding
// 10%: Completed
// TODO: Wrap a function to map status to user status.
// TODO: Save these progress to job instead of recalculating.
func GetJobProgress(ctx context.Context, job ImportJob,
	importMeta ImportMeta, mt *meta.Meta, indexMeta *index.IndexMeta,
) (int64, internalpb.ImportJobState, int64, int64, string) {
	if isV3Job(job) {
		return getV3JobProgress(ctx, job, importMeta, mt, indexMeta)
	}
	return getV2JobProgress(ctx, job, importMeta, mt, indexMeta)
}

// getV2JobProgress maps the legacy import job states to progress.
func getV2JobProgress(ctx context.Context, job ImportJob, importMeta ImportMeta, mt *meta.Meta, indexMeta *index.IndexMeta) (int64, internalpb.ImportJobState, int64, int64, string) {
	jobID := job.GetJobID()
	switch job.GetState() {
	case internalpb.ImportJobState_Pending:
		progress := getPendingProgress(ctx, job, importMeta)
		return int64(progress * 10), internalpb.ImportJobState_Pending, 0, 0, ""

	case internalpb.ImportJobState_PreImporting, internalpb.ImportJobState_AssigningIDRange:
		progress := getPreImportingProgress(ctx, job, importMeta)
		return 10 + int64(progress*30), internalpb.ImportJobState_Importing, 0, 0, ""

	case internalpb.ImportJobState_Importing:
		progress, importedRows, totalRows := getImportingProgress(ctx, job, importMeta, mt)
		return 10 + 30 + int64(progress*30), internalpb.ImportJobState_Importing, importedRows, totalRows, ""

	case internalpb.ImportJobState_Sorting:
		progress := getStatsProgress(ctx, jobID, importMeta, mt)
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		return 10 + 30 + 30 + int64(progress*10), internalpb.ImportJobState_Importing, totalRows, totalRows, ""

	case internalpb.ImportJobState_IndexBuilding:
		progress := getIndexBuildingProgress(ctx, job, importMeta, mt, indexMeta)
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		return 10 + 30 + 30 + 10 + int64(progress*10), internalpb.ImportJobState_Importing, totalRows, totalRows, ""

	case internalpb.ImportJobState_Uncommitted:
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		if job.GetAutoCommit() {
			return 99, internalpb.ImportJobState_Importing, totalRows, totalRows, ""
		}
		return 99, internalpb.ImportJobState_Uncommitted, totalRows, totalRows, ""

	case internalpb.ImportJobState_Committing:
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		if job.GetAutoCommit() {
			return 99, internalpb.ImportJobState_Importing, totalRows, totalRows, ""
		}
		return 99, internalpb.ImportJobState_Committing, totalRows, totalRows, ""

	case internalpb.ImportJobState_Completed:
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		return 100, internalpb.ImportJobState_Completed, totalRows, totalRows, ""

	case internalpb.ImportJobState_Failed:
		return 0, internalpb.ImportJobState_Failed, 0, 0, job.GetReason()
	}
	return 0, internalpb.ImportJobState_None, 0, 0, "unknown import job state"
}

// getV3JobProgress maps the Import V3 job states to progress.
func getV3JobProgress(ctx context.Context, job ImportJob, importMeta ImportMeta, mt *meta.Meta, indexMeta *index.IndexMeta) (int64, internalpb.ImportJobState, int64, int64, string) {
	jobID := job.GetJobID()
	switch job.GetState() {
	case internalpb.ImportJobState_Pending:
		progress := getPendingProgress(ctx, job, importMeta)
		return int64(progress * 10), internalpb.ImportJobState_Pending, 0, 0, ""

	case internalpb.ImportJobState_PreImporting, internalpb.ImportJobState_AssigningIDRange:
		progress := getPreImportingProgress(ctx, job, importMeta)
		return 10 + int64(progress*5), internalpb.ImportJobState_Importing, 0, 0, ""

	case internalpb.ImportJobState_Resharding:
		progress := getReshardProgress(ctx, jobID, importMeta)
		return 10 + 5 + int64(progress*30), internalpb.ImportJobState_Importing, 0, 0, ""

	case internalpb.ImportJobState_Planning:
		return 10 + 5 + 30, internalpb.ImportJobState_Importing, 0, 0, ""

	case internalpb.ImportJobState_Importing:
		progress, importedRows, totalRows := getImportingProgress(ctx, job, importMeta, mt)
		return 10 + 5 + 30 + 5 + int64(progress*10), internalpb.ImportJobState_Importing, importedRows, totalRows, ""

	case internalpb.ImportJobState_IndexBuilding:
		progress := getIndexBuildingProgress(ctx, job, importMeta, mt, indexMeta)
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		return 10 + 5 + 30 + 5 + 10 + int64(progress*30), internalpb.ImportJobState_Importing, totalRows, totalRows, ""

	case internalpb.ImportJobState_Uncommitted:
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		if job.GetAutoCommit() {
			return 99, internalpb.ImportJobState_Importing, totalRows, totalRows, ""
		}
		return 99, internalpb.ImportJobState_Uncommitted, totalRows, totalRows, ""

	case internalpb.ImportJobState_Committing:
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		if job.GetAutoCommit() {
			return 99, internalpb.ImportJobState_Importing, totalRows, totalRows, ""
		}
		return 99, internalpb.ImportJobState_Committing, totalRows, totalRows, ""

	case internalpb.ImportJobState_Completed:
		_, totalRows := getImportRowsInfo(ctx, job, importMeta, mt)
		return 100, internalpb.ImportJobState_Completed, totalRows, totalRows, ""

	case internalpb.ImportJobState_Failed:
		return 0, internalpb.ImportJobState_Failed, 0, 0, job.GetReason()
	}
	return 0, internalpb.ImportJobState_None, 0, 0, "unknown import job state"
}

func GetTaskProgresses(ctx context.Context, job ImportJob, importMeta ImportMeta, mt *meta.Meta) []*internalpb.ImportTaskProgress {
	if isV3Job(job) {
		return getV3TaskProgresses(ctx, job, importMeta)
	}
	progresses := make([]*internalpb.ImportTaskProgress, 0)
	tasks := importMeta.GetTaskByJob(ctx, job.GetJobID(), WithType(ImportTaskType))
	for _, task := range tasks {
		totalRows := lo.SumBy(task.GetFileStats(), func(file *datapb.ImportFileStats) int64 {
			return file.GetTotalRows()
		})
		importedRows := mt.GetSegmentsTotalNumRows(task.(*Task).GetSegmentIDs())
		progress := int64(100)
		if totalRows != 0 {
			progress = int64(float32(importedRows) / float32(totalRows) * 100)
		}
		for _, fileStat := range task.GetFileStats() {
			progresses = append(progresses, &internalpb.ImportTaskProgress{
				FileName:     fmt.Sprintf("%v", fileStat.GetImportFile().GetPaths()),
				FileSize:     fileStat.GetFileSize(),
				Reason:       task.GetReason(),
				Progress:     progress,
				CompleteTime: task.(*Task).GetCompleteTime(),
				State:        task.GetState().String(),
				ImportedRows: progress * fileStat.GetTotalRows() / 100,
				TotalRows:    fileStat.GetTotalRows(),
			})
		}
	}
	return progresses
}

// getV3TaskProgresses projects the V3 per-file progress. V3 has no per-file
// import task: a reshard task owns a set of source files and hashes them into
// fragments, so one entry is emitted per source file of every reshard task.
// The numerator is the rows the reshard worker has hashed for that file (hash
// time, not the later merge flush); the denominator is the count-only preimport
// row count when the job ran it. A job that skipped preimport (backup, or a
// collection without a resolvable primary key) has no denominator: its file
// entries report total_rows 0 and only reach 100 once the owning reshard run
// completed.
func getV3TaskProgresses(ctx context.Context, job ImportJob, importMeta ImportMeta) []*internalpb.ImportTaskProgress {
	pathsByFile := make(map[int64]string)
	for _, file := range job.GetFiles() {
		pathsByFile[file.GetId()] = fmt.Sprintf("%v", file.GetPaths())
	}
	rowsByFile, sizeByFile := make(map[int64]int64), make(map[int64]int64)
	for _, task := range importMeta.GetTaskByJob(ctx, job.GetJobID(), WithType(PreImportTaskV3Type)) {
		for _, stat := range task.(*preImportV3Task).GetV3FileStats() {
			fileID := stat.GetFileId()
			rowsByFile[fileID] += stat.GetTotalRows()
			sizeByFile[fileID] += stat.GetFileSize()
		}
	}

	progresses := make([]*internalpb.ImportTaskProgress, 0)
	for _, generic := range importMeta.GetTaskByJob(ctx, job.GetJobID(), WithType(ReshardTaskType)) {
		task, ok := generic.(*reshardTask)
		if !ok {
			continue
		}
		p := task.task.Load()
		hashed := make(map[int64]int64)
		for _, progress := range task.getSourceProgress() {
			hashed[progress.GetFileId()] = progress.GetHashedRows()
		}
		for _, fileID := range p.GetFileIds() {
			totalRows := rowsByFile[fileID]
			importedRows := hashed[fileID]
			if totalRows > 0 && importedRows > totalRows {
				importedRows = totalRows
			}
			progress := int64(0)
			if totalRows > 0 {
				progress = importedRows * 100 / totalRows
			} else if p.GetState() == datapb.ImportTaskStateV2_Completed {
				progress = 100
			}
			progresses = append(progresses, &internalpb.ImportTaskProgress{
				FileName:     pathsByFile[fileID],
				FileSize:     sizeByFile[fileID],
				Reason:       p.GetReason(),
				Progress:     progress,
				CompleteTime: p.GetCompleteTime(),
				State:        p.GetState().String(),
				ImportedRows: importedRows,
				TotalRows:    totalRows,
			})
		}
	}
	return progresses
}

func DropImportTask(task ImportTask, cluster session.Cluster, tm ImportMeta) error {
	if task.GetNodeID() == meta.NullNodeID {
		return nil
	}
	err := cluster.DropImport(task.GetNodeID(), task.GetTaskID())
	if err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		return err
	}
	mlog.Info(context.TODO(), "drop import in datanode done", WrapTaskLog(task)...)
	return tm.UpdateTask(context.TODO(), task.GetTaskID(), UpdateNodeID(meta.NullNodeID))
}

func validateBinlogImportPaths(paths []string) error {
	if len(paths) == 0 {
		return merr.WrapErrImportFailed("no insert binlogs to import")
	}
	if len(paths) > 2 {
		return merr.WrapErrImportFailedMsg("too many input paths for binlog import. "+
			"Valid paths length should be one or two, but got paths:%s", paths)
	}
	return nil
}

func ListBinlogsAndGroupBySegment(ctx context.Context,
	cm storage.ChunkManager, importFile *internalpb.ImportFile,
) ([]*internalpb.ImportFile, error) {
	if err := validateBinlogImportPaths(importFile.GetPaths()); err != nil {
		return nil, err
	}

	insertPrefix := importFile.GetPaths()[0]
	segmentInsertPaths, _, err := storage.ListAllChunkWithPrefix(ctx, cm, insertPrefix, false)
	if err != nil {
		return nil, err
	}
	segmentImportFiles := lo.Map(segmentInsertPaths, func(segmentPath string, _ int) *internalpb.ImportFile {
		return &internalpb.ImportFile{Paths: []string{segmentPath}}
	})

	if len(importFile.GetPaths()) < 2 {
		return segmentImportFiles, nil
	}
	deltaPrefix := importFile.GetPaths()[1]
	segmentDeltaPaths, _, err := storage.ListAllChunkWithPrefix(ctx, cm, deltaPrefix, false)
	if err != nil {
		return nil, err
	}
	if len(segmentDeltaPaths) == 0 {
		return segmentImportFiles, nil
	}
	deltaSegmentIDs := lo.KeyBy(segmentDeltaPaths, path.Base)

	for i := range segmentImportFiles {
		segmentID := path.Base(segmentImportFiles[i].GetPaths()[0])
		if deltaPrefix, ok := deltaSegmentIDs[segmentID]; ok {
			segmentImportFiles[i].Paths = append(segmentImportFiles[i].Paths, deltaPrefix)
		}
	}
	return segmentImportFiles, nil
}

func LogResultSegmentsInfo(jobID int64, mt *meta.Meta, segmentIDs []int64) {
	type (
		segments    = []*meta.SegmentInfo
		segmentInfo struct {
			ID   int64
			Rows int64
			Size int64
		}
	)
	segmentsByChannelAndPartition := make(map[string]map[int64]segments) // channel => [partition => segments]
	for _, segmentInfo := range mt.GetSegmentInfos(segmentIDs) {
		channel := segmentInfo.GetInsertChannel()
		partition := segmentInfo.GetPartitionID()
		if _, ok := segmentsByChannelAndPartition[channel]; !ok {
			segmentsByChannelAndPartition[channel] = make(map[int64]segments)
		}
		segmentsByChannelAndPartition[channel][partition] = append(segmentsByChannelAndPartition[channel][partition], segmentInfo)
	}
	var (
		totalRows int64
		totalSize int64
	)
	for channel, partitionSegments := range segmentsByChannelAndPartition {
		for partitionID, segments := range partitionSegments {
			infos := lo.Map(segments, func(segment *meta.SegmentInfo, _ int) *segmentInfo {
				rows := segment.GetNumOfRows()
				size := segment.GetSegmentSize()
				totalRows += rows
				totalSize += size
				return &segmentInfo{
					ID:   segment.GetID(),
					Rows: rows,
					Size: size,
				}
			})
			mlog.Info(context.TODO(), "import segments info", mlog.FieldJobID(jobID),
				mlog.String("channel", channel), mlog.FieldPartitionID(partitionID),
				mlog.Int("segmentsNum", len(segments)), mlog.Any("segmentsInfo", infos),
			)
		}
	}
	mlog.Info(context.TODO(), "import result info", mlog.FieldJobID(jobID),
		mlog.Int64("totalRows", totalRows), mlog.Int64("totalSize", totalSize))
}

// normalizeStorageKey folds a storage key into a single namespace so that a
// candidate path and a deny-list entry are always comparable.
//
// Rooting at "/" before cleaning does three things at once:
//   - an absolute storage root (localStorage.path, e.g. /var/lib/milvus/data)
//     and a relative one (minio.rootPath, e.g. files) end up in the same
//     namespace, so the deny list applies to both;
//   - any number of leading slashes collapses to one, so "//files/insert_log"
//     cannot dodge an entry that "/files/insert_log" matches;
//   - a leading ".." is resolved away rather than preserved, which path.Clean
//     cannot do for a relative path. This matters because LocalChunkManager
//     opens the caller's path with os.Open, where "../files/insert_log/x"
//     resolves against the process working directory.
//
// Applying POSIX cleaning to REMOTE object keys is deliberate, not an oversight.
// An S3/MinIO key is an opaque string and RemoteChunkManager passes it through
// verbatim, so literal prefix matching would describe what a single backend does
// more precisely -- and would let "files/../files/insert_log/x" and every other
// syntactic variant of an internal prefix through. RemoteChunkManager fronts
// MinIO, S3, GCS, Azure Blob, OSS and COS, whose key normalization is not uniform
// and has historically included key-to-filesystem-path mappings; on any backend
// that does normalize, those variants read real internal data. The deny list
// therefore compares the cleaned form on purpose, accepting that a caller key
// which cleans onto an internal prefix (say "files//insert_log/x", a distinct
// object on a literal backend) is over-rejected. Over-rejecting is recoverable;
// under-rejecting is not, and no syntax distinguishes an accidental doubled
// slash from a deliberate one.
func normalizeStorageKey(key string) string {
	return path.Clean("/" + key)
}

// comparableStorageKey returns the form of key that the deny list compares.
// Under local storage the read is os.Open, which follows symlinks and /proc
// magic links such as /proc/self/root, so the key is resolved first. A key
// that cannot be resolved is an error, which rejects the import.
//
// This resolve and the later open are not atomic, and the datanode opens the
// caller's original string rather than what was resolved here. A caller who can
// write to the staging directory can swap a symlink in between. Closing that
// needs O_NOFOLLOW or a resolve-and-recheck at the read.
func comparableStorageKey(key string, localStorage bool) (string, error) {
	if localStorage {
		resolved, err := filepath.EvalSymlinks(key)
		if err != nil {
			// Classified by the caller: a candidate path is caller-supplied,
			// while the storage root is the server's own configuration.
			return "", err
		}
		key = resolved
	}
	return normalizeStorageKey(key), nil
}

// appendDenied adds one internal directory to the deny list.
//
// Under local storage it adds the resolved form as well. rootPath is already
// resolved, but a directory below it can itself be a symlink -- an operator
// moving the cache subtree onto another disk is the ordinary case. Candidate
// paths are compared after full resolution, so an entry that exists only in
// its unresolved spelling would never match one. Both forms are kept: the
// unresolved one still matches a caller who spells the alias, and a segment
// that does not exist yet cannot be resolved and cannot be read either.
func appendDenied(denied []string, dir string, localStorage bool) []string {
	lexical := normalizeStorageKey(dir)
	denied = append(denied, lexical)
	if !localStorage {
		return denied
	}
	resolved, err := filepath.EvalSymlinks(lexical)
	if err != nil {
		return denied
	}
	if key := normalizeStorageKey(resolved); key != lexical {
		denied = append(denied, key)
	}
	return denied
}

// ValidateImportFilePaths rejects ordinary imports whose caller-supplied paths
// point into Milvus's own internal storage layout under the storage root path.
//
// RBAC authorizes an import against the target collection name only; the file
// paths never participate in that decision. Refusing Milvus's own data
// directories keeps an ordinary import inside caller-supplied staging data.
//
// Binlog import (backup=true) and L0 import are exempt: reading insert_log and
// delta_log is exactly what they do. They are gated instead by the cluster-level
// ImportBinlog privilege, checked in the proxy.
func ValidateImportFilePaths(cm storage.ChunkManager, files []*msgpb.ImportFile, options []*commonpb.KeyValuePair) error {
	source, err := importutilv2.GetSourceStorageConfig(options)
	if err != nil {
		return err
	}
	if source != nil {
		// Explicit source credentials authorize reads in that bucket. These
		// keys are unrelated to the destination's local paths or storage root.
		for _, file := range files {
			if err := importutilv2.ValidateSourceStorageFilePaths(file.GetPaths()); err != nil {
				return err
			}
		}
		return nil
	}
	if importutilv2.IsBackup(options) || importutilv2.IsL0Import(options) {
		return nil
	}

	// Segments rooted at localStorage.path share the ChunkManager root only when
	// the storage type is local. Denying them on a MinIO-backed cluster would
	// reject caller paths Milvus never writes -- <minio.rootPath>/tmp/... being
	// the one people actually stage imports under.
	localStorage := paramtable.Get().CommonCfg.StorageType.GetValue() == "local"

	segments := make([]string, 0,
		len(common.InternalStorageRootSegments)+len(common.LocalOnlyStorageRootSegments))
	segments = append(segments, common.InternalStorageRootSegments...)
	if localStorage {
		segments = append(segments, common.LocalOnlyStorageRootSegments...)
	}

	rootPath, err := comparableStorageKey(cm.RootPath(), localStorage)
	if err != nil {
		// localStorage.path is operator-owned, so an unresolvable root is a
		// server-side fault: a dropped mount or a missing directory. Reporting
		// it as an InputError would bucket it as a bad caller path and stop
		// retry.Do from retrying a recoverable condition.
		return merr.WrapErrImportSysFailedMsg(
			"cannot resolve storage root %s: %v", cm.RootPath(), err)
	}
	denied := make([]string, 0, 2*len(segments)+2)
	for _, segment := range segments {
		denied = appendDenied(denied, path.Join(rootPath, segment), localStorage)
	}
	if localStorage {
		// Legacy StorageV3 segments stay at <localStorage.path>/<minio.rootPath>/insert_log
		// across an upgrade and are read in place: migration protects exactly that
		// directory (storage/localmigrate/migrate.go legacyNamespace) and an update to
		// a legacy manifest keeps its base. An empty or "." prefix collapses onto the
		// <root>/insert_log entry above.
		legacyInsertLog := path.Join(rootPath,
			paramtable.Get().MinioCfg.RootPath.GetValue(), common.SegmentInsertLogPath)
		denied = appendDenied(denied, legacyInsertLog, localStorage)
	} else {
		// Explore planning manifests live at the bucket root on remote storage,
		// outside minio.rootPath (external_collection_refresh_manager.go
		// exploreDirForChunkManager), so no root-anchored entry can reach them.
		// They are milvus-table-explore.json, which the import extension
		// whitelist accepts, so nothing else bounds them either.
		denied = appendDenied(denied, common.ExploreTempRootPath, localStorage)
	}

	for _, file := range files {
		for _, filePath := range file.GetPaths() {
			// The deny entries are anchored at the storage root, but under local
			// storage the read is os.Open, which resolves a relative key against
			// the datanode's working directory instead. The two namespaces never
			// meet, so a relative key can never match a deny entry no matter how
			// it is normalized -- with WORKDIR /milvus and
			// localStorage.path=/milvus/data, "data/snapshots/..." reads the
			// snapshot directory while comparing as "/data/snapshots/...".
			// Every legitimate local staging path is absolute, so refuse the rest.
			if localStorage && !path.IsAbs(filePath) {
				return merr.WrapErrImportFailedMsg(
					"import path %s must be absolute under common.storageType=local", filePath)
			}

			cleaned, err := comparableStorageKey(filePath, localStorage)
			if err != nil {
				return merr.WrapErrImportFailedMsg(
					"cannot resolve import path %s: %v", filePath, err)
			}
			// Compare both forms of the candidate. The resolved one catches an
			// alias of the path as a whole -- /proc/self/root, a staging symlink
			// into the root. The lexical one catches a symlink at any depth
			// BELOW a registered segment: with <root>/cache/1 -> /nvme/cache-1
			// the resolved form leaves the root's namespace entirely, so no
			// root-anchored entry can match it, while the lexical form still
			// reads <root>/cache/... and hits the entry. A caller who spells the
			// relocated directory directly is out of reach of either form; that
			// needs canonicalization at the read, see Known limitations.
			forms := []string{cleaned}
			if lexical := normalizeStorageKey(filePath); lexical != cleaned {
				forms = append(forms, lexical)
			}
			for _, deniedPath := range denied {
				for _, form := range forms {
					// Boundary match, not a raw prefix match: a raw prefix would also
					// reject a caller's own "files/insert_logs_2026/a.json".
					if form == deniedPath || strings.HasPrefix(form, deniedPath+"/") {
						return merr.WrapErrImportFailedMsg(
							"import path %s is not allowed: %s is a Milvus internal storage directory",
							filePath, deniedPath)
					}
				}
			}
		}
	}
	return nil
}

// ValidateBinlogImportRequest validates the binlog import request.
func ValidateBinlogImportRequest(ctx context.Context, cm storage.ChunkManager,
	reqFiles []*msgpb.ImportFile, options []*commonpb.KeyValuePair,
) error {
	files := lo.Map(reqFiles, func(file *msgpb.ImportFile, _ int) *internalpb.ImportFile {
		return &internalpb.ImportFile{
			Id:    file.GetId(),
			Paths: file.GetPaths(),
		}
	})
	_, err := ListBinlogImportRequestFiles(ctx, cm, files, options)
	return err
}

// ListBinlogImportRequestFiles lists the binlog files from the request.
// TODO: dyh, remove listing binlog after backup-restore derectly passed the segments paths.
func ListBinlogImportRequestFiles(ctx context.Context, cm storage.ChunkManager,
	reqFiles []*internalpb.ImportFile, options []*commonpb.KeyValuePair,
) ([]*internalpb.ImportFile, error) {
	isBackup := importutilv2.IsBackup(options)
	if !isBackup {
		return reqFiles, nil
	}
	// Validate the whole request before listing so storage failures cannot
	// mask invalid path counts in later files.
	for _, importFile := range reqFiles {
		if err := validateBinlogImportPaths(importFile.GetPaths()); err != nil {
			return nil, err
		}
	}
	resFiles := make([]*internalpb.ImportFile, 0)
	pool := conc.NewPool[struct{}](hardware.GetCPUNum() * 2)
	defer pool.Release()
	futures := make([]*conc.Future[struct{}], 0, len(reqFiles))
	mu := &sync.Mutex{}
	for _, importFile := range reqFiles {
		importFile := importFile
		futures = append(futures, pool.Submit(func() (struct{}, error) {
			segmentPrefixes, err := ListBinlogsAndGroupBySegment(ctx, cm, importFile)
			if err != nil {
				return struct{}{}, err
			}
			mu.Lock()
			defer mu.Unlock()
			resFiles = append(resFiles, segmentPrefixes...)
			return struct{}{}, nil
		}))
	}
	err := conc.AwaitAll(futures...)
	if err != nil {
		if !errors.Is(err, merr.ErrImportFailed) {
			err = merr.WrapErrServiceUnavailableErr(err, "list binlogs failed")
		}
		return nil, err
	}

	resFiles = lo.Filter(resFiles, func(file *internalpb.ImportFile, _ int) bool {
		return len(file.GetPaths()) > 0
	})
	if len(resFiles) == 0 {
		return nil, merr.WrapErrImportFailedMsg("no binlog to import, input=%s", reqFiles)
	}
	if len(resFiles) > paramtable.Get().DataCoordCfg.MaxFilesPerImportReq.GetAsInt() {
		return nil, merr.WrapErrImportFailedMsg("The max number of import files should not exceed %d, but got %d",
			paramtable.Get().DataCoordCfg.MaxFilesPerImportReq.GetAsInt(), len(resFiles))
	}
	mlog.Info(ctx, "list binlogs prefixes for import done", mlog.Int("num", len(resFiles)), mlog.Any("binlog_prefixes", resFiles))
	return resFiles, nil
}

// ValidateMaxImportJobExceed checks if the number of import jobs exceeds the limit.
func ValidateMaxImportJobExceed(ctx context.Context, importMeta ImportMeta) error {
	maxNum := paramtable.Get().DataCoordCfg.MaxImportJobNum.GetAsInt()
	executingNum := importMeta.CountJobBy(ctx, WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed))
	if executingNum >= maxNum {
		return merr.WrapErrImportSysFailed(
			fmt.Sprintf("The number of jobs has reached the limit, please try again later. " +
				"If your request is set to only import a single file, " +
				"please consider importing multiple files in one request for better efficiency."))
	}
	return nil
}

// An unknown input size makes the whole estimate unknown. Charging a partial
// sum could admit a large task with only its smallest file accounted for.
func sumKnownBytes[T any](inputs []T, size func(T) int64) int64 {
	var total int64
	for _, input := range inputs {
		n := size(input)
		if n <= 0 {
			return 0
		}
		total = meta.SaturatingAdd(total, n)
	}
	return total
}

func decodedImportBytes(files []*datapb.ImportFileStats) int64 {
	return sumKnownBytes(files, (*datapb.ImportFileStats).GetTotalMemorySize)
}

// Legacy slot dispatch uses the same memory price as resource admission.
func importV2Slot(sourceBytes, target int64) int64 {
	basis := taskresource.BoundedSegmentBasis(sourceBytes, target)
	return taskresource.MemorySlots(taskresource.ImportV2(basis, 0).Memory)
}

// CalculateTaskSlot combines file parallelism with the streaming import
// budget. Snapshot and L0 tasks have their own allocator reservations.
func CalculateTaskSlot(task ImportTask, importMeta ImportMeta, target int64) int {
	job := importMeta.GetJob(context.TODO(), task.GetJobID())
	if job == nil {
		// The scheduler skips finalized tasks before calculating their slots.
		// Keep this accessor safe for other callers holding an older snapshot,
		// matching the V3 task accessors' minimum-slot fallback.
		return 1
	}

	params := paramtable.Get()
	files := task.GetFileStats()
	fileNumPerSlot := max(1, params.DataCoordCfg.ImportFileNumPerSlot.GetAsInt())
	cpuBasedSlots := max(1, len(files)/fileNumPerSlot)
	memoryPerSlot := max(1, params.DataCoordCfg.ImportMemoryLimitPerSlot.GetAsInt64())
	if importutilv2.IsL0Import(job.GetOptions()) {
		return max(cpuBasedSlots, int(params.DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()/memoryPerSlot))
	}
	if snapshotDeleteBytes(task, job) > 0 {
		return max(cpuBasedSlots, int(meta.CeilDiv(task.GetTaskResource().Memory, memoryPerSlot)))
	}
	if task.GetType() == ImportTaskType && len(files) > 0 {
		return max(cpuBasedSlots, int(importV2Slot(decodedImportBytes(files), target)))
	}
	return cpuBasedSlots
}

func createSortCompactionTask(ctx context.Context,
	t *Task,
	originSegment *meta.SegmentInfo,
	targetSegmentID int64,
	mt *meta.Meta,
	indexMeta *index.IndexMeta,
	handler meta.Handler,
	alloc allocator.Allocator,
) (*datapb.CompactionTask, error) {
	log := mlog.With(WrapTaskLog(t)...)
	// CheckImportingJob drops the segments a task left unused before the job
	// reaches Sorting. This covers jobs that were already Sorting when a
	// DataCoord without that step handed them over.
	if originSegment.GetNumOfRows() == 0 {
		operator := meta.UpdateStatusOperator(originSegment.GetID(), commonpb.SegmentState_Dropped)
		err := mt.UpdateSegmentsInfo(ctx, operator)
		if err != nil {
			log.Warn(ctx, "import zero num row segment, but mark it dropped failed", mlog.Err(err))
			return nil, err
		}
		return nil, nil
	}
	collection, err := handler.GetCollection(ctx, originSegment.GetCollectionID())
	if err != nil {
		log.Warn(ctx, "Failed to create sort compaction task because get collection fail", mlog.Err(err))
		return nil, err
	}

	collectionTTL, err := common.GetCollectionTTL(collection.Properties)
	if err != nil {
		log.Warn(ctx, "Failed to create sort compaction task because get collection ttl failed")
		return nil, err
	}

	startID, _, err := alloc.AllocN(2)
	if err != nil {
		log.Warn(ctx, "Failed to create sort compaction task because allocate id fail", mlog.Err(err))
		return nil, err
	}

	expectedSize := t.Task.Load().GetSegmentTargetBytes()
	if expectedSize <= 0 {
		expectedSize = policy.GetExpectedSegmentSize(indexMeta, collection.ID, collection.Schema)
	}
	task := &datapb.CompactionTask{
		PlanID:             startID + 1,
		TriggerID:          startID,
		State:              datapb.CompactionTaskState_pipelining,
		StartTime:          time.Now().Unix(),
		CollectionTtl:      collectionTTL.Nanoseconds(),
		Type:               datapb.CompactionType_SortCompaction,
		CollectionID:       originSegment.GetCollectionID(),
		PartitionID:        originSegment.GetPartitionID(),
		Channel:            originSegment.GetInsertChannel(),
		Schema:             collection.Schema,
		InputSegments:      []int64{originSegment.GetID()},
		ResultSegments:     []int64{},
		TotalRows:          originSegment.GetNumOfRows(),
		LastStateStartTime: time.Now().Unix(),
		MaxSize:            expectedSize,
		PreAllocatedSegmentIDs: &datapb.IDRange{
			Begin: targetSegmentID,
			End:   targetSegmentID + 1,
		},
	}

	log.Info(ctx, "create sort compaction task success", mlog.FieldSegmentID(originSegment.GetID()),
		mlog.Int64("targetSegmentID", targetSegmentID), mlog.Int64("num rows", originSegment.GetNumOfRows()))
	return task, nil
}

// ImportTaskSegmentIDs returns the task's candidate outputs, including the V2
// sort lineage. Publication determines which candidates can actually be loaded.
func ImportTaskSegmentIDs(task ImportTask) []int64 {
	switch t := task.(type) {
	case *Task:
		output := t.Task.Load()
		original, sorted := output.GetSegmentIDs(), output.GetSortedSegmentIDs()
		ids := make([]int64, 0, len(original)+len(sorted))
		ids = append(ids, original...)
		return append(ids, sorted...)
	case *importTaskV3:
		output := t.task.Load()
		if output.GetState() == datapb.ImportTaskStateV2_Completed && output.GetSegmentId() != 0 {
			return []int64{output.GetSegmentId()}
		}
	}
	return nil
}

// GetImportSegmentIDsByVchannel returns all segment IDs (including sorted segments) belonging to
// the given import job that are assigned to the given vchannel.
// Called by the broadcast callback without holding importMeta's mutex.
//
// V2 preserves its legacy original/sorted candidate set. V3 only admits the
// current Completed task outputs that have been materialized as non-empty
// Flushed segments; zero-row or unaccepted segments never cross the
// CommitImport fence.
func GetImportSegmentIDsByVchannel(ctx context.Context, importMeta ImportMeta, mt *meta.Meta, jobID int64, vchannel string) []int64 {
	tasks := importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskType))
	var segIDs []int64
	for _, task := range tasks {
		for _, segID := range ImportTaskSegmentIDs(task) {
			seg := mt.GetSegment(ctx, segID)
			if seg == nil {
				continue
			}
			if seg.GetInsertChannel() != vchannel {
				continue
			}
			segIDs = append(segIDs, segID)
		}
	}
	tasks = importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskV3Type))
	for _, task := range tasks {
		for _, segID := range ImportTaskSegmentIDs(task) {
			seg := mt.GetSegment(ctx, segID)
			if seg == nil {
				continue
			}
			if seg.GetInsertChannel() != vchannel {
				continue
			}
			if seg.GetState() != commonpb.SegmentState_Flushed || seg.GetNumOfRows() == 0 || !seg.GetIsImporting() {
				continue
			}
			segIDs = append(segIDs, segID)
		}
	}
	return segIDs
}

// errRollbackImportNoVchannels marks a rollback that can never be delivered: the job
// carries no vchannels, so there is no peer to address. A job's Vchannels are fixed at
// creation, so retrying can never succeed — isPermanentRollbackErr classifies this as
// permanent so GC proceeds instead of retaining the job forever. A plain sentinel
// attached via errors.Mark, NOT a merr error: merr's errors.Is matches by error code,
// which would make every ImportSysFailed error (mostly transient) match it.
var ErrRollbackImportNoVchannels = errors.New("import job has no vchannels")

// Snapshot readers keep one delete map each. Shared L0 uses that space for
// bitmaps and also needs one delete batch while preparing the masks.
func snapshotDeleteBytes(task ImportTask, job ImportJob) int64 {
	files := task.GetFileStats()
	if job == nil || importutilv2.IsL0Import(job.GetOptions()) || len(files) == 0 {
		return 0
	}
	source := files[0].GetImportFile().GetSnapshotSource()
	if source == nil {
		return 0
	}
	count := int64(len(files))
	if importutilv2.SnapshotSourceUsesSharedL0(source) {
		count++
	}
	return meta.SaturatingMul(count, paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.GetAsInt64())
}
