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

package importv2

import (
	"context"
	"io"
	"runtime/debug"
	"sync"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/binlog"
	"github.com/milvus-io/milvus/internal/util/importutilv2/importid"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ImportTask struct {
	*datapb.ImportTaskV2
	importCipher hookutil.ImportCipherContext
	ctx          context.Context
	cancel       context.CancelFunc
	segmentsInfo map[int64]*datapb.ImportSegmentInfo
	req          *datapb.ImportRequest
	resource     taskcommon.Resource

	allocator  allocator.Interface
	manager    TaskManager
	syncMgr    syncmgr.SyncManager
	cm         storage.ChunkManager
	metaCaches map[string]metacache.MetaCache
	picker     *SegmentPicker

	// Used only after completion, if a legacy coordinator polls this task.
	legacyOnce     sync.Once
	legacySegments []*datapb.ImportSegmentInfo
	legacyErr      error
}

func NewImportTask(req *datapb.ImportRequest,
	manager TaskManager,
	syncMgr syncmgr.SyncManager,
	cm storage.ChunkManager,
	resource taskcommon.Resource,
	cipher ...hookutil.ImportCipherContext,
) Task {
	ctx, cancel := context.WithCancel(context.Background())
	// During binlog import, even if the primary key's autoID is set to true,
	// the primary key from the binlog should be used instead of being reassigned.
	if importutilv2.IsBackup(req.GetOptions()) {
		UnsetAutoID(req.GetSchema())
	}
	// Local allocator for binlog logIDs, and the legacy fallback when a file carries no
	// per-file ID range. Deterministic cross-cluster PK/RowID come from the file's
	// ImportFile.IdRange, not from this allocator.
	alloc := allocator.NewLocalAllocator(req.GetIDRange().GetBegin(), req.GetIDRange().GetEnd())
	task := &ImportTask{
		ImportTaskV2: &datapb.ImportTaskV2{
			JobID:        req.GetJobID(),
			TaskID:       req.GetTaskID(),
			CollectionID: req.GetCollectionID(),
			State:        datapb.ImportTaskStateV2_Pending,
		},
		importCipher: lo.FirstOrEmpty(cipher),
		ctx:          ctx,
		cancel:       cancel,
		segmentsInfo: make(map[int64]*datapb.ImportSegmentInfo),
		req:          req,
		resource:     resource,
		allocator:    alloc,
		manager:      manager,
		syncMgr:      syncMgr,
		cm:           cm,
		picker:       NewSegmentPicker(),
	}
	task.metaCaches = NewMetaCache(req, req.GetStorageVersion(), req.GetUseLoonFfi())
	return task
}

func (t *ImportTask) GetType() TaskType {
	return ImportTaskType
}

func (t *ImportTask) GetPartitionIDs() []int64 {
	return t.req.GetPartitionIDs()
}

func (t *ImportTask) GetVchannels() []string {
	return t.req.GetVchannels()
}

func (t *ImportTask) GetSchema() *schemapb.CollectionSchema {
	return t.req.GetSchema()
}

func (t *ImportTask) GetSlots() int64 {
	return t.req.GetTaskSlot()
}

func (t *ImportTask) GetResource() taskcommon.Resource {
	return t.resource
}

func (t *ImportTask) bufferBasis() int64 {
	return taskcost.ImportReadBasis(t.req.GetReadBasisBytes(), t.resource.Memory)
}

func (t *ImportTask) GetBufferSize() int64 {
	return taskcost.NewBudget(t.bufferBasis()).ReadBatchBytes(len(t.req.GetFiles()))
}

func (t *ImportTask) Cancel() {
	t.cancel()
}

func (t *ImportTask) GetSegmentsInfo() []*datapb.ImportSegmentInfo {
	return lo.Values(t.segmentsInfo)
}

// LegacySegmentsInfo supplies one pathless summary per group to coordinators
// that still write per-field KVs. Reserve IDs once, even across repeated polls.
// The normal response continues to reference the original manifest and totals.
func (t *ImportTask) LegacySegmentsInfo() ([]*datapb.ImportSegmentInfo, error) {
	if t.req.GetStorageVersion() != storage.StorageV3 {
		return t.GetSegmentsInfo(), nil
	}
	t.legacyOnce.Do(func() {
		for _, info := range t.segmentsInfo {
			legacy, err := t.legacyImportInfo(info)
			if err != nil {
				t.legacyErr = err
				return
			}
			t.legacySegments = append(t.legacySegments, legacy)
		}
	})
	if t.legacyErr != nil {
		return nil, t.legacyErr
	}
	return t.legacySegments, nil
}

func (t *ImportTask) legacyImportInfo(info *datapb.ImportSegmentInfo) (*datapb.ImportSegmentInfo, error) {
	if !storagev2.HasCommittedManifestPath(info.GetManifestPath()) {
		return info, nil
	}
	legacy := shallowcopy.Message(info)
	if storage.CanUseManifestImport(info) {
		stats := info.GetStats()
		groups := stats.GetLoadResource().GetColumnGroups()
		legacy.Binlogs = make([]*datapb.FieldBinlog, 0, len(groups))
		for _, group := range groups {
			log := &datapb.Binlog{
				EntriesNum:    info.GetImportedRows(),
				TimestampFrom: stats.GetTimestampFrom(), TimestampTo: stats.GetTimestampTo(), MemorySize: group.GetMemorySize(),
			}
			legacy.Binlogs = append(legacy.Binlogs, &datapb.FieldBinlog{
				FieldID:     group.GetGroupId(),
				ChildFields: group.GetFieldIds(), Binlogs: []*datapb.Binlog{log},
			})
		}
	} else {
		// Preserve incomplete reports without editing another poller's view.
		legacy = typeutil.Clone(info)
	}
	for _, group := range legacy.GetBinlogs() {
		for _, log := range group.GetBinlogs() {
			if log == nil || log.GetLogID() != 0 || log.GetLogPath() != "" {
				continue
			}
			id, err := t.allocator.AllocOne()
			if err != nil {
				return nil, err
			}
			if id <= 0 {
				return nil, merr.WrapErrServiceInternalMsg("invalid manifest import log ID %d", id)
			}
			log.LogID = id
		}
	}
	return legacy, nil
}

func (t *ImportTask) Clone() Task {
	infos := make(map[int64]*datapb.ImportSegmentInfo)
	for id, info := range t.segmentsInfo {
		infos[id] = typeutil.Clone(info)
	}
	// Share the running task's context instead of deriving a new one. The
	// goroutines started by Execute hold the original ctx, and taskManager
	// cancels whatever the map entry carries; a derived context would make
	// that cancellation a no-op on the work actually in flight.
	return &ImportTask{
		ImportTaskV2: typeutil.Clone(t.ImportTaskV2),
		importCipher: t.importCipher,
		ctx:          t.ctx,
		cancel:       t.cancel,
		segmentsInfo: infos,
		req:          t.req,
		resource:     t.resource,
		allocator:    t.allocator,
		manager:      t.manager,
		syncMgr:      t.syncMgr,
		cm:           t.cm,
		metaCaches:   t.metaCaches,
		picker:       t.picker,
	}
}

func (t *ImportTask) Execute() []*conc.Future[any] {
	if err := importutilv2.ValidateSnapshotTaskPartitions(t.req.GetFiles(), t.GetPartitionIDs()); err != nil {
		t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(err.Error()))
		return []*conc.Future[any]{conc.Go(func() (any, error) { return nil, err })}
	}
	if err := importutilv2.ValidateSnapshotImportTask(t.req.GetFiles(), t.req.GetOptions(), t.req.GetSnapshotL0Source()); err != nil {
		t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(err.Error()))
		return []*conc.Future[any]{conc.Go(func() (any, error) { return nil, err })}
	}
	req := t.req
	sourceCM, err := importutilv2.NewSourceChunkManager(t.ctx, req.GetOptions(), t.cm)
	if err != nil {
		t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(err.Error()))
		return []*conc.Future[any]{conc.Go(func() (any, error) { return nil, err })}
	}
	bufferSize := t.GetBufferSize()
	mlog.Info(t.ctx, "start to import", WrapLogFields(t,
		mlog.Int64("bufferSize", bufferSize),
		mlog.Int64("taskSlot", t.GetSlots()),
		mlog.Any("files", t.req.GetFiles()),
		mlog.FieldSchema(t.GetSchema()),
	)...)
	t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_InProgress))

	outputs := t.newOutputs()
	readers := importutilv2.NewReaderFactory(outputs.ctx, sourceCM, req.GetStorageConfig(), req.GetOptions(), t.importCipher.Source)

	fn := func(ctx context.Context, file *internalpb.ImportFile, rowBuffer, deleteBudget int64, shared *binlog.SnapshotL0Deletes) error {
		reader, err := readers.NewReader(ctx, t.GetSchema(), file, int(rowBuffer), deleteBudget, shared)
		if err != nil {
			mlog.Warn(t.ctx, "new reader failed", WrapLogFields(t, mlog.String("file", file.String()), mlog.Err(err))...)
			return outputs.failFile(file, err)
		}
		defer reader.Close()
		// Deterministic PK/RowID: a per-file range replicated from the primary, used for the
		// PK on autoID collections and the RowID on explicit-PK ones. A nil range (a job
		// that predates the mechanism) falls back to the log id range, which diverges from
		// the source cluster if the job is replicated -- log it so the rolling-upgrade
		// window is greppable instead of silent.
		cur := importid.NewFileIDRange(file)
		if cur == nil && importid.NeedsFileIDRanges(t.GetSchema(), req.GetOptions()) {
			mlog.Warn(t.ctx, "no per-file range on an import file, falling back to the local allocator",
				WrapLogFields(t, mlog.String("file", file.String()))...)
		}
		start := time.Now()
		err = t.importFile(reader, cur, outputs)
		if err != nil {
			mlog.Warn(t.ctx, "do import failed", WrapLogFields(t, mlog.String("file", file.String()), mlog.Err(err))...)
			return outputs.failFile(file, err)
		}
		mlog.Info(t.ctx, "import file done", WrapLogFields(t, mlog.Strings("files", file.GetPaths()),
			mlog.Duration("dur", time.Since(start)))...)
		return nil
	}

	if source := req.GetSnapshotL0Source(); source != nil {
		futures := submitSnapshotReaders(outputs.ctx, outputs.cancel, t, len(req.GetFiles()),
			func(ctx context.Context, budget, bitmapBudget int64) (*binlog.SnapshotL0Deletes, error) {
				return readers.PrepareSnapshotDeletes(ctx, t.GetSchema(), req.GetFiles(), source, budget, bitmapBudget)
			},
			func(ctx context.Context, i int, rowBuffer, budget int64, shared *binlog.SnapshotL0Deletes) error {
				return fn(ctx, req.GetFiles()[i], rowBuffer, budget, shared)
			})
		return outputs.finish(futures, t.manager, t.GetTaskID(), t.metaCaches)
	}

	futures := make([]*conc.Future[any], 0, len(req.GetFiles()))
	for _, file := range req.GetFiles() {
		file := file
		f := GetExecPool().Submit(func() (any, error) {
			if err := outputs.ctx.Err(); err != nil {
				return nil, err
			}
			if file.GetSnapshotSource() != nil {
				rowBuffer, budget, release, err := reserveSnapshotRead(outputs.ctx, t.GetTaskID(), bufferSize)
				if err != nil {
					return nil, outputs.failFile(file, err)
				}
				defer func() {
					release()
					debug.FreeOSMemory()
				}()
				err = fn(outputs.ctx, file, rowBuffer, budget, nil)
				return err, err
			}
			err := fn(outputs.ctx, file, bufferSize, 0, nil)
			return err, err
		})
		futures = append(futures, f)
	}
	return outputs.finish(futures, t.manager, t.GetTaskID(), t.metaCaches)
}

func (t *ImportTask) newOutputs() *importOutputs {
	return newImportOutputs(t.ctx, t.req, taskcost.NewBudget(t.bufferBasis()), t.syncMgr, t.cm, t.importCipher, t.insertTask)
}

func (t *ImportTask) importFile(reader importutilv2.Reader, cur *importid.FileIDRange, outputs *importOutputs) error {
	for {
		if err := outputs.ctx.Err(); err != nil {
			return err
		}
		data, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		rowNum, _ := GetInsertDataRowCount(data, t.GetSchema())
		if rowNum == 0 {
			mlog.Info(t.ctx, "0 row was imported, the data may have been deleted", WrapLogFields(t)...)
			continue
		}
		// preimport normalized the same batches; the import task re-reads the
		// files, so fill missing struct sub-fields and re-check here
		err = NormalizeStructArrayFields(t.GetSchema(), data)
		if err != nil {
			return err
		}
		err = appendSystemFieldsDataWithCursor(t, data, rowNum, cur)
		if err != nil {
			return err
		}
		err = AppendNullableDefaultFieldsData(t.GetSchema(), data, rowNum)
		if err != nil {
			return err
		}
		err = FillDynamicData(t.GetSchema(), data, rowNum)
		if err != nil {
			return err
		}
		if !importutilv2.IsBackup(t.req.GetOptions()) {
			err = RunEmbeddingFunction(t, data)
			if err != nil {
				mlog.Warn(t.ctx, "run embedding function failed", WrapLogFields(t, mlog.Err(err))...)
				return err
			}
		}
		if err := t.submitRows(data, outputs); err != nil {
			return err
		}
	}
	return nil
}

func (t *ImportTask) submitRows(data *storage.InsertData, outputs *importOutputs) error {
	schema := typeutil.AppendSystemFields(t.GetSchema())
	src := NewRowBatch(schema, data)
	return RouteHashRows(schema, t.GetVchannels(), t.GetPartitionIDs(), data, nil, func(c, p int, rows []int) error {
		for len(rows) > 0 {
			if err := outputs.ctx.Err(); err != nil {
				return err
			}
			selected, size := src.Select(rows, outputs.spill.Share)
			id, err := t.picker.PickSegment(t.req.GetRequestSegments(), t.GetVchannels()[c], t.GetPartitionIDs()[p], size)
			if err != nil {
				return err
			}
			if err := outputs.append(id, size, func() (storage.Record, error) {
				return src.Record(selected, true)
			}); err != nil {
				return err
			}
			rows = rows[len(selected):]
		}
		return nil
	})
}

func (t *ImportTask) insertTask(segment *datapb.ImportRequestSegment, batch storage.OutputBatch) (*syncmgr.SyncTask, error) {
	pack := new(syncmgr.SyncPack).WithLevel(datapb.SegmentLevel_L1).WithInsertRecords(batch.Records)
	bm25Stats := make(map[int64]*storage.BM25Stats)
	for _, fn := range t.req.GetSchema().GetFunctions() {
		if fn.GetType() != schemapb.FunctionType_BM25 {
			continue
		}
		id := fn.GetOutputFieldIds()[0]
		stats := storage.NewBM25Stats()
		for _, record := range batch.Records {
			values := record.Column(id).(*array.Binary)
			for i := range values.Len() {
				stats.AppendBytes(values.Value(i))
			}
		}
		bm25Stats[id] = stats
	}
	pack.WithBM25Stats(bm25Stats)
	return NewSyncTask(t.allocator, t.metaCaches, segment, t.GetCollectionID(), pack, t.req.GetStorageConfig(), t.importCipher.Target)
}
