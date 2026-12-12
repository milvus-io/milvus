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
	"fmt"
	"io"
	"runtime/debug"
	"sync"
	"time"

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
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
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

	readers := importutilv2.NewReaderFactory(t.ctx, sourceCM, req.GetStorageConfig(), req.GetOptions(), t.importCipher.Source)

	fn := func(ctx context.Context, file *internalpb.ImportFile, rowBuffer, deleteBudget int64, shared *binlog.SnapshotL0Deletes) error {
		reader, err := readers.NewReader(ctx, t.GetSchema(), file, int(rowBuffer), deleteBudget, shared)
		if err != nil {
			mlog.Warn(t.ctx, "new reader failed", WrapLogFields(t, mlog.String("file", file.String()), mlog.Err(err))...)
			reason := fmt.Sprintf("error: %v, file: %s", err, file.String())
			t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(reason))
			return err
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
		err = t.importFile(reader, cur)
		if err != nil {
			mlog.Warn(t.ctx, "do import failed", WrapLogFields(t, mlog.String("file", file.String()), mlog.Err(err))...)
			reason := fmt.Sprintf("error: %v, file: %s", err, file.String())
			t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(reason))
			return err
		}
		mlog.Info(t.ctx, "import file done", WrapLogFields(t, mlog.Strings("files", file.GetPaths()),
			mlog.Duration("dur", time.Since(start)))...)
		return nil
	}

	if source := req.GetSnapshotL0Source(); source != nil {
		return executeSnapshotSharedRead(t.ctx, t, t.manager, len(req.GetFiles()),
			func(ctx context.Context, budget, bitmapBudget int64) (*binlog.SnapshotL0Deletes, error) {
				return readers.PrepareSnapshotDeletes(ctx, t.GetSchema(), req.GetFiles(), source, budget, bitmapBudget)
			},
			func(ctx context.Context, i int, rowBuffer, budget int64, shared *binlog.SnapshotL0Deletes) error {
				return fn(ctx, req.GetFiles()[i], rowBuffer, budget, shared)
			})
	}

	futures := make([]*conc.Future[any], 0, len(req.GetFiles()))
	for _, file := range req.GetFiles() {
		file := file
		f := GetExecPool().Submit(func() (any, error) {
			if file.GetSnapshotSource() != nil {
				rowBuffer, budget, release, err := reserveSnapshotRead(t.ctx, t.GetTaskID(), bufferSize)
				if err != nil {
					t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(err.Error()))
					return nil, err
				}
				defer func() {
					release()
					debug.FreeOSMemory()
				}()
				err = fn(t.ctx, file, rowBuffer, budget, nil)
				return err, err
			}
			err := fn(t.ctx, file, bufferSize, 0, nil)
			return err, err
		})
		futures = append(futures, f)
	}
	return futures
}

type importWrite struct {
	future  *conc.Future[struct{}]
	task    syncmgr.Task
	release func()
}

// finishImportWrites drains every submission even when reading or submitting
// failed. A file publishes its results only after every write succeeded.
func finishImportWrites(writes []importWrite, manager TaskManager, taskID int64, caches map[string]metacache.MetaCache, err error) error {
	for _, write := range writes {
		if e := write.future.Err(); err == nil {
			err = e
		}
		// A canceled submission may resolve without running its callbacks.
		if write.release != nil {
			write.release()
		}
	}
	if err != nil {
		return err
	}
	actions := make([]UpdateAction, 0, len(writes))
	for _, write := range writes {
		info, err := NewImportSegmentInfo(write.task, caches)
		if err != nil {
			return err
		}
		actions = append(actions, UpdateSegmentInfo(info))
	}
	if len(actions) > 0 {
		manager.Update(taskID, actions...)
	}
	return nil
}

// SyncManager serializes writes by segment ID. Files can share a segment,
// and one channel/partition pair can have multiple output segments.
func (t *ImportTask) writeBufferSize() int64 {
	outputs := len(t.req.GetRequestSegments())
	if outputs == 0 {
		outputs = len(t.GetVchannels()) * len(t.GetPartitionIDs())
	}
	return taskcost.NewBudget(t.bufferBasis()).WriteBufferBytes(outputs)
}

func (t *ImportTask) importFile(reader importutilv2.Reader, cur *importid.FileIDRange) (retErr error) {
	share := t.writeBufferSize()
	var writes []importWrite
	defer func() { retErr = finishImportWrites(writes, t.manager, t.GetTaskID(), t.metaCaches, retErr) }()

	for {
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
		if err := t.submitRows(data, share, &writes); err != nil {
			return err
		}
	}
	return nil
}

func (t *ImportTask) submitRows(data *storage.InsertData, share int64, writes *[]importWrite) error {
	schema := typeutil.AppendSystemFields(t.GetSchema())
	src := NewRowBatch(schema, data)
	return RouteHashRows(schema, t.GetVchannels(), t.GetPartitionIDs(), data, nil, func(c, p int, rows []int) error {
		for len(rows) > 0 {
			if err := t.ctx.Err(); err != nil {
				return err
			}
			write, n, err := t.submitWrite(t.GetVchannels()[c], t.GetPartitionIDs()[p], src, rows, share)
			if err != nil {
				return err
			}
			*writes = append(*writes, write)
			rows = rows[n:]
		}
		return nil
	})
}

func (t *ImportTask) submitWrite(channel string, partitionID int64, src *RowBatch, rows []int, share int64) (importWrite, int, error) {
	var (
		data *storage.InsertData
		size int64
		err  error
	)
	packed := t.req.GetStorageVersion() == storage.StorageV2 || t.req.GetStorageVersion() == storage.StorageV3
	if packed {
		rows, size = src.Select(rows, share)
	} else {
		data, size, err = src.Take(rows, share)
		if err != nil {
			return importWrite{}, 0, err
		}
		rows = rows[:data.GetRowNum()]
	}
	segmentID, err := t.picker.PickSegment(t.req.GetRequestSegments(), channel, partitionID, size)
	if err != nil {
		return importWrite{}, 0, err
	}
	bm25Stats := make(map[int64]*storage.BM25Stats)
	for _, fn := range t.req.GetSchema().GetFunctions() {
		if fn.GetType() == schemapb.FunctionType_BM25 {
			id := fn.GetOutputFieldIds()[0]
			stats := storage.NewBM25Stats()
			values := src.data.Data[id].(*storage.SparseFloatVectorFieldData).GetContents()
			for _, row := range rows {
				stats.AppendBytes(values[row])
			}
			bm25Stats[id] = stats
		}
	}
	task, err := NewSyncTask(t.allocator, t.metaCaches, t.req.GetTs(),
		segmentID, partitionID, t.GetCollectionID(), channel, data, nil,
		bm25Stats, t.req.GetStorageConfig(), t.importCipher.Target)
	if err != nil {
		return importWrite{}, 0, err
	}
	task.WithWriteBufferSize(share)
	write := importWrite{task: task}
	var callbacks []func(error) error
	if packed {
		rec, err := src.Record(rows, src.schema, true)
		if err != nil {
			return importWrite{}, 0, err
		}
		task.WithInsertRecord(rec)
		release := sync.OnceFunc(rec.Release)
		write.release = release
		callbacks = append(callbacks, func(err error) error {
			release()
			return err
		})
	}
	write.future, err = t.syncMgr.SyncDataWithChunkManager(t.ctx, task, t.cm, callbacks...)
	if err != nil {
		if write.release != nil {
			write.release()
		}
		return importWrite{}, 0, err
	}
	return write, len(rows), nil
}
