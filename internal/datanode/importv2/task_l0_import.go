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
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type L0ImportTask struct {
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

func NewL0ImportTask(req *datapb.ImportRequest,
	manager TaskManager,
	syncMgr syncmgr.SyncManager,
	cm storage.ChunkManager,
	resource taskcommon.Resource,
	cipher ...hookutil.ImportCipherContext,
) Task {
	ctx, cancel := context.WithCancel(context.Background())
	// Allocator for autoIDs and logIDs.
	alloc := allocator.NewLocalAllocator(req.GetIDRange().GetBegin(), req.GetIDRange().GetEnd())
	task := &L0ImportTask{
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
	task.metaCaches = NewMetaCache(req, storage.StorageV2, false)
	return task
}

func (t *L0ImportTask) GetType() TaskType {
	return L0ImportTaskType
}

func (t *L0ImportTask) GetPartitionIDs() []int64 {
	return t.req.GetPartitionIDs()
}

func (t *L0ImportTask) GetVchannels() []string {
	return t.req.GetVchannels()
}

func (t *L0ImportTask) GetSchema() *schemapb.CollectionSchema {
	return t.req.GetSchema()
}

func (t *L0ImportTask) GetSlots() int64 {
	return t.req.GetTaskSlot()
}

func (t *L0ImportTask) GetResource() taskcommon.Resource {
	return t.resource
}

func (t *L0ImportTask) budget() taskcost.Budget {
	return taskcost.NewBudget(taskcost.ImportReadBasis(t.req.GetReadBasisBytes(), t.resource.Memory))
}

func (t *L0ImportTask) GetBufferSize() int64 {
	return t.budget().ReadBatchBytes(len(t.req.GetFiles()))
}

func (t *L0ImportTask) Cancel() {
	t.cancel()
}

func (t *L0ImportTask) GetSegmentsInfo() []*datapb.ImportSegmentInfo {
	return lo.Values(t.segmentsInfo)
}

func (t *L0ImportTask) Clone() Task {
	infos := make(map[int64]*datapb.ImportSegmentInfo)
	for id, info := range t.segmentsInfo {
		infos[id] = typeutil.Clone(info)
	}
	// Share the running task's context instead of deriving a new one. The
	// goroutines started by Execute hold the original ctx, and taskManager
	// cancels whatever the map entry carries; a derived context would make
	// that cancellation a no-op on the work actually in flight.
	return &L0ImportTask{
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

func (t *L0ImportTask) Execute() []*conc.Future[any] {
	bufferSize := int(t.GetBufferSize())
	mlog.Info(t.ctx, "start to import l0", WrapLogFields(t,
		mlog.Int("bufferSize", bufferSize),
		mlog.Int64("taskSlot", t.GetSlots()),
		mlog.Any("files", t.req.GetFiles()),
		mlog.FieldSchema(t.GetSchema()),
	)...)
	t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_InProgress))

	req := t.req
	outputs := t.newOutputs()

	fn := func(file *internalpb.ImportFile) error {
		if err := outputs.ctx.Err(); err != nil {
			return err
		}
		pkField, err := typeutil.GetPrimaryFieldSchema(t.GetSchema())
		if err != nil {
			return err
		}

		// Parse ts parameters from options
		tsStart, tsEnd, err := importutilv2.ParseTimeRange(t.req.GetOptions())
		if err != nil {
			return err
		}

		reader, err := binlog.NewL0Reader(outputs.ctx, t.cm, t.req.GetStorageConfig(), pkField, file, bufferSize, tsStart, tsEnd,
			storage.WithPluginContext(t.importCipher.Source))
		if err != nil {
			return err
		}
		start := time.Now()
		err = t.importL0(reader, outputs)
		if err != nil {
			return err
		}
		mlog.Info(t.ctx, "l0 import done", WrapLogFields(t,
			mlog.Strings("l0 prefix", file.GetPaths()),
			mlog.Duration("dur", time.Since(start)))...)
		return nil
	}

	futures := make([]*conc.Future[any], 0, len(req.GetFiles()))
	for _, file := range req.GetFiles() {
		file := file
		f := GetExecPool().Submit(func() (any, error) {
			if err := fn(file); err != nil {
				mlog.Warn(t.ctx, "l0 import task execute failed", WrapLogFields(t, mlog.Any("file", file), mlog.Err(err))...)
				return nil, outputs.failFile(file, err)
			}
			return nil, nil
		})
		futures = append(futures, f)
	}
	return outputs.finish(futures, t.manager, t.GetTaskID(), t.metaCaches)
}

func (t *L0ImportTask) newOutputs() *importOutputs {
	return newImportOutputs(t.ctx, t.req, t.budget(), t.syncMgr, t.cm, t.importCipher, t.deleteTask)
}

func (t *L0ImportTask) importL0(reader binlog.L0Reader, outputs *importOutputs) error {
	for {
		if err := outputs.ctx.Err(); err != nil {
			return err
		}
		data, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		delData, err := HashDeleteDataWithRouting(t, data, t.req.GetShardRouting())
		if err != nil {
			return err
		}
		if err := t.syncDelete(delData, outputs); err != nil {
			return err
		}
	}
}

func (t *L0ImportTask) syncDelete(delData []*storage.DeleteData, outputs *importOutputs) error {
	for channelIdx, bucket := range delData {
		channel := t.GetVchannels()[channelIdx]
		for start := 0; start < len(bucket.Pks); {
			if err := outputs.ctx.Err(); err != nil {
				return err
			}
			rows, size := storage.DeleteBatchSize(bucket.Pks[start:], nil, outputs.spill.Share)
			end := start + rows
			partitionID := t.GetPartitionIDs()[0]
			segmentID, err := t.picker.PickSegment(t.req.GetRequestSegments(), channel, partitionID, size)
			if err != nil {
				return err
			}
			if err := outputs.append(segmentID, size, func() (storage.Record, error) {
				record, _, _, err := storage.BuildDeleteRecord(bucket.Pks[start:end], bucket.Tss[start:end])
				return record, err
			}); err != nil {
				return err
			}
			start = end
		}
	}
	return nil
}

func (t *L0ImportTask) deleteTask(segment *datapb.ImportRequestSegment, batch storage.OutputBatch) (*syncmgr.SyncTask, error) {
	pack := new(syncmgr.SyncPack).WithLevel(datapb.SegmentLevel_L0).WithDeleteBatch(batch)
	route, err := routing.ImportSegmentRoute(t.req.GetShardRouting(), segment.GetVchannel())
	if err != nil {
		return nil, err
	}
	return NewSyncTaskForChannel(t.allocator, t.metaCaches, segment, route.PhysicalWriteVChannel, t.GetCollectionID(), pack, t.req.GetStorageConfig(), t.importCipher.Target)
}
