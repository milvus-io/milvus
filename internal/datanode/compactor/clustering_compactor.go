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

package compactor

import (
	"context"
	"fmt"
	sio "io"
	"math"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.uber.org/atomic"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	expectedBinlogSize = 16 * 1024 * 1024
)

var _ Compactor = (*clusteringCompactionTask)(nil)

type clusteringCompactionTask struct {
	binlogIO   io.BinlogIO
	logIDAlloc allocator.Interface
	segIDAlloc allocator.Interface

	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
	tr          *timerecord.TimeRecorder
	mappingPool *conc.Pool[any]
	flushPool   *conc.Pool[any]

	plan *datapb.CompactionPlan

	// flush
	flushCount      *atomic.Int64
	pressureFlushMu sync.Mutex

	// metrics, don't use
	writtenRowNum *atomic.Int64

	// inner field
	collectionID       int64
	partitionID        int64
	currentTime        time.Time // for TTL
	clusteringKeyField *schemapb.FieldSchema
	primaryKeyField    *schemapb.FieldSchema

	ttlFieldID int64

	memoryLimit    int64
	bufferSize     int64
	readBasis      int64
	readBufferSize int64

	stable         *stableMapping
	clusterBuffers []*ClusterBuffer
	sortByFieldIDs []int64
	preserveSorted bool
	// scalar
	keyToBufferFunc func(interface{}) *ClusterBuffer
	// bm25
	bm25FieldIds []int64

	compactionParams compaction.Params

	// lobContext holds LOB compaction strategy decisions for TEXT columns
	lobContext *compaction.LOBCompactionContext
}

type ClusterBuffer struct {
	id                      int
	writer                  *MultiSegmentWriter
	builder                 *storage.RecordBuilder
	spill                   *storage.OutputSpill
	staged                  storage.OutputBuffer
	appendErr               error
	closed                  bool
	clusteringKeyFieldStats *storage.FieldStats

	lock sync.RWMutex
}

// Statistics describe the rows that survive filtering during mapping.
type clusterRows struct {
	rows  []int
	stats storage.FieldStats
}

func (b *ClusterBuffer) writeClusterRows(r storage.Record, group *clusterRows) error {
	b.lock.Lock()
	defer b.lock.Unlock()
	if group.stats.Min != nil && b.clusteringKeyFieldStats != nil {
		for _, bound := range []storage.ScalarFieldValue{group.stats.Min, group.stats.Max} {
			// A string returned by Arrow is borrowed until the next batch.
			if value, ok := bound.GetValue().(string); ok {
				bound = storage.NewScalarFieldValue(bound.Type(), strings.Clone(value))
			}
			b.clusteringKeyFieldStats.UpdateMinMax(bound)
		}
	}
	return b.appendSelected(r, group.rows)
}

func (b *ClusterBuffer) appendSelected(r storage.Record, rows []int) error {
	if b.appendErr != nil {
		return b.appendErr
	}
	if b.closed {
		return merr.WrapErrServiceInternalMsg("cannot write to closed clustering buffer")
	}
	if b.builder == nil {
		if b.writer.storageVersion == storage.StorageV3 {
			b.builder = storage.NewRecordBuilderWithFieldID(b.writer.schema)
		} else {
			b.builder = storage.NewRecordBuilder(b.writer.schema)
		}
	}
	for len(rows) > 0 {
		limit := b.writer.batchBytes
		if limit == 0 {
			limit = expectedBinlogSize
			if b.writer.binLogMaxSize > 0 && b.writer.binLogMaxSize < limit {
				limit = b.writer.binLogMaxSize
			}
		}
		remaining := limit - min(limit, b.builder.GetMemorySize())
		n, err := b.builder.SelectedRowsWithin(r, rows, remaining)
		if err == nil && n > 0 {
			err = b.builder.AppendSelected(r, rows[:n])
		}
		if err != nil {
			// A failed append may leave columns at different lengths.
			b.appendErr = err
			b.releaseBuilder()
			return err
		}
		rows = rows[n:]
		if len(rows) > 0 || b.builder.GetMemorySize() >= limit {
			if err := b.writeRecord(); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeRecord runs under b.lock on the shared path or on the buffer's owner.
func (b *ClusterBuffer) writeRecord() error {
	if b.appendErr != nil {
		return b.appendErr
	}
	if b.builder == nil || b.builder.GetRowNum() == 0 {
		return nil
	}
	size := b.builder.GetMemorySize()
	record := b.builder.Build()
	defer record.Release()
	var err error
	if b.spill != nil {
		err = b.staged.StageRecord(b.spill, record, int64(size))
	} else {
		err = b.writer.Write(record)
	}
	if err != nil {
		// Another mapping worker may reach this bucket before cancellation.
		// Keep the first write failure and reject every later row.
		b.appendErr = err
		b.releaseBuilder()
		return err
	}
	return nil
}

func (b *ClusterBuffer) Close() error {
	b.lock.Lock()
	defer b.lock.Unlock()
	defer b.releaseBuilder()
	if b.closed {
		return nil
	}
	defer func() { b.closed = true }()
	err := b.writeRecord()
	var closeErr error
	if err != nil {
		closeErr = b.writer.Abort()
	} else {
		closeErr = b.writer.Close()
	}
	// Keep the write/append failure as the primary cause while retaining any
	// close failure. Closing must release the writer even after a failed flush.
	return merr.Combine(closeErr, err)
}

func (b *ClusterBuffer) abortWithoutFlush() error {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.releaseBuilder()
	if b.closed {
		return nil
	}
	b.closed = true
	return b.writer.Close()
}

func (b *ClusterBuffer) releaseBuilder() {
	if b.builder != nil {
		b.builder.Release()
		b.builder = nil
	}
}

func (b *ClusterBuffer) GetCompactionSegments() []*datapb.CompactionSegment {
	b.lock.RLock()
	defer b.lock.RUnlock()
	return b.writer.GetCompactionSegments()
}

func (b *ClusterBuffer) WriteRecord(r storage.Record, row int) error {
	var singleRow [1]int
	singleRow[0] = row
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.appendSelected(r, singleRow[:])
}

func (b *ClusterBuffer) FlushChunk() error {
	b.lock.Lock()
	defer b.lock.Unlock()
	if err := b.writeRecord(); err != nil {
		return err
	}
	return b.writer.FlushChunk()
}

func (b *ClusterBuffer) GetBufferSize() uint64 { return b.pressureBytes(false) }

func (b *ClusterBuffer) pressureBytes(global bool) uint64 {
	b.lock.RLock()
	defer b.lock.RUnlock()
	var size uint64
	// Packed multipart buffers cannot be released by FlushChunk. Their
	// resident space is reserved separately by the stable mapping window.
	if !global || b.writer.storageVersion == storage.StorageV1 {
		size = b.writer.GetBufferUncompressed()
	}
	if b.builder != nil {
		size += b.builder.GetMemorySize()
	}
	return size
}
func newClusterBuffer(id int, writer *MultiSegmentWriter, clusteringKeyFieldStats *storage.FieldStats) *ClusterBuffer {
	return &ClusterBuffer{
		id:                      id,
		writer:                  writer,
		clusteringKeyFieldStats: clusteringKeyFieldStats,
		lock:                    sync.RWMutex{},
	}
}

func NewClusteringCompactionTask(
	ctx context.Context,
	binlogIO io.BinlogIO,
	plan *datapb.CompactionPlan,
	compactionParams compaction.Params,
) *clusteringCompactionTask {
	ctx, cancel := context.WithCancel(ctx)
	return &clusteringCompactionTask{
		ctx:              ctx,
		cancel:           cancel,
		binlogIO:         binlogIO,
		plan:             plan,
		tr:               timerecord.NewTimeRecorder("clustering_compaction"),
		done:             make(chan struct{}, 1),
		clusterBuffers:   make([]*ClusterBuffer, 0),
		flushCount:       atomic.NewInt64(0),
		writtenRowNum:    atomic.NewInt64(0),
		compactionParams: compactionParams,
	}
}

func (t *clusteringCompactionTask) Complete() {
	t.done <- struct{}{}
}

func (t *clusteringCompactionTask) Stop() {
	t.cancel()
	<-t.done
}

func (t *clusteringCompactionTask) GetPlanID() typeutil.UniqueID {
	return t.plan.GetPlanID()
}

func (t *clusteringCompactionTask) GetChannelName() string {
	return t.plan.GetChannel()
}

func (t *clusteringCompactionTask) GetCompactionType() datapb.CompactionType {
	return t.plan.GetType()
}

func (t *clusteringCompactionTask) GetCollection() int64 {
	return t.plan.GetSegmentBinlogs()[0].GetCollectionID()
}

func (t *clusteringCompactionTask) init() error {
	if t.plan.GetType() != datapb.CompactionType_ClusteringCompaction &&
		t.plan.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
		return merr.WrapErrIllegalCompactionPlan("illegal compaction type")
	}

	if len(t.plan.GetSegmentBinlogs()) == 0 {
		return merr.WrapErrIllegalCompactionPlan("empty segment binlogs")
	}
	t.collectionID = t.GetCollection()
	t.partitionID = t.plan.GetSegmentBinlogs()[0].GetPartitionID()

	logIDAlloc := allocator.NewLocalAllocator(t.plan.GetPreAllocatedLogIDs().GetBegin(), t.plan.GetPreAllocatedLogIDs().GetEnd())
	segIDAlloc := allocator.NewLocalAllocator(t.plan.GetPreAllocatedSegmentIDs().GetBegin(), t.plan.GetPreAllocatedSegmentIDs().GetEnd())
	mlog.Info(context.TODO(), "segment ID range", mlog.Int64("begin", t.plan.GetPreAllocatedSegmentIDs().GetBegin()), mlog.Int64("end", t.plan.GetPreAllocatedSegmentIDs().GetEnd()))
	t.logIDAlloc = logIDAlloc
	t.segIDAlloc = segIDAlloc

	var pkField, clusteringKeyField *schemapb.FieldSchema
	if t.plan.Schema == nil {
		return merr.WrapErrIllegalCompactionPlan("empty schema in compactionPlan")
	}
	for _, field := range t.plan.Schema.Fields {
		if field.GetIsPrimaryKey() && field.GetFieldID() >= 100 && typeutil.IsPrimaryFieldType(field.GetDataType()) {
			pkField = field
		}
		if field.GetFieldID() == t.plan.GetClusteringKeyField() {
			clusteringKeyField = field
		}
	}
	// Required fields are an internal plan contract, so missing fields use
	// ServiceInternal. The nil-schema check retains its legacy error code.
	if pkField == nil {
		return merr.WrapErrServiceInternalMsg("no primary key field found")
	}
	if clusteringKeyField == nil {
		return merr.WrapErrServiceInternalMsg("clustering key field %d not found in compaction schema", t.plan.GetClusteringKeyField())
	}

	for _, function := range t.plan.Schema.Functions {
		if function.GetType() == schemapb.FunctionType_BM25 {
			t.bm25FieldIds = append(t.bm25FieldIds, function.GetOutputFieldIds()[0])
		}
	}

	t.primaryKeyField = pkField
	t.clusteringKeyField = clusteringKeyField
	t.ttlFieldID = getTTLFieldID(t.plan.GetSchema())
	if sortFields, sErr := resolveClusterSortFieldIDs(t.plan.GetSchema(), pkField); sErr == nil {
		t.sortByFieldIDs = sortFields
	}
	if t.plan.GetType() == datapb.CompactionType_ClusterShuffleCompaction {
		cmek, cErr := isCompactionPlanCMEKEnabled(t.plan, t.collectionID)
		if cErr != nil {
			return cErr
		}
		if cmek {
			return merr.WrapErrParameterInvalidMsg("cluster index does not support CMEK-encrypted collections yet")
		}
	}
	if t.plan.GetType() == datapb.CompactionType_ClusteringCompaction {
		if typeutil.IsVectorType(t.clusteringKeyField.DataType) {
			return merr.WrapErrDataIntegrityMsg("vector clustering plan %d must use ClusterShuffleCompaction instead of legacy ClusteringCompaction", t.plan.GetPlanID())
		}
		if t.clusteringKeyField.GetDataType() == schemapb.DataType_Bool {
			return merr.WrapErrIllegalCompactionPlanMsg("bool clustering key plan %d must use ClusterShuffleCompaction instead of legacy ClusteringCompaction", t.plan.GetPlanID())
		}
		if t.plan.GetRouteSnapshot() != nil || t.plan.GetSpecialClusterGroupId() > 0 {
			return merr.WrapErrIllegalCompactionPlanMsg("cluster snapshot plan %d must use ClusterShuffleCompaction instead of legacy ClusteringCompaction", t.plan.GetPlanID())
		}
		for _, seg := range t.plan.GetSegmentBinlogs() {
			if clusterutil.HasClusterOwnership(seg) {
				return merr.WrapErrIllegalCompactionPlanMsg(
					"cluster-owned L2 segment %d in plan %d must use ClusterShuffleCompaction instead of legacy ClusteringCompaction",
					seg.GetSegmentID(), t.plan.GetPlanID(),
				)
			}
		}
	}
	t.currentTime = time.Now()
	t.readBasis = compactionReadBasis(t.plan)
	t.memoryLimit = max(1, t.getMemoryLimit())

	workerPoolSize := t.getWorkerPoolSize()
	t.bufferSize = max(1, int64(float64(t.memoryLimit)*0.2/float64(workerPoolSize)))
	t.readBufferSize = taskcost.NewBudget(t.readBasis).ReadBatchBytes(min(workerPoolSize, len(t.plan.GetSegmentBinlogs())))
	t.mappingPool = conc.NewPool[any](workerPoolSize)
	t.flushPool = conc.NewPool[any](workerPoolSize)

	mlog.Info(context.TODO(), "clustering compaction task initialized", mlog.Int64("read_basis_bytes", t.readBasis), mlog.Int("worker_pool_size", workerPoolSize))
	return nil
}

func (t *clusteringCompactionTask) Compact() (*datapb.CompactionPlanResult, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(t.ctx, fmt.Sprintf("clusteringCompaction-%d", t.GetPlanID()))
	defer span.End()
	// 0, verify and init
	err := t.init()
	if err != nil {
		mlog.Error(context.TODO(), "compaction task init failed", mlog.Err(err))
		return nil, err
	}

	defer t.cleanUp(ctx)

	// 0.5, init LOB compaction context for TEXT columns (if any)
	if err := t.initLOBCompactionContext(ctx); err != nil {
		mlog.Error(context.TODO(), "failed to init LOB compaction context", mlog.Err(err))
		return nil, err
	}

	if !funcutil.CheckCtxValid(ctx) {
		mlog.Warn(context.TODO(), "compact wrong, task context done or timeout")
		return nil, ctx.Err()
	}
	// 1, decompose binlogs as preparation for later mapping
	if err := binlog.DecompressCompactionBinlogsWithRootPath(t.compactionParams.StorageConfig.GetRootPath(), t.plan.SegmentBinlogs); err != nil {
		mlog.Warn(context.TODO(), "compact wrong, fail to decompress compaction binlogs", mlog.Err(err))
		return nil, err
	}

	// 2, prepare ClusterShuffleCompaction mapping (Vector/Scalar) or legacy scalar clustering.
	if t.plan.GetType() == datapb.CompactionType_ClusterShuffleCompaction {
		if err := t.prepareClusterShuffle(ctx); err != nil {
			return nil, err
		}
	} else {
		if err := t.getScalarAnalyzeResult(ctx); err != nil {
			mlog.Error(context.TODO(), "failed in analyze scalar", mlog.Err(err))
			return nil, err
		}
	}

	// 3, mapping
	mlog.Info(context.TODO(), "Clustering compaction start mapping", mlog.Int("bufferNum", len(t.clusterBuffers)))
	var uploadSegments []*datapb.CompactionSegment
	if t.stable != nil {
		uploadSegments, err = t.mapStableSinglePass(ctx)
	} else {
		var partitionStats *storage.PartitionStatsSnapshot
		uploadSegments, partitionStats, err = t.mapping(ctx)
		if err == nil {
			err = t.uploadPartitionStats(ctx, t.collectionID, t.partitionID, partitionStats)
		}
	}
	if err != nil {
		return nil, err
	}

	// 5, assemble CompactionPlanResult
	planResult := &datapb.CompactionPlanResult{
		State:    datapb.CompactionTaskState_completed,
		PlanID:   t.GetPlanID(),
		Segments: uploadSegments,
		Type:     t.plan.GetType(),
		Channel:  t.plan.GetChannel(),
	}
	if t.stable != nil {
		if !t.stable.isScalar && t.stable.deltaAcc != nil {
			deltaLogID, dErr := uploadVectorPlanDeltaParquet(
				ctx,
				t.binlogIO.Upload,
				t.logIDAlloc,
				t.compactionParams.StorageConfig.GetRootPath(),
				t.stable.scope,
				t.stable.deltaAcc,
				planResult.GetPlanID(),
			)
			if dErr != nil {
				return nil, dErr
			}
			planResult.ClusterDeltaLogId = deltaLogID
		}
		planResult.GroupRowDeltas = pruneZeroDeltaMap(t.stable.groupRowDeltas)
		planResult.ChangedRows = t.stable.changedRows
		mlog.Info(ctx, "ClusterShuffleCompaction finished",
			mlog.Int64("planID", t.GetPlanID()),
			mlog.Bool("isScalar", t.stable.isScalar),
			mlog.Bool("preserveSorted", t.preserveSorted),
			mlog.Int("inputSegments", len(t.plan.GetSegmentBinlogs())),
			mlog.Int("outputSegments", len(uploadSegments)),
			mlog.Int64("writtenRows", t.writtenRowNum.Load()),
			mlog.Duration("elapse", t.tr.ElapseSpan()))
	} else {
		mlog.Info(context.TODO(), "Clustering compaction finished", mlog.Duration("elapse", t.tr.ElapseSpan()))
	}
	// clear the buffer cache
	t.keyToBufferFunc = nil
	return planResult, nil
}

func (t *clusteringCompactionTask) getScalarAnalyzeResult(ctx context.Context) error {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, fmt.Sprintf("getScalarAnalyzeResult-%d", t.GetPlanID()))
	defer span.End()
	counts, err := t.scalarAnalyze(ctx)
	if err != nil {
		return err
	}
	upper := t.scalarBucketBounds(counts)
	var nullBuffer *ClusterBuffer
	count := len(upper)
	if counts[nil] > 0 {
		count++
	}
	for id := range count {
		stats, err := storage.NewFieldStats(t.clusteringKeyField.FieldID, t.clusteringKeyField.DataType, 0)
		if err != nil {
			return err
		}
		writer, err := t.newBucketWriter(ctx)
		if err != nil {
			return err
		}
		buffer := newClusterBuffer(id, writer, stats)
		t.clusterBuffers = append(t.clusterBuffers, buffer)
		if id == len(upper) {
			nullBuffer = buffer
		}
	}
	t.keyToBufferFunc = func(key any) *ClusterBuffer {
		if key == nil {
			return nullBuffer
		}
		if len(upper) == 0 {
			return nil
		}
		value := storage.NewScalarFieldValue(t.clusteringKeyField.DataType, key)
		index := sort.Search(len(upper)-1, func(i int) bool { return value.LE(upper[i]) })
		return t.clusterBuffers[index]
	}
	return nil
}

// Plan the partition layout from the output target. The input-dependent
// buffer budget only determines how often each bucket flushes.
func (t *clusteringCompactionTask) bucketLimit() int64 {
	return max(1, compactionTargetSegmentSize(t.plan)/expectedBinlogSize)
}

// mapping read and split input segments into buffers
func (t *clusteringCompactionTask) mapping(ctx context.Context,
) ([]*datapb.CompactionSegment, *storage.PartitionStatsSnapshot, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, fmt.Sprintf("mapping-%d", t.GetPlanID()))
	defer span.End()
	mapStart := time.Now()
	if t.stable == nil {
		// The completed plan includes scalar null buckets and grouped centroids.
		plan := taskcost.NewBudget(t.readBasis).Writers(len(t.clusterBuffers), false)
		spill := storage.OutputSpill{Share: plan.Share, Encrypted: encryptedCompaction(t.plan)}
		defer spill.Close()
		for _, buffer := range t.clusterBuffers {
			buffer.writer.setWriteBudget(plan.Share)
			if plan.Stage {
				buffer.spill = &spill
			}
		}
		if err := t.forEachSegment(ctx, t.mappingSegment); err != nil {
			return nil, nil, err
		}
		if err := t.flushAll(ctx, &spill, plan); err != nil {
			return nil, nil, err
		}
	} else {
		inputSegments := t.plan.GetSegmentBinlogs()
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		if t.preserveSorted {
			if err := t.mapSegmentsSorted(ctx, inputSegments); err != nil {
				return nil, nil, err
			}
		} else {
			futures := make([]*conc.Future[any], 0, len(inputSegments))
			for _, segment := range inputSegments {
				future := t.mappingPool.Submit(func() (any, error) {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					err := t.mappingSegment(ctx, segment)
					if err != nil {
						cancel(err)
					}
					return struct{}{}, err
				})
				futures = append(futures, future)
			}
			// Join every worker before Compact's deferred cleanup releases shared buffers.
			if err := conc.BlockOnAll(futures...); err != nil {
				if cause := context.Cause(ctx); cause != nil {
					return nil, nil, cause
				}
				return nil, nil, err
			}
		}
		if err := t.flushAllStable(); err != nil {
			return nil, nil, err
		}
	}

	resultSegments := make([]*datapb.CompactionSegment, 0)
	resultPartitionStats := &storage.PartitionStatsSnapshot{
		SegmentStats: make(map[typeutil.UniqueID]storage.SegmentStats),
	}
	for _, buffer := range t.clusterBuffers {
		segments := buffer.GetCompactionSegments()
		mlog.Debug(context.TODO(), "compaction segments", mlog.Any("segments", segments))
		resultSegments = append(resultSegments, segments...)

		if t.stable != nil {
			continue
		}
		for _, segment := range segments {
			segmentStats := storage.SegmentStats{
				FieldStats: []storage.FieldStats{buffer.clusteringKeyFieldStats.Clone()},
				NumRows:    int(segment.NumOfRows),
			}
			resultPartitionStats.SegmentStats[segment.SegmentID] = segmentStats
			mlog.Debug(context.TODO(), "compaction segment partitioning stats", mlog.Int64("segmentID", segment.SegmentID), mlog.Any("stats", segmentStats))
		}
	}

	mlog.Info(context.TODO(), "mapping end",
		mlog.Int64("collectionID", t.GetCollection()),
		mlog.Int64("partitionID", t.partitionID),
		mlog.Int("segmentFrom", len(t.plan.GetSegmentBinlogs())),
		mlog.Int("segmentTo", len(resultSegments)),
		mlog.Duration("elapse", time.Since(mapStart)))

	return resultSegments, resultPartitionStats, nil
}

func (t *clusteringCompactionTask) forEachSegment(
	ctx context.Context,
	process func(context.Context, *datapb.CompactionSegmentBinlogs) error,
) error {
	inputSegments := t.plan.GetSegmentBinlogs()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	futures := make([]*conc.Future[any], 0, len(inputSegments))
	for _, segment := range inputSegments {
		if ctx.Err() != nil {
			break
		}
		future := t.mappingPool.Submit(func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			err := process(ctx, segment)
			if err != nil {
				cancel(err)
			}
			return struct{}{}, err
		})
		futures = append(futures, future)
	}
	// Join every worker before Compact's deferred cleanup releases shared buffers.
	err := conc.BlockOnAll(futures...)
	// A canceled sibling may be joined before the worker that failed.
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func (t *clusteringCompactionTask) getBufferTotalUsedMemorySize() int64 {
	var totalBufferSize int64 = 0
	for _, buffer := range t.clusterBuffers {
		totalBufferSize = totalBufferSize + int64(buffer.pressureBytes(t.stable != nil))
	}
	return totalBufferSize
}

// read insert log of one segment, mappingSegment into buckets according to clusteringKey. flush data to file when necessary
func (t *clusteringCompactionTask) mappingSegment(
	ctx context.Context,
	segment *datapb.CompactionSegmentBinlogs,
) error {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, fmt.Sprintf("mappingSegment-%d-%d", t.GetPlanID(), segment.GetSegmentID()))
	defer span.End()
	mlog.Info(context.TODO(), "mapping segment start")
	processStart := time.Now()
	var remained int64 = 0

	options := []storage.RwOption{
		storage.WithBufferSize(t.readBufferSize),
		storage.WithDownloader(t.binlogIO.Download),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
	}
	delta, err := compaction.ComposeDeleteFromDeltalogs(ctx, t.primaryKeyField.DataType, segment, options...)
	if err != nil {
		return err
	}
	entityFilter := compaction.NewEntityFilter(delta, t.plan.GetCollectionTtl(), t.currentTime, segment.GetCommitTimestamp())

	var rr storage.RecordReader
	if t.stable == nil {
		rr, err = t.openClusteringSegment(ctx, segment)
		if err != nil {
			return err
		}
	} else {
		readerBudget := max(int64(1), t.bufferSize/2)
		textDecodeConfigs, tErr := t.lobContext.GetSourceTextColumnConfigs(segment.GetManifest())
		if tErr != nil {
			return tErr
		}
		readCtx := ctx
		if t.stable.specialGID > 0 {
			readCtx = withSpecialClusterGroupID(ctx, t.stable.specialGID)
		}
		var existingFields map[int64]struct{}
		rr, existingFields, err = newTextDecodedCompactionSegmentRecordReader(readCtx, segment, t.plan.Schema, t.compactionParams.StorageConfig, textDecodeConfigs,
			storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
				return t.binlogIO.Download(ctx, paths)
			}),
			storage.WithCollectionID(t.GetCollection()),
			storage.WithVersion(segment.StorageVersion),
			storage.WithBufferSize(readerBudget),
			storage.WithStorageConfig(t.compactionParams.StorageConfig),
		)
		if err != nil {
			if err == sio.EOF {
				return nil
			}
			mlog.Warn(context.TODO(), "new binlog record reader wrong", mlog.Err(err))
			return err
		}
		materializer, mErr := NewRecordMaterializer(t.plan.Schema, t.plan.Schema.GetFunctions(), existingFields)
		if mErr != nil {
			rr.Close()
			mlog.Warn(ctx, "new record materializer wrong", mlog.Err(mErr))
			return mErr
		}
		rr = newMaterializedRecordReader(rr, materializer)
		rr = wrapReaderWithTimestampOverwrite(rr, segment.GetCommitTimestamp())
	}
	isVectorStable := t.stable != nil && !t.stable.isScalar
	isScalarStable := t.stable != nil && t.stable.isScalar
	isInputL2 := segment.GetClusterGroupId() > 0
	isNormalVecL2 := isInputL2 && isVectorStable && (t.stable.specialGID <= 0 || segment.GetClusterGroupId() != t.stable.specialGID)

	var segDelta *clusterutil.PlanDeltaAccumulator
	var segGroupDeltas map[int64]int64
	var segChangedRows int64
	if t.stable != nil {
		segGroupDeltas = make(map[int64]int64)
		if isVectorStable && t.stable.deltaAcc != nil {
			segDelta, err = clusterutil.NewPlanDeltaAccumulator(t.stable.dtype, t.stable.dim, t.stable.metricType)
			if err != nil {
				rr.Close()
				return err
			}
		}
	}
	defer rr.Close()

	hasTTLField := t.ttlFieldID >= common.StartOfUserFieldID
	var ttlField *schemapb.FieldSchema
	if hasTTLField {
		ttlField = typeutil.GetField(t.plan.Schema, t.ttlFieldID)
	}

	offset := int64(-1)
	done := ctx.Done()
	for {
		select {
		case <-done:
			return ctx.Err()
		default:
		}
		r, err := rr.Next()
		if err != nil {
			if err == sio.EOF {
				break
			}
			mlog.Warn(context.TODO(), "compact wrong, failed to iter through data", mlog.Err(err))
			return err
		}
		if r.Len() == 0 {
			continue
		}

		var groups []int64
		var clusterData *storage.VectorClusterRecordData
		if isVectorStable {
			groups, clusterData, err = t.stable.assignVectorBatch(ctx, segment.GetSegmentID(), segment.GetClusterGroupId(), r, t.clusteringKeyField.GetFieldID())
			if err != nil {
				return err
			}
		}
		var recordsByGroup map[int64]storage.Record
		if isVectorStable {
			recordsByGroup = make(map[int64]storage.Record)
		}
		// clusteringScalarValue checks nil columns for PK, TTL, and scalar
		// clustering keys; their lookup booleans are intentionally ignored.
		// Timestamp is read directly, so validate its presence and type here.
		pkColumn, _ := storage.TryRecordColumn(r, t.primaryKeyField.GetFieldID())
		ts, exists := storage.TryRecordColumn(r, common.TimeStampField)
		tsColumn, ok := ts.(*array.Int64)
		if !exists || !ok {
			return merr.WrapErrServiceInternalMsg("timestamp field is not an int64 column in clustering compaction record")
		}
		var ttlColumn, clusteringKeyColumn arrow.Array
		if hasTTLField {
			ttlColumn, _ = storage.TryRecordColumn(r, t.ttlFieldID)
		}
		if t.stable == nil || isScalarStable {
			clusteringKeyColumn, _ = storage.TryRecordColumn(r, t.clusteringKeyField.GetFieldID())
		}
		var rowsByBuffer map[*ClusterBuffer]*clusterRows
		if t.stable == nil {
			rowsByBuffer = make(map[*ClusterBuffer]*clusterRows, len(t.clusterBuffers))
		}
		var deltaVecCol arrow.Array
		var oldClusterData *storage.VectorClusterRecordData
		if isVectorStable {
			deltaVecCol, _ = storage.TryRecordColumn(r, t.clusteringKeyField.GetFieldID())
			if isNormalVecL2 {
				oldClusterData = storage.GetRecordVectorClusterData(r)
				if oldClusterData == nil || len(oldClusterData.Stats.ClusterIDs) != r.Len() {
					return merr.WrapErrDataIntegrityMsg("normal Vector L2 segment %d missing MCLV during ClusterShuffle", segment.GetSegmentID())
				}
			}
		}
		for row := 0; row < r.Len(); row++ {
			select {
			case <-done:
				return ctx.Err()
			default:
			}
			offset++
			pk, err := clusteringScalarValue(pkColumn, t.primaryKeyField, row)
			if err != nil {
				return err
			}
			expireTs := int64(-1)
			if hasTTLField {
				value, err := clusteringScalarValue(ttlColumn, ttlField, row)
				if err != nil {
					return err
				}
				if timestamp, ok := value.(int64); ok {
					expireTs = timestamp
				}
			}
			if entityFilter.Filtered(pk, uint64(tsColumn.Value(row)), expireTs) {
				if t.stable != nil && isInputL2 {
					segChangedRows++
					srcGID := segment.GetClusterGroupId()
					if isNormalVecL2 {
						rawVec, isNull, vErr := extractCompactionDenseVector(deltaVecCol, row, t.stable.vecByteWidth)
						if vErr != nil {
							return vErr
						}
						if isNull {
							return merr.WrapErrDataIntegrityMsg("unexpected NULL vector in normal Vector L2 segment %d", segment.GetSegmentID())
						}
						oldKey := clusterutil.ClusterKey{
							GroupID:   srcGID,
							ClusterID: oldClusterData.Stats.ClusterIDs[row],
						}
						if err := segDelta.AddRawVector(oldKey, rawVec, -1); err != nil {
							return err
						}
					} else {
						segGroupDeltas[srcGID]--
					}
				}
				continue
			}

			var dstGID int64
			var dstCID int32
			var scalarKey any
			if isVectorStable {
				dstGID = groups[row]
				dstCID = clusterData.Stats.ClusterIDs[row]
				rawVec, _, vErr := extractCompactionDenseVector(deltaVecCol, row, t.stable.vecByteWidth)
				if vErr != nil {
					return vErr
				}
				if !isInputL2 {
					segChangedRows++
					if dstGID != t.stable.specialGID {
						if err := segDelta.AddRawVector(clusterutil.ClusterKey{GroupID: dstGID, ClusterID: dstCID}, rawVec, +1); err != nil {
							return err
						}
					} else {
						segGroupDeltas[dstGID]++
					}
				} else if isNormalVecL2 {
					oldKey := clusterutil.ClusterKey{
						GroupID:   segment.GetClusterGroupId(),
						ClusterID: oldClusterData.Stats.ClusterIDs[row],
					}
					if dstGID == t.stable.specialGID {
						if err := segDelta.AddRawVector(oldKey, rawVec, -1); err != nil {
							return err
						}
						segGroupDeltas[dstGID]++
					} else if newKey := (clusterutil.ClusterKey{GroupID: dstGID, ClusterID: dstCID}); newKey != oldKey {
						if err := segDelta.AddRawVector(oldKey, rawVec, -1); err != nil {
							return err
						}
						if err := segDelta.AddRawVector(newKey, rawVec, +1); err != nil {
							return err
						}
					}
				}
			} else if isScalarStable {
				scalarKey, err = clusteringScalarValue(clusteringKeyColumn, t.clusteringKeyField, row)
				if err != nil {
					return err
				}
				if scalarKey == nil && t.stable.scalarNullGID <= 0 {
					return merr.WrapErrDataIntegrityMsg(
						"NULL scalar clustering key encountered on segment %d without is_null_group group in snapshot v%d",
						segment.GetSegmentID(), t.stable.snapshotVersion,
					)
				}
				_, dstGID, err = clusterutil.FindScalarGroupWithNullGroup(
					t.clusteringKeyField.GetDataType(), t.stable.scalarRanges, t.stable.scalarNullGID, scalarKey,
				)
				if err != nil {
					return err
				}
				if !isInputL2 {
					segChangedRows++
					segGroupDeltas[dstGID]++
				} else if dstGID != segment.GetClusterGroupId() {
					srcGID := segment.GetClusterGroupId()
					segGroupDeltas[srcGID]--
					segGroupDeltas[dstGID]++
				}
			}

			var clusterBuffer *ClusterBuffer
			var key any
			record := r
			if isVectorStable {
				g := dstGID
				clusterBuffer = t.stable.groups[g]
				if g != t.stable.specialGID {
					record = recordsByGroup[g]
					if record == nil {
						d := *clusterData
						d.GroupID = g
						record, err = storage.WithRecordVectorClusterData(r, &d)
						if err != nil {
							return err
						}
						recordsByGroup[g] = record
					}
				}
			} else if isScalarStable {
				clusterBuffer = t.stable.groups[dstGID]
				if clusterBuffer == nil {
					return merr.WrapErrDataIntegrityMsg("scalar range routed to unknown group %d", dstGID)
				}
			} else {
				key, err = clusteringScalarValue(clusteringKeyColumn, t.clusteringKeyField, row)
				if err != nil {
					return err
				}
				clusterBuffer = t.keyToBufferFunc(key)
			}
			if t.stable == nil {
				if clusterBuffer == nil {
					return merr.WrapErrDataIntegrityMsg("invalid clustering centroid at source offset %d", offset)
				}
				group := rowsByBuffer[clusterBuffer]
				if group == nil {
					group = &clusterRows{}
					rowsByBuffer[clusterBuffer] = group
				}
				group.rows = append(group.rows, row)
				if key != nil {
					group.stats.UpdateMinMax(storage.NewScalarFieldValue(t.clusteringKeyField.DataType, key))
				}
			} else {
				if err := clusterBuffer.WriteRecord(record, row); err != nil {
					return err
				}
				if (remained+1)%100 == 0 && t.getBufferTotalUsedMemorySize() > t.getMemoryBufferHighWatermark() {
					if err := t.flushLargestBuffers(ctx); err != nil {
						return err
					}
				}
			}
			t.writtenRowNum.Inc()
			remained++
		}
		if len(rowsByBuffer) > 1 {
			// NullN can populate a lazy count on sliced Arrow columns. Do it
			// before the bucket workers share this input.
			for _, field := range typeutil.GetAllFieldSchemas(t.plan.GetSchema()) {
				if col, ok := storage.TryRecordColumn(r, field.GetFieldID()); ok {
					col.NullN()
				}
			}
		}
		if len(rowsByBuffer) == 1 {
			for buffer, rows := range rowsByBuffer {
				if err := buffer.writeClusterRows(r, rows); err != nil {
					return err
				}
			}
		} else if len(rowsByBuffer) > 1 {
			var g errgroup.Group
			for buffer, rows := range rowsByBuffer {
				g.Go(func() error {
					return buffer.writeClusterRows(r, rows)
				})
			}
			if err := g.Wait(); err != nil {
				return err
			}
		}
	}

	if t.stable != nil {
		if err := t.stable.mergeSegmentAccounting(segDelta, segGroupDeltas, segChangedRows); err != nil {
			return err
		}
	}
	missing := entityFilter.GetMissingDeleteCount()

	mlog.Info(context.TODO(), "mapping segment end",
		mlog.Int64("remained_entities", remained),
		mlog.Int("deleted_entities", entityFilter.GetDeletedCount()),
		mlog.Int("expired_entities", entityFilter.GetExpiredCount()),
		mlog.Int("deltalog deletes", entityFilter.GetDeltalogDeleteCount()),
		mlog.Int("missing deletes", missing),
		mlog.Int64("written_row_num", t.writtenRowNum.Load()),
		mlog.Duration("elapse", time.Since(processStart)))

	if t.stable != nil || (len(t.clusterBuffers) > 0 && t.clusterBuffers[0].id == 0) {
		metrics.DataNodeCompactionDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(entityFilter.GetDeltalogDeleteCount()))
		metrics.DataNodeCompactionMissingDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(missing))
	}
	return nil
}

func (t *clusteringCompactionTask) openClusteringSegment(ctx context.Context, segment *datapb.CompactionSegmentBinlogs) (storage.RecordReader, error) {
	textDecodeConfigs, err := t.lobContext.GetSourceTextColumnConfigs(segment.GetManifest())
	if err != nil {
		return nil, err
	}
	rr, existingFields, err := newTextDecodedCompactionSegmentRecordReader(ctx, segment, t.plan.Schema, t.compactionParams.StorageConfig, textDecodeConfigs,
		storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
			return t.binlogIO.Download(ctx, paths)
		}),
		storage.WithCollectionID(t.GetCollection()),
		storage.WithVersion(segment.StorageVersion),
		storage.WithBufferSize(t.readBufferSize),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
	)
	if err != nil {
		mlog.Warn(context.TODO(), "new binlog record reader wrong", mlog.Err(err))
		return nil, err
	}
	materializer, err := NewRecordMaterializer(t.plan.Schema, t.plan.Schema.GetFunctions(), existingFields)
	if err != nil {
		rr.Close()
		mlog.Warn(ctx, "new record materializer wrong", mlog.Err(err))
		return nil, err
	}
	rr = newMaterializedRecordReader(rr, materializer)
	rr = wrapReaderWithTimestampOverwrite(rr, segment.GetCommitTimestamp())
	return rr, nil
}

// clusteringScalarValue reads only the routing/filter columns. Keep null and
// default-value semantics consistent with the scalar analysis deserializer.
func clusteringScalarValue(column arrow.Array, field *schemapb.FieldSchema, row int) (any, error) {
	if column == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing required column for field %d in clustering compaction", field.GetFieldID())
	}
	if column.IsNull(row) {
		if field.GetDefaultValue() != nil {
			return storage.GetDefaultValue(field), nil
		}
		return nil, nil
	}
	switch column := column.(type) {
	case *array.Boolean:
		return column.Value(row), nil
	case *array.Int8:
		return column.Value(row), nil
	case *array.Int16:
		return column.Value(row), nil
	case *array.Int32:
		return column.Value(row), nil
	case *array.Int64:
		return column.Value(row), nil
	case *array.Float32:
		return column.Value(row), nil
	case *array.Float64:
		return column.Value(row), nil
	case *array.String:
		return column.Value(row), nil
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported clustering scalar column %T", column)
	}
}

func (t *clusteringCompactionTask) getWorkerPoolSize() int {
	return int(math.Max(float64(paramtable.Get().DataNodeCfg.ClusteringCompactionWorkerPoolSize.GetAsInt()), 1.0))
}

// getMemoryLimit returns the maximum memory that a clustering compaction task is allowed to use
func (t *clusteringCompactionTask) getMemoryLimit() int64 {
	if t.compactionParams.TaskMemoryBytes > 0 {
		return t.compactionParams.TaskMemoryBytes
	}
	return max(taskcost.MinTaskMemory(), max(t.readBasis*2, int64(float64(hardware.GetMemoryCount())*0.1)))
}

func (t *clusteringCompactionTask) getMemoryBufferLowWatermark() int64 {
	return int64(float64(t.memoryLimit) * 0.3)
}

func (t *clusteringCompactionTask) getMemoryBufferHighWatermark() int64 {
	return int64(float64(t.memoryLimit) * 0.7)
}

func (t *clusteringCompactionTask) flushLargestBuffers(ctx context.Context) error {
	if t.stable != nil {
		t.pressureFlushMu.Lock()
		defer t.pressureFlushMu.Unlock()
	}
	currentMemorySize := t.getBufferTotalUsedMemorySize()
	if currentMemorySize <= t.getMemoryBufferLowWatermark() {
		mlog.Info(context.TODO(), "memory low water mark", mlog.Int64("memoryBufferSize", currentMemorySize))
		return nil
	}
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "flushLargestBuffers")
	defer span.End()
	bufferIDs := make([]int, 0, len(t.clusterBuffers))
	bufferSizes := make([]int64, 0, len(t.clusterBuffers))
	for i, buffer := range t.clusterBuffers {
		bufferIDs = append(bufferIDs, i)
		bufferSizes = append(bufferSizes, int64(buffer.pressureBytes(t.stable != nil)))
	}
	sort.Slice(bufferIDs, func(i, j int) bool {
		return bufferSizes[bufferIDs[i]] > bufferSizes[bufferIDs[j]]
	})
	mlog.Info(context.TODO(), "start flushLargestBuffers", mlog.Ints("bufferIDs", bufferIDs), mlog.Int64("currentMemorySize", currentMemorySize))

	futures := make([]*conc.Future[any], 0)
	for _, bufferId := range bufferIDs {
		buffer := t.clusterBuffers[bufferId]
		size := buffer.pressureBytes(t.stable != nil)
		currentMemorySize -= int64(size)

		mlog.Info(context.TODO(), "currentMemorySize after flush buffer binlog",
			mlog.Int64("currentMemorySize", currentMemorySize),
			mlog.Int("bufferID", bufferId),
			mlog.Uint64("WrittenUncompressed", size))

		future := t.flushPool.Submit(func() (any, error) {
			err := buffer.FlushChunk()
			if err != nil {
				return nil, err
			}
			t.flushCount.Inc()
			return struct{}{}, nil
		})
		futures = append(futures, future)
		if currentMemorySize <= t.getMemoryBufferLowWatermark() {
			break
		}
	}
	return conc.BlockOnAll(futures...)
}

func (t *clusteringCompactionTask) flushAllStable() error {
	var group errgroup.Group
	for _, buffer := range t.clusterBuffers {
		group.Go(buffer.Close)
	}
	return group.Wait()
}

func (t *clusteringCompactionTask) flushAll(ctx context.Context, spill *storage.OutputSpill, plan taskcost.WriterPlan) error {
	if plan.Stage {
		// All mapping workers have joined. Release every builder before
		// opening the first segment writer.
		for _, buffer := range t.clusterBuffers {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := buffer.writeRecord(); err != nil {
				return err
			}
			buffer.releaseBuilder()
		}
		return spill.ReplayWriters(ctx, plan.ReplayConcurrency(0), func(replay *storage.OutputReplay) error {
			for _, buffer := range t.clusterBuffers {
				if err := replay.Submit(func(ctx context.Context) error {
					return buffer.replay(ctx, replay)
				}); err != nil {
					return err
				}
			}
			return nil
		})
	}

	var group errgroup.Group
	for _, buffer := range t.clusterBuffers {
		group.Go(buffer.Close)
	}
	return group.Wait()
}

func (b *ClusterBuffer) replay(ctx context.Context, replay *storage.OutputReplay) error {
	b.writer.ctx = ctx
	b.writer.syncClose = true
	defer func() {
		if !b.closed {
			_ = b.writer.Abort()
			b.closed = true
		}
	}()
	if err := replay.ForEach(&b.staged, func(input storage.OutputBatch) error {
		for _, record := range input.Records {
			if err := b.writer.Write(record); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.Close()
}

func (t *clusteringCompactionTask) uploadPartitionStats(ctx context.Context, collectionID, partitionID typeutil.UniqueID, partitionStats *storage.PartitionStatsSnapshot) error {
	// use planID as partitionStats version
	version := t.plan.PlanID
	partitionStats.Version = version
	partitionStatsBytes, err := storage.SerializePartitionStatsSnapshot(partitionStats)
	if err != nil {
		return err
	}
	rootPath := t.compactionParams.StorageConfig.GetRootPath()
	newStatsPath := path.Join(rootPath, common.PartitionStatsPath, metautil.JoinIDPath(collectionID, partitionID), t.plan.GetChannel(), strconv.FormatInt(version, 10))
	kv := map[string][]byte{
		newStatsPath: partitionStatsBytes,
	}
	err = t.binlogIO.Upload(ctx, kv)
	if err != nil {
		return err
	}
	mlog.Info(context.TODO(), "Finish upload PartitionStats file", mlog.String("key", newStatsPath), mlog.Int("length", len(partitionStatsBytes)))
	return nil
}

// cleanUp try best to clean all temp datas
func (t *clusteringCompactionTask) cleanUp(ctx context.Context) {
	if t.stable != nil {
		t.stable.close()
	}
	for _, buffer := range t.clusterBuffers {
		buffer.lock.Lock()
		buffer.releaseBuilder()
		// Mapping has joined all workers. Discard pending rows on failure and
		// close any writer that flushAll did not reach.
		var err error
		if !buffer.closed {
			err = buffer.writer.Abort()
			buffer.closed = true
		}
		buffer.lock.Unlock()
		if err != nil {
			mlog.RatedWarn(ctx, 1.0, "failed to close clustering compaction writer during cleanup", mlog.Int("bufferID", buffer.id), mlog.Err(err))
		}
	}
	if t.mappingPool != nil {
		t.mappingPool.Release()
	}
	if t.flushPool != nil {
		t.flushPool.Release()
	}
	t.keyToBufferFunc = nil
}

// Each reader borrows keys from its current Arrow batch. Only the merged
// frequencies survive the next read, so copy strings at that boundary.
type scalarFrequencies struct {
	mu     sync.Mutex
	counts map[any]int64
}

func (f *scalarFrequencies) merge(batch map[any]int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for key, count := range batch {
		if text, ok := key.(string); ok {
			key = strings.Clone(text)
		}
		f.counts[key] += count
	}
}

func (t *clusteringCompactionTask) scalarAnalyze(ctx context.Context) (map[any]int64, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, fmt.Sprintf("scalarAnalyze-%d", t.GetPlanID()))
	defer span.End()
	frequencies := &scalarFrequencies{counts: make(map[any]int64)}
	err := t.forEachSegment(ctx, func(ctx context.Context, segment *datapb.CompactionSegmentBinlogs) error {
		return t.scalarAnalyzeSegment(ctx, proto.Clone(segment).(*datapb.CompactionSegmentBinlogs), frequencies)
	})
	if err != nil {
		return nil, err
	}
	return frequencies.counts, nil
}

func (t *clusteringCompactionTask) scalarAnalyzeSegment(
	ctx context.Context,
	segment *datapb.CompactionSegmentBinlogs,
	frequencies *scalarFrequencies,
) error {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, fmt.Sprintf("scalarAnalyzeSegment-%d-%d", t.GetPlanID(), segment.GetSegmentID()))
	defer span.End()
	processStart := time.Now()

	expiredFilter := compaction.NewEntityFilter(nil, t.plan.GetCollectionTtl(), t.currentTime, segment.GetCommitTimestamp())
	requiredFields := typeutil.NewSet[int64]()
	requiredFields.Insert(0, 1, t.primaryKeyField.GetFieldID(), t.clusteringKeyField.GetFieldID())
	if t.ttlFieldID >= common.StartOfUserFieldID {
		requiredFields.Insert(t.ttlFieldID)
	}
	selectedFields := lo.Filter(t.plan.GetSchema().GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
		return requiredFields.Contain(field.GetFieldID())
	})
	readSchema := proto.Clone(t.plan.GetSchema()).(*schemapb.CollectionSchema)
	readSchema.Fields = selectedFields
	readSchema.StructArrayFields = nil

	textDecodeConfigs, err := t.lobContext.GetSourceTextColumnConfigs(segment.GetManifest())
	if err != nil {
		return err
	}
	rr, _, err := newTextDecodedCompactionSegmentRecordReader(ctx, segment, readSchema, t.compactionParams.StorageConfig, textDecodeConfigs,
		storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
			return t.binlogIO.Download(ctx, paths)
		}),
		storage.WithVersion(segment.StorageVersion),
		storage.WithBufferSize(t.readBufferSize),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithNeededFields(requiredFields),
		storage.WithCollectionID(t.GetCollection()),
	)
	if err != nil {
		mlog.Warn(context.TODO(), "new binlog record reader wrong", mlog.Err(err))
		return err
	}

	defer rr.Close()
	var ttlField *schemapb.FieldSchema
	if t.ttlFieldID >= common.StartOfUserFieldID {
		ttlField = typeutil.GetField(t.plan.Schema, t.ttlFieldID)
	}
	batch := make(map[any]int64)
	var remained int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := rr.Next()
		if err == sio.EOF {
			break
		}
		if err != nil {
			return err
		}
		for _, field := range selectedFields {
			if column, ok := storage.TryRecordColumn(r, field.GetFieldID()); !ok || column == nil {
				return merr.WrapErrServiceInternalMsg("missing clustering analyze column for field %d", field.GetFieldID())
			}
		}
		ts, _ := storage.TryRecordColumn(r, common.TimeStampField)
		timestamps, ok := ts.(*array.Int64)
		if !ok {
			return merr.WrapErrDataIntegrityMsg("segment %d has invalid timestamps", segment.GetSegmentID())
		}
		keys := r.Column(t.clusteringKeyField.GetFieldID())
		pks := r.Column(t.primaryKeyField.GetFieldID())
		var ttl arrow.Array
		if ttlField != nil {
			ttl = r.Column(t.ttlFieldID)
		}
		for row := 0; row < r.Len(); row++ {
			pk, err := clusteringScalarValue(pks, t.primaryKeyField, row)
			if err != nil {
				return err
			}
			expireTs := int64(-1)
			if ttlField != nil {
				value, err := clusteringScalarValue(ttl, ttlField, row)
				if err != nil {
					return err
				}
				if ts, ok := value.(int64); ok {
					expireTs = ts
				}
			}
			if expiredFilter.Filtered(pk, uint64(timestamps.Value(row)), expireTs) {
				continue
			}
			key, err := clusteringScalarValue(keys, t.clusteringKeyField, row)
			if err != nil {
				return err
			}
			batch[key]++
			remained++
		}
		frequencies.merge(batch)
		clear(batch)
	}
	mlog.Info(ctx, "analyze segment end",
		mlog.Int64("remained entities", remained),
		mlog.Int("expired entities", expiredFilter.GetExpiredCount()),
		mlog.Duration("map elapse", time.Since(processStart)))
	return nil
}

// Count equal keys together and keep only the inclusive upper bounds for routing.
// Nulls have their own bucket and still contribute to the task's row count.
func (t *clusteringCompactionTask) scalarBucketBounds(counts map[any]int64) []storage.ScalarFieldValue {
	keys := make([]storage.ScalarFieldValue, 0, len(counts))
	var total int64
	for key, rows := range counts {
		total += rows
		if key != nil {
			keys = append(keys, storage.NewScalarFieldValue(t.clusteringKeyField.GetDataType(), key))
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].LT(keys[j]) })
	maxRows := max(1, t.plan.GetMaxSegmentRows())
	prefer := t.plan.GetPreferSegmentRows()
	if limit := t.bucketLimit(); total/maxRows >= limit {
		maxRows = total / limit
		prefer = int64(float64(maxRows) * t.compactionParams.PreferSegmentSizeRatio)
	}
	if prefer <= 0 || prefer > maxRows {
		prefer = maxRows
	}
	var upper []storage.ScalarFieldValue
	var size int64
	for i, key := range keys {
		rows := counts[key.GetValue()]
		if size > 0 && (rows > prefer || size+rows > maxRows) {
			upper = append(upper, keys[i-1])
			size = 0
		}
		size += rows
		if size > prefer || i == len(keys)-1 {
			upper = append(upper, key)
			size = 0
		}
	}
	return upper
}

// newBucketWriter creates the writer of one bucket. The writer cuts an output
// segment on bytes (plan.MaxSize) and, under the row cap, on rows: one key
// with more rows than the bucket budget, or the null bucket, would otherwise
// become one segment above the cap.
func (t *clusteringCompactionTask) newBucketWriter(ctx context.Context) (*MultiSegmentWriter, error) {
	alloc := NewCompactionAllocator(t.segIDAlloc, t.logIDAlloc)
	writer, err := NewMultiSegmentWriter(ctx, t.binlogIO, alloc,
		t.plan.GetMaxSize(), t.plan.GetSchema(), t.compactionParams, t.plan.MaxSegmentRows,
		t.partitionID, t.collectionID, t.plan.Channel, 100,
		t.getWriterOpts()...,
	)
	if err != nil {
		return nil, err
	}
	writer.SetSegmentMaxRows(t.compactionParams.SegmentMaxRows)
	if t.stable != nil {
		writer.SetClusterSnapshotVersion(t.stable.snapshotVersion)
	}
	return writer, nil
}

func (t *clusteringCompactionTask) GetSlotUsage() int64 {
	return t.plan.GetSlotUsage()
}

func (t *clusteringCompactionTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.compactionParams.StorageConfig
}

// getWriterOpts returns common writer options for all cluster buffer writers.
// Includes TEXT column configs when lobContext requires REWRITE_ALL.
func (t *clusteringCompactionTask) getWriterOpts() []storage.RwOption {
	return t.getWriterOptsWithMCLV(t.stable != nil && !t.stable.isScalar)
}

func (t *clusteringCompactionTask) getWriterOptsWithMCLV(enableMCLV bool) []storage.RwOption {
	opts := []storage.RwOption{
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithUseLoonFFI(t.compactionParams.UseLoonFFI),
		storage.WithWriterFormat(t.compactionParams.GetStorageFormat()),
	}

	if t.lobContext != nil && t.lobContext.ShouldRewriteAnyField() {
		// LOB base path at partition level, sharing the manifest root rule so
		// the reader (which reconstructs lobs/ from the manifest base) resolves
		// the same files (see #53051).
		lobBasePath := storage.SegmentPartitionBasePath(t.compactionParams.StorageConfig.GetRootPath(), t.collectionID, t.partitionID)
		textColumnConfigs := t.lobContext.GetTextColumnConfigs(
			lobBasePath,
			t.compactionParams.TextInlineThreshold,
			t.compactionParams.TextMaxLobFileBytes,
			t.compactionParams.TextFlushThresholdBytes,
		)
		if len(textColumnConfigs) > 0 {
			opts = append(opts, storage.WithTextColumnConfigs(textColumnConfigs))
			mlog.Info(context.TODO(), "clustering compaction: TEXT column REWRITE_ALL mode enabled",
				mlog.Int("rewriteFieldCount", len(textColumnConfigs)),
			)
		}
	}

	if enableMCLV {
		opts = append(opts, storage.WithVectorClusterRows())
	}
	return opts
}

// initLOBCompactionContext initializes the LOB compaction context for TEXT columns.
// For clustering compaction, data is repartitioned by clustering key, so TEXT columns
// always require REWRITE_ALL strategy (LOB references become invalid after repartition).
func (t *clusteringCompactionTask) initLOBCompactionContext(ctx context.Context) error {
	// check if there are TEXT fields in schema
	textFieldIDs := compaction.GetTEXTFieldIDsFromSchema(t.plan.GetSchema())
	if len(textFieldIDs) == 0 {
		return nil // no TEXT fields, nothing to do
	}

	// only apply for manifest-based storage (storage v2/v3)
	hasManifest := false
	for _, seg := range t.plan.GetSegmentBinlogs() {
		if seg.GetManifest() != "" {
			hasManifest = true
			break
		}
	}
	if !hasManifest {
		return nil // no manifest-based segments, nothing to do
	}

	mlog.Info(context.TODO(), "initializing LOB compaction context for TEXT columns (clustering compaction)")

	// create LOB compaction context
	// for clustering compaction, we always use REWRITE_ALL (forced strategy)
	// no need to collect LOB files or calculate hole ratio
	t.lobContext = compaction.NewLOBCompactionContext()

	// set compaction type - clustering compaction forces REWRITE_ALL
	sourceSegmentCount := len(t.plan.GetSegmentBinlogs())
	// target segment count is unknown for clustering compaction (determined by clustering)
	t.lobContext.SetCompactionType(datapb.CompactionType_ClusteringCompaction, sourceSegmentCount, 0)

	// compute strategies (will use forced REWRITE_ALL for all TEXT fields)
	t.lobContext.ComputeStrategies(textFieldIDs, t.compactionParams.LOBHoleRatioThreshold)
	sourceManifests := make(map[int64]string)
	for _, segment := range t.plan.GetSegmentBinlogs() {
		if segment.GetManifest() != "" {
			sourceManifests[segment.GetSegmentID()] = segment.GetManifest()
		}
	}
	outputPartitionBase := storage.SegmentPartitionBasePath(
		t.compactionParams.StorageConfig.GetRootPath(), t.collectionID, t.partitionID)
	partitionBaseMismatch, err := compaction.LOBSourcePartitionBaseMismatch(sourceManifests, outputPartitionBase)
	if err != nil {
		return err
	}
	if partitionBaseMismatch {
		t.lobContext.ForceRewriteAllAcrossPartitionBases(textFieldIDs)
		mlog.Info(ctx, "forcing source-side TEXT LOB decoding across partition namespaces",
			mlog.Int64("planID", t.GetPlanID()),
			mlog.String("outputPartitionBase", outputPartitionBase),
			mlog.Int64s("textFieldIDs", textFieldIDs))
	}

	// log strategy decisions
	for fieldID, decision := range t.lobContext.Decisions {
		mlog.Info(context.TODO(), "LOB compaction strategy decided",
			mlog.Int64("fieldID", fieldID),
			mlog.String("strategy", "REWRITE_ALL"),
			mlog.Bool("isForced", t.lobContext.IsForced),
			mlog.Int("sourceSegmentCount", sourceSegmentCount),
			mlog.Float64("holeRatio", decision.OverallHoleRatio),
		)
	}

	return nil
}
