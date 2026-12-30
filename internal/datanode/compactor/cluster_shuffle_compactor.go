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
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"go.opentelemetry.io/otel"
	"go.uber.org/atomic"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const expectedShuffleBinlogSize = 16 * 1024 * 1024

var _ Compactor = (*clusterShuffleCompactionTask)(nil)

type clusterShuffleCompactionTask struct {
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

	flushCount            *atomic.Int64
	pressureFlushMu       sync.Mutex
	writtenRowNum         *atomic.Int64
	totalPhysicalReadRows atomic.Int64

	collectionID       int64
	partitionID        int64
	currentTime        time.Time
	clusteringKeyField *schemapb.FieldSchema
	primaryKeyField    *schemapb.FieldSchema
	ttlFieldID         int64

	memoryLimit    int64
	bufferSize     int64
	readBasis      int64
	readBufferSize int64

	stable       *stableMapping
	groupBuffers []*shuffleGroupBuffer

	compactionParams compaction.Params
	lobContext       *compaction.LOBCompactionContext
}

type shuffleGroupBuffer struct {
	id        int
	writer    *MultiSegmentWriter
	builder   *storage.RecordBuilder
	appendErr error
	closed    bool
	lock      sync.RWMutex
}

func newShuffleGroupBuffer(id int, writer *MultiSegmentWriter) *shuffleGroupBuffer {
	return &shuffleGroupBuffer{
		id:     id,
		writer: writer,
	}
}

func (b *shuffleGroupBuffer) WriteRecord(r storage.Record, row int) error {
	var singleRow [1]int
	singleRow[0] = row
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.appendSelected(r, singleRow[:])
}

func (b *shuffleGroupBuffer) appendSelected(r storage.Record, rows []int) error {
	if b.appendErr != nil {
		return b.appendErr
	}
	if b.closed {
		return merr.WrapErrServiceInternalMsg("cannot write to closed shuffle group buffer")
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
			limit = expectedShuffleBinlogSize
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

func (b *shuffleGroupBuffer) writeRecord() error {
	if b.appendErr != nil {
		return b.appendErr
	}
	if b.builder == nil || b.builder.GetRowNum() == 0 {
		return nil
	}
	record := b.builder.Build()
	defer record.Release()
	if err := b.writer.Write(record); err != nil {
		b.appendErr = err
		b.releaseBuilder()
		return err
	}
	return nil
}

func (b *shuffleGroupBuffer) FlushChunk() error {
	b.lock.Lock()
	defer b.lock.Unlock()
	if err := b.writeRecord(); err != nil {
		return err
	}
	return b.writer.FlushChunk()
}

func (b *shuffleGroupBuffer) Close() error {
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
	return merr.Combine(closeErr, err)
}

func (b *shuffleGroupBuffer) releaseBuilder() {
	if b.builder != nil {
		b.builder.Release()
		b.builder = nil
	}
}

func (b *shuffleGroupBuffer) GetCompactionSegments() []*datapb.CompactionSegment {
	b.lock.RLock()
	defer b.lock.RUnlock()
	return b.writer.GetCompactionSegments()
}

func (b *shuffleGroupBuffer) pressureBytes() uint64 {
	b.lock.RLock()
	defer b.lock.RUnlock()
	var size uint64
	// Packed multipart buffers cannot be released by FlushChunk (FlushChunk is a no-op
	// and GetBufferUncompressed returns the static multiPartUploadSize); only count
	// flushable V1 writer buffers and in-flight Arrow RecordBuilder batches.
	if b.writer.storageVersion == storage.StorageV1 {
		size = b.writer.GetBufferUncompressed()
	}
	if b.builder != nil {
		size += b.builder.GetMemorySize()
	}
	return size
}

// NewClusterShuffleCompactionTask creates a unified Vector and Scalar ClusterShuffleCompaction task
// (covering both L1->L2 ingest and L2->L2 asynchronous E-step convergence).
func NewClusterShuffleCompactionTask(
	ctx context.Context,
	binlogIO io.BinlogIO,
	plan *datapb.CompactionPlan,
	compactionParams compaction.Params,
) *clusterShuffleCompactionTask {
	ctx, cancel := context.WithCancel(ctx)
	return &clusterShuffleCompactionTask{
		ctx:              ctx,
		cancel:           cancel,
		binlogIO:         binlogIO,
		plan:             plan,
		tr:               timerecord.NewTimeRecorder("cluster_shuffle_compaction"),
		done:             make(chan struct{}, 1),
		groupBuffers:     make([]*shuffleGroupBuffer, 0),
		flushCount:       atomic.NewInt64(0),
		writtenRowNum:    atomic.NewInt64(0),
		compactionParams: compactionParams,
	}
}

func (t *clusterShuffleCompactionTask) Complete() {
	t.done <- struct{}{}
}

func (t *clusterShuffleCompactionTask) Stop() {
	t.cancel()
	<-t.done
}

func (t *clusterShuffleCompactionTask) GetPlanID() typeutil.UniqueID {
	return t.plan.GetPlanID()
}

func (t *clusterShuffleCompactionTask) GetChannelName() string {
	return t.plan.GetChannel()
}

func (t *clusterShuffleCompactionTask) GetCompactionType() datapb.CompactionType {
	return t.plan.GetType()
}

func (t *clusterShuffleCompactionTask) GetCollection() int64 {
	return t.plan.GetSegmentBinlogs()[0].GetCollectionID()
}

func (t *clusterShuffleCompactionTask) GetSlotUsage() int64 {
	return t.plan.GetSlotUsage()
}

func (t *clusterShuffleCompactionTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.compactionParams.StorageConfig
}

func (t *clusterShuffleCompactionTask) init() error {
	if t.plan.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
		return merr.WrapErrIllegalCompactionPlan("illegal compaction type")
	}
	if len(t.plan.GetSegmentBinlogs()) == 0 {
		return merr.WrapErrIllegalCompactionPlan("empty segment binlogs")
	}
	t.collectionID = t.GetCollection()
	t.partitionID = t.plan.GetSegmentBinlogs()[0].GetPartitionID()

	t.logIDAlloc = allocator.NewLocalAllocator(t.plan.GetPreAllocatedLogIDs().GetBegin(), t.plan.GetPreAllocatedLogIDs().GetEnd())
	t.segIDAlloc = allocator.NewLocalAllocator(t.plan.GetPreAllocatedSegmentIDs().GetBegin(), t.plan.GetPreAllocatedSegmentIDs().GetEnd())
	mlog.Info(context.TODO(), "cluster shuffle segment ID range",
		mlog.Int64("begin", t.plan.GetPreAllocatedSegmentIDs().GetBegin()),
		mlog.Int64("end", t.plan.GetPreAllocatedSegmentIDs().GetEnd()))

	if t.plan.Schema == nil {
		return merr.WrapErrIllegalCompactionPlan("empty schema in compactionPlan")
	}
	var pkField, clusteringKeyField *schemapb.FieldSchema
	for _, field := range t.plan.Schema.Fields {
		if field.GetIsPrimaryKey() && field.GetFieldID() >= 100 && typeutil.IsPrimaryFieldType(field.GetDataType()) {
			pkField = field
		}
		if field.GetFieldID() == t.plan.GetClusteringKeyField() {
			clusteringKeyField = field
		}
	}
	if pkField == nil {
		return merr.WrapErrServiceInternalMsg("no primary key field found")
	}
	if clusteringKeyField == nil {
		return merr.WrapErrServiceInternalMsg("clustering key field %d not found in compaction schema", t.plan.GetClusteringKeyField())
	}

	t.primaryKeyField = pkField
	t.clusteringKeyField = clusteringKeyField
	t.ttlFieldID = getTTLFieldID(t.plan.GetSchema())

	cmek, err := isCompactionPlanCMEKEnabled(t.plan, t.collectionID)
	if err != nil {
		return err
	}
	if cmek {
		return merr.WrapErrParameterInvalidMsg("cluster index does not support CMEK-encrypted collections yet")
	}

	t.currentTime = time.Now()
	t.readBasis = compactionReadBasis(t.plan)
	t.memoryLimit = max(1, t.getMemoryLimit())

	workerPoolSize := t.getWorkerPoolSize()
	t.bufferSize = max(1, int64(float64(t.memoryLimit)*0.2/float64(workerPoolSize)))
	t.readBufferSize = taskcost.NewBudget(t.readBasis).ReadBatchBytes(min(workerPoolSize, len(t.plan.GetSegmentBinlogs())))
	t.mappingPool = conc.NewPool[any](workerPoolSize)
	t.flushPool = conc.NewPool[any](workerPoolSize)

	mlog.Info(context.TODO(), "cluster shuffle compaction task initialized",
		mlog.Int64("read_basis_bytes", t.readBasis),
		mlog.Int("worker_pool_size", workerPoolSize))
	return nil
}

func (t *clusterShuffleCompactionTask) Compact() (*datapb.CompactionPlanResult, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(t.ctx, fmt.Sprintf("clusterShuffleCompaction-%d", t.GetPlanID()))
	defer span.End()

	if err := t.init(); err != nil {
		mlog.Error(context.TODO(), "cluster shuffle compaction init failed", mlog.Err(err))
		return nil, err
	}
	defer t.cleanUp(ctx)

	if err := t.initLOBCompactionContext(ctx); err != nil {
		mlog.Error(context.TODO(), "failed to init LOB compaction context", mlog.Err(err))
		return nil, err
	}
	if !funcutil.CheckCtxValid(ctx) {
		mlog.Warn(context.TODO(), "compact wrong, task context done or timeout")
		return nil, ctx.Err()
	}
	if err := binlog.DecompressCompactionBinlogsWithRootPath(t.compactionParams.StorageConfig.GetRootPath(), t.plan.SegmentBinlogs); err != nil {
		mlog.Warn(context.TODO(), "compact wrong, fail to decompress compaction binlogs", mlog.Err(err))
		return nil, err
	}

	if err := t.prepareClusterShuffle(ctx); err != nil {
		return nil, err
	}

	mlog.Info(context.TODO(), "ClusterShuffleCompaction start mapping", mlog.Int("bufferNum", len(t.groupBuffers)))
	uploadSegments, err := t.mapStableSinglePass(ctx)
	if err != nil {
		return nil, err
	}

	planResult := &datapb.CompactionPlanResult{
		State:    datapb.CompactionTaskState_completed,
		PlanID:   t.GetPlanID(),
		Segments: uploadSegments,
		Type:     t.plan.GetType(),
		Channel:  t.plan.GetChannel(),
	}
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
		mlog.Int("inputSegments", len(t.plan.GetSegmentBinlogs())),
		mlog.Int("outputSegments", len(uploadSegments)),
		mlog.Int64("writtenRows", t.writtenRowNum.Load()),
		mlog.Duration("elapse", t.tr.ElapseSpan()))
	return planResult, nil
}

func (t *clusterShuffleCompactionTask) prepareClusterShuffle(ctx context.Context) error {
	cmek, err := isCompactionPlanCMEKEnabled(t.plan, t.collectionID)
	if err != nil {
		return err
	}
	if cmek {
		return merr.WrapErrParameterInvalidMsg("cluster index does not support CMEK-encrypted collections yet")
	}
	scope := &clusteringpb.ClusterScope{
		CollectionId: t.collectionID,
		PartitionId:  t.partitionID,
		Channel:      t.plan.GetChannel(),
		FieldId:      t.clusteringKeyField.GetFieldID(),
	}
	root := t.compactionParams.StorageConfig.GetRootPath()
	ref := t.plan.GetRouteSnapshot()
	if !validateSnapshotRefPath(root, scope, ref) {
		return merr.WrapErrDataIntegrityMsg("invalid or missing route_snapshot ref on shuffle plan %d", t.plan.GetPlanID())
	}
	blobs, err := t.binlogIO.Download(ctx, []string{ref.GetPath()})
	if err != nil {
		return err
	}
	if len(blobs) != 1 {
		return merr.WrapErrDataIntegrityMsg("missing cluster snapshot %q", ref.GetPath())
	}
	snap, err := clusterutil.UnmarshalSnapshot(blobs[0])
	if err != nil {
		return err
	}
	md := snap.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(md, ref); err != nil {
		return err
	}
	if md.GetDataType() != t.clusteringKeyField.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("snapshot dtype %s differs from field dtype %s", md.GetDataType(), t.clusteringKeyField.GetDataType())
	}

	specialGID := clusterutil.FindUniqueNullGroupID(md)
	if t.plan.GetSpecialClusterGroupId() > 0 && specialGID > 0 && t.plan.GetSpecialClusterGroupId() != specialGID {
		return merr.WrapErrDataIntegrityMsg("plan special_cluster_group_id %d != snapshot G_special %d", t.plan.GetSpecialClusterGroupId(), specialGID)
	}

	seen := make(map[int64]struct{}, len(t.plan.GetSegmentBinlogs()))
	for _, s := range t.plan.GetSegmentBinlogs() {
		id := s.GetSegmentID()
		if _, dup := seen[id]; dup || s.GetCollectionID() != scope.CollectionId || s.GetPartitionID() != scope.PartitionId || (s.GetInsertChannel() != "" && s.GetInsertChannel() != scope.Channel) {
			return merr.WrapErrDataIntegrityMsg("segment %d has duplicate or mismatched scope in shuffle plan", id)
		}
		seen[id] = struct{}{}
		effLevel := clusterutil.MixLevel(s.GetLevel())
		if effLevel != datapb.SegmentLevel_L1 && effLevel != datapb.SegmentLevel_L2 {
			return merr.WrapErrDataIntegrityMsg("invalid cluster shuffle segment level %s", s.GetLevel())
		}
		if effLevel == datapb.SegmentLevel_L2 && s.GetClusterGroupId() <= 0 {
			// Legacy ClusteringCompaction and snapshot restore produce unowned historical
			// Level=L2 segments (ClusterGroupId=0, ClusterSnapshotVersion=0, VectorClusterLogs=nil).
			// Admit them through first-assignment L1-equivalent Shuffle accounting, while still
			// rejecting partially-populated corrupt L2 ownership metadata.
			if clusterutil.HasClusterOwnership(s) {
				return merr.WrapErrDataIntegrityMsg("missing source L2 ownership for segment %d", id)
			}
		}
		if effLevel == datapb.SegmentLevel_L2 && specialGID > 0 && s.GetClusterGroupId() == specialGID {
			return merr.WrapErrDataIntegrityMsg("G_special segment %d (group %d) must never enter L2 Shuffle", id, specialGID)
		}
		if effLevel == datapb.SegmentLevel_L1 && clusterutil.HasClusterOwnership(s) {
			return merr.WrapErrDataIntegrityMsg("L1 segment %d already has cluster ownership", id)
		}
	}

	cmAdapter := resolveChunkManagerFromBinlogIO(t.binlogIO)
	m := &stableMapping{
		scope:           scope,
		snapshot:        snap,
		snapshotMeta:    md,
		snapshotVersion: md.GetVersion(),
		specialGID:      specialGID,
		groups:          make(map[int64]*shuffleGroupBuffer),
		expectedRef:     ref,
		cmAdapter:       cmAdapter,
		groupRowDeltas:  make(map[int64]int64),
	}

	if clusterutil.IsScalarSnapshot(md) {
		m.isScalar = true
		m.scalarNullGID = clusterutil.FindUniqueNullGroupID(md)
		if m.scalarNullGID > 0 {
			m.writableGIDs = append(m.writableGIDs, m.scalarNullGID)
		}
		for _, r := range md.GetScalar().GetRanges() {
			gid := r.GetGroupId()
			if !clusterutil.IsGroupWritable(md, gid) {
				return merr.WrapErrDataIntegrityMsg("scalar snapshot v%d contains non-writable range group %d", md.GetVersion(), gid)
			}
			m.scalarRanges = append(m.scalarRanges, r)
			m.writableGIDs = append(m.writableGIDs, gid)
		}
		if len(m.scalarRanges) == 0 {
			return merr.WrapErrDataIntegrityMsg("scalar snapshot v%d has no writable range groups", md.GetVersion())
		}
		slices.Sort(m.writableGIDs)
		t.stable = m
		for _, gid := range m.writableGIDs {
			writer, wErr := t.newStableBucketWriter(ctx, gid, m.snapshotVersion, true)
			if wErr != nil {
				return wErr
			}
			b := newShuffleGroupBuffer(len(t.groupBuffers), writer)
			m.groups[gid] = b
			t.groupBuffers = append(t.groupBuffers, b)
		}
		return nil
	}

	vec := md.GetVector()
	if vec == nil {
		return merr.WrapErrDataIntegrityMsg("nil vector spec on vector cluster shuffle plan %d", t.plan.GetPlanID())
	}
	dim, err := typeutil.GetDim(t.clusteringKeyField)
	if err != nil {
		return err
	}
	if vec.GetDim() != dim {
		return merr.WrapErrDataIntegrityMsg("snapshot dim %d differs from schema dim %d", vec.GetDim(), dim)
	}

	m.centroidsFile = vec.GetCentroidsFile()
	m.centroidsSize = vec.GetCentroidsFileSize()
	readerAt, err := m.openCentroidsReaderAt(ctx)
	if err != nil {
		return err
	}
	topo, err := clusterparquet.ReadCentroidsShuffleTopology(ctx, readerAt, int(vec.GetNumCentroids()))
	if err != nil {
		return err
	}
	snap, err = clusterutil.NewSnapshotWithTopology(md, topo)
	if err != nil {
		return err
	}
	disableBitset, writableCount := topo.BuildDisableBitset(md)
	if writableCount <= 0 {
		return merr.WrapErrDataIntegrityMsg("vector snapshot v%d has 0 writable centroids", md.GetVersion())
	}

	headLease, err := clusteringindex.DefaultHeadSingleflight().Acquire(ctx, cmAdapter, md)
	if err != nil {
		return err
	}
	deltaAcc, err := clusterutil.NewPlanDeltaAccumulator(md.GetDataType(), dim, vec.GetMetricType())
	if err != nil {
		headLease.Release()
		return err
	}

	m.snapshot = snap
	m.topo = topo
	m.disableBitset = disableBitset
	m.headLease = headLease
	m.vecByteWidth = int(dim) * clusterutil.VectorElementBytes(md.GetDataType())
	m.dtype = md.GetDataType()
	m.dim = dim
	m.metricType = vec.GetMetricType()
	m.deltaAcc = deltaAcc

	writableGroupSet := make(map[int64]struct{})
	for off, gid := range topo.GroupIDs {
		if topo.IsEffectiveCentroidWritable(md, off) {
			writableGroupSet[gid] = struct{}{}
		}
	}
	if specialGID > 0 {
		writableGroupSet[specialGID] = struct{}{}
	}
	m.writableGIDs = make([]int64, 0, len(writableGroupSet))
	for gid := range writableGroupSet {
		m.writableGIDs = append(m.writableGIDs, gid)
	}
	slices.Sort(m.writableGIDs)
	t.stable = m

	for _, gid := range m.writableGIDs {
		noMCLV := gid == specialGID
		writer, wErr := t.newStableBucketWriter(ctx, gid, m.snapshotVersion, noMCLV)
		if wErr != nil {
			return wErr
		}
		b := newShuffleGroupBuffer(len(t.groupBuffers), writer)
		m.groups[gid] = b
		t.groupBuffers = append(t.groupBuffers, b)
	}
	return nil
}

func (t *clusterShuffleCompactionTask) newStableBucketWriter(
	ctx context.Context,
	groupID, snapshotVersion int64,
	noMCLV bool,
) (*MultiSegmentWriter, error) {
	opts := t.getWriterOpts(!noMCLV)
	opts = append(opts, storage.WithMultiPartUploadSize(shuffleWriterMultiPartUploadBytes))
	opts = withDeferredBloomFilter(opts, true, t.plan.MaxSegmentRows)
	writer, err := NewMultiSegmentWriter(ctx, t.binlogIO, NewCompactionAllocator(t.segIDAlloc, t.logIDAlloc),
		t.plan.GetMaxSize(), t.plan.GetSchema(), t.compactionParams, t.plan.MaxSegmentRows,
		t.partitionID, t.collectionID, t.plan.Channel, 100, opts...,
	)
	if err != nil {
		return nil, err
	}
	writer.setWriteBudget(shuffleWriterBufferBytes)
	writer.SetSegmentMaxRows(t.compactionParams.SegmentMaxRows)
	if noMCLV {
		writer.SetClusterOwnership(groupID, snapshotVersion)
	} else {
		writer.SetClusterSnapshotVersion(snapshotVersion)
	}
	return writer, nil
}

func (t *clusterShuffleCompactionTask) openShuffleSegmentReader(
	ctx context.Context,
	segment *datapb.CompactionSegmentBinlogs,
) (storage.RecordReader, error) {
	readerBudget := max(int64(1), t.bufferSize/2)
	textDecodeConfigs, err := t.lobContext.GetSourceTextColumnConfigs(segment.GetManifest())
	if err != nil {
		return nil, err
	}
	readCtx := withClusterKeyFieldHint(ctx, t.clusteringKeyField.GetFieldID())
	if t.stable.specialGID > 0 {
		readCtx = withSpecialClusterGroupID(readCtx, t.stable.specialGID)
	}
	rr, existingFields, err := newTextDecodedCompactionSegmentRecordReader(
		readCtx, segment, t.plan.Schema, t.compactionParams.StorageConfig, textDecodeConfigs,
		storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
			return t.binlogIO.Download(ctx, paths)
		}),
		storage.WithCollectionID(t.GetCollection()),
		storage.WithVersion(segment.StorageVersion),
		storage.WithBufferSize(readerBudget),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
	)
	if err != nil {
		if err != sio.EOF {
			mlog.Warn(ctx, "new binlog record reader wrong in cluster shuffle", mlog.Err(err))
		}
		return nil, err
	}
	materializer, err := NewRecordMaterializer(t.plan.Schema, t.plan.Schema.GetFunctions(), existingFields)
	if err != nil {
		_ = rr.Close()
		mlog.Warn(ctx, "new record materializer wrong", mlog.Err(err))
		return nil, err
	}
	rr = newMaterializedRecordReader(rr, materializer)
	rr = wrapReaderWithTimestampOverwrite(rr, segment.GetCommitTimestamp())
	return rr, nil
}

func (t *clusterShuffleCompactionTask) mapUnsortedSegments(
	ctx context.Context,
	inputSegments []*datapb.CompactionSegmentBinlogs,
) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	futures := make([]*conc.Future[any], 0, len(inputSegments))
	for _, segment := range inputSegments {
		future := t.mappingPool.Submit(func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			err := t.mapSegment(ctx, segment)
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
			return cause
		}
		return err
	}
	return nil
}

func expectedShuffleSegmentPhysicalRows(segment *datapb.CompactionSegmentBinlogs) int64 {
	if segment == nil {
		return 0
	}
	for _, fl := range segment.GetVectorClusterLogs() {
		var sum int64
		for _, b := range fl.GetBinlogs() {
			sum += b.GetEntriesNum()
		}
		if sum > 0 {
			return sum
		}
	}
	var maxRows int64
	for _, fb := range segment.GetFieldBinlogs() {
		var sum int64
		for _, b := range fb.GetBinlogs() {
			sum += b.GetEntriesNum()
		}
		if sum > maxRows {
			maxRows = sum
		}
	}
	return maxRows
}

func (t *clusterShuffleCompactionTask) mapSegment(
	ctx context.Context,
	segment *datapb.CompactionSegmentBinlogs,
) error {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, fmt.Sprintf("mapSegment-%d-%d", t.GetPlanID(), segment.GetSegmentID()))
	defer span.End()
	processStart := time.Now()
	var remained int64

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

	expectedRows := expectedShuffleSegmentPhysicalRows(segment)
	rr, err := t.openShuffleSegmentReader(ctx, segment)
	if err != nil {
		if err == sio.EOF {
			if expectedRows > 0 || segment.GetManifest() != "" || len(segment.GetFieldBinlogs()) > 0 {
				return merr.WrapErrDataIntegrityMsg(
					"unexpected EOF opening non-empty shuffle input segment %d (expected %d rows)",
					segment.GetSegmentID(), expectedRows,
				)
			}
			return nil
		}
		return err
	}
	defer rr.Close()

	isVectorStable := !t.stable.isScalar
	isScalarStable := t.stable.isScalar
	isInputL2 := segment.GetClusterGroupId() > 0
	isNormalVecL2 := isInputL2 && isVectorStable && (t.stable.specialGID <= 0 || segment.GetClusterGroupId() != t.stable.specialGID)

	var segDelta *clusterutil.PlanDeltaAccumulator
	segGroupDeltas := make(map[int64]int64)
	var segChangedRows int64
	if isVectorStable && t.stable.deltaAcc != nil {
		segDelta, err = clusterutil.NewPlanDeltaAccumulator(t.stable.dtype, t.stable.dim, t.stable.metricType)
		if err != nil {
			return err
		}
	}

	hasTTLField := t.ttlFieldID >= common.StartOfUserFieldID
	var ttlField *schemapb.FieldSchema
	if hasTTLField {
		ttlField = typeutil.GetField(t.plan.Schema, t.ttlFieldID)
	}

	done := ctx.Done()
	var physicalReadRows int64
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
			mlog.Warn(ctx, "compact wrong, failed to iter through data", mlog.Err(err))
			return err
		}
		if r.Len() == 0 {
			continue
		}
		physicalReadRows += int64(r.Len())

		var groups []int64
		var clusterData *storage.VectorClusterRecordData
		var recordsByGroup map[int64]storage.Record
		if isVectorStable {
			groups, clusterData, err = t.stable.assignVectorBatch(ctx, segment.GetSegmentID(), segment.GetClusterGroupId(), r, t.clusteringKeyField.GetFieldID())
			if err != nil {
				return err
			}
			recordsByGroup = make(map[int64]storage.Record)
		}

		pkColumn, _ := storage.TryRecordColumn(r, t.primaryKeyField.GetFieldID())
		ts, exists := storage.TryRecordColumn(r, common.TimeStampField)
		tsColumn, ok := ts.(*array.Int64)
		if !exists || !ok {
			return merr.WrapErrServiceInternalMsg("timestamp field is not an int64 column in cluster shuffle record")
		}
		var ttlColumn, clusteringKeyColumn, deltaVecCol arrow.Array
		var oldClusterData *storage.VectorClusterRecordData
		if hasTTLField {
			ttlColumn, _ = storage.TryRecordColumn(r, t.ttlFieldID)
		}
		if isScalarStable {
			clusteringKeyColumn, _ = storage.TryRecordColumn(r, t.clusteringKeyField.GetFieldID())
		}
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
			pk, err := readCompactionScalarValue(pkColumn, t.primaryKeyField, row)
			if err != nil {
				return err
			}
			expireTs := int64(-1)
			if hasTTLField {
				value, err := readCompactionScalarValue(ttlColumn, ttlField, row)
				if err != nil {
					return err
				}
				if timestamp, ok := value.(int64); ok {
					expireTs = timestamp
				}
			}
			if entityFilter.Filtered(pk, uint64(tsColumn.Value(row)), expireTs) {
				if isInputL2 {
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
				scalarKey, err := readCompactionScalarValue(clusteringKeyColumn, t.clusteringKeyField, row)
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

			groupBuffer := t.stable.groups[dstGID]
			if groupBuffer == nil {
				return merr.WrapErrDataIntegrityMsg("cluster shuffle routed to unknown group %d", dstGID)
			}
			record := r
			if isVectorStable && dstGID != t.stable.specialGID {
				record = recordsByGroup[dstGID]
				if record == nil {
					d := *clusterData
					d.GroupID = dstGID
					record, err = storage.WithRecordVectorClusterData(r, &d)
					if err != nil {
						return err
					}
					recordsByGroup[dstGID] = record
				}
			}
			if err := groupBuffer.WriteRecord(record, row); err != nil {
				return err
			}
			if (remained+1)%100 == 0 && t.getBufferTotalUsedMemorySize() > t.getMemoryBufferHighWatermark() {
				if err := t.flushLargestBuffers(ctx); err != nil {
					return err
				}
			}
			t.writtenRowNum.Inc()
			remained++
		}
	}

	accountedRows := remained + int64(entityFilter.GetDeletedCount()) + int64(entityFilter.GetExpiredCount())
	if physicalReadRows != accountedRows {
		return merr.WrapErrDataIntegrityMsg(
			"shuffle row accounting mismatch on segment %d: physical=%d != remained(%d)+deleted(%d)+expired(%d)",
			segment.GetSegmentID(), physicalReadRows, remained, entityFilter.GetDeletedCount(), entityFilter.GetExpiredCount(),
		)
	}
	if expectedRows > 0 && physicalReadRows != expectedRows {
		return merr.WrapErrDataIntegrityMsg(
			"short read on shuffle input segment %d: read %d physical rows, expected %d",
			segment.GetSegmentID(), physicalReadRows, expectedRows,
		)
	}
	t.totalPhysicalReadRows.Add(physicalReadRows)

	if err := t.stable.mergeSegmentAccounting(segDelta, segGroupDeltas, segChangedRows); err != nil {
		return err
	}
	missing := entityFilter.GetMissingDeleteCount()
	mlog.Info(ctx, "cluster shuffle map segment end",
		mlog.Int64("remained_entities", remained),
		mlog.Int("deleted_entities", entityFilter.GetDeletedCount()),
		mlog.Int("expired_entities", entityFilter.GetExpiredCount()),
		mlog.Int("deltalog deletes", entityFilter.GetDeltalogDeleteCount()),
		mlog.Int("missing deletes", missing),
		mlog.Int64("written_row_num", t.writtenRowNum.Load()),
		mlog.Duration("elapse", time.Since(processStart)))

	metrics.DataNodeCompactionDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(entityFilter.GetDeltalogDeleteCount()))
	metrics.DataNodeCompactionMissingDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(missing))
	return nil
}

func (t *clusterShuffleCompactionTask) getBufferTotalUsedMemorySize() int64 {
	var totalBufferSize int64
	for _, buffer := range t.groupBuffers {
		totalBufferSize += int64(buffer.pressureBytes())
	}
	return totalBufferSize
}

func (t *clusterShuffleCompactionTask) getWorkerPoolSize() int {
	return int(math.Max(float64(paramtable.Get().DataNodeCfg.ClusteringCompactionWorkerPoolSize.GetAsInt()), 1.0))
}

func (t *clusterShuffleCompactionTask) getMemoryLimit() int64 {
	if t.compactionParams.TaskMemoryBytes > 0 {
		return t.compactionParams.TaskMemoryBytes
	}
	return max(taskcost.MinTaskMemory(), max(t.readBasis*2, int64(float64(hardware.GetMemoryCount())*0.1)))
}

func (t *clusterShuffleCompactionTask) getMemoryBufferLowWatermark() int64 {
	return int64(float64(t.memoryLimit) * 0.3)
}

func (t *clusterShuffleCompactionTask) getMemoryBufferHighWatermark() int64 {
	return int64(float64(t.memoryLimit) * 0.7)
}

func (t *clusterShuffleCompactionTask) flushLargestBuffers(ctx context.Context) error {
	t.pressureFlushMu.Lock()
	defer t.pressureFlushMu.Unlock()

	currentMemorySize := t.getBufferTotalUsedMemorySize()
	if currentMemorySize <= t.getMemoryBufferLowWatermark() {
		return nil
	}
	_, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "flushLargestShuffleBuffers")
	defer span.End()

	bufferIDs := make([]int, 0, len(t.groupBuffers))
	bufferSizes := make([]int64, 0, len(t.groupBuffers))
	for i, buffer := range t.groupBuffers {
		bufferIDs = append(bufferIDs, i)
		bufferSizes = append(bufferSizes, int64(buffer.pressureBytes()))
	}
	sort.Slice(bufferIDs, func(i, j int) bool {
		return bufferSizes[bufferIDs[i]] > bufferSizes[bufferIDs[j]]
	})

	futures := make([]*conc.Future[any], 0)
	for _, bufferID := range bufferIDs {
		buffer := t.groupBuffers[bufferID]
		size := buffer.pressureBytes()
		currentMemorySize -= int64(size)

		future := t.flushPool.Submit(func() (any, error) {
			if err := buffer.FlushChunk(); err != nil {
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

func (t *clusterShuffleCompactionTask) flushAll() error {
	var group errgroup.Group
	group.SetLimit(16)
	for _, buffer := range t.groupBuffers {
		group.Go(buffer.Close)
	}
	return group.Wait()
}

func (t *clusterShuffleCompactionTask) cleanUp(ctx context.Context) {
	if t.stable != nil {
		t.stable.close()
	}
	for _, buffer := range t.groupBuffers {
		buffer.lock.Lock()
		buffer.releaseBuilder()
		var err error
		if !buffer.closed {
			err = buffer.writer.Abort()
			buffer.closed = true
		}
		buffer.lock.Unlock()
		if err != nil {
			mlog.RatedWarn(ctx, 1.0, "failed to close cluster shuffle writer during cleanup", mlog.Int("bufferID", buffer.id), mlog.Err(err))
		}
	}
	t.groupBuffers = nil
	t.stable = nil
	if t.mappingPool != nil {
		t.mappingPool.Release()
	}
	if t.flushPool != nil {
		t.flushPool.Release()
	}
}

func (t *clusterShuffleCompactionTask) getWriterOpts(enableMCLV bool) []storage.RwOption {
	opts := []storage.RwOption{
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithUseLoonFFI(t.compactionParams.UseLoonFFI),
		storage.WithWriterFormat(t.compactionParams.GetStorageFormat()),
	}
	if t.lobContext != nil && t.lobContext.ShouldRewriteAnyField() {
		lobBasePath := storage.SegmentPartitionBasePath(t.compactionParams.StorageConfig.GetRootPath(), t.collectionID, t.partitionID)
		textColumnConfigs := t.lobContext.GetTextColumnConfigs(
			lobBasePath,
			t.compactionParams.TextInlineThreshold,
			t.compactionParams.TextMaxLobFileBytes,
			t.compactionParams.TextFlushThresholdBytes,
		)
		if len(textColumnConfigs) > 0 {
			opts = append(opts, storage.WithTextColumnConfigs(textColumnConfigs))
		}
	}
	if enableMCLV {
		opts = append(opts, storage.WithVectorClusterRows())
	}
	return opts
}

func (t *clusterShuffleCompactionTask) initLOBCompactionContext(ctx context.Context) error {
	textFieldIDs := compaction.GetTEXTFieldIDsFromSchema(t.plan.GetSchema())
	if len(textFieldIDs) == 0 {
		return nil
	}
	hasManifest := false
	for _, seg := range t.plan.GetSegmentBinlogs() {
		if seg.GetManifest() != "" {
			hasManifest = true
			break
		}
	}
	if !hasManifest {
		return nil
	}

	t.lobContext = compaction.NewLOBCompactionContext()
	sourceSegmentCount := len(t.plan.GetSegmentBinlogs())
	t.lobContext.SetCompactionType(datapb.CompactionType_ClusteringCompaction, sourceSegmentCount, 0)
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
	return nil
}

// assignVectorBatch computes per-row target (dst_gid, dst_cid) assignments using process-cached
// HeadIndex + BitsetView, routing NULL rows exclusively to is_null_group (dst_cid = 0), retaining
// COSINE zero-norm rows in-place when their current L2 centroid remains writable (or routing to
// the first writable centroid otherwise), and lazy-falling back to exact linear scan if HNSW returns slot < 0.
func (m *stableMapping) assignVectorBatch(
	ctx context.Context,
	segID int64,
	srcGID int64,
	r storage.Record,
	fieldID int64,
) ([]int64, *storage.VectorClusterRecordData, error) {
	rows := r.Len()
	col, exists := storage.TryRecordColumn(r, fieldID)
	if !exists || col == nil {
		return nil, nil, merr.WrapErrDataIntegrityMsg("missing vector column %d on segment %d", fieldID, segID)
	}

	groups := make([]int64, rows)
	clusterIDs := make([]int32, rows)
	validBuf := make([]byte, 0, rows*m.vecByteWidth)
	validRows := make([]int, 0, rows)
	dimInt := int(m.dim)
	var scratchFP32 []float32
	var scratchFP64 []float64
	var oldCD *storage.VectorClusterRecordData
	var srcTbl *clusterutil.GroupOffsetTable
	var oldResolved bool
	firstWritableSlot := -2
	if m.metricType == "COSINE" {
		scratchFP64 = make([]float64, dimInt)
	}

	for i := 0; i < rows; i++ {
		rawVec, isNull, err := extractCompactionDenseVector(col, i, m.vecByteWidth)
		if err != nil {
			return nil, nil, err
		}
		if isNull {
			if m.specialGID <= 0 {
				return nil, nil, merr.WrapErrDataIntegrityMsg("NULL vector encountered without G_special on segment %d", segID)
			}
			groups[i] = m.specialGID
			clusterIDs[i] = 0
			continue
		}
		if m.metricType == "COSINE" {
			l2Norm, zErr := clusterutil.DecodeRawVectorToFloat64(rawVec, m.dtype, dimInt, scratchFP64)
			if zErr != nil {
				return nil, nil, zErr
			}
			if l2Norm <= 0 {
				if srcGID > 0 && (m.specialGID <= 0 || srcGID != m.specialGID) {
					if !oldResolved {
						oldCD = storage.GetRecordVectorClusterData(r)
						srcTbl, _ = m.snapshot.GroupOffsetIndex(srcGID)
						oldResolved = true
					}
					if oldCD != nil && i < len(oldCD.Stats.ClusterIDs) && srcTbl != nil {
						oldCID := oldCD.Stats.ClusterIDs[i]
						if oldSlot, ok := srcTbl.HeadOffset(oldCID); ok && !isSlotMaskedCompactor(m.disableBitset, oldSlot) && m.groups[srcGID] != nil {
							groups[i] = srcGID
							clusterIDs[i] = oldCID
							continue
						}
					}
				}
				if firstWritableSlot == -2 {
					firstWritableSlot = firstUnmaskedSlotCompactor(m.disableBitset, m.topo.Len())
				}
				if firstWritableSlot < 0 {
					return nil, nil, merr.WrapErrDataIntegrityMsg("no writable centroid slot found for COSINE zero-norm vector on segment %d", segID)
				}
				cid, gid, ok := m.snapshot.ClusterIdentity(firstWritableSlot)
				if !ok || cid <= 0 || m.groups[gid] == nil {
					return nil, nil, merr.WrapErrDataIntegrityMsg("invalid writable centroid slot %d for COSINE zero-norm vector", firstWritableSlot)
				}
				groups[i] = gid
				clusterIDs[i] = cid
				continue
			}
			if l2Norm < 1e-12 {
				// Rescale tiny/subnormal nonzero vectors in transient SearchMasked query buffer so
				// single-precision FP32 squaring inside Knowhere never underflows ||v||_2 to 0.
				if scratchFP32 == nil {
					scratchFP32 = make([]float32, dimInt)
				}
				inv := 1.0 / l2Norm
				for d := 0; d < dimInt; d++ {
					scratchFP32[d] = float32(scratchFP64[d] * inv)
				}
				validBuf = appendEncodedFloat32VectorBytes(validBuf, m.dtype, scratchFP32)
				validRows = append(validRows, i)
				continue
			}
		}
		validBuf = append(validBuf, rawVec...)
		validRows = append(validRows, i)
	}

	if len(validRows) > 0 {
		slots, _, err := m.headLease.Index().SearchMasked(ctx, validBuf, int64(len(validRows)), 1, m.disableBitset, m.topo.Len())
		if err != nil {
			return nil, nil, err
		}
		for idx, rowIdx := range validRows {
			slot := int(slots[idx])
			if slot < 0 || slot >= m.topo.Len() || isSlotMaskedCompactor(m.disableBitset, slot) {
				return nil, nil, merr.WrapErrServiceInternalMsg("head index top-1 search returned invalid or masked centroid slot %d on segment %d", slot, segID)
			}
			cid, gid, ok := m.snapshot.ClusterIdentity(slot)
			if !ok || cid <= 0 {
				return nil, nil, merr.WrapErrDataIntegrityMsg("invalid shuffle centroid slot %d", slot)
			}
			if m.groups[gid] == nil {
				return nil, nil, merr.WrapErrDataIntegrityMsg("shuffle routed to non-writable or unknown group %d", gid)
			}
			groups[rowIdx] = gid
			clusterIDs[rowIdx] = cid
		}
	}

	return groups, &storage.VectorClusterRecordData{
		FieldID: fieldID,
		Stats:   storage.VectorClusterStats{ClusterIDs: clusterIDs},
	}, nil
}
