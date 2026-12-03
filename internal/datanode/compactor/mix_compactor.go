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
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type mixCompactionTask struct {
	binlogIO    io.BinlogIO
	cm          storage.ChunkManager
	currentTime time.Time

	plan *datapb.CompactionPlan

	ctx    context.Context
	cancel context.CancelFunc

	collectionID int64
	partitionID  int64
	targetSize   int64
	maxRows      int64

	bm25FieldIDs []int64

	done chan struct{}
	tr   *timerecord.TimeRecorder

	compactionParams compaction.Params
	sortByFieldIDs   []int64

	ttlFieldID int64

	// lobContext holds LOB compaction strategy decisions for TEXT columns
	lobContext            *compaction.LOBCompactionContext
	lobContextInitialized bool

	// estimatedOutputSegmentCount is the estimated number of output segments
	// computed during preCompact, used for LOB compaction strategy decision
	estimatedOutputSegmentCount int64
}

var _ Compactor = (*mixCompactionTask)(nil)

func NewMixCompactionTask(
	ctx context.Context,
	binlogIO io.BinlogIO,
	cm storage.ChunkManager,
	plan *datapb.CompactionPlan,
	compactionParams compaction.Params,
	sortByFieldIDs []int64,
) *mixCompactionTask {
	ctx1, cancel := context.WithCancel(ctx)
	return &mixCompactionTask{
		ctx:              ctx1,
		cancel:           cancel,
		binlogIO:         binlogIO,
		cm:               cm,
		plan:             plan,
		tr:               timerecord.NewTimeRecorder("mergeSplit compaction"),
		currentTime:      time.Now(),
		done:             make(chan struct{}, 1),
		compactionParams: compactionParams,
		sortByFieldIDs:   sortByFieldIDs,
	}
}

// preCompact exams whether its a valid compaction plan, and init the collectionID and partitionID
func (t *mixCompactionTask) preCompact() error {
	if ok := funcutil.CheckCtxValid(t.ctx); !ok {
		return t.ctx.Err()
	}

	if len(t.plan.GetSegmentBinlogs()) < 1 {
		// The plan is produced by datacoord, so a malformed plan is an internal
		// protocol violation, not user input.
		return merr.WrapErrServiceInternalMsg("compaction plan is illegal, there's no segments in compaction plan, planID = %d", t.GetPlanID())
	}

	if t.plan.GetMaxSize() == 0 {
		return merr.WrapErrServiceInternalMsg("compaction plan is illegal, empty maxSize, planID = %d", t.GetPlanID())
	}

	t.collectionID = t.plan.GetSegmentBinlogs()[0].GetCollectionID()
	t.partitionID = t.plan.GetSegmentBinlogs()[0].GetPartitionID()
	t.targetSize = t.plan.GetMaxSize()
	t.bm25FieldIDs = GetBM25FieldIDs(t.plan.GetSchema())
	t.ttlFieldID = getTTLFieldID(t.plan.GetSchema())
	currSize := int64(0)
	for _, segmentBinlog := range t.plan.GetSegmentBinlogs() {
		for i, fieldBinlog := range segmentBinlog.GetFieldBinlogs() {
			for _, binlog := range fieldBinlog.GetBinlogs() {
				if i == 0 {
					t.maxRows += binlog.GetEntriesNum()
				}
				currSize += binlog.GetMemorySize()
			}
		}
	}
	if t.maxRows == 0 {
		t.maxRows = t.plan.GetTotalRows()
	}

	t.estimatedOutputSegmentCount = int64(math.Ceil(float64(currSize) / float64(t.targetSize)))
	if maxSegmentRows := t.plan.GetMaxSegmentRows(); maxSegmentRows > 0 {
		// The writer also cuts an output segment on rows, so one input can
		// split into several outputs while its bytes stay under targetSize.
		t.estimatedOutputSegmentCount = max(t.estimatedOutputSegmentCount,
			int64(math.Ceil(float64(t.maxRows)/float64(maxSegmentRows))))
	}
	mlog.Info(context.TODO(), "preCompaction analyze",
		mlog.Int64("planID", t.GetPlanID()),
		mlog.Int64("inputSize", currSize),
		mlog.Int64("targetSize", t.targetSize),
		mlog.Int("inputSegmentCount", len(t.plan.GetSegmentBinlogs())),
		mlog.Int64("estimatedOutputSegmentCount", t.estimatedOutputSegmentCount),
	)

	return nil
}

func (t *mixCompactionTask) ensureLOBCompactionContext(ctx context.Context) error {
	if t.lobContextInitialized {
		return nil
	}
	if err := t.initLOBCompactionContext(ctx); err != nil {
		return err
	}
	t.lobContextInitialized = true
	return nil
}

func (t *mixCompactionTask) buildWriterOptions(ctx context.Context) []storage.RwOption {
	writerOpts := []storage.RwOption{
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
		storage.WithUseLoonFFI(t.compactionParams.UseLoonFFI),
		storage.WithWriterFormat(t.compactionParams.GetStorageFormat()),
	}
	writerOpts = withDeferredBloomFilter(writerOpts, t.compactionParams.EnableDeferredBloomFilter, t.maxRows)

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
			writerOpts = append(writerOpts, storage.WithTextColumnConfigs(textColumnConfigs))
			mlog.Info(ctx, "TEXT column REWRITE_ALL mode enabled",
				mlog.Int("rewriteFieldCount", len(textColumnConfigs)),
			)
		}
	}
	if t.lobContext != nil && t.lobContext.HasReuseAllFields() {
		writerOpts = append(writerOpts, storage.WithTextRefsAsBinary())
	}

	return writerOpts
}

func (t *mixCompactionTask) mergeSplit(
	ctx context.Context,
) ([]*datapb.CompactionSegment, error) {
	_ = t.tr.RecordSpan()

	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "MergeSplit")
	defer span.End()

	if err := t.ensureLOBCompactionContext(ctx); err != nil {
		return nil, err
	}

	segIDAlloc := allocator.NewLocalAllocator(t.plan.GetPreAllocatedSegmentIDs().GetBegin(), t.plan.GetPreAllocatedSegmentIDs().GetEnd())
	logIDAlloc := allocator.NewLocalAllocator(t.plan.GetPreAllocatedLogIDs().GetBegin(), t.plan.GetPreAllocatedLogIDs().GetEnd())
	compAlloc := NewCompactionAllocator(segIDAlloc, logIDAlloc)

	writerSchema := t.plan.GetSchema()

	writerOpts := t.buildWriterOptions(ctx)

	mWriter, err := NewMultiSegmentWriter(ctx,
		t.binlogIO, compAlloc, t.plan.GetMaxSize(), writerSchema,
		t.compactionParams, t.maxRows, t.partitionID, t.collectionID, t.GetChannelName(), 4096,
		writerOpts...,
	)
	if err != nil {
		return nil, err
	}
	mWriter.SetSegmentMaxRows(t.plan.GetMaxSegmentRows())

	deletedRowCount := int64(0)
	expiredRowCount := int64(0)

	pkField, err := typeutil.GetPrimaryFieldSchema(t.plan.GetSchema())
	if err != nil {
		mlog.Warn(context.TODO(), "failed to get pk field from schema")
		return nil, err
	}

	lineage := newTextSizeLineage(writerSchema, t.lobContext, t.plan.GetSegmentBinlogs())
	for i, seg := range t.plan.GetSegmentBinlogs() {
		input, err := t.prepareMixSegment(ctx, seg, pkField)
		if err != nil {
			_ = mWriter.Abort()
			return nil, err
		}
		del, exp, err := t.writeSegment(ctx, seg, input, mWriter, pkField, writerSchema, lineage, i)
		input.close()
		if err != nil {
			_ = mWriter.Abort()
			return nil, err
		}
		deletedRowCount += del
		expiredRowCount += exp
	}
	if err := mWriter.Close(); err != nil {
		mlog.Warn(ctx, "compact wrong, failed to finish writer", mlog.Err(err))
		return nil, err
	}
	res := mWriter.GetCompactionSegments()
	lineage.finish(res)
	if len(res) == 0 {
		// append an empty segment
		id, err := segIDAlloc.AllocOne()
		if err != nil {
			return nil, err
		}
		// Stats stays nil for the empty placeholder. The receiver's
		// NewSegmentInfo path tolerates nil Stats and populates it
		// from the (empty) arrays on first read; an empty CompactionSegment
		// has no aggregate footprint to report.
		res = append(res, &datapb.CompactionSegment{
			SegmentID: id,
			NumOfRows: 0,
			Channel:   t.GetChannelName(),
		})
	}

	totalElapse := t.tr.RecordSpan()
	mlog.Info(context.TODO(), "compact mergeSplit end",
		mlog.Int64("deleted row count", deletedRowCount),
		mlog.Int64("expired entities", expiredRowCount),
		mlog.Duration("total elapse", totalElapse))

	return res, nil
}

// rebuildPKLookupIndex reads the pk_indexed strategy from the plan-level
// directive CompactionPlan.build_pk_index (design R3: DataNode has no catalog
// access and cannot infer the collection's PK index type from segment index
// meta, so DataCoord issues one directive per plan) and rebuilds the PK lookup
// index artifact for pk_indexed outputs (design §Compaction). The
// implementation is fixed to STL_SORT (fixed-type decision 2026-12-08); false
// (the zero value) means "do not build": the plan's outputs are data_sorted or
// carry no lookup index, and the legacy path stays untouched. A nil builder
// leaves the output with no artifact; the pk_indexed fact is the Finished
// system SegmentIndex row DataCoord registers from the artifact identity the
// builder returns (design R1/R3 — the DataNode -> DataCoord direction carries
// no handshake bit). The artifact build integration is a follow-up (design
// Open question 1).
func (t *mixCompactionTask) rebuildPKLookupIndex(
	ctx context.Context,
	res []*datapb.CompactionSegment,
) error {
	if !t.plan.GetBuildPkIndex() {
		return nil
	}
	for _, seg := range res {
		builder := compaction.NewPKIndexBuilder()
		if builder == nil {
			continue
		}
		artifact, err := builder.Build(ctx, seg)
		if err != nil {
			return err
		}
		// The artifact identity (PKIndexArtifact.FileKeys) is carried back to
		// DataCoord by the follow-up wire field, which registers the Finished
		// system SegmentIndex row the readiness gate reads (design R1/R3).
		// Until that wire lands the build is a no-op seam.
		_ = artifact
	}
	return nil
}

type mixSegmentInput struct {
	reader         storage.RecordReader
	existingFields map[int64]struct{}
	delta          map[any]typeutil.Timestamp
}

func (input *mixSegmentInput) close() {
	if input.reader != nil {
		_ = input.reader.Close()
		input.reader = nil
	}
}

func (t *mixCompactionTask) prepareMixSegment(ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs, pkField *schemapb.FieldSchema,
) (*mixSegmentInput, error) {
	delta, err := compaction.ComposeDeleteFromDeltalogs(ctx, pkField.DataType, seg,
		storage.WithDownloader(t.binlogIO.Download),
		storage.WithStorageConfig(t.compactionParams.StorageConfig))
	if err != nil {
		mlog.Warn(context.TODO(), "compact wrong, fail to merge deltalogs", mlog.Err(err))
		return nil, err
	}

	textDecodeConfigs, err := t.lobContext.GetSourceTextColumnConfigs(seg.GetManifest())
	if err != nil {
		return nil, err
	}
	readBasis := compactionReadBasis(t.plan, seg)
	readBufferSize := compactionReaderBufferSize(
		readBasis,
		paramtable.Get().CommonCfg.ReadBatchCount.GetAsInt64(),
		1,
		int64(packed.DefaultReadBufferSize),
		paramtable.Get().DataNodeCfg.SortReadBufferSize.GetAsSize(),
	)
	reader, existingFields, err := newTextDecodedCompactionSegmentRecordReader(ctx, seg, t.plan.GetSchema(), t.compactionParams.StorageConfig, textDecodeConfigs,
		storage.WithCollectionID(t.collectionID),
		storage.WithDownloader(t.binlogIO.Download),
		storage.WithVersion(seg.GetStorageVersion()),
		storage.WithBufferSize(readBufferSize),
		storage.WithStorageConfig(t.compactionParams.StorageConfig),
	)
	if err != nil {
		mlog.Warn(context.TODO(), "compact wrong, failed to new insert binlogs reader", mlog.Err(err))
		return nil, err
	}
	return &mixSegmentInput{reader: reader, existingFields: existingFields, delta: delta}, nil
}

func (t *mixCompactionTask) writeSegment(ctx context.Context,
	seg *datapb.CompactionSegmentBinlogs, input *mixSegmentInput,
	mWriter *MultiSegmentWriter, pkField *schemapb.FieldSchema,
	writerSchema *schemapb.CollectionSchema, lineage *textSizeLineage, source int,
) (deletedRowCount, expiredRowCount int64, err error) {
	entityFilter := compaction.NewEntityFilter(input.delta, t.plan.GetCollectionTtl(), t.currentTime, seg.GetCommitTimestamp())

	materializer, err := NewRecordMaterializer(writerSchema, writerSchema.GetFunctions(), input.existingFields)
	if err != nil {
		mlog.Warn(ctx, "compact wrong, failed to init record materializer", mlog.Err(err))
		return
	}
	defer materializer.Close()

	write := mWriter.Write
	if lineage != nil {
		lineage.sources[source].present = input.existingFields
		write = func(r storage.Record) error {
			if err := mWriter.Write(r); err != nil {
				return err
			}
			lineage.recordRange(mWriter.currentSegmentID, source, r, 0, r.Len())
			return nil
		}
	}
	hasTTLField := t.ttlFieldID >= common.StartOfUserFieldID
	var totalRowsRead int64

	for {
		var r storage.Record
		r, err = input.reader.Next()
		if err != nil {
			if err == sio.EOF {
				err = nil
				break
			} else {
				mlog.Warn(context.TODO(), "compact wrong, failed to iter through data", mlog.Err(err))
				return
			}
		}

		baseRecord := r
		r, err = materializer.Wrap(baseRecord)
		if err != nil {
			mlog.Warn(ctx, "compact wrong, failed to materialize record", mlog.Err(err))
			return
		}

		totalRowsRead += int64(r.Len())

		var (
			pkArray = r.Column(pkField.FieldID)
			tsArray = r.Column(common.TimeStampField).(*array.Int64)
			ttlArr  *array.Int64

			sliceStart = -1
			rb         *storage.RecordBuilder
		)

		if hasTTLField {
			ttlArr = r.Column(t.ttlFieldID).(*array.Int64)
		}

		for i := range r.Len() {
			// Filtering deleted entities
			var pk any
			switch pkField.DataType {
			case schemapb.DataType_Int64:
				pk = pkArray.(*array.Int64).Value(i)
			case schemapb.DataType_VarChar:
				pk = pkArray.(*array.String).Value(i)
			default:
				panic("invalid data type")
			}
			ts := typeutil.Timestamp(tsArray.Value(i))
			expireTs := int64(-1)
			if hasTTLField {
				if ttlArr.IsValid(i) {
					expireTs = ttlArr.Value(i)
				}
			}
			if entityFilter.Filtered(pk, ts, expireTs) {
				if rb == nil {
					rb = storage.NewRecordBuilder(writerSchema)
				}
				if sliceStart != -1 {
					// Append is not atomic: a failed builder may hold a partial
					// row and must never reach Build.
					if err = rb.Append(r, sliceStart, i); err != nil {
						rb.Release()
						cleanupMaterializedRecord(r)
						return 0, 0, err
					}
				}
				sliceStart = -1
				continue
			}

			if sliceStart == -1 {
				sliceStart = i
			}
		}

		if rb != nil {
			if sliceStart != -1 {
				if err = rb.Append(r, sliceStart, r.Len()); err != nil {
					rb.Release()
					cleanupMaterializedRecord(r)
					return 0, 0, err
				}
			}
			if rb.GetRowNum() > 0 {
				err := func() error {
					rec := rb.Build()
					defer rec.Release()
					out := overwriteRecordTimestamps(rec, seg.GetCommitTimestamp())
					if out != rec {
						defer out.Release()
					}
					return write(out)
				}()
				if err != nil {
					rb.Release()
					cleanupMaterializedRecord(r)
					return 0, 0, err
				}
			}
			rb.Release()
		} else {
			out := overwriteRecordTimestamps(r, seg.GetCommitTimestamp())
			err := write(out)
			if out != r {
				out.Release()
			}
			if err != nil {
				cleanupMaterializedRecord(r)
				return 0, 0, err
			}
		}
		cleanupMaterializedRecord(r)
	}

	if lineage != nil {
		lineage.sources[source].read = totalRowsRead
	}
	deltalogDeleteEntriesCount := len(input.delta)
	deletedRowCount = int64(entityFilter.GetDeletedCount())
	expiredRowCount = int64(entityFilter.GetExpiredCount())

	// track segment row statistics for LOB compaction in REUSE_ALL mode
	// this is used to update LOB file valid_rows based on per-segment deletion ratio
	if t.lobContext != nil && t.lobContext.HasReuseAllFields() {
		totalDeleted := deletedRowCount + expiredRowCount
		t.lobContext.SetSegmentRowStats(seg.GetSegmentID(), totalRowsRead, totalDeleted)
	}

	metrics.DataNodeCompactionDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(deltalogDeleteEntriesCount))
	metrics.DataNodeCompactionMissingDeleteCount.WithLabelValues(fmt.Sprint(t.collectionID)).Add(float64(entityFilter.GetMissingDeleteCount()))

	return
}

func (t *mixCompactionTask) Compact() (*datapb.CompactionPlanResult, error) {
	t.tr.RecordSpan()
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(t.ctx, fmt.Sprintf("MixCompact-%d", t.GetPlanID()))
	defer span.End()
	compactStart := time.Now()

	mlog.Info(ctx, "compact start",
		mlog.Int64("planID", t.plan.GetPlanID()),
		mlog.String("type", t.plan.GetType().String()),
		mlog.String("channel", t.plan.GetChannel()),
		mlog.Int("segmentNum", len(t.plan.GetSegmentBinlogs())),
		mlog.Int64("totalRows", t.plan.GetTotalRows()),
		mlog.Any("compactionParams", t.compactionParams))

	if err := t.preCompact(); err != nil {
		mlog.Warn(context.TODO(), "compact wrong, failed to preCompact", mlog.Err(err))
		return nil, err
	}

	ctxTimeout, cancelAll := context.WithCancel(ctx)
	defer cancelAll()

	mlog.Info(context.TODO(), "compact start")
	// Decompress compaction binlogs first
	if err := binlog.DecompressCompactionBinlogsWithRootPath(t.compactionParams.StorageConfig.GetRootPath(), t.plan.SegmentBinlogs); err != nil {
		mlog.Warn(context.TODO(), "compact wrong, fail to decompress compaction binlogs", mlog.Err(err))
		return nil, err
	}
	if err := t.ensureLOBCompactionContext(ctx); err != nil {
		return nil, err
	}

	useMergeSort := compaction.CanMergeSort(t.plan, t.compactionParams)

	var res []*datapb.CompactionSegment
	var err error
	if useMergeSort {
		mlog.Info(context.TODO(), "compact by merge sort")
		writerOpts := t.buildWriterOptions(ctx)
		res, err = mergeSortMultipleSegments(ctxTimeout, t.plan, t.collectionID, t.partitionID, t.maxRows, t.binlogIO,
			t.plan.GetSegmentBinlogs(), t.tr, t.currentTime, t.plan.GetCollectionTtl(), t.compactionParams,
			writerOpts, t.lobContext, t.sortByFieldIDs)
		if err != nil {
			// Compactor-boundary catch-all: mergeSortMultipleSegments can fail
			// before it ever reaches the merge sort step (reader/writer
			// construction, deltalog composition, ...), and those paths don't
			// log on their own, so this line is their only record.
			mlog.Warn(ctx, "compact wrong, merge sort compaction failed (compactor boundary)",
				mlog.Int64("planID", t.GetPlanID()),
				mlog.Int64("collectionID", t.collectionID),
				mlog.Err(err))
			return nil, err
		}
	} else {
		res, err = t.mergeSplit(ctxTimeout)
		if err != nil {
			mlog.Warn(context.TODO(), "compact wrong, failed to mergeSplit", mlog.Err(err))
			return nil, err
		}
	}

	// Carry the pk_indexed strategy from the plan-level directive onto the
	// outputs and rebuild the PK lookup index artifact for pk_indexed outputs.
	// data_sorted outputs (merge sort path, and the default plan) need no
	// artifact — the PK column is the access path. The build integration lands
	// with the in-repo indexbuild scalar channel (design Open question 1); until
	// then a pk_indexed output carries no artifact (and no Finished system
	// SegmentIndex row) and never satisfies the readiness gate.
	if err := t.rebuildPKLookupIndex(ctx, res); err != nil {
		return nil, err
	}

	mlog.Info(context.TODO(), "compact done", mlog.Duration("compact elapse", time.Since(compactStart)), mlog.Any("res", res))

	// apply LOB compaction for TEXT columns (REUSE_ALL mode)
	if err := t.applyLOBCompaction(ctx, res); err != nil {
		return nil, err
	}

	// Build text index inline for each output segment so the segment arrives at
	// QueryNode with TextStatsLogs populated, avoiding the CGO_LOAD CreateTextIndex
	// fallback at load time. Mirrors sortCompaction.
	//
	// Only sorted outputs get an inline text index. Unsorted mix-compaction outputs
	// (from mergeSplit) are interim: a later sortcompaction will re-emit them as
	// sorted and build the text index inline at that step. Building here would be
	// discarded work. For non-external collections, stats_inspector also skips
	// unsorted segments in its TextIndexJob filter, so the index would never be
	// promoted to text_stats_logs in datacoord either. External collections are the
	// exception (allowUnsorted = collection.IsExternal() in stats_inspector.go),
	// where the async TextIndexJob still covers unsorted segments as a fallback.
	textIndexStart := time.Now()
	for _, resultSegment := range res {
		if resultSegment.GetNumOfRows() == 0 {
			continue
		}
		if !resultSegment.GetIsSorted() {
			continue
		}
		textStatsLogs, err := t.createTextIndex(ctx, resultSegment)
		if err != nil {
			mlog.Warn(context.TODO(), "failed to create text indexes",
				mlog.Int64("targetSegmentID", resultSegment.GetSegmentID()), mlog.Err(err))
			return nil, err
		}
		// For V3 segments, register text index stats in manifest.
		// TextStatsLogs already carries full object keys for mixed-version compatibility;
		// AddStatsToManifest stores the manifest-relative representation at commit time.
		if resultSegment.GetManifest() != "" && len(textStatsLogs) > 0 {
			statEntries := packed.TextIndexStatEntries(textStatsLogs, t.plan.GetCurrentScalarIndexVersion())
			newManifest, mErr := packed.AddStatsToManifest(
				resultSegment.GetManifest(), t.compactionParams.StorageConfig, statEntries)
			if mErr != nil {
				mlog.Warn(context.TODO(), "failed to add text index stats to manifest",
					mlog.Int64("targetSegmentID", resultSegment.GetSegmentID()), mlog.Err(mErr))
				return nil, mErr
			}
			resultSegment.Manifest = newManifest
			// Dual-write: V3 segments store text index stats in both manifest and segment metadata.
			// Manifest is the source of truth at load time; metadata acts as a placeholder so that
			// needDoTextIndex() in stats_inspector.go won't trigger a redundant TextIndexJob.
		}
		resultSegment.TextStatsLogs = textStatsLogs
	}
	createTextIndexCost := time.Since(textIndexStart)
	metrics.DataNodeCompactionStageLatency.
		WithLabelValues(paramtable.GetStringNodeID(), t.plan.GetType().String(), "create_text_index").
		Observe(float64(createTextIndexCost.Milliseconds()))
	mlog.Info(context.TODO(), "compact create text index done", mlog.Duration("createTextIndexCost", createTextIndexCost))

	planResult := &datapb.CompactionPlanResult{
		State:    datapb.CompactionTaskState_completed,
		PlanID:   t.GetPlanID(),
		Channel:  t.GetChannelName(),
		Segments: res,
		Type:     t.plan.GetType(),
	}
	return planResult, nil
}

func (t *mixCompactionTask) Complete() {
	t.done <- struct{}{}
}

func (t *mixCompactionTask) Stop() {
	t.cancel()
	<-t.done
}

func (t *mixCompactionTask) GetPlanID() typeutil.UniqueID {
	return t.plan.GetPlanID()
}

func (t *mixCompactionTask) GetChannelName() string {
	return t.plan.GetChannel()
}

func (t *mixCompactionTask) GetCompactionType() datapb.CompactionType {
	return t.plan.GetType()
}

func (t *mixCompactionTask) GetCollection() typeutil.UniqueID {
	return t.plan.GetSegmentBinlogs()[0].GetCollectionID()
}

func (t *mixCompactionTask) GetSlotUsage() int64 {
	return t.plan.GetSlotUsage()
}

func (t *mixCompactionTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.compactionParams.StorageConfig
}

func GetBM25FieldIDs(coll *schemapb.CollectionSchema) []int64 {
	return lo.FilterMap(coll.GetFunctions(), func(function *schemapb.FunctionSchema, _ int) (int64, bool) {
		if function.GetType() == schemapb.FunctionType_BM25 {
			return function.GetOutputFieldIds()[0], true
		}
		return 0, false
	})
}

// applyLOBCompaction handles TEXT column LOB file merging for REUSE_ALL strategy.
// this is called after compaction completes to update output manifests with merged LOB file references.
// it uses t.lobContext which was initialized by initLOBCompactionContext before compaction.
//
// This function handles two scenarios:
//   - REUSE_ALL: all TEXT fields reuse existing LOB files, merge LOB file references
//   - REWRITE_ALL: all TEXT fields are rewritten, LOB files handled by segment writer
//
// createTextIndex delegates to the shared package-level createTextIndex helper,
// sourcing collection/partition from the task and segment-specific fields from the
// output segment. Mirrors sortCompactionTask.createTextIndex.
func (t *mixCompactionTask) createTextIndex(ctx context.Context,
	segment *datapb.CompactionSegment,
) (map[int64]*datapb.TextIndexStats, error) {
	return createTextIndex(ctx, t.cm, t.plan, t.compactionParams, segment.GetStorageVersion(),
		t.collectionID, t.partitionID, segment.GetSegmentID(), t.GetPlanID(), segment)
}

// NOTE: SetSegmentRowStats() must be called during compaction iteration to track deleted rows per segment.
func (t *mixCompactionTask) applyLOBCompaction(ctx context.Context, outputSegments []*datapb.CompactionSegment) error {
	if t.lobContext == nil {
		return nil
	}

	if !t.lobContext.HasReuseAllFields() {
		mlog.Info(context.TODO(), "all TEXT fields use REWRITE_ALL, no LOB file merging needed")
		return nil
	}

	// merge LOB file references for REUSE_ALL fields to output manifests
	outputManifests := make(map[int64]string)
	for _, seg := range outputSegments {
		if seg.GetManifest() != "" {
			outputManifests[seg.GetSegmentID()] = seg.GetManifest()
		}
	}

	if len(outputManifests) == 0 {
		return nil
	}

	updatedManifests, err := compaction.ApplyLobCompactionToManifests(t.lobContext, outputManifests, t.compactionParams.StorageConfig)
	if err != nil {
		return err
	}

	// update output segments with new manifest paths (version changed after LOB commit)
	for _, seg := range outputSegments {
		if newManifest, ok := updatedManifests[seg.GetSegmentID()]; ok {
			seg.Manifest = newManifest
		}
	}

	reuseAllFieldIDs := t.lobContext.GetReuseAllFieldIDs()
	rewriteAllFieldIDs := t.lobContext.GetRewriteAllFieldIDs()
	mlog.Info(context.TODO(), "LOB file references merged to output manifests",
		mlog.Int("outputSegmentCount", len(outputManifests)),
		mlog.Int64s("reuseAllFieldIDs", reuseAllFieldIDs),
		mlog.Int64s("rewriteAllFieldIDs", rewriteAllFieldIDs),
		mlog.Any("updatedManifests", updatedManifests),
	)

	return nil
}

// initLOBCompactionContext initializes the LOB compaction context for TEXT columns.
// this is called before compaction starts to determine REUSE_ALL vs REWRITE_ALL strategy.
func (t *mixCompactionTask) initLOBCompactionContext(ctx context.Context) error {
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

	mlog.Info(context.TODO(), "initializing LOB compaction context for TEXT columns")

	// collect source segment manifests
	sourceManifests := make(map[int64]string)
	for _, seg := range t.plan.GetSegmentBinlogs() {
		if seg.GetManifest() != "" {
			sourceManifests[seg.GetSegmentID()] = seg.GetManifest()
		}
	}

	// collect LOB files from source manifests
	lobFilesBySegment, err := compaction.CollectLobFilesFromManifests(sourceManifests, t.compactionParams.StorageConfig)
	if err != nil {
		return err
	}

	// check if there are any LOB files
	hasLobFiles := false
	for _, files := range lobFilesBySegment {
		if len(files) > 0 {
			hasLobFiles = true
			break
		}
	}
	if !hasLobFiles {
		mlog.Info(context.TODO(), "no LOB files found in source segments")
	}

	// create LOB compaction context and compute strategies
	t.lobContext = compaction.NewLOBCompactionContext()
	for segID, files := range lobFilesBySegment {
		t.lobContext.AddSegmentLobFiles(segID, files)
	}

	// set compaction type to check for forced strategy
	// for mix compaction:
	//   - if 1 segment splits into N segments: force REWRITE_ALL
	//   - otherwise: compute strategy based on hole ratio
	sourceSegmentCount := len(t.plan.GetSegmentBinlogs())
	targetSegmentCount := int(t.estimatedOutputSegmentCount)
	t.lobContext.SetCompactionType(datapb.CompactionType_MixCompaction, sourceSegmentCount, targetSegmentCount)

	t.lobContext.ComputeStrategies(textFieldIDs, t.compactionParams.LOBHoleRatioThreshold)
	outputPartitionBase := storage.SegmentPartitionBasePath(
		t.compactionParams.StorageConfig.GetRootPath(), t.collectionID, t.partitionID)
	partitionBaseMismatch, err := compaction.LOBSourcePartitionBaseMismatch(sourceManifests, outputPartitionBase)
	if err != nil {
		return err
	}
	if partitionBaseMismatch {
		t.lobContext.ForceRewriteAllAcrossPartitionBases(textFieldIDs)
		mlog.Info(ctx, "forcing TEXT LOB rewrite across partition namespaces",
			mlog.Int64("planID", t.GetPlanID()),
			mlog.String("outputPartitionBase", outputPartitionBase),
			mlog.Int64s("textFieldIDs", textFieldIDs))
	}

	// log strategy decisions
	for fieldID, decision := range t.lobContext.Decisions {
		mlog.Info(context.TODO(), "LOB compaction strategy decided",
			mlog.Int64("fieldID", fieldID),
			mlog.String("strategy", func() string {
				if decision.Strategy == compaction.LOBStrategyReuseAll {
					return "REUSE_ALL"
				}
				return "REWRITE_ALL"
			}()),
			mlog.Bool("isForced", t.lobContext.IsForced),
			mlog.Int("sourceSegmentCount", sourceSegmentCount),
			mlog.Int("targetSegmentCount", targetSegmentCount),
			mlog.Float64("holeRatio", decision.OverallHoleRatio),
			mlog.Int64("validRows", decision.TotalValidRows),
			mlog.Int64("totalRows", decision.TotalRows),
		)
	}

	return nil
}
