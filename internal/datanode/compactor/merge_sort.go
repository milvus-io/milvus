package compactor

import (
	"context"
	"fmt"
	"runtime"

	"github.com/apache/arrow/go/v17/arrow/array"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/datanode/util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (t *mixCompactionTask) mergeSortMultipleSegments(ctx context.Context, indexes *compactionTextIndexes) ([]*datapb.CompactionSegment, error) {
	_ = t.tr.RecordSpan()
	plan, compactionParams, lobContext := t.plan, t.compactionParams, t.lobContext
	binlogs := plan.GetSegmentBinlogs()
	collectionID, partitionID := t.collectionID, t.partitionID
	sortByFields := t.sortByFieldIDs
	sharedLogAlloc, deltaTracker := t.sharedLogAlloc, t.deltaTracker

	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "mergeSortMultipleSegments")
	defer span.End()

	log := mlog.With(mlog.Int64("planID", plan.GetPlanID()))

	writerSchema := plan.GetSchema()

	segIDAlloc := allocator.NewLocalAllocator(plan.GetPreAllocatedSegmentIDs().GetBegin(), plan.GetPreAllocatedSegmentIDs().GetEnd())
	logIDAlloc := sharedLogAlloc
	if logIDAlloc == nil {
		logIDAlloc = allocator.NewLocalAllocator(plan.GetPreAllocatedLogIDs().GetBegin(), plan.GetPreAllocatedLogIDs().GetEnd())
	}
	compAlloc := NewCompactionAllocator(segIDAlloc, logIDAlloc)
	writer, err := NewMultiSegmentWriter(ctx, t.binlogIO, compAlloc, plan.GetMaxSize(), writerSchema, compactionParams, t.maxRows, partitionID, collectionID, plan.GetChannel(), 4096,
		t.buildWriterOptions(ctx)...)
	if err != nil {
		return nil, err
	}
	writer.SetSegmentMaxRows(plan.GetMaxSegmentRows())
	basis := compactionReadBasis(plan)
	budget := taskcost.NewBudget(basis)
	writer.setWriteBudget(budget.WriteBufferBytes(1))
	if len(binlogs) > 0 && clusterutil.HasClusterOwnership(binlogs[0]) {
		writer.SetClusterOwnership(binlogs[0].GetClusterGroupId(), clusterutil.MinClusterSnapshotVersion(binlogs))
	} else {
		writer.SetClusterSnapshotVersion(clusterutil.MinClusterSnapshotVersion(binlogs))
	}

	pkField, err := typeutil.GetPrimaryFieldSchema(plan.GetSchema())
	if err != nil {
		log.Warn(ctx, "failed to get pk field from schema")
		return nil, err
	}

	ttlFieldID := getTTLFieldID(plan.GetSchema())
	hasTTLField := ttlFieldID >= common.StartOfUserFieldID

	segmentReaders := make([]storage.RecordReader, len(binlogs))
	defer func() {
		for _, r := range segmentReaders {
			if r != nil {
				r.Close()
			}
		}
	}()

	lineage := newTextSizeLineage(writerSchema, lobContext, binlogs)
	mergeBudget := budget.ReadBatchBytes(len(binlogs))
	segmentFilters := make([]compaction.EntityFilter, len(binlogs))
	readCtx := withSpecialClusterGroupID(ctx, plan.GetSpecialClusterGroupId())
	loadSegment := func(i int, s *datapb.CompactionSegmentBinlogs) error {
		textDecodeConfigs, err := lobContext.GetSourceTextColumnConfigs(s.GetManifest())
		if err != nil {
			return err
		}
		reader, existingFields, err := newTextDecodedCompactionSegmentRecordReader(readCtx, s, plan.GetSchema(), compactionParams.StorageConfig, textDecodeConfigs,
			storage.WithCollectionID(collectionID),
			storage.WithDownloader(t.binlogIO.Download),
			storage.WithVersion(s.StorageVersion),
			storage.WithBufferSize(mergeBudget),
			storage.WithStorageConfig(compactionParams.StorageConfig),
		)
		if err != nil {
			return err
		}
		materializer, err := NewRecordMaterializer(writerSchema, writerSchema.GetFunctions(), existingFields)
		if err != nil {
			reader.Close()
			return err
		}
		reader = newMaterializedRecordReader(reader, materializer)
		if lineage != nil {
			lineage.sources[i].present = existingFields
		}
		reader = wrapReaderWithTimestampOverwrite(reader, s.GetCommitTimestamp())
		segmentReaders[i] = reader
		delta, err := compaction.ComposeDeleteFromDeltalogs(ctx, pkField.DataType, s,
			storage.WithBufferSize(mergeBudget),
			storage.WithDownloader(t.binlogIO.Download),
			storage.WithStorageConfig(compactionParams.StorageConfig))
		if err != nil {
			return err
		}
		segmentFilters[i] = compaction.NewEntityFilter(delta, plan.GetCollectionTtl(), t.currentTime, s.GetCommitTimestamp())
		return nil
	}
	var loads errgroup.Group
	loads.SetLimit(runtime.GOMAXPROCS(0))
	for i, segment := range binlogs {
		loads.Go(func() error {
			return loadSegment(i, segment)
		})
	}
	if err := loads.Wait(); err != nil {
		return nil, err
	}

	var deltaErr error
	recordFilteredDelta := func(r storage.Record, ri, i int) {
		if deltaTracker == nil || deltaErr != nil || binlogs[ri].GetClusterGroupId() <= 0 {
			return
		}
		deltaErr = deltaTracker.RecordFilteredRow(binlogs[ri], r, i)
	}

	var predicate func(r storage.Record, ri, i int) bool
	segmentTotalRows := make([]int64, len(binlogs))
	switch pkField.DataType {
	case schemapb.DataType_Int64:
		predicate = func(r storage.Record, ri, i int) bool {
			segmentTotalRows[ri]++
			pk := r.Column(pkField.FieldID).(*array.Int64).Value(i)
			ts := r.Column(common.TimeStampField).(*array.Int64).Value(i)
			expireTs := int64(-1)
			if hasTTLField {
				col := r.Column(ttlFieldID).(*array.Int64)
				if col.IsValid(i) {
					expireTs = col.Value(i)
				}
			}
			if segmentFilters[ri].Filtered(pk, uint64(ts), expireTs) {
				recordFilteredDelta(r, ri, i)
				return false
			}
			return true
		}
	case schemapb.DataType_VarChar:
		predicate = func(r storage.Record, ri, i int) bool {
			segmentTotalRows[ri]++
			pk := r.Column(pkField.FieldID).(*array.String).Value(i)
			ts := r.Column(common.TimeStampField).(*array.Int64).Value(i)
			expireTs := int64(-1)
			if hasTTLField {
				col := r.Column(ttlFieldID).(*array.Int64)
				if col.IsValid(i) {
					expireTs = col.Value(i)
				}
			}
			if segmentFilters[ri].Filtered(pk, uint64(ts), expireTs) {
				recordFilteredDelta(r, ri, i)
				return false
			}
			return true
		}
	default:
		log.Warn(ctx, "compaction only support int64 and varchar pk field")
	}

	var output storage.RecordWriter = writer
	if lineage != nil {
		output = &mergeTextSizeWriter{MultiSegmentWriter: writer, lineage: lineage}
	}
	if len(indexes.reusable) > 0 {
		indexes.columns = make(util.SortedTextColumns)
		defer indexes.columns.Release()
		writer.textIndexes = indexes
	}
	if _, err = storage.MergeSort(writer.batchBytes, writerSchema, segmentReaders, output, predicate, sortByFields); err != nil {
		// segmentReaders[i] is built from binlogs[i], so the reader index the
		// error names, when it names one, indexes into this list.
		segmentIDs := make([]int64, len(binlogs))
		for i, s := range binlogs {
			segmentIDs[i] = s.GetSegmentID()
		}
		log.Warn(ctx, "compact wrong, failed to merge sort segments",
			mlog.Int64("collectionID", collectionID),
			mlog.Int64s("segmentIDsByReaderIndex", segmentIDs),
			mlog.Int64s("sortByFields", sortByFields),
			mlog.Err(err))
		if abortErr := writer.Abort(); abortErr != nil {
			log.Warn(ctx, "failed to abort writer after merge sort error", mlog.Err(abortErr))
		}
		return nil, err
	}
	if deltaErr != nil {
		_ = writer.Abort()
		return nil, deltaErr
	}

	if lobContext != nil && lobContext.HasReuseAllFields() {
		for i, segment := range binlogs {
			totalDeleted := int64(segmentFilters[i].GetDeletedCount() + segmentFilters[i].GetExpiredCount())
			lobContext.SetSegmentRowStats(segment.GetSegmentID(), segmentTotalRows[i], totalDeleted)
			if lineage != nil {
				lineage.sources[i].read = segmentTotalRows[i]
			}
		}
	}

	if err := writer.Close(); err != nil {
		log.Warn(ctx, "compact wrong, failed to finish writer", mlog.Err(err))
		return nil, err
	}

	res := writer.GetCompactionSegments()
	for _, seg := range res {
		seg.IsSorted = true
	}
	lineage.finish(res)

	var (
		deletedRowCount            int
		expiredRowCount            int
		missingDeleteCount         int
		deltalogDeleteEntriesCount int
	)

	for _, filter := range segmentFilters {
		deletedRowCount += filter.GetDeletedCount()
		expiredRowCount += filter.GetExpiredCount()
		missingDeleteCount += filter.GetMissingDeleteCount()
		deltalogDeleteEntriesCount += filter.GetDeltalogDeleteCount()
	}

	totalElapse := t.tr.RecordSpan()
	log.Info(ctx, "compact mergeSortMultipleSegments end",
		mlog.Int("deleted row count", deletedRowCount),
		mlog.Int("expired entities", expiredRowCount),
		mlog.Int("missing deletes", missingDeleteCount),
		mlog.Duration("total elapse", totalElapse))

	metrics.DataNodeCompactionDeleteCount.WithLabelValues(fmt.Sprint(collectionID)).Add(float64(deltalogDeleteEntriesCount))
	metrics.DataNodeCompactionMissingDeleteCount.WithLabelValues(fmt.Sprint(collectionID)).Add(float64(missingDeleteCount))

	return res, nil
}
