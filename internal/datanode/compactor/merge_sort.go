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
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (t *mixCompactionTask) mergeSortMultipleSegments(ctx context.Context, indexes *compactionTextIndexes, logIDAlloc allocator.Interface) ([]*datapb.CompactionSegment, error) {
	_ = t.tr.RecordSpan()
	plan, compactionParams, lobContext := t.plan, t.compactionParams, t.lobContext
	binlogs := plan.GetSegmentBinlogs()
	collectionID, partitionID := t.collectionID, t.partitionID
	sortByFields := t.sortByFieldIDs

	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "mergeSortMultipleSegments")
	defer span.End()

	log := mlog.With(mlog.Int64("planID", plan.GetPlanID()))

	writerSchema := plan.GetSchema()

	segIDAlloc := allocator.NewLocalAllocator(plan.GetPreAllocatedSegmentIDs().GetBegin(), plan.GetPreAllocatedSegmentIDs().GetEnd())
	compAlloc := NewCompactionAllocator(segIDAlloc, logIDAlloc)
	writer, err := NewMultiSegmentWriter(ctx, t.binlogIO, compAlloc, plan.GetMaxSize(), writerSchema, compactionParams, t.maxRows, partitionID, collectionID, plan.GetChannel(), 4096,
		t.buildWriterOptions(ctx)...)
	if err != nil {
		return nil, err
	}
	writer.SetSegmentMaxRows(plan.GetMaxSegmentRows())
	writer.reusedLOBs = newReusedLOBs(lobContext)
	basis := compactionReadBasis(plan)
	budget := taskcost.NewBudget(basis)
	writer.setWriteBudget(budget.WriteBufferBytes(1))

	pkField, err := typeutil.GetPrimaryFieldSchema(plan.GetSchema())
	if err != nil {
		log.Warn(ctx, "failed to get pk field from schema")
		return nil, err
	}

	mergeBudget := budget.ReadBatchBytes(len(binlogs))
	if len(indexes.reusable) > 0 {
		indexes.columns = make(util.SortedTextColumns)
		defer indexes.columns.Release()
		writer.textIndexes = indexes
	}
	segmentFilters, err := t.runMergeSort(ctx, binlogs, pkField, writerSchema, writer.batchBytes, mergeBudget, writer)
	if err != nil {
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

	if err := writer.Close(); err != nil {
		log.Warn(ctx, "compact wrong, failed to finish writer", mlog.Err(err))
		return nil, err
	}

	res := writer.GetCompactionSegments()
	for _, seg := range res {
		seg.IsSorted = true
	}

	var (
		deletedRowCount    int
		expiredRowCount    int
		missingDeleteCount int
	)

	for _, filter := range segmentFilters {
		deletedRowCount += filter.GetDeletedCount()
		expiredRowCount += filter.GetExpiredCount()
		missingDeleteCount += filter.GetMissingDeleteCount()
	}

	totalElapse := t.tr.RecordSpan()
	log.Info(ctx, "compact mergeSortMultipleSegments end",
		mlog.Int("deleted row count", deletedRowCount),
		mlog.Int("expired entities", expiredRowCount),
		mlog.Int("missing deletes", missingDeleteCount),
		mlog.Duration("total elapse", totalElapse))

	return res, nil
}

// runMergeSort streams K pre-sorted input segments through storage.MergeSort with
// parallel reader preparation, TEXT LOB decoding, delete/TTL filtering, and commit
// timestamp normalization. Shared by MixCompaction and HashSplitCompaction.
func (t *mixCompactionTask) runMergeSort(
	ctx context.Context,
	binlogs []*datapb.CompactionSegmentBinlogs,
	pkField *schemapb.FieldSchema,
	writerSchema *schemapb.CollectionSchema,
	writeBudget uint64,
	mergeBudget int64,
	output storage.RecordWriter,
) ([]compaction.EntityFilter, error) {
	plan, compactionParams, lobContext := t.plan, t.compactionParams, t.lobContext
	sortByFields := t.sortByFieldIDs
	if len(sortByFields) == 0 {
		sortByFields = []int64{pkField.GetFieldID()}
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

	segmentFilters := make([]compaction.EntityFilter, len(binlogs))
	loadSegment := func(i int, s *datapb.CompactionSegmentBinlogs) error {
		var textDecodeConfigs []packed.TextColumnConfig
		if lobContext != nil && s.GetManifest() != "" {
			var err error
			textDecodeConfigs, err = lobContext.GetSourceTextColumnConfigs(s.GetManifest())
			if err != nil {
				return err
			}
		}
		reader, existingFields, err := newTextDecodedCompactionSegmentRecordReader(ctx, s, plan.GetSchema(), compactionParams.StorageConfig, textDecodeConfigs,
			storage.WithCollectionID(t.collectionID),
			storage.WithDownloader(t.binlogIO.Download),
			storage.WithVersion(s.GetStorageVersion()),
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

	rowKeep := func(pkVal any, r storage.Record, ri, row int) bool {
		ts := r.Column(common.TimeStampField).(*array.Int64).Value(row)
		expireTs := int64(-1)
		if hasTTLField {
			col := r.Column(ttlFieldID).(*array.Int64)
			if col.IsValid(row) {
				expireTs = col.Value(row)
			}
		}
		return !segmentFilters[ri].Filtered(pkVal, uint64(ts), expireTs)
	}
	var predicate func(r storage.Record, ri, row int) bool
	switch pkField.DataType {
	case schemapb.DataType_Int64:
		predicate = func(r storage.Record, ri, row int) bool {
			return rowKeep(r.Column(pkField.FieldID).(*array.Int64).Value(row), r, ri, row)
		}
	case schemapb.DataType_VarChar:
		predicate = func(r storage.Record, ri, row int) bool {
			return rowKeep(r.Column(pkField.FieldID).(*array.String).Value(row), r, ri, row)
		}
	default:
		mlog.Warn(ctx, "compaction only support int64 and varchar pk field", mlog.Int64("planID", t.plan.GetPlanID()))
	}

	if _, err := storage.MergeSort(writeBudget, writerSchema, segmentReaders, output, predicate, sortByFields); err != nil {
		return nil, err
	}
	var deltalogEntries, missingDeletes int
	for _, filter := range segmentFilters {
		deltalogEntries += filter.GetDeltalogDeleteCount()
		missingDeletes += filter.GetMissingDeleteCount()
	}
	collLabel := fmt.Sprint(t.collectionID)
	metrics.DataNodeCompactionDeleteCount.WithLabelValues(collLabel).Add(float64(deltalogEntries))
	metrics.DataNodeCompactionMissingDeleteCount.WithLabelValues(collLabel).Add(float64(missingDeletes))
	return segmentFilters, nil
}
