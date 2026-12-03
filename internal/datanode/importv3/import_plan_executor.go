// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

// This file owns the execution of one ImportTaskV3 run: merge the plan's
// fragments into the formal segment and build its result.

import (
	"context"
	"io"
	"path"
	"runtime"
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	flushio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type importV3PackedRecordWriter interface {
	storage.RecordWriter
	GetWrittenRowNum() int64
	GetWrittenPaths(columnGroup typeutil.UniqueID) string
}

func newImportV3PackedRecordWriter(
	bucketName string,
	paths []string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	pluginContext *indexcgopb.StoragePluginContext,
) (importV3PackedRecordWriter, error) {
	fields := typeutil.GetAllFieldSchemas(schema)
	columns := make([]int, len(fields))
	fieldIDs := make([]int64, len(fields))
	for index, field := range fields {
		columns[index], fieldIDs[index] = index, field.GetFieldID()
	}
	return storage.NewPackedRecordWriterWithFieldIDNames(bucketName, paths, schema, bufferSize, packed.DefaultMultiPartUploadSize,
		[]storagecommon.ColumnGroup{{GroupID: 0, Columns: columns, Fields: fieldIDs}}, storageConfig, pluginContext)
}

func executeImportPlan(
	ctx context.Context,
	cm storage.ChunkManager,
	req *datapb.ImportTaskV3Request,
	plan *importv3pb.ImportTaskPlan,
	pluginContext *indexcgopb.StoragePluginContext,
) ([]*datapb.ImportTaskV3Result, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(ctx, "ImportV3-Import",
		trace.WithAttributes(
			attribute.Int64("job_id", req.GetJobId()),
			attribute.Int64("task_id", req.GetTaskId()),
			attribute.Int64("run_id", req.GetRunId()),
			attribute.Int64("segment_id", req.GetSegmentId()),
		))
	defer span.End()
	fragmentSchema := importutilv2.FragmentSchema(plan.GetCollectionSchema(), plan.GetBackup())
	segmentSchema := typeutil.AppendSystemFields(plan.GetCollectionSchema())
	sortFields, err := importutilv2.SortFieldIDs(plan.GetCollectionSchema())
	if err != nil {
		return nil, err
	}
	logAllocator := allocator.NewLocalAllocator(req.GetLogRange().GetBegin(), req.GetLogRange().GetEnd())
	writerSpec := plan.GetWriter()
	segmentID := req.GetSegmentId()
	// Reshard uses the source context only to read original backup data and
	// writes fragments with the target collection's context. pluginContext is
	// the target context used below to read those fragments. The final writer uses that same target snapshot.
	writerOptions, err := buildImportV3WriterOptions(
		req.GetStorageConfig(),
		plan.GetCollectionId(),
		plan.GetPartitionId(),
		plan.GetRows(),
		segmentSchema,
		writerSpec,
	)
	if err != nil {
		return nil, err
	}
	// The packed/manifest writer uploads its stats blobs (PK stats, BM25) through
	// the BlobsWriter callback, so it needs an uploader even for StorageV2/V3;
	// without it the writer dereferences a nil callback on the first stats write.
	writerOptions = append(writerOptions, storage.WithPluginContext(pluginContext), storage.WithUploader(flushio.NewBinlogIO(cm).Upload))
	fragments := plan.GetFragments()
	bufferSize := paramtable.Get().DataNodeCfg.ImportBaseBufferSize.GetAsInt64()
	fragmentReaders := make([]storage.RecordReader, len(fragments))
	closeReaders := func() {
		for _, r := range fragmentReaders {
			if r != nil {
				_ = r.Close()
			}
		}
	}
	defer closeReaders()

	if len(fragments) > 0 {
		factor := max(int64(1), paramtable.Get().CommonCfg.ReadBatchCount.GetAsInt64())
		maxReaderBuf := paramtable.Get().DataNodeCfg.SortReadBufferSize.GetAsSize()
		var totalInputBytes int64
		for _, ref := range fragments {
			totalInputBytes += ref.GetLogicalBytes()
		}
		targetSize := paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() << 20
		readBasis := targetSize
		if totalInputBytes > 0 {
			readBasis = min(totalInputBytes, targetSize)
		}
		sharedPerReaderBudget := readBasis / (factor * int64(len(fragments)))

		openGroup, groupCtx := errgroup.WithContext(ctx)
		openGroup.SetLimit(runtime.GOMAXPROCS(0))
		for i, ref := range fragments {
			spec := storage.ImportFragmentReaderSpec{
				Path:         ref.GetPath(),
				Rows:         ref.GetRows(),
				LogicalBytes: ref.GetLogicalBytes(),
			}
			readerTarget := sharedPerReaderBudget
			if ref.GetLogicalBytes() > 0 && ref.GetLogicalBytes() < readerTarget {
				readerTarget = ref.GetLogicalBytes()
			}
			perReaderBudget := max(int64(32<<20), readerTarget)
			if maxReaderBuf > 0 {
				perReaderBudget = min(perReaderBudget, maxReaderBuf)
			}
			openGroup.Go(func() error {
				reader, err := storage.NewImportFragmentRecordReader(
					groupCtx,
					spec,
					fragmentSchema,
					storage.WithStorageConfig(req.GetStorageConfig()),
					storage.WithPluginContext(pluginContext),
					storage.WithBufferSize(perReaderBudget),
				)
				if err != nil {
					return err
				}
				defer reader.Close()
				var recs []storage.Record
				releaseRecs := func() {
					for _, rec := range recs {
						if rec != nil {
							rec.Release()
						}
					}
				}
				for {
					rec, err := reader.Next()
					if err == io.EOF {
						break
					}
					if err != nil {
						releaseRecs()
						return err
					}
					rec.Retain()
					recs = append(recs, rec)
				}
				fragmentReaders[i] = storage.NewSimpleRecordsReader(recs)
				return nil
			})
		}
		if err := openGroup.Wait(); err != nil {
			return nil, err
		}
	}

	var writer storage.BinlogRecordWriter
	lazyOut := &lazyBinlogRecordWriter{
		open: func() (storage.BinlogRecordWriter, error) {
			w, err := storage.NewBinlogRecordWriter(
				ctx,
				plan.GetCollectionId(),
				plan.GetPartitionId(),
				segmentID,
				segmentSchema,
				logAllocator,
				uint64(paramtable.Get().DataNodeCfg.BinLogMaxSize.GetAsInt64()),
				plan.GetRows(),
				writerOptions...,
			)
			if err == nil {
				writer = w
			}
			return w, err
		},
	}
	output := newImportV3FinalWriter(ctx, lazyOut, fragmentSchema, segmentSchema, plan.GetDataTs(), plan.GetBackup())
	mergedRows, err := storage.MergeSort(uint64(bufferSize), fragmentSchema, fragmentReaders, output, nil, sortFields)
	rows := int64(mergedRows)
	if err != nil {
		if aborter, ok := writer.(interface{ Abort() }); ok {
			aborter.Abort()
		} else if writer != nil {
			_ = writer.Close()
		}
		return nil, err
	}
	if writer != nil {
		if err := writer.Close(); err != nil {
			return nil, err
		}
	}
	segmentResult := &datapb.ImportTaskV3Result{Rows: rows}
	if writer != nil {
		fieldBinlogs, statsLog, bm25Logs, manifestPath, expiration := writer.GetLogs()
		insertLogs := storage.SortFieldBinlogs(fieldBinlogs)
		sortedBM25Logs := storage.SortFieldBinlogs(bm25Logs)
		statistics := storage.BuildStatsFromFieldBinlogs(insertLogs, nil, sortedBM25Logs, nil)
		statistics.StatsBinlogSize = writer.GetStatsBlobSize()
		segmentResult.Statistics = statistics
		segmentResult.ExpirationQuantiles = expiration
		if manifestPath != "" {
			// Storage V3: only the manifest path crosses the RPC boundary. The
			// coordinator persists SegmentInfo from the manifest/stats, not from
			// FieldBinlog arrays.
			segmentResult.ManifestPath = manifestPath
			if provider, ok := writer.(interface {
				GetFieldLogicalSizes() *datapb.FieldLogicalSizes
			}); ok {
				if sizes := provider.GetFieldLogicalSizes(); storage.FieldLogicalSizesCover(sizes, rows) {
					statistics.FieldLogicalSizes = sizes
				}
			}
		} else {
			segmentResult.InsertLogs = insertLogs
			segmentResult.PkLog = statsLog
			segmentResult.Bm25Logs = sortedBM25Logs
		}
		if writer.GetRowNum() != rows {
			return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 writer/result row mismatch: writer=%d result=%d", writer.GetRowNum(), rows)
		}
	} else if rows != 0 {
		return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 kept rows without materializing a writer: %d", rows)
	}
	return []*datapb.ImportTaskV3Result{segmentResult}, nil
}

// buildImportV3WriterOptions builds the options for the final segment writer.
// It deliberately takes no plugin context: the writer must encrypt with the
// target collection's encryption zone, which the writer derives from the schema
// properties (see storage.NewBinlogRecordWriter). Feeding the read/source
// context here would encrypt target data with a foreign zone's key.
func buildImportV3WriterOptions(
	storageConfig *indexpb.StorageConfig,
	collectionID, partitionID, rows int64,
	segmentSchema *schemapb.CollectionSchema,
	spec *importv3pb.WriterSpec,
) ([]storage.RwOption, error) {
	bfType := bloomfilter.BFTypeFromString(spec.GetBloomType())
	if (bfType != bloomfilter.BasicBF && bfType != bloomfilter.BlockedBF) || spec.GetBloomFpp() <= 0 || spec.GetBloomFpp() >= 1 {
		return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec Bloom filter config is invalid")
	}
	if spec.GetFormat() == "" {
		return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec writer format is empty")
	}
	groups, err := importV3Groups(segmentSchema, spec.GetGroups())
	if err != nil {
		return nil, err
	}
	bufferSize := int64(packed.DefaultWriteBufferSize)
	multipartSize := int64(packed.DefaultMultiPartUploadSize)
	if spec.GetV2() != nil {
		if spec.GetV2().GetBufferSize() <= 0 || spec.GetV2().GetMultipartSize() <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec V2 IO sizes must be positive")
		}
		bufferSize = spec.GetV2().GetBufferSize()
		multipartSize = spec.GetV2().GetMultipartSize()
	}
	options := []storage.RwOption{
		storage.WithVersion(spec.GetStorageVersion()),
		storage.WithBufferSize(bufferSize),
		storage.WithMultiPartUploadSize(multipartSize),
		storage.WithColumnGroups(groups),
		storage.WithStorageConfig(storageConfig),
		storage.WithWriterFormat(spec.GetFormat()),
		storage.WithPkStatsConfig(storage.PkStatsConfig{
			Capacity: max(rows, 1), BloomFilterType: spec.GetBloomType(), MaxBloomFalsePositive: spec.GetBloomFpp(),
		}),
	}
	if len(spec.GetText()) > 0 {
		partitionBase := path.Join(
			storageConfig.GetRootPath(),
			common.SegmentInsertLogPath,
			strconv.FormatInt(collectionID, 10),
			strconv.FormatInt(partitionID, 10),
		)
		textConfigs := make([]packed.TextColumnConfig, 0, len(spec.GetText()))
		for _, text := range spec.GetText() {
			if text == nil || text.GetFieldId() < common.StartOfUserFieldID || text.GetInlineLimit() < 0 || text.GetLobLimit() <= 0 ||
				text.GetFlushLimit() <= 0 {
				return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec TEXT config is invalid")
			}
			textConfigs = append(textConfigs, packed.TextColumnConfig{
				FieldID: text.GetFieldId(), LobBasePath: path.Join(partitionBase, "lobs", strconv.FormatInt(text.GetFieldId(), 10)),
				InlineThreshold: text.GetInlineLimit(), MaxLobFileBytes: text.GetLobLimit(), FlushThresholdBytes: text.GetFlushLimit(),
			})
		}
		options = append(options, storage.WithTextColumnConfigs(textConfigs))
	}
	return options, nil
}

func importV3Groups(schema *schemapb.CollectionSchema, specs []*importv3pb.ColumnGroupSpec) ([]storagecommon.ColumnGroup, error) {
	fields := typeutil.GetAllFieldSchemas(schema)
	fieldColumns := make(map[int64]int, len(fields))
	for column, field := range fields {
		fieldColumns[field.GetFieldID()] = column
	}
	if len(specs) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec column groups are empty")
	}
	groups := make([]storagecommon.ColumnGroup, 0, len(specs))
	covered := make(map[int64]struct{}, len(fields))
	for _, spec := range specs {
		if spec == nil || len(spec.GetFieldIds()) == 0 || spec.GetFormat() == "" {
			return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec column group is incomplete")
		}
		group := storagecommon.ColumnGroup{GroupID: spec.GetId(), Format: spec.GetFormat()}
		for _, fieldID := range spec.GetFieldIds() {
			column, ok := fieldColumns[fieldID]
			if !ok {
				return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec column group references unknown field %d", fieldID)
			}
			if _, ok := covered[fieldID]; ok {
				return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec column groups overlap at field %d", fieldID)
			}
			covered[fieldID] = struct{}{}
			group.Fields = append(group.Fields, fieldID)
			group.Columns = append(group.Columns, column)
		}
		groups = append(groups, group)
	}
	if len(covered) != len(fields) {
		return nil, merr.WrapErrDataIntegrityMsg(
			"ImportTaskV3 WriterSpec column groups do not cover target schema: covered=%d fields=%d",
			len(covered),
			len(fields),
		)
	}
	return groups, nil
}

// lazyBinlogRecordWriter opens the underlying segment writer on the first non-empty write.
type lazyBinlogRecordWriter struct {
	open   func() (storage.BinlogRecordWriter, error)
	writer storage.BinlogRecordWriter
}

func (w *lazyBinlogRecordWriter) Write(record storage.Record) error {
	if w.writer == nil {
		opened, err := w.open()
		if err != nil {
			return err
		}
		w.writer = opened
	}
	return w.writer.Write(record)
}

func (w *lazyBinlogRecordWriter) GetWrittenUncompressed() uint64 {
	if w.writer == nil {
		return 0
	}
	return w.writer.GetWrittenUncompressed()
}

func (w *lazyBinlogRecordWriter) Close() error {
	if w.writer == nil {
		return nil
	}
	return w.writer.Close()
}

type importV3FinalWriter struct {
	ctx          context.Context
	output       storage.RecordWriter
	required     []int64
	hasTimestamp bool
	dataTS       uint64
	backup       bool
}

func newImportV3FinalWriter(ctx context.Context, output storage.RecordWriter, fragmentSchema, segmentSchema *schemapb.CollectionSchema, dataTS uint64, backup bool) storage.RecordWriter {
	w := &importV3FinalWriter{ctx: ctx, output: output, dataTS: dataTS, backup: backup}
	for _, f := range typeutil.GetAllFieldSchemas(fragmentSchema) {
		w.required = append(w.required, f.GetFieldID())
	}
	for _, f := range typeutil.GetAllFieldSchemas(segmentSchema) {
		if f.GetFieldID() == common.TimeStampField {
			w.hasTimestamp = true
		}
	}
	return w
}

// timestampedRecord borrows the merged Arrow columns and owns only the
// constant timestamp column that ordinary imports add at final write.
type timestampedRecord struct {
	storage.Record
	timestamp arrow.Array
}

func (r *timestampedRecord) Column(id int64) arrow.Array {
	if id == common.TimeStampField {
		return r.timestamp
	}
	return r.Record.Column(id)
}
func (r *timestampedRecord) Retain()  { r.Record.Retain(); r.timestamp.Retain() }
func (r *timestampedRecord) Release() { r.Record.Release(); r.timestamp.Release() }

func (w *importV3FinalWriter) Write(record storage.Record) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	if record.Len() == 0 {
		return nil
	}
	for _, id := range w.required {
		column, ok := storage.TryRecordColumn(record, id)
		if !ok || column.Len() != record.Len() {
			return merr.WrapErrDataIntegrityMsg("missing or short import field %d", id)
		}
	}
	if w.backup {
		if !w.hasTimestamp {
			return merr.WrapErrDataIntegrityMsg("ImportTaskV3 backup timestamp is missing")
		}
		column, ok := storage.TryRecordColumn(record, common.TimeStampField)
		if !ok || column.Len() != record.Len() {
			return merr.WrapErrDataIntegrityMsg("ImportTaskV3 backup timestamp rows mismatch")
		}
		return w.output.Write(record)
	}
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.Reserve(record.Len())
	for i := 0; i < record.Len(); i++ {
		builder.UnsafeAppend(int64(w.dataTS))
	}
	ts := builder.NewArray()
	builder.Release()
	defer ts.Release()
	return w.output.Write(&timestampedRecord{record, ts})
}

func (w *importV3FinalWriter) GetWrittenUncompressed() uint64 {
	return w.output.GetWrittenUncompressed()
}

func (w *importV3FinalWriter) Close() error {
	return w.output.Close()
}
