// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

// This file owns the execution of one ImportTaskV3 run: merge the plan's
// fragments into the formal segment and build its result.

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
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
	memoryBudget int64,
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
	if !plan.GetBackup() && writerSpec.GetStorageVersion() == storage.StorageV3 {
		writerOptions = append(writerOptions, storage.WithCollectFieldLogicalSizes(true))
	}
	fragments := plan.GetFragments()
	basis := taskcost.ImportReadBasis(req.GetReadBasisBytes(), memoryBudget)
	// Intermediate and final passes run serially, with one output at a time.
	budget := taskcost.NewBudget(basis)
	writeBytes := budget.WriteBufferBytes(1)
	writerOptions = append(writerOptions, storage.WithBufferSize(writeBytes), storage.WithImportBM25Stats(req.GetGlobalStatsTargets()))
	// Only one fan-in group is open at a time, including on intermediate passes.
	perReaderBudget := budget.ReadBatchBytes(min(len(fragments), int(plan.GetFanIn())))
	sources := make([]Source, 0, len(fragments))
	for _, ref := range fragments {
		source, err := SourceFromFragment(
			ref,
			fragmentSchema,
			perReaderBudget,
			req.GetStorageConfig(),
			pluginContext,
		)
		if err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	var writer storage.BinlogRecordWriter
	finalWriter := func(_ context.Context) (storage.RecordWriter, error) {
		if writer != nil {
			return writer, nil
		}
		writer, err = storage.NewBinlogRecordWriter(
			ctx,
			plan.GetCollectionId(),
			plan.GetPartitionId(),
			segmentID,
			segmentSchema,
			logAllocator,
			uint64(paramtable.Get().DataNodeCfg.BinLogMaxSize.GetAsInt64()),
			plan.GetRows(),
			writerOptions...)
		return writer, err
	}
	executor := &MergeExecutor{
		FanIn: int(plan.GetFanIn()), BatchSize: uint64(writeBytes),
		Schema: fragmentSchema, SortFields: sortFields,
		FinalWriter: func(output storage.RecordWriter) storage.RecordWriter {
			return newImportV3FinalWriter(ctx, output, fragmentSchema, segmentSchema, plan.GetDataTs(), plan.GetBackup())
		},
		Intermediate: newImportV3IntermediateFactory(req, 0, fragmentSchema, budget),
	}
	// The merge intermediates live on local disk; drop them with the task.
	defer func() {
		_ = os.RemoveAll(importV3MergeLocalRunDir(req.GetJobId(), req.GetTaskId(), req.GetRunId()))
	}()
	rows, err := executor.Execute(ctx, sources, finalWriter)
	if err != nil {
		return nil, err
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
			if !plan.GetBackup() {
				if provider, ok := writer.(interface {
					GetFieldLogicalSizes() *datapb.FieldLogicalSizes
				}); ok {
					if total, ok := storage.SumLogicalWriteBytes(plan.GetCollectionSchema(), provider.GetFieldLogicalSizes(), rows); ok {
						segmentResult.LogicalWriteBytes = proto.Int64(total)
					}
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
		if rows > 0 && len(req.GetGlobalStatsTargets()) > 0 {
			segmentResult.GlobalStats, err = importutilv2.WriteGlobalStats(ctx, cm, logAllocator,
				plan.GetCollectionId(), req.GetVchannel(), rows, req.GetGlobalStatsTargets(), writer.GetBM25Stats)
			if err != nil {
				return nil, err
			}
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

	multipartSize := int64(packed.DefaultMultiPartUploadSize)
	if spec.GetV2() != nil {
		if spec.GetV2().GetMultipartSize() <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("ImportTaskV3 WriterSpec V2 multipart size must be positive")
		}
		multipartSize = spec.GetV2().GetMultipartSize()
	}
	options := []storage.RwOption{
		storage.WithVersion(spec.GetStorageVersion()),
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

func (w *importV3FinalWriter) Abort() {
	if aborter, ok := w.output.(interface{ Abort() }); ok {
		aborter.Abort()
		return
	}
	_ = w.output.Close()
}

func newImportV3IntermediateFactory(req *datapb.ImportTaskV3Request, segmentIndex int, schema *schemapb.CollectionSchema, budget taskcost.Budget) IntermediateWriterFactory {
	mergeDir := importV3MergeLocalDir(req.GetJobId(), req.GetTaskId(), req.GetRunId(), segmentIndex)
	return func(_ context.Context, round, group, nextReaders int) (storage.RecordWriter, func(int64) (Source, error), error) {
		intermediatePath := filepath.Join(mergeDir, fmt.Sprintf("%d_%d.arrow", round, group))
		writer, err := newLocalFragmentWriter(intermediatePath, schema, budget.ReadBatchBytes(nextReaders))
		if err != nil {
			return nil, nil, err
		}
		commit := func(rows int64) (Source, error) {
			if rows <= 0 || writer.GetWrittenRowNum() != rows {
				return Source{}, merr.WrapErrDataIntegrityMsg("ImportTaskV3 intermediate rows mismatch: writer=%d merge=%d", writer.GetWrittenRowNum(), rows)
			}
			return Source{
				ID: intermediatePath, Rows: rows,
				Open: func(_ context.Context) (storage.RecordReader, error) {
					return newLocalFragmentReader(intermediatePath, schema)
				},
			}, nil
		}
		return writer, commit, nil
	}
}
