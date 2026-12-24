// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

// The Import V3 count-only preimport worker task and its file-counting
// helpers: it computes the exact per-file row counts and sizes so DataCoord
// can allocate exact per-file ID ranges before Reshard.

import (
	"context"
	"io"
	"path"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/binlog"
	"github.com/milvus-io/milvus/internal/util/importutilv2/numpy"
	"github.com/milvus-io/milvus/internal/util/importutilv2/parquet"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// PreImportV3RunID is the default run id count-only preimport tasks use when
// DataCoord does not specify an attempt run_id.
const PreImportV3RunID = 1

// snapshotExpandManifestReadPermits bounds concurrent Avro manifest reads per
// snapshot PreImportV3 task on DataNode.
const snapshotExpandManifestReadPermits = 4

// SnapshotPreImportResult is returned by a snapshot-source PreImportV3 task;
// the expanded files, L0 inventories, and per-segment sizes live in the
// immutable SnapshotImportPlan persisted at PlanPath under import_v3/<jobID>/.
type SnapshotPreImportResult struct {
	PlanPath string
}

// preImportTask is the Import V3 count-only preimport: it computes the exact
// per-file row count and packing size so DataCoord can allocate exact per-file
// ID ranges before Reshard. A backup job carries its own PK/RowID and needs no
// rows, so it runs a size-only mode that expands each source's object list and
// sums its bytes without reading any content. A snapshot-source job expands the
// snapshot metadata, extracts per-segment sizes, and persists an immutable
// SnapshotImportPlan under import_v3/<jobID>/ in a single pass.
type preImportTask struct {
	workerTaskBase
	req *datapb.PreImportRequest
	cm  storage.ChunkManager
}

// NewPreImportTask builds the count-only preimport task. The Scheduler admits
// it once execution memory is available.
func NewPreImportTask(req *datapb.PreImportRequest, cm storage.ChunkManager, resource taskcommon.Resource) Task {
	runID := req.GetRunId()
	if runID <= 0 {
		runID = PreImportV3RunID
	}
	return &preImportTask{
		workerTaskBase: workerTaskBase{
			taskID:   req.GetTaskID(),
			runID:    runID,
			slot:     req.GetTaskSlot(),
			resource: resource,
		},
		req: req,
		cm:  cm,
	}
}

func (t *preImportTask) Kind() string { return "preimport" }

func (t *preImportTask) Execute(ctx context.Context) (any, error) {
	if importutilv2.IsSnapshotSource(t.req.GetOptions()) {
		return t.expandSnapshot(ctx)
	}
	sourceCM, err := importutilv2.NewSourceChunkManager(ctx, t.req.GetOptions(), t.cm)
	if err != nil {
		return nil, err
	}
	files := t.req.GetImportFiles()
	bufferSize := int(taskcost.PreImportReadBatchBytes(t.req, t.resource.Memory))
	// A backup job needs no row counts, so it runs the size-only mode: it only
	// sizes each source's expanded object list for DataCoord's reshard BFD.
	backup := importutilv2.IsBackup(t.req.GetOptions())
	mlog.Info(ctx, "start to preimport v3 (count-only)",
		mlog.FieldTaskID(t.taskID),
		mlog.FieldJobID(t.req.GetJobID()),
		mlog.FieldCollectionID(t.req.GetCollectionID()),
		mlog.Int("bufferSize", bufferSize),
		mlog.Int64("taskSlot", t.slot),
		mlog.Bool("backup", backup),
		mlog.Any("files", files))
	stats := make([]*datapb.ImportV3FileStats, len(files))
	// Metadata admission covers a single footer, header or object list.
	// Do not queue additional files after a metadata read fails.
	if metadataOnly, _ := importutilv2.PreImportV3Metadata(files, t.req.GetOptions()); metadataOnly {
		for i, file := range files {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if backup {
				stats[i], err = t.sizeOnlyFile(ctx, file)
			} else {
				stats[i], err = t.countFile(ctx, sourceCM, file, bufferSize)
			}
			if err != nil {
				return nil, err
			}
		}
		return stats, nil
	}

	// A later file can fail while an earlier reader is blocked. Cancel from
	// the failing worker and keep the grant until all readers have returned.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	futures := make([]*conc.Future[any], 0, len(files))
	pool := conc.NewPool[any](max(len(files), 1))
	defer pool.Release()
	for i, file := range files {
		f := pool.Submit(func() (any, error) {
			stat, err := t.countFile(ctx, sourceCM, file, bufferSize)
			if err != nil {
				cancel(err)
				return nil, err
			}
			stats[i] = stat
			return nil, nil
		})
		futures = append(futures, f)
	}
	if err := conc.BlockOnAll(futures...); err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		return nil, err
	}
	return stats, nil
}

// expandSnapshot expands a snapshot-source import job into per-segment
// ImportFiles, L0 delete inventories, and metadata-derived sizing hints,
// persisting the immutable SnapshotImportPlan under import_v3/<jobID>/.
func (t *preImportTask) expandSnapshot(ctx context.Context) (*SnapshotPreImportResult, error) {
	start := time.Now()
	options := t.req.GetOptions()
	if err := importutilv2.ValidateImportPlanWithLimit(t.req.GetImportFiles(), options, nil, 0); err != nil {
		return nil, err
	}
	if !importutilv2.IsSnapshotPreparation(t.req.GetImportFiles()) {
		return nil, merr.WrapErrServiceInternalMsg("snapshot preimport v3 expects a preparation descriptor")
	}
	uri, _ := funcutil.GetAttrByKeyFromRepeatedKV(importutilv2.SnapshotSourceURI, options)
	mlog.Info(ctx, "start snapshot preimport v3 expansion",
		mlog.FieldTaskID(t.taskID),
		mlog.FieldJobID(t.req.GetJobID()),
		mlog.Int64("runID", t.runID),
		mlog.FieldCollectionID(t.req.GetCollectionID()))

	expanded, err := importutilv2.ExpandSnapshotImportSource(
		ctx,
		t.req.GetPartitionIDs(),
		t.cm,
		t.req.GetSchema(),
		uri,
		options,
		nil,
		importutilv2.SnapshotExpandOptions{
			MaxPlanBytes:        0,
			ManifestReadPermits: snapshotExpandManifestReadPermits,
			LoadMetadata:        true,
			IncludeSizes:        true,
			StorageConfig:       t.req.GetStorageConfig(),
		},
	)
	if err != nil {
		return nil, err
	}

	files := make([]*internalpb.ImportFile, len(expanded.Files))
	entries := make([]*importv3pb.SnapshotImportPlanEntry, len(expanded.Files))
	for i, item := range expanded.Files {
		item.File.Id = int64(i + 1)
		files[i] = item.File
		entries[i] = &importv3pb.SnapshotImportPlanEntry{
			File:         item.File,
			PackingBytes: item.PackingBytes,
			DecodedBytes: item.DecodedBytes,
			NumRows:      item.NumRows,
		}
	}
	if err := importutilv2.ValidateImportPlanWithLimit(files, expanded.Options, expanded.L0Sources, 0); err != nil {
		return nil, err
	}

	plan := &importv3pb.SnapshotImportPlan{
		RunId:     t.runID,
		Entries:   entries,
		L0Sources: expanded.L0Sources,
		Options:   expanded.Options,
	}
	payload, err := proto.Marshal(plan)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "marshal SnapshotImportPlan")
	}
	relPath := metautil.BuildImportSnapshotPlanPath(t.req.GetJobID(), t.taskID, t.runID)
	fullPath := path.Join(t.cm.RootPath(), relPath)
	if err := t.cm.Write(ctx, fullPath, payload); err != nil {
		if merr.IsMilvusError(err) {
			return nil, merr.Wrap(err, "write SnapshotImportPlan")
		}
		return nil, storage.ToMilvusIoError(fullPath, err)
	}
	mlog.Info(ctx, "snapshot preimport v3 expansion done",
		mlog.FieldTaskID(t.taskID),
		mlog.FieldJobID(t.req.GetJobID()),
		mlog.Int64("runID", t.runID),
		mlog.Int("segmentCount", len(entries)),
		mlog.Int("l0ScopeCount", len(expanded.L0Sources)),
		mlog.Int("planBytes", len(payload)),
		mlog.String("planPath", relPath),
		mlog.Duration("dur", time.Since(start)))
	return &SnapshotPreImportResult{PlanPath: relPath}, nil
}

// sizeOnlyFile is the backup preimport mode: it expands one ImportFile's object
// list (the insert prefix plus the optional delta prefix) and sums the object
// bytes, reading no content. The row count is left 0 and total_memory_size is
// left unset, because DataCoord only needs the per-file size for reshard BFD.
func (t *preImportTask) sizeOnlyFile(ctx context.Context, file *internalpb.ImportFile) (*datapb.ImportV3FileStats, error) {
	maxSize := paramtable.Get().DataNodeCfg.MaxImportFileSizeInGB.GetAsFloat() * 1024 * 1024 * 1024

	start := time.Now()
	insertObjects, deltaObjects, err := binlog.ExpandObjects(ctx, t.cm, file.GetPaths())
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(insertObjects)+len(deltaObjects))
	for _, fieldPaths := range insertObjects {
		paths = append(paths, fieldPaths...)
	}
	paths = append(paths, deltaObjects...)
	size, err := storage.GetFilesSize(ctx, paths, t.cm)
	if err != nil {
		return nil, err
	}
	if size > int64(maxSize) {
		return nil, merr.WrapErrParameterInvalidMsg(
			"The import file size has reached the maximum limit allowed for importing, "+
				"fileSize=%d, maxSize=%d", size, int64(maxSize))
	}
	mlog.Info(ctx, "size file stat done (backup)",
		mlog.FieldTaskID(t.taskID), mlog.Strings("files", file.GetPaths()),
		mlog.Duration("dur", time.Since(start)))
	return &datapb.ImportV3FileStats{
		FileId:   file.GetId(),
		FileSize: size,
	}, nil
}

// countFile computes the exact row count and decoded (logical) size of one
// source file. Parquet and numpy record the exact row count in metadata, so
// only the footer/header is read; JSON/CSV have no such metadata and fall
// through to the row scan.
func (t *preImportTask) countFile(ctx context.Context, sourceCM storage.ChunkManager, file *internalpb.ImportFile, bufferSize int) (*datapb.ImportV3FileStats, error) {
	maxSize := paramtable.Get().DataNodeCfg.MaxImportFileSizeInGB.GetAsFloat() * 1024 * 1024 * 1024

	start := time.Now()
	if rows, logicalBytes, fileSize, cheap, err := t.simpleRowCount(ctx, sourceCM, file); err != nil {
		return nil, err
	} else if cheap {
		if fileSize > int64(maxSize) {
			return nil, merr.WrapErrParameterInvalidMsg(
				"The import file size has reached the maximum limit allowed for importing, "+
					"fileSize=%d, maxSize=%d", fileSize, int64(maxSize))
		}
		mlog.Info(ctx, "count file stat done (metadata)",
			mlog.FieldTaskID(t.taskID), mlog.Strings("files", file.GetPaths()),
			mlog.Duration("dur", time.Since(start)))
		return &datapb.ImportV3FileStats{
			FileId:          file.GetId(),
			FileSize:        fileSize,
			TotalRows:       rows,
			TotalMemorySize: logicalBytes,
		}, nil
	}

	// Non-snapshot V3 sources never carry a typed snapshot source, so no delete budget is reserved.
	reader, err := importutilv2.NewReader(ctx, sourceCM, t.req.GetSchema(), file, t.req.GetOptions(), bufferSize, t.req.GetStorageConfig(), 0)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	fileSize, err := reader.Size()
	if err != nil {
		return nil, err
	}
	if fileSize > int64(maxSize) {
		return nil, merr.WrapErrParameterInvalidMsg(
			"The import file size has reached the maximum limit allowed for importing, "+
				"fileSize=%d, maxSize=%d", fileSize, int64(maxSize))
	}

	totalRows := 0
	totalSize := 0
	for {
		data, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if err := importv2.CheckRowsEqual(t.req.GetSchema(), data); err != nil {
			return nil, err
		}
		if err := importv2.NormalizeStructArrayFields(t.req.GetSchema(), data); err != nil {
			return nil, err
		}
		rows := data.GetRowNum()
		size := data.GetMemorySize()
		totalRows += rows
		totalSize += size
	}
	mlog.Info(ctx, "count file stat done (scan)",
		mlog.FieldTaskID(t.taskID), mlog.Strings("files", file.GetPaths()),
		mlog.Duration("dur", time.Since(start)))
	return &datapb.ImportV3FileStats{
		FileId:          file.GetId(),
		FileSize:        fileSize,
		TotalRows:       int64(totalRows),
		TotalMemorySize: int64(totalSize),
		DecodedBytes:    int64(totalSize),
	}, nil
}

// simpleRowCount returns the exact row count, packing estimate and physical
// size of a columnar file from its metadata, without decoding any data: the parquet
// footer or the npy header. The fourth return value is false for formats (JSON/CSV)
// whose exact count requires a scan; the caller then reads the file. Callers on the
// metadata path use the physical size to avoid a second object-store stat.
func (t *preImportTask) simpleRowCount(ctx context.Context, sourceCM storage.ChunkManager, file *internalpb.ImportFile) (int64, int64, int64, bool, error) {
	fileType, err := importutilv2.GetFileType(file)
	if err != nil {
		return 0, 0, 0, false, err
	}
	switch fileType {
	case importutilv2.FileTypeParquet:
		rows, bytes, size, err := parquet.NumRowsAndBytes(ctx, sourceCM, t.req.GetSchema(), file.GetPaths()[0])
		return rows, bytes, size, true, err
	case importutilv2.FileTypeNumpy:
		rows, bytes, size, err := numpy.NumRowsAndBytes(ctx, sourceCM, t.req.GetSchema(), file.GetPaths())
		return rows, bytes, size, true, err
	default:
		return 0, 0, 0, false, nil
	}
}
