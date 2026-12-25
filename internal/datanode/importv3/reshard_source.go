// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

// This file owns the source side of one reshard run: the per-file reader, the
// prepare stage that normalizes and function-processes each batch one read
// ahead, and the source stream that presents every file as one stream of
// prepared batches with the read-side stop checks in one place.

import (
	"context"
	"io"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/binlog"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// sourceStream presents a run's sources as one stream of prepared batches: it
// opens each file in turn, runs the shared prepare stage over it, applies the
// read-side stop checks in one place, and closes each file before the next one
// opens. Callers see only prepared, non-empty batches.
type sourceStream struct {
	spec    *sourceSpec
	files   []*internalpb.ImportFile
	ctx     context.Context
	timings *reshardStageTimings

	// readWait is the time the routing side was starved of the next prepared
	// batch (read + normalize + function execution). Routing-side single
	// goroutine, folded into the run counters when the stream drains.
	readWait time.Duration
}

func newReshardSourceStream(
	ctx context.Context,
	spec *sourceSpec,
	files []*internalpb.ImportFile,
	timings *reshardStageTimings,
) *sourceStream {
	return &sourceStream{
		spec:    spec,
		files:   files,
		ctx:     ctx,
		timings: timings,
	}
}

func (s *sourceStream) consume(visit func(*storage.InsertData, *internalpb.ImportFile) error) error {
	if importutilv2.IsSnapshotSource(s.spec.options) {
		return s.consumeSnapshot(visit)
	}
	for _, file := range s.files {
		if err := s.consumeFile(file, visit); err != nil {
			return err
		}
		debug.FreeOSMemory()
	}
	return s.ctx.Err()
}

// consumeSnapshot streams snapshot files sequentially. When shared L0 deletes
// are present, files are grouped by (SourceChannel, SourcePartitionId) and
// processed one scope at a time so PrepareSnapshotDeletes handles per-PChannel
// end bounds natively and bitmaps are freed immediately after each scope.
func (s *sourceStream) consumeSnapshot(visit func(*storage.InsertData, *internalpb.ImportFile) error) error {
	readers := importutilv2.NewReaderFactory(s.ctx, s.spec.cm, s.spec.storageConfig, s.spec.options, s.spec.pluginContext)
	deleteBudget := paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()
	if deleteBudget <= 0 {
		return merr.WrapErrImportSysFailedMsg("snapshot delete-map budget must be positive")
	}

	if len(s.spec.snapshotL0Sources) == 0 {
		for _, file := range s.files {
			if err := s.consumeFileWithOpener(file, visit, func(ctx context.Context, f *internalpb.ImportFile) (importutilv2.Reader, error) {
				return readers.NewReader(ctx, s.spec.collectionSchema, f, int(s.spec.bufferSize), deleteBudget, nil)
			}); err != nil {
				return err
			}
			debug.FreeOSMemory()
		}
		return s.ctx.Err()
	}

	type scopeKey struct {
		channel     string
		partitionID int64
	}
	var order []scopeKey
	grouped := make(map[scopeKey][]*internalpb.ImportFile)
	for _, file := range s.files {
		if file == nil {
			return merr.WrapErrDataIntegrityMsg("nil ReshardTask source")
		}
		src := file.GetSnapshotSource()
		key := scopeKey{channel: src.GetSourceChannel(), partitionID: src.GetSourcePartitionId()}
		if _, ok := grouped[key]; !ok {
			order = append(order, key)
		}
		grouped[key] = append(grouped[key], file)
	}

	bitmapBudget := max(deleteBudget, s.spec.snapshotDeleteBytes-deleteBudget)
	for _, key := range order {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		scopeFiles := grouped[key]
		mergedL0, err := importutilv2.SnapshotTaskL0Source(scopeFiles, s.spec.snapshotL0Sources)
		if err != nil {
			return err
		}
		shared, err := readers.PrepareSnapshotDeletes(s.ctx, s.spec.collectionSchema, scopeFiles, mergedL0, deleteBudget, bitmapBudget)
		if err != nil {
			return err
		}
		for _, file := range scopeFiles {
			if err := s.consumeFileWithOpener(file, visit, func(ctx context.Context, f *internalpb.ImportFile) (importutilv2.Reader, error) {
				return readers.NewReader(ctx, s.spec.collectionSchema, f, int(s.spec.bufferSize), deleteBudget, shared)
			}); err != nil {
				return err
			}
		}
		// Release this scope's prepared bitmaps and V2 inputs before moving on.
		shared = nil
		debug.FreeOSMemory()
	}
	return s.ctx.Err()
}

func (s *sourceStream) consumeFile(file *internalpb.ImportFile, visit func(*storage.InsertData, *internalpb.ImportFile) error) error {
	return s.consumeFileWithOpener(file, visit, s.newReader)
}

func (s *sourceStream) consumeFileWithOpener(
	file *internalpb.ImportFile,
	visit func(*storage.InsertData, *internalpb.ImportFile) error,
	open func(context.Context, *internalpb.ImportFile) (importutilv2.Reader, error),
) error {
	if file == nil {
		return merr.WrapErrDataIntegrityMsg("nil ReshardTask source")
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	reader, err := open(ctx, file)
	if err != nil {
		return err
	}
	defer reader.Close()
	stage := newReshardPrepareStage(ctx, cancel, reader, file, s.spec.backup, s.spec.collectionSchema, s.timings)
	defer stage.close()
	for {
		start := time.Now()
		batch, ok, err := stage.next()
		s.readWait += time.Since(start)
		if stopErr := s.ctx.Err(); stopErr != nil {
			return stopErr
		}
		if err != nil {
			return sourceReadErr(file.GetId(), err)
		}
		if !ok {
			return nil
		}
		if err := visit(batch, file); err != nil {
			return err
		}
	}
}

// sourceReadErr classifies a failure raised while reading a source batch.
//
// A source whose object ends inside a declared value surfaces as
// io.ErrUnexpectedEOF: the decoder's io.ReadFull saw the object end mid-value,
// and the retryable reader only reports a raw EOF once the object's own size is
// exhausted (a premature EOF before that is mapped to a typed IO error and
// retried by the reader). The object is immutable, so a new run can never
// succeed; fail the task with an input error, exactly as preimport does for a
// payload whose header declares more bytes than the file holds, instead of
// letting DataCoord schedule another run forever. Everything else keeps the
// existing retry classification.
func sourceReadErr(fileID int64, err error) error {
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return merr.WrapErrImportFailedMsg(
			"read import source %d: %v", fileID, err)
	}
	return merr.Wrapf(err, "prepare import source %d", fileID)
}

func (s *sourceStream) newReader(ctx context.Context, file *internalpb.ImportFile) (importutilv2.Reader, error) {
	spec := s.spec
	return newReshardSourceReader(ctx, spec.cm, spec.collectionSchema, file, spec.options,
		spec.bufferSize, spec.storageConfig, spec.pluginContext)
}

// reshardStageTimings breaks the prepare stage's per-batch work into the phases
// that decide whether the stage is the bottleneck and, if so, which phase:
// stageRead is the source reader (object-store IO plus decode), stageNormalize
// and stageFunctions are the two prepare steps, and stageSend is the time the
// stage blocked handing a batch to the routing side (downstream backpressure).
// The routing side separately records readWait (starved by this stage),
// and routeCost. The stage is the limiter when readWait > 0 with
// stageSend ~= 0; it is reader-bound when stageRead dominates that stage cycle.
type reshardStageTimings struct {
	read      atomic.Int64
	normalize atomic.Int64
	functions atomic.Int64
	send      atomic.Int64
}

// The prepare stage owns the reader and assigns IDs in source order.
// It prepares the next batch while the caller routes the current one.
type reshardPrepareStage struct {
	file         *internalpb.ImportFile
	backup       bool
	schema       *schemapb.CollectionSchema
	ctx          context.Context
	idOffset     int64
	results      <-chan reshardPrepareResult
	stop         func()
	cancelSource context.CancelFunc
	timings      *reshardStageTimings
}

// Closing a source or failing a fragment write cancels both reads and field functions.
func newReshardPrepareStage(
	sourceCtx context.Context,
	cancelSource context.CancelFunc,
	reader importutilv2.Reader,
	file *internalpb.ImportFile,
	backup bool,
	schema *schemapb.CollectionSchema,
	timings *reshardStageTimings,
) *reshardPrepareStage {
	s := &reshardPrepareStage{
		file:         file,
		backup:       backup,
		schema:       schema,
		ctx:          sourceCtx,
		cancelSource: cancelSource,
		timings:      timings,
	}
	s.results, s.stop = startReshardPrepare(sourceCtx, reader, s.prepare, timings)
	return s
}

// prepare runs inside the stage goroutine: count, normalize, then execute the
// schema functions. A zero-row batch returns nil and is never sent.
func (s *reshardPrepareStage) prepare(batch *storage.InsertData) (*storage.InsertData, error) {
	rowNum, _ := importv2.GetInsertDataRowCount(batch, s.schema)
	normalizeStart := time.Now()
	err := normalizeReshardBatch(s.file, s.backup, s.schema, batch, rowNum, &s.idOffset)
	s.timings.normalize.Add(int64(time.Since(normalizeStart)))
	if err != nil {
		return nil, err
	}
	if rowNum == 0 {
		return nil, nil
	}
	if !s.backup {
		functionsStart := time.Now()
		err := runFieldFunctions(s.ctx, s.schema, batch)
		s.timings.functions.Add(int64(time.Since(functionsStart)))
		if err != nil {
			return nil, err
		}
	}
	return batch, nil
}

// next returns the next prepared batch. ok=false means the source is drained
// (clean EOF or cancellation, which the run-level ctx checks catch).
func (s *reshardPrepareStage) next() (*storage.InsertData, bool, error) {
	result, ok := <-s.results
	if !ok {
		return nil, false, nil
	}
	return result.batch, true, result.err
}

// close cancels the source ctx first (aborting an in-flight Read), then joins the
// stage goroutine. It must run before reader.Close so the goroutine never
// observes a closed reader.
func (s *reshardPrepareStage) close() {
	s.cancelSource()
	s.stop()
}

// reshardPrepareResult is one prepared source batch (or the terminal prepare
// error) traveling from the prepare stage to the routing side. The batch is
// normalized, function-processed, and non-empty: empty batches are skipped
// inside the stage and never sent.
type reshardPrepareResult struct {
	batch *storage.InsertData
	err   error
}

// The caller joins the producer before closing the reader, even on cancellation.
func startReshardPrepare(
	ctx context.Context,
	reader importutilv2.Reader,
	prepare func(*storage.InsertData) (*storage.InsertData, error),
	timings *reshardStageTimings,
) (<-chan reshardPrepareResult, func()) {
	// Hand off directly. A queued batch would let Read start a third batch
	// while the first is still being routed.
	results := make(chan reshardPrepareResult)
	ctx, cancel := context.WithCancel(ctx)
	future := conc.Go(func() (struct{}, error) {
		defer close(results)
		for {
			if err := ctx.Err(); err != nil {
				return struct{}{}, nil
			}
			readStart := time.Now()
			batch, err := reader.Read()
			timings.read.Add(int64(time.Since(readStart)))
			if err == io.EOF {
				return struct{}{}, nil
			}
			if err == nil {
				batch, err = prepare(batch)
			}
			if err != nil {
				select {
				case results <- reshardPrepareResult{err: err}:
				case <-ctx.Done():
				}
				return struct{}{}, nil
			}
			if batch == nil {
				continue
			}
			sendStart := time.Now()
			select {
			case results <- reshardPrepareResult{batch: batch}:
				timings.send.Add(int64(time.Since(sendStart)))
			case <-ctx.Done():
				timings.send.Add(int64(time.Since(sendStart)))
				return struct{}{}, nil
			}
		}
	})
	return results, func() {
		cancel()
		_, _ = future.Await()
	}
}

func newReshardSourceReader(
	ctx context.Context,
	cm storage.ChunkManager,
	schema *schemapb.CollectionSchema,
	file *internalpb.ImportFile,
	options importutilv2.Options,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	pluginContext *indexcgopb.StoragePluginContext,
) (importutilv2.Reader, error) {
	if file == nil {
		return nil, merr.WrapErrDataIntegrityMsg("nil ReshardTask source")
	}
	if importutilv2.IsBackup(options) {
		tsStart, tsEnd, err := importutilv2.ParseTimeRange(options)
		if err != nil {
			return nil, err
		}
		storageVersion, err := importutilv2.GetStorageVersion(options)
		if err != nil {
			return nil, err
		}
		return binlog.NewReader(ctx, cm, schema, storageConfig, storageVersion, file.GetPaths(), tsStart, tsEnd, int(bufferSize), binlog.SourceEncryption{Encrypted: pluginContext != nil, PluginContext: pluginContext})
	}
	// Non-snapshot V3 sources never carry a typed snapshot source, so no delete budget is reserved.
	return importutilv2.NewReader(ctx, cm, schema, file, options, int(bufferSize), storageConfig, 0)
}

// runFieldFunctions executes every schema function (TextEmbedding, BM25,
// MinHash) once per batch, at the same pipeline position as Import V2: after
// normalization and before hash routing. User-provided outputs that the property
// allows are preserved (TextEmbedding skips the provider) or deterministically
// recomputed (BM25/MinHash overwrite with identical values), matching V2
// semantics exactly.
func runFieldFunctions(ctx context.Context, schema *schemapb.CollectionSchema, data *storage.InsertData) error {
	if len(schema.GetFunctions()) == 0 {
		return nil
	}
	return embedding.RunAll(ctx, schema, data, embedding.RunOptions{
		ClusterID:           paramtable.Get().CommonCfg.ClusterPrefix.GetValue(),
		DBName:              schema.GetDbName(),
		AllowNonBM25Outputs: common.GetCollectionAllowInsertNonBM25FunctionOutputs(schema.GetProperties()),
	})
}

func normalizeReshardBatch(
	file *internalpb.ImportFile,
	backup bool,
	schema *schemapb.CollectionSchema,
	data *storage.InsertData,
	rowNum int,
	idOffset *int64,
) error {
	if data == nil {
		return merr.WrapErrDataIntegrityMsg("source reader returned nil data")
	}
	if err := importv2.CheckRowsEqual(schema, data); err != nil {
		return err
	}
	if err := importv2.NormalizeStructArrayFields(schema, data); err != nil {
		return err
	}
	if err := importv2.AppendNullableDefaultFieldsData(schema, data, rowNum); err != nil {
		return err
	}
	if err := importv2.FillDynamicData(schema, data, rowNum); err != nil {
		return err
	}
	if backup {
		return nil
	}
	return importv2.AppendPreallocatedSystemFields(schema, data, rowNum, file.GetIdRange(), idOffset)
}
