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

package clusterparquet

import (
	"bytes"
	"context"
	"io"
	"math"
	"strconv"
	"sync"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/compress"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	DeltaParquetFormatVersion = "1"

	DeltaKVFormatVersion = "cluster.delta.format_version"
	DeltaKVMetricType    = "cluster.delta.metric_type"
	DeltaKVDim           = "cluster.delta.dim"

	DefaultDeltaReaderConcurrency = 16
	DefaultDeltaMaxBatchRows      = 4096
	DefaultDeltaChannelCapacity   = 32

	deltaUnitNormTolerance       = 1e-2
	defaultDeltaColumnReadBuffer = 64 * 1024
)

func deltaArrowSchema(dim int) *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "group_id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "cluster_local_id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "delta_n", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "delta_norm", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "delta_centroid", Type: arrow.FixedSizeListOf(int32(dim), arrow.PrimitiveTypes.Float32), Nullable: true},
	}, nil)
}

func deltaWriterProperties(numRows int) *parquet.WriterProperties {
	opts := []parquet.WriterProperty{
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithMaxRowGroupLength(int64(max(1, numRows))),
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDictionaryDefault(false),
		parquet.WithDictionaryFor("group_id", true),
		parquet.WithEncodingFor("cluster_local_id", parquet.Encodings.DeltaBinaryPacked),
		parquet.WithEncodingFor("delta_n", parquet.Encodings.Plain),
		parquet.WithEncodingFor("delta_norm", parquet.Encodings.Plain),
	}
	for _, cp := range []parquet.ColumnPath{
		{"delta_centroid", "list", "element"},
		{"delta_centroid", "list", "item"},
		{"delta_centroid"},
	} {
		opts = append(opts,
			parquet.WithDictionaryPath(cp, false),
			parquet.WithEncodingPath(cp, parquet.Encodings.Plain),
			parquet.WithCompressionPath(cp, compress.Codecs.Uncompressed),
		)
	}
	return parquet.NewWriterProperties(opts...)
}

// MarshalDeltaParquet encodes sorted non-zero DeltaParquetRows into a 5-column <delta_log_id>.parquet buffer.
func MarshalDeltaParquet(rows []clusterutil.DeltaParquetRow, metricType string, dim int64) ([]byte, error) {
	if len(rows) == 0 || dim <= 0 || dim > math.MaxInt32 {
		return nil, merr.WrapErrServiceInternalMsg("invalid CompactionDelta parquet input rows=%d dim=%d", len(rows), dim)
	}
	metric, err := clusterutil.NormalizeMetricType(metricType)
	if err != nil {
		return nil, err
	}
	d := int(dim)
	var prev clusterutil.DeltaParquetRow
	for i, r := range rows {
		if r.GroupID <= 0 || r.ClusterLocalID <= 0 || r.ClusterLocalID == math.MaxInt32 {
			return nil, merr.WrapErrServiceInternalMsg("invalid delta bucket identity (%d, %d) at row %d", r.GroupID, r.ClusterLocalID, i)
		}
		if i > 0 {
			if r.GroupID < prev.GroupID || (r.GroupID == prev.GroupID && r.ClusterLocalID <= prev.ClusterLocalID) {
				return nil, merr.WrapErrServiceInternalMsg("delta parquet rows not strictly sorted by (group_id, cluster_local_id) at row %d", i)
			}
		}
		prev = r
		if math.IsNaN(r.DeltaNorm) || math.IsInf(r.DeltaNorm, 0) || r.DeltaNorm < 0 {
			return nil, merr.WrapErrServiceInternalMsg("invalid delta_norm %v at row %d", r.DeltaNorm, i)
		}
		if r.DeltaN == 0 && r.DeltaNorm == 0 {
			return nil, merr.WrapErrServiceInternalMsg("all-zero delta bucket (%d, %d) must not be persisted", r.GroupID, r.ClusterLocalID)
		}
		if len(r.DeltaCentroid) != d {
			return nil, merr.WrapErrServiceInternalMsg("delta_centroid len %d != %d at row %d", len(r.DeltaCentroid), d, i)
		}
		var sumSq float64
		for j, v := range r.DeltaCentroid {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return nil, merr.WrapErrServiceInternalMsg("non-finite delta_centroid coordinate at (%d, %d)", i, j)
			}
			if r.DeltaNorm == 0 && v != 0 {
				return nil, merr.WrapErrServiceInternalMsg("delta_centroid must be 0.0 when delta_norm == 0 at (%d, %d)", i, j)
			}
			sumSq += float64(v) * float64(v)
		}
		if r.DeltaNorm > 0 {
			dirNorm := math.Sqrt(sumSq)
			if math.IsNaN(dirNorm) || math.Abs(dirNorm-1.0) > deltaUnitNormTolerance {
				return nil, merr.WrapErrServiceInternalMsg(
					"delta_centroid must have unit L2 norm when delta_norm > 0 (got norm=%v, delta_norm=%v) at row %d",
					dirNorm, r.DeltaNorm, i,
				)
			}
		}
	}

	mem := memory.DefaultAllocator
	sc := deltaArrowSchema(d)
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()

	gidB := bldr.Field(0).(*array.Int64Builder)
	cidB := bldr.Field(1).(*array.Int32Builder)
	dnB := bldr.Field(2).(*array.Int64Builder)
	normB := bldr.Field(3).(*array.Float64Builder)
	vecListB := bldr.Field(4).(*array.FixedSizeListBuilder)
	vecValB := vecListB.ValueBuilder().(*array.Float32Builder)

	n := len(rows)
	gidB.Reserve(n)
	cidB.Reserve(n)
	dnB.Reserve(n)
	normB.Reserve(n)
	vecListB.Reserve(n)
	vecValB.Reserve(n * d)

	for _, r := range rows {
		gidB.UnsafeAppend(r.GroupID)
		cidB.UnsafeAppend(r.ClusterLocalID)
		dnB.UnsafeAppend(r.DeltaN)
		normB.UnsafeAppend(r.DeltaNorm)
		vecListB.Append(true)
		vecValB.AppendValues(r.DeltaCentroid, nil)
	}

	rec := bldr.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	props := deltaWriterProperties(n)
	arrProps := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema())
	fw, err := pqarrow.NewFileWriter(sc, &buf, props, arrProps)
	if err != nil {
		return nil, merr.Wrap(err, "create CompactionDelta parquet writer")
	}
	for _, kv := range [][2]string{
		{DeltaKVFormatVersion, DeltaParquetFormatVersion},
		{DeltaKVMetricType, metric},
		{DeltaKVDim, strconv.FormatInt(dim, 10)},
	} {
		if err := fw.AppendKeyValueMetadata(kv[0], kv[1]); err != nil {
			_ = fw.Close()
			return nil, merr.Wrap(err, "append CompactionDelta footer metadata")
		}
	}
	if err := fw.Write(rec); err != nil {
		_ = fw.Close()
		return nil, merr.Wrap(err, "write CompactionDelta record")
	}
	if err := fw.Close(); err != nil {
		return nil, merr.Wrap(err, "close CompactionDelta writer")
	}
	return injectParquetPageCRCs(buf.Bytes())
}

// StreamDeltaParquetBatches streams batches of <= maxBatchRows DeltaParquetRows from one Parquet buffer,
// validating page-level CRC32 checksums, Footer metadata, and strict (group_id, cluster_local_id > 0) invariants.
func StreamDeltaParquetBatches(
	ctx context.Context,
	data []byte,
	expectedMetric string,
	expectedDim int64,
	maxBatchRows int64,
	emit func([]clusterutil.DeltaParquetRow) error,
) error {
	return StreamDeltaParquetReaderBatches(ctx, bytes.NewReader(data), expectedMetric, expectedDim, maxBatchRows, emit)
}

// StreamDeltaParquetReaderBatches streams batches of <= maxBatchRows DeltaParquetRows from a
// parquet.ReaderAtSeeker (such as SizedReaderAtSeeker) using bounded column read buffers without
// loading the whole Parquet file into memory, while verifying page-level CRC32 checksums and row invariants.
func StreamDeltaParquetReaderBatches(
	ctx context.Context,
	r parquet.ReaderAtSeeker,
	expectedMetric string,
	expectedDim int64,
	maxBatchRows int64,
	emit func([]clusterutil.DeltaParquetRow) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil {
		return merr.WrapErrDataIntegrityMsg("nil CompactionDelta parquet reader")
	}
	if maxBatchRows <= 0 {
		maxBatchRows = DefaultDeltaMaxBatchRows
	}
	dr := newDeltaVerifyingReader(ctx, r)
	pr, err := file.NewParquetReader(dr, file.WithReadProps(&parquet.ReaderProperties{
		BufferSize:            defaultDeltaColumnReadBuffer,
		BufferedStreamEnabled: true,
	}))
	if err != nil {
		return wrapParquetReadError(ctx, dr, err, "open CompactionDelta parquet")
	}
	defer pr.Close()

	kv := kvMetadataMap(pr.MetaData().KeyValueMetadata())
	if kv[DeltaKVFormatVersion] != DeltaParquetFormatVersion {
		return merr.WrapErrDataIntegrityMsg("invalid CompactionDelta format_version %q", kv[DeltaKVFormatVersion])
	}
	metric, err := clusterutil.NormalizeMetricType(kv[DeltaKVMetricType])
	if err != nil || (expectedMetric != "" && metric != expectedMetric) {
		return merr.WrapErrDataIntegrityMsg("CompactionDelta metric_type %q != expected %q", kv[DeltaKVMetricType], expectedMetric)
	}
	dim, err := strconv.ParseInt(kv[DeltaKVDim], 10, 64)
	if err != nil || dim <= 0 || dim > math.MaxInt32 || (expectedDim > 0 && dim != expectedDim) {
		return merr.WrapErrDataIntegrityMsg("CompactionDelta dim %q != expected %d", kv[DeltaKVDim], expectedDim)
	}
	expectedTotalRows := pr.MetaData().NumRows
	if expectedTotalRows <= 0 || pr.NumRowGroups() <= 0 {
		return merr.WrapErrDataIntegrityMsg(
			"empty CompactionDelta parquet (num_rows=%d, row_groups=%d)",
			expectedTotalRows, pr.NumRowGroups(),
		)
	}
	if err := dr.enablePageCRCVerification(pr.MetaData(), true); err != nil {
		return err
	}
	d := int(dim)

	fr, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{BatchSize: maxBatchRows}, memory.DefaultAllocator)
	if err != nil {
		if iErr := dr.integrityError(); iErr != nil {
			return iErr
		}
		return wrapParquetReadError(ctx, dr, err, "create CompactionDelta arrow reader")
	}
	rr, err := fr.GetRecordReader(ctx, []int{0, 1, 2, 3, 4}, nil)
	if err != nil {
		if iErr := dr.integrityError(); iErr != nil {
			return iErr
		}
		return wrapParquetReadError(ctx, dr, err, "open CompactionDelta record reader")
	}
	defer rr.Release()

	var prevGroup int64
	var prevCID int32
	var emittedRows int64
	hasPrev := false
	for rr.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if iErr := dr.integrityError(); iErr != nil {
			return iErr
		}
		rec := rr.Record()
		n := int(rec.NumRows())
		if n == 0 {
			continue
		}
		if rec.NumCols() != 5 {
			return merr.WrapErrDataIntegrityMsg("CompactionDelta column count %d != 5", rec.NumCols())
		}
		gArr, ok0 := rec.Column(0).(*array.Int64)
		cArr, ok1 := rec.Column(1).(*array.Int32)
		nArr, ok2 := rec.Column(2).(*array.Int64)
		normArr, ok3 := rec.Column(3).(*array.Float64)
		if !ok0 || !ok1 || !ok2 || !ok3 ||
			gArr.NullN() > 0 || cArr.NullN() > 0 || nArr.NullN() > 0 || normArr.NullN() > 0 {
			return merr.WrapErrDataIntegrityMsg("unexpected null or schema mismatch in CompactionDelta record batch")
		}
		vecs, err := extractFixedSizeFloat32Array(rec.Column(4), d)
		if err != nil {
			return err
		}
		if len(vecs) != n*d {
			return merr.WrapErrDataIntegrityMsg("CompactionDelta vector slice len %d != %d", len(vecs), n*d)
		}
		gids := gArr.Int64Values()
		cids := cArr.Int32Values()
		dns := nArr.Int64Values()
		norms := normArr.Float64Values()

		batch := make([]clusterutil.DeltaParquetRow, n)
		for i := 0; i < n; i++ {
			gid, cid, dn, dnorm := gids[i], cids[i], dns[i], norms[i]
			if gid <= 0 || cid <= 0 || cid == math.MaxInt32 {
				return merr.WrapErrDataIntegrityMsg("invalid CompactionDelta key (%d, %d)", gid, cid)
			}
			if hasPrev && (gid < prevGroup || (gid == prevGroup && cid <= prevCID)) {
				return merr.WrapErrDataIntegrityMsg("CompactionDelta rows not strictly ascending at (%d, %d)", gid, cid)
			}
			prevGroup, prevCID, hasPrev = gid, cid, true
			if math.IsNaN(dnorm) || math.IsInf(dnorm, 0) || dnorm < 0 {
				return merr.WrapErrDataIntegrityMsg("invalid CompactionDelta delta_norm %v", dnorm)
			}
			if dn == 0 && dnorm == 0 {
				return merr.WrapErrDataIntegrityMsg("all-zero CompactionDelta bucket (%d, %d)", gid, cid)
			}
			dir := make([]float32, d)
			copy(dir, vecs[i*d:(i+1)*d])
			var sumSq float64
			for _, v := range dir {
				if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
					return merr.WrapErrDataIntegrityMsg("non-finite CompactionDelta direction coordinate")
				}
				if dnorm == 0 && v != 0 {
					return merr.WrapErrDataIntegrityMsg("non-zero CompactionDelta direction coordinate when delta_norm == 0")
				}
				sumSq += float64(v) * float64(v)
			}
			if dnorm > 0 {
				dirNorm := math.Sqrt(sumSq)
				if math.IsNaN(dirNorm) || math.Abs(dirNorm-1.0) > deltaUnitNormTolerance {
					return merr.WrapErrDataIntegrityMsg("non-unit CompactionDelta direction norm %v (delta_norm=%v)", dirNorm, dnorm)
				}
			}
			batch[i] = clusterutil.DeltaParquetRow{
				GroupID:        gid,
				ClusterLocalID: cid,
				DeltaN:         dn,
				DeltaNorm:      dnorm,
				DeltaCentroid:  dir,
			}
		}
		emittedRows += int64(n)
		if err := emit(batch); err != nil {
			return err
		}
	}
	if iErr := dr.integrityError(); iErr != nil {
		return iErr
	}
	if err := rr.Err(); err != nil && !errors.Is(err, io.EOF) {
		return wrapParquetReadError(ctx, dr, err, "stream CompactionDelta records")
	}
	if err := dr.finishAndVerifyRemaining(); err != nil {
		return err
	}
	if emittedRows != expectedTotalRows {
		return merr.WrapErrDataIntegrityMsg(
			"CompactionDelta emitted rows %d != footer num_rows %d",
			emittedRows, expectedTotalRows,
		)
	}
	return nil
}

// DeltaReaderOpener opens a range-addressable Parquet reader for path (e.g. via SizedReaderAtSeeker)
// without loading the entire file into memory.
type DeltaReaderOpener func(ctx context.Context, path string) (parquet.ReaderAtSeeker, io.Closer, error)

// ChunkManagerRangeReader combines ChunkRangeReader with object Size lookup (satisfied natively by storage.ChunkManager).
type ChunkManagerRangeReader interface {
	ChunkRangeReader
	Size(ctx context.Context, filePath string) (int64, error)
}

// NewChunkManagerDeltaReaderOpener constructs a bounded-memory DeltaReaderOpener that queries object size on demand
// via cm.Size and streams Parquet pages via SizedReaderAtSeeker without buffering whole delta files in memory.
func NewChunkManagerDeltaReaderOpener(cm ChunkManagerRangeReader) DeltaReaderOpener {
	return func(ctx context.Context, path string) (parquet.ReaderAtSeeker, io.Closer, error) {
		if cm == nil {
			return nil, nil, merr.WrapErrParameterInvalidMsg("nil ChunkManagerRangeReader for %q", path)
		}
		sz, err := cm.Size(ctx, path)
		if err != nil {
			return nil, nil, err
		}
		if sz <= 0 {
			return nil, nil, merr.WrapErrDataIntegrityMsg("invalid CompactionDelta file size %d for %q", sz, path)
		}
		sr, err := NewSizedReaderAtSeeker(ctx, sz, NewChunkRangeReadFunc(cm, path))
		if err != nil {
			return nil, nil, err
		}
		return sr, io.NopCloser(nil), nil
	}
}

// NewSizedDeltaReaderOpener constructs a bounded-memory DeltaReaderOpener over a ChunkRangeReader
// and pre-known file sizes (zero HEAD/Stat RPCs and zero whole-file []byte buffering).
func NewSizedDeltaReaderOpener(cm ChunkRangeReader, fileSizes map[string]int64) DeltaReaderOpener {
	return func(ctx context.Context, path string) (parquet.ReaderAtSeeker, io.Closer, error) {
		if cm == nil {
			return nil, nil, merr.WrapErrParameterInvalidMsg("nil ChunkRangeReader for %q", path)
		}
		sz, ok := fileSizes[path]
		if !ok || sz <= 0 {
			return nil, nil, merr.WrapErrParameterInvalidMsg("missing or invalid CompactionDelta file size %d for %q", sz, path)
		}
		sr, err := NewSizedReaderAtSeeker(ctx, sz, NewChunkRangeReadFunc(cm, path))
		if err != nil {
			return nil, nil, err
		}
		return sr, io.NopCloser(nil), nil
	}
}

// StreamDeltaParquetReadersBounded prefetches and decodes up to readerConcurrency (default 16) Parquet readers
// concurrently using a bounded sliding window of ordered futures, delivering every decoded batch to the single
// consumer strictly in paths[0 .. M-1] order while propagating context cancellation and genuine worker errors.
func StreamDeltaParquetReadersBounded(
	parentCtx context.Context,
	paths []string,
	openReader DeltaReaderOpener,
	expectedMetric string,
	expectedDim int64,
	readerConcurrency int,
	maxBatchRows int64,
	chanCapacity int,
	consume func([]clusterutil.DeltaParquetRow) error,
) error {
	if err := parentCtx.Err(); err != nil {
		return err
	}
	if len(paths) == 0 {
		return nil
	}
	if openReader == nil {
		return merr.WrapErrParameterInvalidMsg("nil CompactionDelta reader opener")
	}
	if readerConcurrency <= 0 {
		readerConcurrency = DefaultDeltaReaderConcurrency
	}
	if maxBatchRows <= 0 {
		maxBatchRows = DefaultDeltaMaxBatchRows
	}
	if chanCapacity <= 0 {
		chanCapacity = DefaultDeltaChannelCapacity
	}
	window := min(readerConcurrency, len(paths))
	perSlotCap := max(1, chanCapacity/window)

	workCtx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	type batchResult struct {
		rows []clusterutil.DeltaParquetRow
		done bool
	}
	type slotHandle struct {
		idx int
		ch  chan batchResult
	}

	var errMu sync.Mutex
	var firstCause error
	bestSlot := len(paths) + 1
	hasWorkerAbort := false

	// recordErr records genuine worker/consumer failures BEFORE cancel() is invoked so sibling slots
	// observing workCtx cancellation never mask the root storage or ErrDataIntegrity error.
	recordErr := func(slotIdx int, err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		defer errMu.Unlock()
		parentCanceled := errors.Is(parentCtx.Err(), context.Canceled)
		if !parentCanceled && errors.Is(err, context.Canceled) {
			if pErr := parentCtx.Err(); pErr != nil {
				err = pErr
			} else if hasWorkerAbort {
				return
			}
		}
		hasWorkerAbort = true
		isSyntheticCancel := !parentCanceled && errors.Is(err, context.Canceled)
		firstIsSyntheticCancel := !parentCanceled && firstCause != nil && errors.Is(firstCause, context.Canceled)
		if firstCause == nil || (firstIsSyntheticCancel && !isSyntheticCancel) || (slotIdx < bestSlot && (!isSyntheticCancel || firstIsSyntheticCancel)) {
			firstCause = err
			bestSlot = slotIdx
		}
	}

	slotCh := make(chan slotHandle, window)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(slotCh)
		sem := make(chan struct{}, window)
		var workersWG sync.WaitGroup
		for idx, p := range paths {
			select {
			case sem <- struct{}{}:
			case <-workCtx.Done():
				workersWG.Wait()
				return
			}
			fileCh := make(chan batchResult, perSlotCap)
			select {
			case slotCh <- slotHandle{idx: idx, ch: fileCh}:
			case <-workCtx.Done():
				<-sem
				workersWG.Wait()
				return
			}
			workersWG.Add(1)
			go func(slotIdx int, path string, out chan batchResult) {
				defer workersWG.Done()
				defer func() {
					close(out)
					<-sem
				}()
				if err := workCtx.Err(); err != nil {
					return
				}
				r, closer, err := openReader(workCtx, path)
				if err != nil {
					recordErr(slotIdx, err)
					cancel()
					return
				}
				if closer != nil {
					defer func() { _ = closer.Close() }()
				}
				err = StreamDeltaParquetReaderBatches(workCtx, r, expectedMetric, expectedDim, maxBatchRows, func(rows []clusterutil.DeltaParquetRow) error {
					select {
					case out <- batchResult{rows: rows}:
						return nil
					case <-workCtx.Done():
						return workCtx.Err()
					}
				})
				if err != nil {
					recordErr(slotIdx, err)
					cancel()
					return
				}
				select {
				case out <- batchResult{done: true}:
				case <-workCtx.Done():
				}
			}(idx, p, fileCh)
		}
		workersWG.Wait()
	}()

	completedFiles := 0
	aborted := false
	for slot := range slotCh {
		slotCompleted := false
		for item := range slot.ch {
			if item.done {
				slotCompleted = true
				break
			}
			if err := consume(item.rows); err != nil {
				recordErr(slot.idx, err)
				cancel()
				aborted = true
				break
			}
		}
		if aborted || !slotCompleted {
			cancel()
			break
		}
		completedFiles++
	}
	wg.Wait()

	errMu.Lock()
	cause := firstCause
	errMu.Unlock()
	if cause != nil {
		return cause
	}
	if err := parentCtx.Err(); err != nil {
		return err
	}
	if completedFiles != len(paths) {
		return merr.WrapErrServiceInternalMsg("incomplete CompactionDelta bounded stream: consumed %d/%d files", completedFiles, len(paths))
	}
	return nil
}

// StreamDeltaParquetFilesBounded prefetches and decodes up to readerConcurrency (default 16) Parquet files
// concurrently using a bounded sliding window of ordered futures, while delivering every decoded batch
// to the single consumer strictly in paths[0 .. M-1] order (guaranteeing deterministic IEEE-754 FP64 folding).
func StreamDeltaParquetFilesBounded(
	ctx context.Context,
	paths []string,
	readFile func(ctx context.Context, path string) ([]byte, error),
	expectedMetric string,
	expectedDim int64,
	readerConcurrency int,
	maxBatchRows int64,
	chanCapacity int,
	consume func([]clusterutil.DeltaParquetRow) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(paths) == 0 {
		return nil
	}
	if readFile == nil {
		return merr.WrapErrParameterInvalidMsg("nil CompactionDelta readFile callback")
	}
	return StreamDeltaParquetReadersBounded(
		ctx,
		paths,
		func(rCtx context.Context, path string) (parquet.ReaderAtSeeker, io.Closer, error) {
			raw, err := readFile(rCtx, path)
			if err != nil {
				return nil, nil, err
			}
			return bytes.NewReader(raw), io.NopCloser(nil), nil
		},
		expectedMetric,
		expectedDim,
		readerConcurrency,
		maxBatchRows,
		chanCapacity,
		consume,
	)
}
