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
	"slices"
	"sort"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Not concurrent safe.
type MultiSegmentWriter struct {
	ctx       context.Context
	binlogIO  io.BinlogIO
	allocator *compactionAlloactor

	writer           *storage.BinlogValueWriter
	currentSegmentID typeutil.UniqueID

	maxRows     int64
	segmentSize int64
	// segmentSize in Bytes
	// segmentSize might be changed dynamicly. To make sure a compaction plan is static,
	// The target segmentSize is defined when creating the compaction plan.

	// segmentMaxRows cuts the current segment once it holds this many rows,
	// in addition to segmentSize; 0 cuts on bytes only. Like segmentSize it
	// comes from the compaction plan, so the planner and the writer agree on
	// which outputs are full.
	segmentMaxRows int64
	// currentRows counts the rows handed to the current segment's writer.
	currentRows int64

	schema        *schemapb.CollectionSchema
	partitionID   int64
	collectionID  int64
	channel       string
	batchSize     int
	binLogMaxSize uint64
	batchBytes    uint64

	// Replay owns one live segment writer through Close, including rotations.
	syncClose   bool
	textIndexes *compactionTextIndexes

	commits storage.OutputCommits[*datapb.CompactionSegment]
	res     []*datapb.CompactionSegment

	storageVersion int64
	params         compaction.Params
	rwOption       []storage.RwOption
}

type compactionAlloactor struct {
	segmentAlloc             allocator.Interface
	logIDAlloc               allocator.Interface
	segmentIDBudgetExhausted bool
}

var errCompactionSegmentIDsExhausted = errors.New("pre-allocated compaction segment IDs exhausted")

func NewCompactionAllocator(segmentAlloc, logIDAlloc allocator.Interface) *compactionAlloactor {
	return &compactionAlloactor{
		segmentAlloc: segmentAlloc,
		logIDAlloc:   logIDAlloc,
	}
}

func (alloc *compactionAlloactor) allocSegmentID() (typeutil.UniqueID, error) {
	if alloc.isSegmentIDBudgetExhausted() {
		return 0, errCompactionSegmentIDsExhausted
	}
	return alloc.segmentAlloc.AllocOne()
}

func (alloc *compactionAlloactor) isSegmentIDBudgetExhausted() bool {
	return alloc.segmentIDBudgetExhausted
}

func (alloc *compactionAlloactor) markSegmentIDBudgetExhausted() {
	alloc.segmentIDBudgetExhausted = true
}

func withDeferredBloomFilter(opts []storage.RwOption, enabled bool, rows int64) []storage.RwOption {
	if !enabled {
		return opts
	}
	config := storage.DefaultPkStatsConfig(rows)
	config.UseDeferredBloomFilter = true
	return append(opts, storage.WithPkStatsConfig(config))
}

func NewMultiSegmentWriter(ctx context.Context, binlogIO io.BinlogIO, allocator *compactionAlloactor, segmentSize int64,
	schema *schemapb.CollectionSchema, params compaction.Params,
	maxRows int64, partitionID, collectionID int64, channel string, batchSize int, rwOption ...storage.RwOption,
) (*MultiSegmentWriter, error) {
	rwOpts := rwOption
	if len(rwOption) == 0 {
		rwOpts = make([]storage.RwOption, 0)
	}
	w := &MultiSegmentWriter{
		ctx:            ctx,
		binlogIO:       binlogIO,
		allocator:      allocator,
		maxRows:        maxRows, // For bloomfilter only
		segmentSize:    segmentSize,
		schema:         schema,
		partitionID:    partitionID,
		collectionID:   collectionID,
		channel:        channel,
		batchSize:      batchSize,
		binLogMaxSize:  params.BinLogMaxSize,
		res:            make([]*datapb.CompactionSegment, 0),
		storageVersion: params.StorageVersion,
		params:         params,
		rwOption:       rwOpts,
	}
	return w, nil
}

// setWriteBudget caps the current output without changing segment rollover.
func (w *MultiSegmentWriter) setWriteBudget(share int64) {
	w.batchBytes = uint64(share)
	w.rwOption = append(slices.Clone(w.rwOption), storage.WithBufferSize(share))
}

// SetSegmentMaxRows makes the writer start a new segment once the current one
// holds maxRows rows. 0 or less leaves the writer cutting on bytes only.
func (w *MultiSegmentWriter) SetSegmentMaxRows(maxRows int64) {
	w.segmentMaxRows = max(maxRows, 0)
}

func finalizeCompactionWriter(
	ctx context.Context,
	writer *storage.BinlogValueWriter,
	segmentID typeutil.UniqueID,
	channel string,
	segmentSize int64,
	storageVersion int64,
) (*datapb.CompactionSegment, error) {
	if err := writer.Close(); err != nil {
		return nil, err
	}

	fieldBinlogs, statsLog, bm25Logs, manifest, expirQuantiles := writer.GetLogs()
	rowNum := writer.GetRowNum()
	writtenUncompressed := writer.GetWrittenUncompressed()

	sortedInsertLogs := storage.SortFieldBinlogs(fieldBinlogs)
	statslogsForStats := []*datapb.FieldBinlog{statsLog}
	bm25LogsForStats := lo.Values(bm25Logs)
	result := &datapb.CompactionSegment{
		SegmentID:           segmentID,
		InsertLogs:          sortedInsertLogs,
		Field2StatslogPaths: statslogsForStats,
		NumOfRows:           rowNum,
		Channel:             channel,
		Bm25Logs:            bm25LogsForStats,
		StorageVersion:      storageVersion,
		Manifest:            manifest,
		ExpirQuantiles:      expirQuantiles,
		// Stats is the aggregate footprint of this output segment.
		// The receiver copies it verbatim onto SegmentInfo.Stats and
		// does not recompute. statsBlobSize is sourced from the
		// writer's tracked counter (works for V2 array-emitting
		// writers and V3 manifest-embedded-stats writers alike).
		Stats: buildCompactionOutputStats(sortedInsertLogs, nil, writer.BinlogRecordWriter, rowNum),
	}

	mlog.Info(ctx, "created new segment",
		mlog.FieldSegmentID(segmentID),
		mlog.String("channel", channel),
		mlog.Int64("totalRows", rowNum),
		mlog.Uint64("totalSize", writtenUncompressed),
		mlog.Int64("expected segment size", segmentSize),
		mlog.Int64("storageVersion", storageVersion))
	return result, nil
}

func (w *MultiSegmentWriter) sealWriter() error {
	if w.writer == nil {
		return nil
	}
	writer, id := w.writer, w.currentSegmentID
	ctx, channel, size, version := w.ctx, w.channel, w.segmentSize, w.storageVersion
	finish := func() (*datapb.CompactionSegment, error) {
		result, err := finalizeCompactionWriter(ctx, writer, id, channel, size, version)
		if err != nil {
			storage.AbortBinlogWriter(writer.BinlogRecordWriter)
		}
		return result, err
	}
	// Replay reuses the current writer slot. Resident text indexes need
	// the current segment's columns until the index build completes.
	if w.textIndexes == nil && !w.syncClose {
		if err := w.commits.Seal(finish); err != nil {
			_ = w.Abort()
			return err
		}
		w.writer = nil
		return nil
	}
	w.writer = nil
	if err := ctx.Err(); err != nil {
		storage.AbortBinlogWriter(writer.BinlogRecordWriter)
		return err
	}
	result, err := finish()
	if err != nil {
		return err
	}
	if w.textIndexes != nil {
		if err := w.textIndexes.buildResident(ctx, result); err != nil {
			return err
		}
	}
	w.res = append(w.res, result)
	return nil
}

func (w *MultiSegmentWriter) rotateWriter() error {
	newSegmentID, err := w.allocator.allocSegmentID()
	if err != nil {
		if allocator.IsIDExhausted(err) {
			return errors.Mark(err, errCompactionSegmentIDsExhausted)
		}
		return err
	}

	if err := w.sealWriter(); err != nil {
		return err
	}
	if err := w.openWriter(newSegmentID); err != nil {
		if _, prior := w.commits.Wait(); prior != nil {
			return prior
		}
		return err
	}
	return nil
}

func (w *MultiSegmentWriter) openWriter(segmentID typeutil.UniqueID) error {
	options := append(slices.Clip(w.rwOption),
		storage.WithUploader(func(ctx context.Context, kvs map[string][]byte) error {
			return w.binlogIO.Upload(ctx, kvs)
		}),
		storage.WithVersion(w.storageVersion),
	)
	rw, err := storage.NewBinlogRecordWriter(w.ctx, w.collectionID, w.partitionID, segmentID,
		w.schema, w.allocator.logIDAlloc, w.binLogMaxSize, w.maxRows, options...,
	)
	if err != nil {
		return err
	}

	w.currentSegmentID = segmentID
	w.currentRows = 0
	w.writer = storage.NewBinlogValueWriter(rw, w.batchSize)
	return nil
}

func (w *MultiSegmentWriter) rotateWriterOrGrowCurrent() error {
	if w.writer == nil {
		return w.rotateWriter()
	}
	if w.allocator.isSegmentIDBudgetExhausted() {
		return nil
	}
	sizeFull := w.segmentSize > 0 && w.writer.GetWrittenUncompressed() >= uint64(w.segmentSize)
	rowsFull := w.segmentMaxRows > 0 && w.currentRows >= w.segmentMaxRows
	if !sizeFull && !rowsFull {
		return nil
	}

	return w.rotateOrGrowCurrent()
}

func (w *MultiSegmentWriter) rotateOrGrowCurrent() error {
	if err := w.rotateWriter(); err != nil {
		if !errors.Is(err, errCompactionSegmentIDsExhausted) {
			return err
		}

		w.allocator.markSegmentIDBudgetExhausted()
		writtenUncompressed := w.writer.GetWrittenUncompressed()
		mlog.Warn(w.ctx, "pre-allocated compaction segment IDs exhausted, continue writing current segment",
			mlog.Int64("collectionID", w.collectionID),
			mlog.Int64("partitionID", w.partitionID),
			mlog.String("channel", w.channel),
			mlog.Int64("segmentID", w.currentSegmentID),
			mlog.Uint64("currentSize", writtenUncompressed),
			mlog.Int64("expectedSegmentSize", w.segmentSize),
			mlog.Err(err))
	}
	return nil
}

func (w *MultiSegmentWriter) GetWrittenUncompressed() uint64 {
	if w.writer == nil {
		return 0
	}
	return w.writer.GetWrittenUncompressed()
}

func (w *MultiSegmentWriter) GetBufferUncompressed() uint64 {
	if w.writer == nil {
		return 0
	}
	return w.writer.GetBufferUncompressed()
}

func (w *MultiSegmentWriter) GetCompactionSegments() []*datapb.CompactionSegment {
	return w.res
}

func (w *MultiSegmentWriter) Write(r storage.Record) error {
	return w.write(r, nil)
}

// A successful write can cover only a slice of the input batch. The callback
// borrows that slice and receives its starting row in the original batch.
type onSegmentWrite func(segmentID int64, record storage.Record, offset int)

func (w *MultiSegmentWriter) write(r storage.Record, onWritten onSegmentWrite) error {
	if r == nil {
		return merr.WrapErrServiceInternalMsg("missing compaction record")
	}
	if r.Len() == 0 {
		return nil
	}
	fields := typeutil.GetAllFieldSchemas(w.schema)
	columns := make([]segmentRecordColumn, len(fields))
	for i, field := range fields {
		col, ok := storage.TryRecordColumn(r, field.GetFieldID())
		if !ok || col == nil || col.Len() != r.Len() || col.Data() == nil {
			return merr.WrapErrServiceInternalMsg("missing or invalid compaction record column for field %d", field.GetFieldID())
		}
		multiplier := 1
		if w.storageVersion == storage.StorageV1 {
			multiplier = storage.LegacyBinlogFieldSizeMultiplier(field)
		}
		columns[i] = segmentRecordColumn{array: col, sizeMultiplier: uint64(multiplier)}
	}
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			return err
		}
	}
	// Count buffered WriteValue rows before sizing the first record slice.
	if err := w.Flush(); err != nil {
		return err
	}
	for start := 0; start < r.Len(); {
		if w.ctx != nil {
			if err := w.ctx.Err(); err != nil {
				return err
			}
		}
		if err := w.rotateWriterOrGrowCurrent(); err != nil {
			return err
		}
		end := r.Len()
		if !w.allocator.isSegmentIDBudgetExhausted() {
			if w.segmentMaxRows > 0 {
				end = start + int(min(int64(end-start), max(0, w.segmentMaxRows-w.currentRows)))
			}
			if w.segmentSize > 0 {
				written, limit := w.GetWrittenUncompressed(), uint64(w.segmentSize)
				if written >= limit {
					end = start
				} else if end > start && recordRangeSize(columns, start, end) > limit-written {
					// Size prefixes from Arrow metadata, including shared offset
					// and validity bytes, without copying values to find a cut.
					end = start + sort.Search(end-start, func(i int) bool {
						return recordRangeSize(columns, start, start+i+1) > limit-written
					})
				}
			}
			if end == start {
				if w.currentRows > 0 {
					if err := w.rotateOrGrowCurrent(); err != nil {
						return err
					}
					continue
				}
				end++ // A fresh segment must accept even an oversized row.
			}
		}
		if start == 0 && end == r.Len() {
			if err := w.writeRecord(r, start, onWritten); err != nil {
				return err
			}
		} else if err := w.writeSlice(columns, fields, start, end, onWritten); err != nil {
			return err
		}
		w.currentRows += int64(end - start)
		start = end
	}
	return nil
}

type segmentRecordColumn struct {
	array          arrow.Array
	sizeMultiplier uint64
}

func recordRangeSize(columns []segmentRecordColumn, start, end int) uint64 {
	var size uint64
	for _, col := range columns {
		data := col.array.Data()
		if start == 0 && end == data.Len() {
			size += storage.ActualSizeInBytes(data) * col.sizeMultiplier
		} else {
			slice := array.NewSliceData(data, int64(start), int64(end))
			size += storage.ActualSizeInBytes(slice) * col.sizeMultiplier
			slice.Release()
		}
	}
	return size
}

// writeSlice writes rows [start, end) of the validated columns to the current segment.
func (w *MultiSegmentWriter) writeSlice(source []segmentRecordColumn, fields []*schemapb.FieldSchema, start, end int, onWritten onSegmentWrite) error {
	columns := make([]arrow.Array, len(fields))
	arrowFields := make([]arrow.Field, len(fields))
	fieldToColumn := make(map[int64]int, len(fields))
	for i, field := range fields {
		col := source[i].array
		columns[i] = array.NewSlice(col, int64(start), int64(end))
		arrowFields[i] = arrow.Field{Name: field.GetName(), Type: col.DataType(), Nullable: field.GetNullable()}
		fieldToColumn[field.GetFieldID()] = i
	}
	rec := array.NewRecord(arrow.NewSchema(arrowFields, nil), columns, int64(end-start))
	for _, col := range columns {
		col.Release()
	}
	slice := storage.NewSimpleArrowRecord(rec, fieldToColumn)
	defer slice.Release()
	return w.writeRecord(slice, start, onWritten)
}

func (w *MultiSegmentWriter) writeRecord(r storage.Record, offset int, onWritten onSegmentWrite) error {
	if err := w.writer.Write(r); err != nil {
		return err
	}
	if onWritten != nil {
		onWritten(w.currentSegmentID, r, offset)
	}
	if w.textIndexes != nil {
		w.textIndexes.capture(r)
	}
	return nil
}

func (w *MultiSegmentWriter) WriteValue(v *storage.Value) error {
	if err := w.rotateWriterOrGrowCurrent(); err != nil {
		return err
	}

	if err := w.writer.WriteValue(v); err != nil {
		return err
	}
	w.currentRows++
	return nil
}

// Flush calls storage.SerializeWriter.Flush(), it is used for serialize the value buffer to record and write to binlog.
// Note: the record is not written to binlog immediately, it will be written when the buffer is full or the writer is closed.
// Call this function before record iteration to avoid the underlying record be released.
func (w *MultiSegmentWriter) Flush() error {
	if w.writer == nil {
		return nil
	}
	return w.writer.Flush()
}

func (w *MultiSegmentWriter) FlushChunk() error {
	if w.writer == nil {
		return nil
	}
	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.writer.FlushChunk()
}

func (w *MultiSegmentWriter) Close() error {
	if err := w.sealWriter(); err != nil {
		return err
	}
	results, err := w.commits.Wait()
	if err != nil {
		return err
	}
	w.res = append(w.res, results...)
	return nil
}

// Abort discards the active writer and drains any outputs already sealed.
func (w *MultiSegmentWriter) Abort() error {
	if w == nil {
		return nil
	}
	_, err := w.commits.Wait()
	if w.writer == nil {
		return err
	}
	writer := w.writer
	w.writer = nil
	if aborter, ok := writer.BinlogRecordWriter.(interface{ Abort() }); ok {
		aborter.Abort()
		return err
	}
	// Legacy writers require Close for cleanup.
	closeErr := writer.Close()
	if err != nil {
		return err
	}
	return closeErr
}
