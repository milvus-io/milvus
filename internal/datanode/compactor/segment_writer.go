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
	reusedLOBs       reusedLOBs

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

	storageVersion         int64
	clusterGroupID         int64
	clusterSnapshotVersion int64
	params                 compaction.Params
	rwOption               []storage.RwOption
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

// bloomFilterRows is the row count the primary key bloom filter of a new
// output segment is sized for. maxRows is the row count of the whole plan; a
// writer that cuts on rows puts at most segmentMaxRows rows into one segment,
// so sizing every output for the whole plan would multiply the bloom filter
// bytes by the number of outputs. Only when the preallocated segment IDs run
// out does the last segment grow past segmentMaxRows; its filter then has a
// higher false positive rate, which costs lookups but not correctness.
//
// The count is used only when the writer options carry no primary key stats
// config, that is with dataNode.compaction.enableDeferredBloomFilter off. With
// it on, the filter is sized from the rows written to the segment.
func (w *MultiSegmentWriter) bloomFilterRows() int64 {
	if w.segmentMaxRows > 0 && w.segmentMaxRows < w.maxRows {
		return w.segmentMaxRows
	}
	return w.maxRows
}

func (w *MultiSegmentWriter) SetClusterSnapshotVersion(version int64) {
	w.clusterSnapshotVersion = version
}

func (w *MultiSegmentWriter) SetClusterOwnership(groupID, snapshotVersion int64) {
	w.clusterGroupID = groupID
	w.clusterSnapshotVersion = snapshotVersion
}

func finalizeCompactionWriter(
	ctx context.Context,
	writer *storage.BinlogValueWriter,
	segmentID typeutil.UniqueID,
	channel string,
	segmentSize int64,
	storageVersion int64,
	clusterGroupID int64,
	clusterSnapshotVersion int64,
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
	clusterStats := storage.GetWriterVectorClusterLogs(writer)
	groupID := clusterStats.GetGroupID()
	var clusterSnapVer int64
	if clusterStats != nil {
		clusterSnapVer = clusterSnapshotVersion
	} else if clusterGroupID > 0 {
		groupID = clusterGroupID
		clusterSnapVer = clusterSnapshotVersion
	}
	result := &datapb.CompactionSegment{
		SegmentID:              segmentID,
		ClusterGroupId:         groupID,
		VectorClusterLogs:      clusterStats.GetStatsLogs(),
		ClusterSnapshotVersion: clusterSnapVer,
		InsertLogs:             sortedInsertLogs,
		Field2StatslogPaths:    statslogsForStats,
		NumOfRows:              rowNum,
		Channel:                channel,
		Bm25Logs:               bm25LogsForStats,
		StorageVersion:         storageVersion,
		Manifest:               manifest,
		ExpirQuantiles:         expirQuantiles,
		// Stats is the aggregate footprint of this output segment.
		// The receiver copies it verbatim onto SegmentInfo.Stats and
		// does not recompute. statsBlobSize is sourced from the
		// writer's tracked counter (works for V2 array-emitting
		// writers and V3 manifest-embedded-stats writers alike).
		Stats: buildCompactionOutputStats(sortedInsertLogs, nil, writer.BinlogRecordWriter),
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
	// Detach this output's references before the next segment starts counting.
	files, err := w.reusedLOBs.takeFiles()
	if err != nil {
		_ = w.Abort()
		return err
	}
	storageConfig := w.params.StorageConfig
	writer, id := w.writer, w.currentSegmentID
	ctx, channel, size, version := w.ctx, w.channel, w.segmentSize, w.storageVersion
	clusterGID, clusterSnapVer := w.clusterGroupID, w.clusterSnapshotVersion
	finish := func() (*datapb.CompactionSegment, error) {
		result, err := finalizeCompactionWriter(ctx, writer, id, channel, size, version, clusterGID, clusterSnapVer)
		if err != nil {
			storage.AbortBinlogWriter(writer.BinlogRecordWriter)
			return nil, err
		}
		if len(files) > 0 {
			// GenerateJSONParams selects V3 for TEXT. Reuse requires its manifest.
			if result.GetManifest() == "" {
				return nil, merr.WrapErrServiceInternalMsg("missing manifest for segment %d with reused TEXT LOBs", id)
			}
			result.Manifest, err = compaction.WriteLobFilesToManifest(result.GetManifest(), files, storageConfig)
			if err != nil {
				return nil, err
			}
		}
		return result, nil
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
		w.schema, w.allocator.logIDAlloc, w.binLogMaxSize, w.bloomFilterRows(), options...,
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
	sizeFull := w.writer.GetWrittenUncompressed() >= uint64(w.segmentSize)
	rowsFull := w.segmentMaxRows > 0 && w.currentRows >= w.segmentMaxRows
	if !sizeFull && !rowsFull {
		return nil
	}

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
	// A record is a whole batch: MergeSort accumulates up to BinLogMaxSize
	// bytes, which for narrow rows is hundreds of thousands of rows. The batch
	// that crosses the row cap or the segment size is split, so that a segment
	// ends at its limit and not one batch later.
	for start := 0; ; {
		if w.textIndexes != nil {
			if err := w.ctx.Err(); err != nil {
				return err
			}
		}
		if err := w.rotateWriterOrGrowCurrent(); err != nil {
			return err
		}
		end := r.Len()
		// room is not positive only when the segment ID budget is exhausted
		// and the current segment has to take everything that is left.
		if room := w.segmentMaxRows - w.currentRows; w.segmentMaxRows > 0 && room > 0 && int64(end-start) > room {
			end = start + int(room)
		}
		end = w.cutAtSegmentSize(r, start, end)
		if start == 0 && end == r.Len() {
			if err := w.writeRecord(r, start, onWritten); err != nil {
				return err
			}
		} else if err := w.writeSlice(r, start, end, onWritten); err != nil {
			return err
		}
		w.currentRows += int64(end - start)
		if end >= r.Len() {
			return nil
		}
		start = end
	}
}

// cutAtSegmentSize returns the end of the longest prefix of rows [start, end)
// of r that the current segment takes: up to and including the row that
// reaches segmentSize, or all of them when they stay below it. The row that
// reaches the size stays in the segment, as it does on the WriteValue path,
// where the size is checked before each row. So a segment exceeds the size by
// less than its last row, whatever the distribution of the row sizes.
func (w *MultiSegmentWriter) cutAtSegmentSize(r storage.Record, start, end int) int {
	if w.segmentSize <= 0 || end-start <= 1 || w.allocator.isSegmentIDBudgetExhausted() {
		return end
	}
	size, done := uint64(w.segmentSize), w.writer.GetWrittenUncompressed()
	if done >= size {
		return end
	}
	remaining := size - done
	if storage.RecordRangeSize(w.schema, r, start, end) < remaining {
		return end
	}
	// The size of a range does not decrease when the range grows. Find the
	// smallest number of rows that reaches the remaining size.
	rows := 1 + sort.Search(end-start-1, func(i int) bool {
		return storage.RecordRangeSize(w.schema, r, start, start+i+1) >= remaining
	})
	return start + rows
}

// writeSlice writes rows [start, end) of r to the current segment.
func (w *MultiSegmentWriter) writeSlice(r storage.Record, start, end int, onWritten onSegmentWrite) error {
	rb := storage.NewRecordBuilder(w.schema)
	defer rb.Release()
	if err := rb.Append(r, start, end); err != nil {
		return err
	}
	slice := rb.Build()
	defer slice.Release()
	return w.writeRecord(slice, start, onWritten)
}

func (w *MultiSegmentWriter) writeRecord(r storage.Record, offset int, onWritten onSegmentWrite) error {
	if err := w.writer.Write(r); err != nil {
		return err
	}
	// Count only accepted rows. Either error aborts the compaction.
	if err := w.reusedLOBs.count(r); err != nil {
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
