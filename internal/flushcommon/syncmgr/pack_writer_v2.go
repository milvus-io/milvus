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

package syncmgr

import (
	"context"
	"fmt"
	"math"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory/mallocator"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type BulkPackWriterV2 struct {
	*BulkPackWriter

	bufferSize          int64
	multiPartUploadSize int64

	storageConfig *indexpb.StorageConfig
	columnGroups  []storagecommon.ColumnGroup
	preparedStats *metacache.SegmentStats
}

// PreparedStats returns this sync's cumulative SegmentStats clone for SyncTask
// to install on the metaCache after the DataCoord ack. Shared by V2 and the
// embedding V3 writer.
func (bw *BulkPackWriterV2) PreparedStats() *metacache.SegmentStats {
	return bw.preparedStats
}

// finalizeStats builds this sync's cumulative Statistics by cloning the live
// collector and folding this sync's writes into the clone — the metaCache stays
// untouched, mutated only by SyncTask.Run (via the installed preparedStats)
// after the DataCoord ack. The clone is stashed as preparedStats and its
// Publish() returned to DataCoord, so the two are one object. Shared by V2 and
// the embedding V3 writer, which also provides measured field sizes. digested is false for
// an empty sync, where the publish returns the segment's prior cumulative value.
func (bw *BulkPackWriterV2) finalizeStats(
	pack *SyncPack,
	digested bool,
	inserts map[int64]*datapb.FieldBinlog,
	deltas *datapb.FieldBinlog,
	statsBlobSize int64,
	logicalWriteBytes *int64,
) (*datapb.Statistics, error) {
	seg, ok := bw.metaCache.GetSegmentByID(pack.segmentID)
	if !ok {
		return nil, merr.WrapErrSegmentNotFound(pack.segmentID)
	}
	clone := seg.Statistics().Clone()
	if digested {
		clone.DigestWithLogicalWriteBytes(inserts, deltas, statsBlobSize, pack.batchRows, pack.tsFrom, pack.tsTo, logicalWriteBytes)
	}
	bw.preparedStats = clone
	return clone.Publish(), nil
}

func NewBulkPackWriterV2(metaCache metacache.MetaCache, schema *schemapb.CollectionSchema, chunkManager storage.ChunkManager,
	allocator allocator.Interface, bufferSize, multiPartUploadSize int64,
	storageConfig *indexpb.StorageConfig, columnGroups []storagecommon.ColumnGroup, writeRetryOpts ...retry.Option,
) *BulkPackWriterV2 {
	return &BulkPackWriterV2{
		BulkPackWriter: &BulkPackWriter{
			metaCache:      metaCache,
			schema:         schema,
			chunkManager:   chunkManager,
			allocator:      allocator,
			writeRetryOpts: writeRetryOpts,
		},
		bufferSize:          bufferSize,
		multiPartUploadSize: multiPartUploadSize,
		storageConfig:       storageConfig,
		columnGroups:        columnGroups,
	}
}

func (bw *BulkPackWriterV2) Write(ctx context.Context, pack *SyncPack) (
	inserts map[int64]*datapb.FieldBinlog,
	deltas *datapb.FieldBinlog,
	stats map[int64]*datapb.FieldBinlog,
	bm25Stats map[int64]*datapb.FieldBinlog,
	manifest string,
	size int64,
	segmentStats *datapb.Statistics,
	err error,
) {
	if err = pack.validateMutationDelta(storage.StorageV2); err != nil {
		return
	}
	if inserts, manifest, err = bw.writeInserts(ctx, pack); err != nil {
		mlog.Error(ctx, "failed to write insert data", mlog.Err(err))
		return
	}
	if stats, err = bw.writeStats(ctx, pack); err != nil {
		mlog.Error(ctx, "failed to process stats blob", mlog.Err(err))
		return
	}
	if pack.mutationDelta != nil {
		deltas, err = bw.writeMutationDelta(ctx, pack)
	} else {
		deltas, err = bw.writeDelta(ctx, pack)
	}
	if err != nil {
		mlog.Error(ctx, "failed to process delta blob", mlog.Err(err))
		return
	}
	if bm25Stats, err = bw.writeBM25Stasts(ctx, pack); err != nil {
		mlog.Error(ctx, "failed to process bm25 stats blob", mlog.Err(err))
		return
	}

	size = bw.sizeWritten

	// V2 returns the stats / bm25Stats arrays, so statsBlobSize is summed from
	// them here, then finalizeStats produces the cumulative Statistics.
	digested := len(inserts) > 0 || len(stats) > 0 || len(bm25Stats) > 0 || len(deltas.GetBinlogs()) > 0
	var statsBlobSize int64
	if digested {
		for _, fb := range stats {
			for _, l := range fb.GetBinlogs() {
				statsBlobSize += l.GetMemorySize()
			}
		}
		for _, fb := range bm25Stats {
			for _, l := range fb.GetBinlogs() {
				statsBlobSize += l.GetMemorySize()
			}
		}
	}

	segmentStats, err = bw.finalizeStats(pack, digested, inserts, deltas, statsBlobSize, nil)
	return
}

// getRootPath returns the rootPath current task shall use.
// when storageConfig is set, use the rootPath in it.
// otherwise, use chunkManager.RootPath() instead.
func (bw *BulkPackWriterV2) getRootPath() string {
	if bw.storageConfig != nil {
		return bw.storageConfig.RootPath
	}
	return bw.chunkManager.RootPath()
}

func (bw *BulkPackWriterV2) getBucketName() string {
	if bw.storageConfig != nil {
		return bw.storageConfig.BucketName
	}
	return paramtable.Get().MinioCfg.BucketName.GetValue()
}

func (bw *BulkPackWriterV2) getPluginContext(pack *SyncPack) (*indexcgopb.StoragePluginContext, error) {
	if pack.pluginContext != nil {
		return pack.pluginContext, nil
	}
	return hookutil.GetCollectionPluginContext(bw.schema.GetProperties(), pack.collectionID)
}

// One log may contain several routed batches. Feed them to the same writer
// without concatenating columns, and report statistics for the entire log.
type insertRecords []storage.Record

func (records insertRecords) release() {
	for _, record := range records {
		record.Release()
	}
}

func (records insertRecords) tsRange() (uint64, uint64) {
	from, to := uint64(math.MaxUint64), uint64(0)
	for _, rec := range records {
		for _, ts := range rec.Column(common.TimeStampField).(*array.Int64).Int64Values() {
			from = min(from, uint64(ts))
			to = max(to, uint64(ts))
		}
	}
	return from, to
}

func (records insertRecords) nullCounts(group storagecommon.ColumnGroup) map[int64]int64 {
	counts := make(map[int64]int64, len(group.Fields))
	for _, rec := range records {
		for _, id := range group.Fields {
			if col := rec.Column(id); col != nil {
				counts[id] += int64(col.NullN())
			}
		}
	}
	return counts
}

func (records insertRecords) validElements(schema *schemapb.CollectionSchema) map[int64]int64 {
	var counts map[int64]int64
	var unknown map[int64]struct{}
	for _, rec := range records {
		counts, unknown = storage.CollectVectorArrayValidElements(schema, rec, counts, unknown)
	}
	return counts
}

func (bw *BulkPackWriterV2) writeInserts(ctx context.Context, pack *SyncPack) (map[int64]*datapb.FieldBinlog, string, error) {
	if !pack.hasInserts() {
		return make(map[int64]*datapb.FieldBinlog), "", nil
	}

	records, err := bw.serializeBinlog(ctx, pack)
	if err != nil {
		return nil, "", err
	}
	defer records.release()

	tsFrom, tsTo := records.tsRange()
	if pack.pluginContext == nil {
		if ez := hookutil.GetEzByCollProperties(bw.schema.GetProperties(), pack.collectionID); ez != nil && !hookutil.IsClusterEncryptionEnabled() {
			return nil, "", merr.WrapErrServiceUnavailable(fmt.Sprintf("cipher plugin is not enabled for ezID=%d, collectionID=%d", ez.EzID, ez.CollectionID))
		}
	}

	var (
		pluginContextPtr      *indexcgopb.StoragePluginContext
		pluginContextResolved bool
		paths                 []string
		logs                  map[int64]*datapb.FieldBinlog
		manifestPath          string
	)

	if err := retry.Do(ctx, func() error {
		var err error
		if !pluginContextResolved {
			pluginContextPtr, err = bw.getPluginContext(pack)
			if err != nil {
				mlog.Warn(ctx, "failed to get plugin context for insert write",
					mlog.FieldCollectionID(pack.collectionID),
					mlog.FieldSegmentID(pack.segmentID),
					mlog.Err(err))
				if !merr.IsRetryableErr(err) && !merr.IsCanceledOrTimeout(err) {
					return retry.Unrecoverable(err)
				}
				return err
			}
			pluginContextResolved = true
		}
		// Allocate logIDs once after resolving encryption context. Retried
		// storage writes reuse the same paths instead of consuming fresh IDs.
		if paths == nil {
			paths, err = bw.allocInsertLogPaths(pack)
			if err != nil {
				return retry.Unrecoverable(err)
			}
		}
		logs, manifestPath, err = bw.writeInsertsIntoStorage(ctx, pluginContextPtr, pack, records, tsFrom, tsTo, paths)
		if err != nil {
			mlog.Warn(ctx, "failed to write inserts into storage",
				mlog.FieldCollectionID(pack.collectionID),
				mlog.FieldSegmentID(pack.segmentID),
				mlog.Err(err))
			if pack.pluginContext != nil && (errors.Is(err, merr.ErrSegcoreUnsupported) || errors.Is(err, merr.ErrServiceUnimplemented)) {
				return retry.Unrecoverable(err)
			}
			return err
		}
		return nil
	}, bw.writeRetryOpts...); err != nil {
		return nil, "", err
	}
	return logs, manifestPath, nil
}

// allocInsertLogPaths reserves exactly one logID per column group for the whole write.
// Callers reserve paths once after resolving the encryption context and reuse them
// across storage write retries instead of consuming a fresh logID on every attempt.
func (bw *BulkPackWriterV2) allocInsertLogPaths(pack *SyncPack) ([]string, error) {
	paths := make([]string, 0, len(bw.columnGroups))
	for _, columnGroup := range bw.columnGroups {
		id, err := bw.allocator.AllocOne()
		if err != nil {
			return nil, err
		}
		path := metautil.BuildInsertLogPath(bw.getRootPath(), pack.collectionID, pack.partitionID, pack.segmentID, columnGroup.GroupID, id)
		paths = append(paths, path)
	}
	return paths, nil
}

func (bw *BulkPackWriterV2) writeInsertsIntoStorage(_ context.Context,
	pluginContextPtr *indexcgopb.StoragePluginContext,
	pack *SyncPack,
	records insertRecords,
	tsFrom typeutil.Timestamp,
	tsTo typeutil.Timestamp,
	paths []string,
) (map[int64]*datapb.FieldBinlog, string, error) {
	logs := make(map[int64]*datapb.FieldBinlog)
	columnGroups := bw.columnGroups
	bucketName := bw.getBucketName()

	w, err := storage.NewPackedRecordWriter(bucketName, paths, bw.schema, bw.bufferSize, bw.multiPartUploadSize, columnGroups, bw.storageConfig, pluginContextPtr)
	if err != nil {
		return nil, "", err
	}
	for _, rec := range records {
		if err = w.Write(rec); err != nil {
			if closeErr := w.Close(); closeErr != nil {
				mlog.Error(context.TODO(), "failed to close writer after write failed", mlog.Err(closeErr))
			}
			return nil, "", err
		}
	}
	if err = w.Close(); err != nil {
		return nil, "", err
	}
	validElementCounts := records.validElements(bw.schema)
	for _, columnGroup := range columnGroups {
		columnGroupID := columnGroup.GroupID
		logs[columnGroupID] = &datapb.FieldBinlog{
			FieldID:     columnGroupID,
			ChildFields: columnGroup.Fields,
			Binlogs: []*datapb.Binlog{
				{
					LogSize:         int64(w.GetColumnGroupWrittenCompressed(columnGroup.GroupID)),
					MemorySize:      int64(w.GetColumnGroupWrittenUncompressed(columnGroup.GroupID)),
					LogPath:         w.GetWrittenPaths(columnGroupID),
					EntriesNum:      w.GetWrittenRowNum(),
					TimestampFrom:   tsFrom,
					TimestampTo:     tsTo,
					FieldNullCounts: records.nullCounts(columnGroup),
					FieldValidElementCounts: storage.ColumnGroupValidElementCounts(
						columnGroup, validElementCounts),
				},
			},
		}
	}

	return logs, "", nil
}

func (bw *BulkPackWriterV2) serializeBinlog(_ context.Context, pack *SyncPack) (insertRecords, error) {
	if len(pack.insertRecords) > 0 {
		for _, rec := range pack.insertRecords {
			rec.Retain()
		}
		return pack.insertRecords, nil
	}
	if len(pack.insertData) == 0 {
		return nil, nil
	}
	arrowSchema, err := storage.ConvertToArrowSchema(bw.schema, true)
	if err != nil {
		return nil, err
	}
	builder := array.NewRecordBuilder(mallocator.NewMallocator(), arrowSchema)
	defer builder.Release()

	for _, chunk := range pack.insertData {
		if err := storage.BuildRecord(builder, chunk, bw.schema); err != nil {
			return nil, err
		}
	}

	rec := builder.NewRecord()
	allFields := typeutil.GetAllFieldSchemas(bw.schema)
	field2Col := make(map[storage.FieldID]int, len(allFields))
	for c, field := range allFields {
		field2Col[field.FieldID] = c
	}
	return insertRecords{storage.NewSimpleArrowRecord(rec, field2Col)}, nil
}

func (bw *BulkPackWriterV2) writeMutationDelta(ctx context.Context, pack *SyncPack) (*datapb.FieldBinlog, error) {
	var (
		key    string
		plugin *indexcgopb.StoragePluginContext
		log    *datapb.Binlog
	)
	if err := retry.Do(ctx, func() error {
		var err error
		if key == "" {
			plugin, err = bw.getPluginContext(pack)
			if err != nil {
				if !merr.IsRetryableErr(err) && !merr.IsCanceledOrTimeout(err) {
					return retry.Unrecoverable(err)
				}
				return err
			}
			// As with inserts, retry storage writes at the same path.
			id, err := bw.allocator.AllocOne()
			if err != nil {
				return retry.Unrecoverable(err)
			}
			key = metautil.BuildDeltaLogPath(bw.getRootPath(), pack.collectionID, pack.partitionID, pack.segmentID, id)
		}
		log, err = storage.WriteMutationDeltaBinlog(ctx, key, *pack.mutationDelta, bw.storageConfig, plugin)
		if errors.Is(err, merr.ErrDataIntegrity) || merr.IsNonRetryableErr(err) {
			return retry.Unrecoverable(err)
		}
		return err
	}, bw.writeRetryOpts...); err != nil {
		return nil, err
	}
	bw.sizeWritten += log.LogSize
	log.TimestampFrom, log.TimestampTo = pack.tsFrom, pack.tsTo
	return &datapb.FieldBinlog{FieldID: 0, Binlogs: []*datapb.Binlog{log}}, nil
}
