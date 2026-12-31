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
	"sync"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SyncTask struct {
	chunkManager storage.ChunkManager
	allocator    allocator.Interface

	collectionID  int64
	partitionID   int64
	segmentID     int64
	channelName   string
	startPosition *msgpb.MsgPosition
	checkpoint    *msgpb.MsgPosition
	dataSource    string
	// batchRows is the row number of this sync task,
	// not the total num of rows of segemnt
	batchRows int64
	level     datapb.SegmentLevel

	tsFrom typeutil.Timestamp
	tsTo   typeutil.Timestamp

	metacache  metacache.MetaCache
	metaWriter MetaWriter
	schema     *schemapb.CollectionSchema // schema for when buffer created, could be different from current on in metacache

	pack *SyncPack

	insertBinlogs map[int64]*datapb.FieldBinlog // map[int64]*datapb.Binlog
	statsBinlogs  map[int64]*datapb.FieldBinlog // map[int64]*datapb.Binlog
	bm25Binlogs   map[int64]*datapb.FieldBinlog
	deltaBinlog   *datapb.FieldBinlog

	manifestPath string

	// stats is the writer-built Statistics for SegmentInfo.Stats: insert /
	// delta counts and sizes, bloom-filter / BM25 stats_binlog_size,
	// timestamp_from/to/quantiles. DataCoord persists it directly on
	// SaveBinlogPathsRequest.Stats; for V2 (or any flush that returns nil
	// here) the handler falls back to computing from FieldBinlog arrays.
	stats *datapb.Statistics

	writeBufferSize          int64
	writeRetryOpts           []retry.Option
	collectLogicalWriteBytes bool

	failureCallback func(err error)

	tr *timerecord.TimeRecorder

	// statsMu serializes Run's writes to flushedSize, execTime and
	// pack.deltaData (cleared by ReleaseData) with MarshalJSON, which reads
	// them from another goroutine: the task stays registered in the sync
	// manager's task stats and can be serialized at any point of its
	// execution. Run itself is the only writer, so it may read them unlocked.
	statsMu     sync.Mutex
	flushedSize int64
	execTime    time.Duration

	// storage config used in pooled tasks, optional
	// use singleton config for non-pooled tasks
	storageConfig *indexpb.StorageConfig
}

func (t *SyncTask) getLogger() *mlog.Logger {
	return mlog.With(
		mlog.FieldCollectionID(t.collectionID),
		mlog.FieldPartitionID(t.partitionID),
		mlog.FieldSegmentID(t.segmentID),
		mlog.String("channel", t.channelName),
		mlog.String("level", t.level.String()),
	)
}

func (t *SyncTask) HandleError(err error) {
	if t.failureCallback != nil {
		t.failureCallback(err)
	}

	metrics.DataNodeFlushBufferCount.WithLabelValues(paramtable.GetStringNodeID(), metrics.FailLabel, t.level.String()).Inc()
	if !t.pack.isFlush {
		metrics.DataNodeAutoFlushBufferCount.WithLabelValues(paramtable.GetStringNodeID(), metrics.FailLabel, t.level.String()).Inc()
	}
}

func (t *SyncTask) Run(ctx context.Context) (err error) {
	t.tr = timerecord.NewTimeRecorder("syncTask")

	logger := t.getLogger()
	defer func() {
		if err != nil {
			t.HandleError(err)
		}
	}()

	segmentInfo, has := t.metacache.GetSegmentByID(t.segmentID)
	if !has {
		if t.pack.isDrop {
			logger.Info(ctx, "segment dropped, discard sync task")
			return nil
		}
		logger.Warn(ctx, "segment not found in metacache, may be already synced")
		return nil
	}

	columnGroups := t.getColumnGroups(segmentInfo)

	// statsWriter, when set (V2 / V3), exposes this sync's prepared cumulative
	// stats. SyncTask.Run installs it on the metaCache only after the DataCoord
	// ack below, so a failed/retried sync never double-counts.
	var statsWriter interface {
		PreparedStats() *metacache.SegmentStats
	}

	registrationOnly := t.pack.streamingL0 != nil && t.pack.streamingL0.written != nil
	var flushedSize int64
	switch segmentInfo.GetStorageVersion() {
	case storage.StorageV2:
		// Non-import syncs leave the buffer size at zero for immediate flush.
		writer := NewBulkPackWriterV2(t.metacache, t.schema, t.chunkManager, t.allocator, t.writeBufferSize,
			packed.DefaultMultiPartUploadSize, t.storageConfig, columnGroups, t.writeRetryOpts...)
		t.insertBinlogs, t.deltaBinlog, t.statsBinlogs, t.bm25Binlogs, t.manifestPath, flushedSize, t.stats, err = writer.Write(ctx, t.pack)
		statsWriter = writer
	case storage.StorageV3:
		var writer *BulkPackWriterV3
		write := func() error {
			// Write/Close may consume the native writer even on failure. Rebuild
			// the writer and its accounting for every attempt; only a complete
			// attempt may publish the batch in the manifest.
			writer = NewBulkPackWriterV3(t.metacache, t.schema, t.chunkManager, t.allocator, t.writeBufferSize,
				packed.DefaultMultiPartUploadSize, t.storageConfig, columnGroups, segmentInfo.ManifestPath(), t.writeRetryOpts...).
				WithCollectLogicalWriteBytes(t.collectLogicalWriteBytes)
			t.insertBinlogs, t.deltaBinlog, t.statsBinlogs, t.bm25Binlogs, t.manifestPath, flushedSize, t.stats, err = writer.Write(ctx, t.pack)
			return err
		}
		if len(t.writeRetryOpts) == 0 {
			err = write()
		} else {
			err = retry.Do(ctx, func() error {
				return classifyStorageV3Err(write())
			}, t.writeRetryOpts...)
		}
		statsWriter = writer
	default:
		writer, writerErr := NewBulkPackWriter(t.metacache, t.schema, t.chunkManager, t.allocator, t.writeRetryOpts...)
		if writerErr != nil {
			return writerErr
		}
		t.insertBinlogs, t.deltaBinlog, t.statsBinlogs, t.bm25Binlogs, flushedSize, err = writer.Write(ctx, t.pack)
	}
	t.statsMu.Lock()
	t.flushedSize = flushedSize
	t.statsMu.Unlock()

	if err != nil {
		logger.Warn(ctx, "failed to write sync data with storage v2 format", mlog.Err(err))
		return err
	}

	if !registrationOnly {
		t.observeStorageWrite()
	}

	if t.metaWriter != nil {
		err = t.writeMeta(ctx)
		if err != nil {
			logger.Warn(ctx, "failed to save serialized data into storage", mlog.Err(err))
			return err
		}
	}

	t.statsMu.Lock()
	t.pack.ReleaseData()
	t.statsMu.Unlock()

	actions := []metacache.SegmentAction{metacache.FinishSyncing(t.batchRows), metacache.UpdateManifestPath(t.manifestPath)}
	if columnGroups != nil {
		actions = append(actions, metacache.UpdateCurrentSplit(columnGroups))
	}
	if t.pack.isFlush {
		actions = append(actions, metacache.UpdateState(commonpb.SegmentState_Flushed))
	}
	// Install the prepared cumulative stats directly in the commit transaction:
	// no digest work, the exact object whose Publish() DataCoord just persisted.
	if statsWriter != nil {
		actions = append(actions, metacache.SetStatistics(statsWriter.PreparedStats()))
	}
	t.metacache.UpdateSegments(metacache.MergeSegmentAction(actions...), metacache.WithSegmentIDs(t.segmentID))

	if t.pack.isDrop {
		t.metacache.RemoveSegments(metacache.WithSegmentIDs(t.segmentID))
		logger.Info(ctx, "segment removed", mlog.FieldSegmentID(t.segmentID), mlog.String("channel", t.channelName))
	}

	t.statsMu.Lock()
	t.execTime = t.tr.ElapseSpan()
	t.statsMu.Unlock()
	logger.Info(ctx, "task done", mlog.Int64("flushedSize", t.flushedSize), mlog.Duration("timeTaken", t.execTime))

	if !t.pack.isFlush {
		metrics.DataNodeAutoFlushBufferCount.WithLabelValues(paramtable.GetStringNodeID(), metrics.SuccessLabel, t.level.String()).Inc()
	}
	metrics.DataNodeFlushBufferCount.WithLabelValues(paramtable.GetStringNodeID(), metrics.SuccessLabel, t.level.String()).Inc()

	return nil
}

func (t *SyncTask) observeStorageWrite() {
	var deletes, updates int64
	for _, binlog := range t.deltaBinlog.GetBinlogs() {
		deletes += storage.DeleteKeyCount(binlog)
		updates += binlog.GetUpdateKeys()
	}
	nodeID, collection := paramtable.GetStringNodeID(), fmt.Sprint(t.collectionID)
	metrics.DataNodeWriteDataCount.WithLabelValues(nodeID, t.dataSource, metrics.InsertLabel, collection).Add(float64(t.batchRows))
	metrics.DataNodeWriteDataCount.WithLabelValues(nodeID, t.dataSource, metrics.DeleteLabel, collection).Add(float64(deletes))
	if updates > 0 {
		metrics.DataNodeWriteDataCount.WithLabelValues(nodeID, t.dataSource, metrics.UpdateLabel, collection).Add(float64(updates))
	}
	metrics.DataNodeFlushedSize.WithLabelValues(paramtable.GetStringNodeID(), t.dataSource, t.level.String()).Add(float64(t.flushedSize))

	metrics.DataNodeFlushedRows.WithLabelValues(paramtable.GetStringNodeID(), t.dataSource).Add(float64(t.batchRows))

	metrics.DataNodeSave2StorageLatency.WithLabelValues(paramtable.GetStringNodeID(), t.level.String()).Observe(float64(t.tr.RecordSpan().Milliseconds()))
}

func (t *SyncTask) getColumnGroups(segmentInfo *metacache.SegmentInfo) []storagecommon.ColumnGroup {
	return resolveColumnGroups(segmentInfo, t.schema, t.segmentID, t.calcColumnStats)
}

func resolveColumnGroups(segmentInfo *metacache.SegmentInfo, schema *schemapb.CollectionSchema, segmentID int64, calcColumnStats func() map[int64]storagecommon.ColumnStats) []storagecommon.ColumnGroup {
	// column group only needed for storage v2/v3 segments
	if segmentInfo.GetStorageVersion() != storage.StorageV2 && segmentInfo.GetStorageVersion() != storage.StorageV3 {
		return nil
	}

	// empty pack
	if schema == nil {
		return nil
	}

	allFields := typeutil.GetAllFieldSchemas(schema)

	// use previous split if already exists
	if currentSplit := segmentInfo.GetCurrentSplit(); currentSplit != nil {
		for _, cg := range currentSplit {
			// legacy split found, use legacy policy
			if len(cg.Fields) == 0 {
				result := storagecommon.SplitColumns(allFields, map[int64]storagecommon.ColumnStats{}, storagecommon.NewLocalFormatPolicy(), storagecommon.NewSelectedDataTypePolicy(), storagecommon.NewRemanentShortPolicy(-1))
				result = storagecommon.FillColumnGroupFormats(result, paramtable.Get().DataNodeCfg.StorageFormat.GetValue())
				mlog.Info(context.TODO(), "use legacy split policy", mlog.FieldSegmentID(segmentID), mlog.Stringers("columnGroups", result))
				return result
			}
		}
		field2idx := make(map[int64]int)
		for idx, field := range allFields {
			field2idx[field.GetFieldID()] = idx
		}
		for idx, cg := range currentSplit {
			cg.Columns = lo.Map(cg.Fields, func(fieldID int64, _ int) int {
				return field2idx[fieldID]
			})
			currentSplit[idx] = cg
		}
		if segmentInfo.GetStorageVersion() == storage.StorageV3 && segmentInfo.ManifestPath() != "" {
			return currentSplit
		}
		return storagecommon.FillColumnGroupFormats(currentSplit, paramtable.Get().DataNodeCfg.StorageFormat.GetValue())
	}

	policies := storagecommon.DefaultPolicies()
	stats := map[int64]storagecommon.ColumnStats{}
	if calcColumnStats != nil {
		stats = calcColumnStats()
	}
	result := storagecommon.SplitColumns(allFields, stats, policies...)
	result = storagecommon.FillColumnGroupFormats(result, paramtable.Get().DataNodeCfg.StorageFormat.GetValue())
	mlog.Info(context.TODO(), "sync new split columns", mlog.FieldSegmentID(segmentID), mlog.Stringers("columnGroups", result))
	return result
}

func (t *SyncTask) calcColumnStats() map[int64]storagecommon.ColumnStats {
	result := make(map[int64]storagecommon.ColumnStats)
	if !t.pack.hasInserts() {
		return result
	}

	if len(t.pack.insertRecords) > 0 {
		for _, field := range typeutil.GetAllFieldSchemas(t.schema) {
			id := field.GetFieldID()
			var size int64
			for _, rec := range t.pack.insertRecords {
				size += int64(storage.ActualSizeInBytes(rec.Column(id).Data()))
			}
			result[id] = storagecommon.ColumnStats{AvgSize: size / t.pack.batchRows}
		}
		return result
	}

	memorySizes := make(map[int64]int64)
	rowNums := make(map[int64]int64)
	for _, data := range t.pack.insertData {
		for fieldID, fieldData := range data.Data {
			memorySizes[fieldID] += int64(fieldData.GetMemorySize())
			rowNums[fieldID] += int64(fieldData.RowNum())
		}
	}
	for fieldID, rowNum := range rowNums {
		if rowNum > 0 {
			result[fieldID] = storagecommon.ColumnStats{
				AvgSize: memorySizes[fieldID] / rowNum,
			}
		}
	}
	return result
}

// writeMeta updates segments via meta writer in option.
func (t *SyncTask) writeMeta(ctx context.Context) error {
	return t.metaWriter.UpdateSync(ctx, t)
}

func (t *SyncTask) SegmentID() int64 {
	return t.segmentID
}

func (t *SyncTask) Checkpoint() *msgpb.MsgPosition {
	return t.checkpoint
}

func (t *SyncTask) StartPosition() *msgpb.MsgPosition {
	return t.startPosition
}

func (t *SyncTask) ChannelName() string {
	return t.channelName
}

func (t *SyncTask) IsFlush() bool {
	return t.pack.isFlush
}

func (t *SyncTask) IsDrop() bool {
	return t.pack.isDrop
}

func (t *SyncTask) Binlogs() (map[int64]*datapb.FieldBinlog, map[int64]*datapb.FieldBinlog, *datapb.FieldBinlog, map[int64]*datapb.FieldBinlog) {
	return t.insertBinlogs, t.statsBinlogs, t.deltaBinlog, t.bm25Binlogs
}

func (t *SyncTask) MarshalJSON() ([]byte, error) {
	t.statsMu.Lock()
	deltaRowCount := int64(0)
	if t.pack != nil && t.pack.deltaData != nil {
		deltaRowCount = t.pack.deltaData.RowCount
	} else if t.pack != nil {
		deltaRowCount = t.pack.deltaBatch.Rows
	}
	flushedSize, execTime := t.flushedSize, t.execTime
	t.statsMu.Unlock()
	return json.Marshal(&metricsinfo.SyncTask{
		SegmentID:     t.segmentID,
		BatchRows:     t.batchRows,
		SegmentLevel:  t.level.String(),
		TSFrom:        tsoutil.PhysicalTimeFormat(t.tsFrom),
		TSTo:          tsoutil.PhysicalTimeFormat(t.tsTo),
		DeltaRowCount: deltaRowCount,
		FlushSize:     flushedSize,
		RunningTime:   execTime.String(),
		NodeID:        paramtable.GetNodeID(),
	})
}
