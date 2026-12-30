package segment

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type growingBulkPackWriter struct {
	chunkManager   storage.ChunkManager
	allocator      allocator.Interface
	storageConfig  *indexpb.StorageConfig
	writeRetryOpts []retry.Option
	writeFn        growingBulkWriteFunc
}

type growingBulkWriteFunc func(context.Context, *growingBulkWriteRequest) (*growingBulkWriteResult, error)

type growingBulkWriteRequest struct {
	syncPack       *syncmgr.SyncPack
	metaCache      metacache.MetaCache
	schema         *schemapb.CollectionSchema
	insertData     []*storage.InsertData
	chunkManager   storage.ChunkManager
	allocator      allocator.Interface
	storageConfig  *indexpb.StorageConfig
	writeRetryOpts []retry.Option
	storageVersion int64
	currentSplit   []storagecommon.ColumnGroup
	manifestPath   string
}

type growingBulkWriteResult struct {
	insertBinlogs map[int64]*datapb.FieldBinlog
	statsBinlogs  map[int64]*datapb.FieldBinlog
	bm25Binlogs   map[int64]*datapb.FieldBinlog
	manifestPath  string
	statistics    *datapb.Statistics
}

func NewBulkPackWriter(
	chunkManager storage.ChunkManager,
	allocator allocator.Interface,
	storageConfig *indexpb.StorageConfig,
	writeRetryOpts ...retry.Option,
) PackWriter {
	return &growingBulkPackWriter{
		chunkManager:   chunkManager,
		allocator:      allocator,
		storageConfig:  storageConfig,
		writeRetryOpts: writeRetryOpts,
		writeFn:        writeGrowingBulkPack,
	}
}

func (w *growingBulkPackWriter) FlushInsertBuffer(ctx context.Context, pack *flushPack) (*flushResult, error) {
	writeFn := w.writeFn
	if writeFn == nil {
		writeFn = writeGrowingBulkPack
	}

	schema := pack.Schema
	if schema == nil {
		return nil, retry.Unrecoverable(merr.WrapErrServiceInternalMsg("growing flush pack schema is nil"))
	}
	insertData, bm25Stats, err := buildGrowingInsertData(ctx, schema, pack)
	if err != nil {
		return nil, err
	}

	currentSplit, err := currentSplitForGrowingPack(ctx, schema, insertData, pack.Meta, w.storageConfig)
	if err != nil {
		err = merr.Wrapf(err, "restore column groups for growing segment %d", pack.SegmentID)
		if errors.Is(err, merr.ErrDataIntegrity) || errors.Is(err, packed.ErrLoonPermanent) {
			return nil, retry.Unrecoverable(err)
		}
		return nil, err
	}
	metaCache := newGrowingSegmentMetaCache(pack.Meta, schema)
	if pack.Meta.GetStorageVersion() == storage.StorageV3 {
		// The selected layout can come from a complete snapshot or a manifest.
		// Seed its collector with the same IDs so a historical alias is not
		// carried into the next publication. Leave the pack's proto untouched.
		normalized, err := storagecommon.NormalizeColumnGroupStatistics(currentSplit, pack.Meta.GetPersistedStorage().GetV3().GetStatistics())
		if err != nil {
			return nil, retry.Unrecoverable(merr.Wrap(err, "normalize growing segment column-group statistics"))
		}
		metaCache.UpdateSegments(metacache.MergeSegmentAction(
			metacache.UpdateCurrentSplit(currentSplit),
			metacache.SetStatistics(metacache.NewSegmentStatsFromStats(normalized, int64(pack.PreviousRows))),
		), metacache.WithSegmentIDs(pack.SegmentID))
	}
	syncPack := new(syncmgr.SyncPack).
		WithCollectionID(pack.CollectionID).
		WithPartitionID(pack.PartitionID).
		WithSegmentID(pack.SegmentID).
		WithChannelName(pack.VChannel).
		WithInsertData(insertData).
		WithTimeRange(pack.FromTimeTick, pack.ToTimeTick).
		WithBatchRows(int64(pack.Rows)).
		WithLevel(datapb.SegmentLevel_L1)
	if len(bm25Stats) > 0 {
		syncPack = syncPack.WithBM25Stats(bm25Stats)
	}
	request := &growingBulkWriteRequest{
		syncPack:       syncPack,
		metaCache:      metaCache,
		schema:         schema,
		insertData:     insertData,
		chunkManager:   w.chunkManager,
		allocator:      w.allocator,
		storageConfig:  w.storageConfig,
		writeRetryOpts: w.writeRetryOpts,
		storageVersion: pack.Meta.GetStorageVersion(),
		currentSplit:   currentSplit,
		manifestPath:   manifestPathForGrowingPack(pack.Meta),
	}
	writeResult, err := writeFn(ctx, request)
	if err != nil {
		// Classification is the task layer's job: execute marks retryable
		// errors with ErrDelay and fails the segment on unrecoverable ones.
		return nil, err
	}

	persisted := &streamingpb.L1SegmentPersistedStorage{}
	if writeResult.manifestPath != "" {
		persisted.Storage = &streamingpb.L1SegmentPersistedStorage_V3{V3: &streamingpb.L1SegmentPersistedStorageV3{
			ManifestPath: writeResult.manifestPath,
			Statistics:   writeResult.statistics,
			ColumnGroups: columnGroupSplitsFromColumnGroups(currentSplit),
		}}
	} else {
		v2 := &streamingpb.L1SegmentPersistedStorageV2{
			Binlogs:       storage.SortFieldBinlogs(writeResult.insertBinlogs),
			Statslogs:     storage.SortFieldBinlogs(writeResult.statsBinlogs),
			Bm25Statslogs: storage.SortFieldBinlogs(writeResult.bm25Binlogs),
		}
		if err := binlog.CompressBinLogs(v2.Binlogs, v2.Statslogs, v2.Bm25Statslogs); err != nil {
			return nil, retry.Unrecoverable(err)
		}
		persisted.Storage = &streamingpb.L1SegmentPersistedStorage_V2{V2: v2}
	}
	return &flushResult{PersistedStorage: persisted}, nil
}

func columnGroupSplitsFromColumnGroups(groups []storagecommon.ColumnGroup) []*streamingpb.ColumnGroupSplit {
	splits := make([]*streamingpb.ColumnGroupSplit, len(groups))
	for i, g := range groups {
		splits[i] = &streamingpb.ColumnGroupSplit{GroupId: g.GroupID, FieldIds: g.Fields, Format: g.Format}
	}
	return splits
}

func buildGrowingInsertData(ctx context.Context, schema *schemapb.CollectionSchema, pack *flushPack) ([]*storage.InsertData, map[int64]*storage.BM25Stats, error) {
	if _, err := typeutil.GetPrimaryFieldSchema(schema); err != nil {
		return nil, nil, retry.Unrecoverable(err)
	}
	insertMessages := make([]*msgstream.InsertMsg, 0, len(pack.Inserts))
	for _, raw := range pack.Inserts {
		if err := forEachSegmentInsertMessage(ctx, raw, pack.SegmentID, func(insert segmentInsertMessage) error {
			request, err := insert.RowsReader.ReadRows(ctx, schema, insert.Rows)
			if err != nil {
				return err
			}
			request.ShardName = pack.VChannel
			request.CollectionID = pack.CollectionID
			request.PartitionID = insert.Assignment.GetPartitionId()
			request.SegmentID = insert.Assignment.GetSegmentAssignment().GetSegmentId()
			// The proxy fills Timestamps with the TSOs it allocated at receive
			// time; persist the WAL timetick instead so every replica of this
			// chunk and the checkpoint agree on the same timestamp column (see
			// recoverInsertMsgFromHeader in pkg/streaming/util/message/adaptor).
			timestamps := make([]uint64, request.GetNumRows())
			for i := range timestamps {
				timestamps[i] = insert.TimeTick
			}
			request.Timestamps = timestamps
			if request.Base != nil {
				request.Base.Timestamp = insert.TimeTick
			}
			insertMessages = append(insertMessages, &msgstream.InsertMsg{
				BaseMsg: msgstream.BaseMsg{
					BeginTimestamp: insert.TimeTick,
					EndTimestamp:   insert.TimeTick,
				},
				InsertRequest: request,
			})
			return nil
		}); err != nil {
			return nil, nil, retry.Unrecoverable(err)
		}
	}
	if len(insertMessages) == 0 {
		return nil, nil, retry.Unrecoverable(merr.WrapErrServiceInternalMsg("growing insert pack has no insert messages, segmentID=%d", pack.SegmentID))
	}
	// WAL inserts may predate write-before-materialization. Use the pack's
	// schema, and own fallback runners per pack: Drop can already have released
	// the WAL's managed runners, and this writer is shared by multiple segments.
	functionStore := function.NewFunctionRunnerLocalStore()
	defer functionStore.Close()
	outputFieldIDs, err := functionStore.OutputFieldIDs(schema)
	if err != nil {
		return nil, nil, retry.Unrecoverable(err)
	}
	for _, msg := range insertMessages {
		if function.HasAllFieldDataByID(msg.GetFieldsData(), outputFieldIDs) {
			continue
		}
		if err := functionStore.FillEmbeddingData(pack.CollectionID, schema, msg.InsertRequest); err != nil {
			// Runner initialization can fail transiently (e.g. fetching a remote
			// analyzer resource). Keep the WAL handles pending and retry the pack.
			return nil, nil, err
		}
	}
	prepared, err := PrepareInsert(schema, insertMessages)
	if err != nil {
		return nil, nil, retry.Unrecoverable(err)
	}
	insertData := lo.FlatMap(prepared, func(data *InsertData, _ int) []*storage.InsertData {
		if data.segmentID != pack.SegmentID {
			return nil
		}
		return data.data
	})
	var bm25Stats map[int64]*storage.BM25Stats
	for _, data := range prepared {
		if data.segmentID != pack.SegmentID {
			continue
		}
		for fieldID, stats := range data.bm25Stats {
			if bm25Stats == nil {
				bm25Stats = make(map[int64]*storage.BM25Stats)
			}
			bm25Stats[fieldID] = stats
		}
	}
	return insertData, bm25Stats, nil
}

func writeGrowingBulkPack(ctx context.Context, req *growingBulkWriteRequest) (*growingBulkWriteResult, error) {
	switch req.storageVersion {
	case storage.StorageV2:
		writer := syncmgr.NewBulkPackWriterV2(
			req.metaCache,
			req.schema,
			req.chunkManager,
			req.allocator,
			0,
			packed.DefaultMultiPartUploadSize,
			req.storageConfig,
			req.currentSplit,
			req.writeRetryOpts...,
		)
		inserts, _, stats, bm25Stats, manifest, _, statistics, err := writer.Write(ctx, req.syncPack)
		return &growingBulkWriteResult{insertBinlogs: inserts, statsBinlogs: stats, bm25Binlogs: bm25Stats, manifestPath: manifest, statistics: statistics}, err
	case storage.StorageV3:
		writer := syncmgr.NewBulkPackWriterV3(
			req.metaCache,
			req.schema,
			req.chunkManager,
			req.allocator,
			0,
			packed.DefaultMultiPartUploadSize,
			req.storageConfig,
			req.currentSplit,
			req.manifestPath,
			req.writeRetryOpts...,
		)
		inserts, _, stats, bm25Stats, manifest, _, statistics, err := writer.Write(ctx, req.syncPack)
		return &growingBulkWriteResult{insertBinlogs: inserts, statsBinlogs: stats, bm25Binlogs: bm25Stats, manifestPath: manifest, statistics: statistics}, err
	default:
		writer, err := syncmgr.NewBulkPackWriter(req.metaCache, req.schema, req.chunkManager, req.allocator, req.writeRetryOpts...)
		if err != nil {
			return nil, err
		}
		inserts, _, stats, bm25Stats, _, err := writer.Write(ctx, req.syncPack)
		return &growingBulkWriteResult{insertBinlogs: inserts, statsBinlogs: stats, bm25Binlogs: bm25Stats}, err
	}
}

func newGrowingSegmentMetaCache(meta *streamingpb.SegmentAssignmentMeta, schema *schemapb.CollectionSchema) metacache.MetaCache {
	return metacache.NewMetaCache(&datapb.ChannelWatchInfo{
		Vchan: &datapb.VchannelInfo{
			CollectionID: meta.GetCollectionId(),
			ChannelName:  meta.GetVchannel(),
			UnflushedSegments: []*datapb.SegmentInfo{
				newGrowingSegmentInfo(meta),
			},
		},
		Schema: schema,
	}, func(*datapb.SegmentInfo) pkoracle.PkStat {
		return pkoracle.NewBloomFilterSet()
	}, metacache.NewBM25StatsFactory)
}

func newGrowingSegmentInfo(meta *streamingpb.SegmentAssignmentMeta) *datapb.SegmentInfo {
	v2 := meta.GetPersistedStorage().GetV2()
	return &datapb.SegmentInfo{
		ID:             meta.GetSegmentId(),
		CollectionID:   meta.GetCollectionId(),
		PartitionID:    meta.GetPartitionId(),
		InsertChannel:  meta.GetVchannel(),
		NumOfRows:      int64(meta.GetStat().GetModifiedRows()),
		State:          commonpb.SegmentState_Growing,
		Level:          meta.GetStat().GetLevel(),
		StorageVersion: meta.GetStorageVersion(),
		Binlogs:        v2.GetBinlogs(),
		Statslogs:      v2.GetStatslogs(),
		Bm25Statslogs:  v2.GetBm25Statslogs(),
		Deltalogs:      v2.GetDeltalogs(),
		Stats:          meta.GetPersistedStorage().GetV3().GetStatistics(),
		ManifestPath:   manifestPathForGrowingPack(meta),
		StartPosition:  &msgpb.MsgPosition{ChannelName: meta.GetVchannel(), Timestamp: meta.GetStat().GetCreateSegmentTimeTick()},
		DmlPosition:    &msgpb.MsgPosition{ChannelName: meta.GetVchannel(), Timestamp: meta.GetCheckpointTimeTick()},
	}
}

func currentSplitFromPersistedStorage(schema *schemapb.CollectionSchema, persisted *streamingpb.L1SegmentPersistedStorage) ([]storagecommon.ColumnGroup, error) {
	var groups []storagecommon.ColumnGroup
	if v3 := persisted.GetV3(); v3 != nil {
		for _, g := range v3.GetColumnGroups() {
			groups = append(groups, storagecommon.ColumnGroup{GroupID: g.GetGroupId(), Fields: g.GetFieldIds(), Format: g.GetFormat()})
		}
	} else {
		binlogs := persisted.GetV2().GetBinlogs()
		coveredFields := typeutil.NewSet[int64]()
		for _, f := range binlogs {
			coveredFields.Insert(f.GetChildFields()...)
		}
		// Pre-column-group field binlogs carry no physical layout.
		if coveredFields.Len() == 0 {
			return nil, nil
		}
		for _, f := range binlogs {
			// The first grouped flush leaves legacy per-field logs behind.
			// Keep uncovered entries so mapGrowingColumns rejects incomplete layouts.
			if len(f.GetChildFields()) == 0 && coveredFields.Contain(f.GetFieldID()) {
				continue
			}
			groups = append(groups, storagecommon.ColumnGroup{GroupID: f.GetFieldID(), Fields: f.GetChildFields(), Format: f.GetFormat()})
		}
	}
	return mapGrowingColumns(schema, groups)
}

func mapGrowingColumns(schema *schemapb.CollectionSchema, groups []storagecommon.ColumnGroup) ([]storagecommon.ColumnGroup, error) {
	if len(groups) == 0 {
		return nil, nil
	}
	indexes := make(map[int64]int)
	for i, field := range typeutil.GetAllFieldSchemas(schema) {
		indexes[field.GetFieldID()] = i
	}
	for i, g := range groups {
		if len(g.Fields) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("persisted column group %d has no child fields", g.GroupID)
		}
		groups[i].Columns = make([]int, len(g.Fields))
		for j, id := range g.Fields {
			groups[i].Columns[j] = indexes[id]
		}
	}
	if err := validateGrowingColumnGroups(schema, groups); err != nil {
		return nil, err
	}
	return groups, nil
}

// Persisted column groups must reference fields and indexes in the selected
// schema. Older groups may omit fields added later with nullable/default values.
func validateGrowingColumnGroups(schema *schemapb.CollectionSchema, groups []storagecommon.ColumnGroup) error {
	fields := typeutil.GetAllFieldSchemas(schema)
	fieldIndexes := make(map[int64]int, len(fields))
	for index, field := range fields {
		fieldIndexes[field.GetFieldID()] = index
	}
	seen := make(map[int64]struct{}, len(fields))
	for _, group := range groups {
		if len(group.Fields) != len(group.Columns) {
			return merr.WrapErrDataIntegrityMsg("column group %d field and column counts differ", group.GroupID)
		}
		for i, fieldID := range group.Fields {
			index, ok := fieldIndexes[fieldID]
			if !ok {
				return merr.WrapErrDataIntegrityMsg("column group %d contains field %d absent from schema version %d", group.GroupID, fieldID, schema.GetVersion())
			}
			if group.Columns[i] != index {
				return merr.WrapErrDataIntegrityMsg("column group %d field %d maps to column %d instead of %d", group.GroupID, fieldID, group.Columns[i], index)
			}
			if _, exists := seen[fieldID]; exists {
				return merr.WrapErrDataIntegrityMsg("field %d appears in multiple persisted column groups", fieldID)
			}
			seen[fieldID] = struct{}{}
		}
	}
	return nil
}

func currentSplitForGrowingPack(
	ctx context.Context,
	schema *schemapb.CollectionSchema,
	insertData []*storage.InsertData,
	meta *streamingpb.SegmentAssignmentMeta,
	storageConfig *indexpb.StorageConfig,
) ([]storagecommon.ColumnGroup, error) {
	switch meta.GetStorageVersion() {
	case storage.StorageV2, storage.StorageV3:
	default:
		return nil, nil
	}

	currentSplit, err := currentSplitFromPersistedStorage(schema, meta.GetPersistedStorage())
	if err != nil {
		return nil, err
	}
	// Legacy V3 migration can retain Statistics and the manifest but no
	// FieldBinlog arrays. Recover its original layout instead of sampling a
	// different split from the first post-recovery batch.
	if len(currentSplit) == 0 && meta.GetStorageVersion() == storage.StorageV3 {
		persisted := meta.GetPersistedStorage().GetV3()
		if manifest := persisted.GetManifestPath(); manifest != "" {
			_, version, err := packed.UnmarshalManifestPath(manifest)
			if err != nil {
				return nil, merr.WrapErrDataIntegrityMsg("invalid persisted manifest path %q", manifest)
			}
			if version != packed.ManifestEarliest {
				currentSplit, err = packed.RestoreColumnGroupsFromManifest(ctx, manifest, persisted.GetStatistics(), storageConfig)
				if err != nil {
					return nil, err
				}
				if len(currentSplit) == 0 && persisted.GetStatistics().GetInsertBinlogCount() > 0 {
					return nil, merr.WrapErrDataIntegrityMsg("persisted insert statistics have no manifest column groups")
				}
				if len(currentSplit) > 0 {
					return mapGrowingColumns(schema, currentSplit)
				}
			}
		}
	}
	writerFormat := paramtable.Get().DataNodeCfg.StorageFormat.GetValue()
	if len(currentSplit) > 0 {
		if meta.GetStorageVersion() == storage.StorageV3 {
			return currentSplit, nil
		}
		return storagecommon.FillColumnGroupFormats(currentSplit, writerFormat), nil
	}

	currentSplit = storagecommon.SplitColumns(
		typeutil.GetAllFieldSchemas(schema),
		calcGrowingColumnStats(insertData),
		storagecommon.DefaultPolicies()...,
	)
	return storagecommon.FillColumnGroupFormats(currentSplit, writerFormat), nil
}

func calcGrowingColumnStats(insertData []*storage.InsertData) map[int64]storagecommon.ColumnStats {
	result := make(map[int64]storagecommon.ColumnStats)
	memorySizes := make(map[int64]int64)
	rowNums := make(map[int64]int64)
	for _, data := range insertData {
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

func manifestPathForGrowingPack(meta *streamingpb.SegmentAssignmentMeta) string {
	if manifest := meta.GetPersistedStorage().GetV3().GetManifestPath(); manifest != "" {
		return manifest
	}
	if meta.GetStorageVersion() != storage.StorageV3 {
		return ""
	}
	// Use the primary storage root: localStorage.path for local storage,
	// minio.rootPath for remote storage, consistent with other V3 writers.
	basePath := storage.SegmentManifestBasePath(packed.CreateStorageConfig().GetRootPath(),
		meta.GetCollectionId(), meta.GetPartitionId(), meta.GetSegmentId())
	return packed.MarshalManifestPath(basePath, packed.ManifestEarliest)
}
