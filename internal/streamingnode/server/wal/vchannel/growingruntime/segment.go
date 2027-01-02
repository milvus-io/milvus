package growingruntime

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// growingSegment wraps the queryable segcore state and lifecycle metadata for
// one growing segment.
type growingSegment struct {
	mu                     sync.Mutex
	collection             *segcore.CCollection
	encodingSchema         *schemapb.CollectionSchema
	encodingIndexMeta      *segcorepb.CollectionIndexMeta
	ownsCollection         bool
	textResources          *textResources
	segmentID              int64
	partitionID            int64
	segment                segcore.CSegment
	replaySkipThrough      uint64
	flushed                bool
	flushTimeTick          uint64
	sealedAtDataVersion    qviews.DataVersion
	hasSealedAtDataVersion bool
	released               bool
	refs                   int
}

func newGrowingSegment(collection *segcore.CCollection, segmentID int64, partitionID int64) *growingSegment {
	segment := &growingSegment{collection: collection, segmentID: segmentID, partitionID: partitionID}
	if collection != nil {
		segment.encodingSchema = collection.Schema()
		segment.encodingIndexMeta = collection.IndexMeta()
	}
	return segment
}

func newGrowingSegmentFromVisible(ctx context.Context, collection *segcore.CCollection, visible walview.VisibleSegment, resources *textResources) (*growingSegment, error) {
	segment := newGrowingSegment(collection, visible.SegmentID, visible.PartitionID)
	segment.textResources = resources
	if visible.Schema != nil {
		segment.encodingSchema = visible.Schema
	}
	segment.replaySkipThrough = visible.Assignment.GetCheckpointTimeTick()
	if visible.Data.PersistedStorage != nil {
		if err := segment.loadPersisted(ctx, visible); err != nil {
			segment.release()
			return nil, err
		}
	}
	for _, msg := range visible.Data.InsertMessages {
		if err := segment.applySnapshotInsert(ctx, msg); err != nil {
			segment.release()
			return nil, err
		}
	}
	if visible.SealedAtDataVersion != nil {
		segment.markFlushed(visible.Assignment.GetCheckpointTimeTick())
		segment.markSealed(qviews.FromProtoDataVersion(visible.SealedAtDataVersion))
	}
	return segment, nil
}

func newGrowingSegmentFromFlushed(collection *segcore.CCollection, flushed walview.FlushedSegment) *growingSegment {
	segment := newGrowingSegment(collection, flushed.SegmentID, flushed.PartitionID)
	segment.markFlushed(flushed.FlushTimeTick)
	segment.markSealed(flushed.SealedAtDataVersion)
	return segment
}

func (s *growingSegment) id() int64 {
	if s == nil {
		return 0
	}
	return s.segmentID
}

func (s *growingSegment) csegment() (segcore.CSegment, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.segment, s.segment != nil
}

func (s *growingSegment) pinIfVisible(dataVersion qviews.DataVersion) (segcore.CSegment, bool) {
	if s == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.queryableAtLocked(dataVersion) {
		return nil, false
	}
	s.refs++
	return s.segment, true
}

// queryableAtLocked separates resource retention for older views from membership
// in the requested view. The first sealed DataVersion already serves this
// segment on QueryNode, even while an older view keeps its SN resource alive.
// Caller must hold s.mu.
func (s *growingSegment) queryableAtLocked(dataVersion qviews.DataVersion) bool {
	return !s.released && s.segment != nil &&
		(!s.hasSealedAtDataVersion || s.sealedAtDataVersion.GT(dataVersion))
}

func (s *growingSegment) unpin() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.refs--
	release := s.releaseIfIdleLocked()
	s.mu.Unlock()
	if release != nil {
		release()
	}
}

func (s *growingSegment) isFlushed() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushed
}

func (s *growingSegment) loadPersisted(ctx context.Context, visible walview.VisibleSegment) error {
	if s == nil || s.collection == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.released {
		return merr.WrapErrServiceInternalMsg("growing segment %d released", s.segmentID)
	}
	if s.segment != nil {
		return nil
	}
	if err := s.prepareEncodingCollectionLocked(); err != nil {
		return err
	}
	info := loadInfoFromVisibleSegment(visible)
	if info.GetStorageVersion() == storage.StorageV2 {
		// Segcore opens only the insert files. Even merged groups still share
		// their binlogs with the WAL snapshot, so expand paths on private copies.
		for i, group := range info.BinlogPaths {
			info.BinlogPaths[i] = proto.CloneOf(group)
		}
		if err := binlog.DecompressBinLog(storage.InsertBinlog, info.CollectionID, info.PartitionID, info.SegmentID, info.BinlogPaths); err != nil {
			return err
		}
	}
	csegment, err := segcore.CreateCSegmentWithContext(ctx, &segcore.CreateCSegmentRequest{
		Collection:  s.collection,
		SegmentID:   s.segmentID,
		SegmentType: segcore.SegmentTypeGrowing,
		LoadInfo:    info,
	})
	if err != nil {
		return err
	}
	s.segment = csegment
	return csegment.Load(ctx)
}

func (s *growingSegment) ensureCSegment(timetick uint64) error {
	if s == nil || s.collection == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.released {
		return merr.WrapErrServiceInternalMsg("growing segment %d released", s.segmentID)
	}
	if s.flushed {
		if s.shouldSkipFlushedReplayLocked(timetick) {
			return nil
		}
		return merr.WrapErrServiceInternalMsg("growing segment %d already flushed at timetick %d", s.segmentID, s.flushTimeTick)
	}
	if s.segment != nil {
		return nil
	}
	return s.ensureCSegmentLocked()
}

func (s *growingSegment) applySnapshotInsert(ctx context.Context, raw message.ImmutableMessage) error {
	if s == nil {
		return nil
	}
	return walview.ForEachSegmentInsertMessage(ctx, raw, s.segmentID, func(insert walview.SegmentInsertMessage) error {
		return s.applyInsert(ctx, insert)
	})
}

func (s *growingSegment) applyInsert(ctx context.Context, insert walview.SegmentInsertMessage) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return merr.WrapErrServiceInternalMsg("growing segment %d released", s.segmentID)
	}
	if insert.TimeTick <= s.replaySkipThrough {
		s.mu.Unlock()
		return nil
	}
	if s.flushed {
		if s.shouldSkipFlushedReplayLocked(insert.TimeTick) {
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		return merr.WrapErrServiceInternalMsg("growing segment %d already flushed at timetick %d", s.segmentID, s.flushTimeTick)
	}
	s.mu.Unlock()
	if s.collection == nil {
		return nil
	}
	request, err := walview.MaterializeInsertRequest(ctx, s.encodingSchema, insert)
	if err != nil {
		return err
	}
	request.Timestamps = insertTimestampsFromRequest(insert.TimeTick, request)
	insertMsg := &msgstream.InsertMsg{
		BaseMsg: msgstream.BaseMsg{
			BeginTimestamp: insert.TimeTick,
			EndTimestamp:   insert.TimeTick,
		},
		InsertRequest: request,
	}
	schema := s.encodingSchema
	record, skippedFields, err := storage.TransferInsertMsgToInsertRecord(schema, insertMsg)
	if err != nil {
		return err
	}
	if len(skippedFields) > 0 {
		mlog.Warn(ctx, "skip insert payload fields absent from current schema while applying growing segment insert",
			mlog.FieldCollectionID(request.GetCollectionID()),
			mlog.FieldSegmentID(s.segmentID),
			mlog.Int64("partitionID", request.GetPartitionID()),
			mlog.Int32("schemaVersion", schema.GetVersion()),
			mlog.Int64s("skippedFieldIDs", skippedFields))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.released {
		return merr.WrapErrServiceInternalMsg("growing segment %d released", s.segmentID)
	}
	if s.flushed {
		if s.shouldSkipFlushedReplayLocked(insert.TimeTick) {
			return nil
		}
		return merr.WrapErrServiceInternalMsg("growing segment %d already flushed at timetick %d", s.segmentID, s.flushTimeTick)
	}
	if s.segment == nil {
		if err := s.ensureCSegmentLocked(); err != nil {
			return err
		}
	}
	_, err = s.segment.Insert(ctx, &segcore.InsertRequest{
		RowIDs:     request.GetRowIDs(),
		Timestamps: request.GetTimestamps(),
		Record:     record,
	})
	if err == nil {
		minTS, maxTS := timestampBounds(request.GetTimestamps())
		mlog.Debug(ctx, "applied insert to growing segment",
			mlog.FieldCollectionID(request.GetCollectionID()),
			mlog.FieldPartitionID(request.GetPartitionID()),
			mlog.FieldSegmentID(s.segmentID),
			mlog.Uint64("timeTick", insert.TimeTick),
			mlog.Int("rowIDCount", len(request.GetRowIDs())),
			mlog.Int("timestampCount", len(request.GetTimestamps())),
			mlog.Uint64("timestampMin", minTS),
			mlog.Uint64("timestampMax", maxTS),
		)
	}
	return err
}

func (s *growingSegment) ensureCSegmentLocked() error {
	if err := s.prepareEncodingCollectionLocked(); err != nil {
		return err
	}
	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection:  s.collection,
		SegmentID:   s.segmentID,
		SegmentType: segcore.SegmentTypeGrowing,
	})
	if err != nil {
		return err
	}
	s.segment = segment
	return nil
}

func (s *growingSegment) applyDelete(ctx context.Context, primaryKeys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
	if s == nil || primaryKeys.Len() == 0 {
		return nil
	}
	if len(timestamps) == 0 {
		timestamps = make([]typeutil.Timestamp, primaryKeys.Len())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.segment == nil {
		return nil
	}
	_, err := s.segment.Delete(ctx, &segcore.DeleteRequest{
		PrimaryKeys: primaryKeys,
		Timestamps:  timestamps,
	})
	if err == nil {
		minTS, maxTS := timestampBounds(timestamps)
		mlog.Debug(ctx, "applied delete to growing segment",
			mlog.FieldSegmentID(s.segmentID),
			mlog.Int("primaryKeyCount", primaryKeys.Len()),
			mlog.Strings("primaryKeySamples", primaryKeySamples(primaryKeys, 8)),
			mlog.Int("timestampCount", len(timestamps)),
			mlog.Uint64("timestampMin", minTS),
			mlog.Uint64("timestampMax", maxTS),
		)
	}
	return err
}

func (s *growingSegment) markFlushed(timetick uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushed = true
	if timetick > s.flushTimeTick {
		s.flushTimeTick = timetick
	}
}

func (s *growingSegment) markSealed(sealedAt qviews.DataVersion) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hasSealedAtDataVersion && !s.sealedAtDataVersion.EQ(sealedAt) {
		panic("conflicting sealed data version for growing segment")
	}
	s.sealedAtDataVersion = sealedAt
	s.hasSealedAtDataVersion = true
}

// releaseAt distinguishes segments waiting only for replay from segments
// whose sealing version is still retained.
func (s *growingSegment) releaseAt(truncateTo qviews.DataVersion, growing uint64) (ready, pending bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.hasSealedAtDataVersion || !truncateTo.GTE(s.sealedAtDataVersion) {
		return false, false
	}
	ready = s.safeToReleaseForReplayLocked(growing)
	return ready, !ready
}

func (s *growingSegment) shouldSkipFlushedReplayLocked(timetick uint64) bool {
	return s.flushed && s.flushTimeTick > 0 && timetick <= s.flushTimeTick
}

func (s *growingSegment) safeToReleaseForReplayLocked(appliedGrowingTimeTick uint64) bool {
	return s.flushTimeTick == 0 || appliedGrowingTimeTick > s.flushTimeTick
}

func (s *growingSegment) release() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return
	}
	s.released = true
	release := s.releaseIfIdleLocked()
	s.mu.Unlock()
	if release != nil {
		release()
	}
}

func (s *growingSegment) releaseIfIdleLocked() func() {
	if !s.released || s.refs > 0 {
		return nil
	}
	segment := s.segment
	s.segment = nil
	resources := s.textResources
	s.textResources = nil
	var collection *segcore.CCollection
	if s.ownsCollection {
		collection, s.collection = s.collection, nil
		s.ownsCollection = false
	}
	return func() {
		if segment != nil {
			segment.Release()
		}
		if collection != nil {
			collection.Release()
		}
		if resources != nil {
			resources.Close()
		}
	}
}

// Every segment decodes with its allocation schema. A WAL ALTER advances the
// write frontier for new allocations but cannot change old segment payloads.
func (s *growingSegment) prepareEncodingCollectionLocked() error {
	if s.ownsCollection {
		return nil
	}
	req := &segcore.CreateCCollectionRequest{
		CollectionID: s.collection.ID(), Schema: s.encodingSchema, IndexMeta: s.encodingIndexMeta,
	}
	if s.textResources != nil {
		req.PreparedSchema = s.textResources.Deref().owner
	}
	collection, err := segcore.CreateCCollection(req)
	if err != nil {
		return err
	}
	s.collection, s.ownsCollection = collection, true
	return nil
}

func loadInfoFromVisibleSegment(segment walview.VisibleSegment) *querypb.SegmentLoadInfo {
	persisted := segment.Data.PersistedStorage
	if persisted == nil {
		return nil
	}
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:      segment.SegmentID,
		PartitionID:    segment.PartitionID,
		NumOfRows:      persistedRowCount(segment),
		Level:          datapb.SegmentLevel_L1,
		BinlogPaths:    make([]*datapb.FieldBinlog, 0),
		Statslogs:      make([]*datapb.FieldBinlog, 0),
		Bm25Logs:       make([]*datapb.FieldBinlog, 0),
		ManifestPath:   persisted.GetManifestPath(),
		StorageVersion: storage.StorageV2,
	}
	if persisted.GetManifestPath() != "" {
		loadInfo.StorageVersion = storage.StorageV3
	}
	if segment.Assignment != nil {
		loadInfo.CollectionID = segment.Assignment.GetCollectionId()
		loadInfo.InsertChannel = segment.Assignment.GetVchannel()
	}
	for _, binlogs := range persisted.GetBinlogs() {
		loadInfo.BinlogPaths = append(loadInfo.BinlogPaths, binlogs.GetFieldBinlog()...)
		loadInfo.Statslogs = append(loadInfo.Statslogs, binlogs.GetStatsBinlog()...)
		loadInfo.Bm25Logs = append(loadInfo.Bm25Logs, binlogs.GetBm25Binlog()...)
	}
	if loadInfo.StorageVersion == storage.StorageV2 && len(persisted.GetBinlogs()) > 1 {
		loadInfo.BinlogPaths = mergeV2ColumnGroups(loadInfo.BinlogPaths)
	}
	if persisted.GetMergedStatsBinlog() != nil {
		loadInfo.Statslogs = append(loadInfo.Statslogs, persisted.GetMergedStatsBinlog())
	}
	return loadInfo
}

// Each flush records its own column groups, but segcore indexes V2 groups by
// field ID. Give it one entry per group so a later flush cannot hide older files.
func mergeV2ColumnGroups(fields []*datapb.FieldBinlog) []*datapb.FieldBinlog {
	byID := make(map[int64]*datapb.FieldBinlog)
	groups := make([]*datapb.FieldBinlog, 0)
	for _, field := range fields {
		if field == nil {
			continue
		}
		id := field.GetFieldID()
		group := byID[id]
		if group == nil {
			// The snapshot is shared. Append only to a new binlog slice.
			group = &datapb.FieldBinlog{FieldID: id}
			byID[id] = group
			groups = append(groups, group)
		}
		if len(group.ChildFields) == 0 {
			group.ChildFields = field.GetChildFields()
		}
		if group.Format == "" {
			group.Format = field.GetFormat()
		}
		group.Binlogs = append(group.Binlogs, field.GetBinlogs()...)
	}
	return groups
}

func persistedRowCount(segment walview.VisibleSegment) int64 {
	var total int64
	for _, batch := range segment.Data.PersistedStorage.GetBinlogs() {
		var batchRows int64
		for _, field := range batch.GetFieldBinlog() {
			var fieldRows int64
			for _, binlog := range field.GetBinlogs() {
				fieldRows += binlog.GetEntriesNum()
			}
			if fieldRows > batchRows {
				batchRows = fieldRows
			}
		}
		total += batchRows
	}
	if total > 0 || segment.Assignment == nil {
		return total
	}
	return int64(segment.Assignment.GetStat().GetModifiedRows())
}

func repeatedTimeTicks(timeTick uint64, n int) []typeutil.Timestamp {
	if n == 0 {
		return nil
	}
	timestamps := make([]typeutil.Timestamp, n)
	for i := range timestamps {
		timestamps[i] = timeTick
	}
	return timestamps
}

func deleteTimestampsFromTransformLogBlock(timeTick uint64, block *streamingpb.TransformDeleteBlock) []typeutil.Timestamp {
	if block == nil {
		return nil
	}
	return repeatedTimeTicks(timeTick, primaryKeyCount(block.GetPrimaryKeys()))
}

func insertTimestampsFromRequest(timeTick uint64, request *msgpb.InsertRequest) []typeutil.Timestamp {
	if request == nil {
		return nil
	}
	rowCount := int(request.GetNumRows())
	if rowCount == 0 {
		rowCount = len(request.GetRowIDs())
	}
	if rowCount == 0 {
		rowCount = len(request.GetTimestamps())
	}
	// MaterializeInsertRequest returns owned execution metadata. Reuse its
	// timestamps, but still replace their values with the final Commit TimeTick.
	timestamps := request.GetTimestamps()
	if len(timestamps) != rowCount {
		return repeatedTimeTicks(timeTick, rowCount)
	}
	for i := range timestamps {
		timestamps[i] = timeTick
	}
	return timestamps
}

func primaryKeyCount(ids *schemapb.IDs) int {
	if ids == nil {
		return 0
	}
	switch ids.IdField.(type) {
	case *schemapb.IDs_IntId:
		return len(ids.GetIntId().GetData())
	case *schemapb.IDs_StrId:
		return len(ids.GetStrId().GetData())
	default:
		return 0
	}
}

func timestampBounds(timestamps []typeutil.Timestamp) (typeutil.Timestamp, typeutil.Timestamp) {
	if len(timestamps) == 0 {
		return 0, 0
	}
	minTS := timestamps[0]
	maxTS := timestamps[0]
	for _, ts := range timestamps[1:] {
		if ts < minTS {
			minTS = ts
		}
		if ts > maxTS {
			maxTS = ts
		}
	}
	return minTS, maxTS
}

func primaryKeySamples(primaryKeys storage.PrimaryKeys, limit int) []string {
	if primaryKeys == nil || limit <= 0 {
		return nil
	}
	n := primaryKeys.Len()
	if n > limit {
		n = limit
	}
	samples := make([]string, 0, n)
	for i := 0; i < n; i++ {
		samples = append(samples, fmt.Sprint(primaryKeys.Get(i).GetValue()))
	}
	return samples
}
