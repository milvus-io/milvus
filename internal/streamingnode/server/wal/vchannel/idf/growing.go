package idf

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var growingRunnerGeneration atomic.Uint64

type bm25Stats map[int64]*storage.BM25Stats

func newBM25StatsFromSchema(schema *schemapb.CollectionSchema, loadedFields []int64) bm25Stats {
	stats := make(bm25Stats)
	if schema == nil {
		return stats
	}
	for _, function := range schema.GetFunctions() {
		if function.GetType() != schemapb.FunctionType_BM25 || len(function.GetOutputFieldIds()) == 0 {
			continue
		}
		fieldID := function.GetOutputFieldIds()[0]
		if !slices.Contains(loadedFields, fieldID) {
			continue
		}
		stats.getOrCreate(fieldID)
	}
	return stats
}

func (s bm25Stats) getOrCreate(fieldID int64) *storage.BM25Stats {
	stats, ok := s[fieldID]
	if !ok {
		stats = storage.NewBM25Stats()
		s[fieldID] = stats
	}
	return stats
}

func (s bm25Stats) merge(src bm25Stats) {
	for fieldID, srcStats := range src {
		if srcStats == nil {
			continue
		}
		s.getOrCreate(fieldID).Merge(srcStats)
	}
}

type growingSegmentStats struct {
	createTimeTick uint64
	partitionID    int64
	stats          bm25Stats
	flushed        bool
	sealedAt       *qviews.DataVersion
}

// growingStatsStore belongs to one growingRuntime. After initialization, its
// owner must hold growingRuntime.mu for access to segments and their contents.
type growingStatsStore struct {
	schema   *schemapb.CollectionSchema
	fieldIDs []int64
	segments map[int64]*growingSegmentStats
}

func newGrowingStatsStore(schema *schemapb.CollectionSchema, loadedFields []int64) *growingStatsStore {
	return &growingStatsStore{
		fieldIDs: loadedFields,
		schema:   schema,
		segments: make(map[int64]*growingSegmentStats),
	}
}

func (s *growingStatsStore) registerSegment(segmentID, partitionID int64, createTimeTick uint64, sealedAt *qviews.DataVersion) {
	if segmentID == 0 {
		return
	}
	if _, ok := s.segments[segmentID]; ok {
		return
	}
	s.segments[segmentID] = &growingSegmentStats{
		createTimeTick: createTimeTick,
		partitionID:    partitionID,
		stats:          newBM25StatsFromSchema(s.schema, s.fieldIDs),
		sealedAt:       sealedAt,
	}
}

func (s *growingStatsStore) getOrCreateSegment(segmentID int64, partitionID int64) *growingSegmentStats {
	segment := s.segments[segmentID]
	if segment == nil {
		segment = &growingSegmentStats{
			partitionID: partitionID,
			stats:       newBM25StatsFromSchema(s.schema, s.fieldIDs),
		}
		s.segments[segmentID] = segment
	}
	return segment
}

func (s *growingStatsStore) appendStats(segmentID int64, partitionID int64, stats bm25Stats) {
	if segmentID == 0 {
		return
	}
	segment := s.getOrCreateSegment(segmentID, partitionID)
	if segment.partitionID == 0 {
		segment.partitionID = partitionID
	}
	segment.stats.merge(stats)
}

func (s *growingStatsStore) appendInsert(insert walview.SegmentInsertMessage, stats bm25Stats) error {
	segmentID := insert.Assignment.GetSegmentAssignment().GetSegmentId()
	partitionID := insert.Assignment.GetPartitionId()
	segment := s.getOrCreateSegment(segmentID, partitionID)
	if segment.flushed {
		return merr.WrapErrServiceInternalMsg("BM25 growing segment %d already flushed", segmentID)
	}
	if segment.sealedAt != nil {
		return merr.WrapErrServiceInternalMsg("BM25 growing segment %d already sealed", segmentID)
	}
	if segment.partitionID == 0 {
		segment.partitionID = partitionID
	}
	segment.stats.merge(stats)
	return nil
}

func (s *growingStatsStore) markFlushed(segmentID int64) {
	segment := s.segments[segmentID]
	if segment == nil {
		return
	}
	for _, stats := range segment.stats {
		if stats.NumRow() > 0 {
			segment.flushed = true
			return
		}
	}
	// Empty segments retire without a sealed DataVersion or a seal notification.
	// Their zero contribution must not hold up retirement.
	delete(s.segments, segmentID)
}

func (s *growingStatsStore) markSealed(segmentID int64, sealedAt qviews.DataVersion) {
	if segmentID == 0 {
		return
	}
	segment := s.getOrCreateSegment(segmentID, 0)
	if segment.sealedAt != nil && !segment.sealedAt.EQ(sealedAt) {
		panic("conflicting sealed data version for BM25 growing segment")
	}
	segment.sealedAt = &sealedAt
}

func (s *growingStatsStore) cleanup(floor qviews.DataVersion) {
	for segmentID, segment := range s.segments {
		if !walview.IsGrowingAt(segment.sealedAt, floor) {
			delete(s.segments, segmentID)
		}
	}
}

// A shared field retains growing segments until the oldest View no longer needs them.
type growingRuntime struct {
	provider     *Provider
	collectionID int64
	partitionIDs []int64
	schema       *schemapb.CollectionSchema
	writeSchema  *schemapb.CollectionSchema // WAL frontier. The read schema stays immutable.
	fieldIDs     []int64
	ctx          context.Context
	cancel       context.CancelFunc

	mu           sync.RWMutex
	closed       bool
	floor        qviews.DataVersion
	growingStore *growingStatsStore

	functionKey string // Owns the exact immutable schema and managed BM25 runners.
	closeOnce   sync.Once
}

func newGrowingRuntime(ctx context.Context, provider *Provider, walView walview.VChannelWALView) (*growingRuntime, error) {
	fields := loadFieldIDs(walView.RequiredFields)
	r := &growingRuntime{
		provider:     provider,
		collectionID: walView.CollectionID,
		partitionIDs: slices.Clone(walView.PartitionIDs),
		fieldIDs:     fields,
		schema:       walView.Schema,
		writeSchema:  walView.WriteSchema,
		floor:        walView.SegmentSnapshot.DataVersion,
		growingStore: newGrowingStatsStore(walView.Schema, fields),
	}
	r.ctx, r.cancel = context.WithCancel(context.Background()) // #nosec G118 -- Close cancels on setup failure or last View release.
	keep := false
	defer func() {
		if !keep {
			r.Close()
		}
	}()
	// Prepare before snapshot replay or live publication, including empty shards.
	// The field owns its registration independently of any individual View.
	if fields := newBM25StatsFromSchema(r.schema, r.fieldIDs); len(fields) > 0 {
		r.functionKey = "query-idf/" + strconv.FormatUint(growingRunnerGeneration.Add(1), 10)
		if err := function.GetManager().Alloc(r.collectionID, r.functionKey, r.schema); err != nil {
			return nil, err
		}
		for fieldID := range fields {
			if _, err := function.GetManager().RunWithRunner(ctx, r.collectionID, r.functionKey, fieldID, func(function.FunctionRunner) error { return nil }); err != nil {
				return nil, err
			}
		}
	}
	if r.writeSchema == nil {
		r.writeSchema = r.schema
	}
	if err := r.loadInitialGrowing(ctx, walView); err != nil {
		return nil, err
	}
	keep = true
	return r, nil
}

func (r *growingRuntime) loadInitialGrowing(ctx context.Context, walView walview.VChannelWALView) error {
	for _, segment := range walView.SegmentSnapshot.Segments {
		if !r.includesPartition(segment.PartitionID) {
			continue
		}
		r.growingStore.registerSegment(segment.SegmentID, segment.PartitionID,
			segment.Assignment.GetStat().GetCreateSegmentTimeTick(), segment.SealedAtDataVersion)
		if err := r.collectPersistedGrowingStats(ctx, segment); err != nil {
			return err
		}
		for _, raw := range segment.Data.InsertMessages {
			if err := walview.ForEachSegmentInsertMessage(ctx, raw, segment.SegmentID, func(insert walview.SegmentInsertMessage) error {
				stats, err := r.collectInsertStatsForWriteSchema(ctx, segment.Schema, insert)
				if err != nil {
					return err
				}
				// The snapshot includes inserts captured before the known seal.
				r.growingStore.appendStats(insert.Assignment.GetSegmentAssignment().GetSegmentId(), insert.Assignment.GetPartitionId(), stats)
				return nil
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *growingRuntime) collectPersistedGrowingStats(ctx context.Context, segment walview.VisibleSegment) error {
	if segment.Data.PersistedStorage == nil || r.provider.chunkManager == nil {
		return nil
	}
	stats := newBM25StatsFromSchema(r.schema, r.fieldIDs)
	persisted := segment.Data.PersistedStorage
	var logs []*datapb.FieldBinlog
	for _, batch := range persisted.GetBinlogs() {
		logs = append(logs, batch.GetBm25Binlog()...)
	}
	paths, err := packed.NewStatsResolver(persisted.GetManifestPath(), packed.CreateStorageConfig()).
		WithBM25Logs(logs).BM25StatsFragmentPaths(r.collectionID, segment.PartitionID, segment.SegmentID)
	if err != nil {
		return merr.Wrap(err, "resolve growing BM25 fragments")
	}
	loaded, err := readBM25StatsByField(ctx, r.provider.chunkManager, paths, stats)
	if err != nil {
		return err
	}
	stats.merge(loaded)
	r.growingStore.appendStats(segment.SegmentID, segment.PartitionID, stats)
	return nil
}

func (r *growingRuntime) ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return nil
	}
	if event.Message != nil {
		if err := r.applyLiveMessage(ctx, event.Message); err != nil {
			return err
		}
		return nil
	}
	if event.SegmentSealed != nil {
		r.applySegmentSealed(event.SegmentSealed.SegmentID, event.SegmentSealed.SealedAtDataVersion)
	}
	return nil
}

// A retained field keeps its historical contributions after a function is
// dropped, but must not require new writes to contain the removed input/output.
// The resource dispatcher orders schema changes and inserts on each VChannel.
func (r *growingRuntime) collectLiveInsertStats(ctx context.Context, insert walview.SegmentInsertMessage) (bm25Stats, error) {
	r.mu.RLock()
	writeSchema := r.writeSchema
	r.mu.RUnlock()
	return r.collectInsertStatsForWriteSchema(ctx, writeSchema, insert)
}

func (r *growingRuntime) collectInsertStatsForWriteSchema(ctx context.Context, writeSchema *schemapb.CollectionSchema, insert walview.SegmentInsertMessage) (bm25Stats, error) {
	stats := newBM25StatsFromSchema(r.schema, r.fieldIDs)
	// Older inserts may need newly added derived outputs materialized. Only a
	// later encoding schema proves that an old function has been removed.
	if writeSchema != nil && writeSchema.GetVersion() > r.schema.GetVersion() {
		active := newBM25StatsFromSchema(writeSchema, r.fieldIDs)
		for fieldID := range stats {
			if _, exists := active[fieldID]; !exists {
				delete(stats, fieldID)
			}
		}
	}
	readCtx := ctx
	if readCtx == nil {
		readCtx = r.ctx
	} else if r.ctx != nil {
		var cancel context.CancelFunc
		readCtx, cancel = contextutil.MergeContext(readCtx, r.ctx)
		defer cancel()
	}
	if err := r.collectGrowingInsertStats(readCtx, stats, insert); err != nil {
		return nil, err
	}
	return stats, nil
}

func (r *growingRuntime) applyLiveMessage(ctx context.Context, msg message.ImmutableMessage) error {
	if msg == nil {
		return nil
	}
	switch msg.MessageType() {
	case message.MessageTypeAlterCollection:
		altered := message.MustAsImmutableAlterCollectionMessageV2(msg)
		if messageutil.IsSchemaChange(altered.Header()) {
			r.mu.Lock()
			r.writeSchema = altered.MustBody().GetUpdates().GetSchema()
			r.mu.Unlock()
		}
	case message.MessageTypeCreateSegment:
		created := message.MustAsImmutableCreateSegmentMessageV2(msg)
		segmentID := created.Header().GetSegmentId()
		partitionID := created.Header().GetPartitionId()
		if !r.includesPartition(partitionID) {
			return nil
		}
		r.mu.Lock()
		r.growingStore.registerSegment(segmentID, partitionID, msg.TimeTick(), nil)
		r.mu.Unlock()
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeTxn:
		match := func(assignment *messagespb.PartitionSegmentAssignment) bool {
			return r.includesPartition(assignment.GetPartitionId())
		}
		return walview.ForEachInsertMessageMatching(ctx, msg, match, func(insert walview.SegmentInsertMessage) error {
			stats, err := r.collectLiveInsertStats(ctx, insert)
			if err != nil {
				return err
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.growingStore.appendInsert(insert, stats)
		})
	case message.MessageTypeManualFlush, message.MessageTypeFlushAll, message.MessageTypeAlterWAL, message.MessageTypeCreateSnapshot:
		r.mu.Lock()
		for id, segment := range r.growingStore.segments {
			if segment.createTimeTick < msg.TimeTick() {
				r.growingStore.markFlushed(id)
			}
		}
		r.mu.Unlock()
	case message.MessageTypeFlush:
		r.mu.Lock()
		r.growingStore.markFlushed(message.MustAsImmutableFlushMessageV2(msg).Header().GetSegmentId())
		r.mu.Unlock()
	}
	return nil
}

func (r *growingRuntime) applySegmentSealed(segmentID int64, sealedAt qviews.DataVersion) {
	r.mu.Lock()
	if _, exists := r.growingStore.segments[segmentID]; exists {
		r.growingStore.markSealed(segmentID, sealedAt)
	}
	r.growingStore.cleanup(r.floor)
	r.mu.Unlock()
}

func (r *growingRuntime) advanceFloor(floor qviews.DataVersion) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.floor = floor
	r.growingStore.cleanup(floor)
}

func (r *growingRuntime) Close() {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.cancel()
		r.growingStore.segments = nil
		r.mu.Unlock()
		if r.functionKey != "" {
			function.GetManager().Release(r.collectionID, r.functionKey)
		}
	})
}

func (r *growingRuntime) includesPartition(id int64) bool {
	return r.partitionIDs == nil || slices.Contains(r.partitionIDs, id)
}
