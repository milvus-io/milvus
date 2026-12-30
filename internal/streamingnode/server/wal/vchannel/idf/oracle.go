package idf

import (
	"context"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var oracleRunnerGeneration atomic.Uint64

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
	createTimeTick    uint64
	replaySkipThrough uint64
	flushTimeTick     uint64
	partitionID       int64
	stats             bm25Stats
	flushed           bool
	fromSplitSource   bool
	sealedByDrain     bool
	sealedAt          *qviews.DataVersion
}

func (s *growingSegmentStats) shouldSkipFlushedReplay(ts uint64) bool {
	if ts <= s.replaySkipThrough {
		return true
	}
	if !s.flushed && s.sealedAt == nil {
		return false
	}
	return (s.flushTimeTick > 0 && ts <= s.flushTimeTick) || (s.fromSplitSource && s.sealedAt != nil)
}

// growingStatsStore belongs to one oracleRuntime. After initialization, its
// owner must hold oracleRuntime.mu for access to segments and their contents.
// Membership cleanup and aggregate publication share the same critical section.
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

func (s *growingStatsStore) registerSegment(segmentID int64, partitionID int64, createTimeTick uint64) {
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
	if segment.shouldSkipFlushedReplay(insert.TimeTick) {
		return nil
	}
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
	s.markFlushedAt(segmentID, 0)
}

func (s *growingStatsStore) markFlushedAt(segmentID int64, flushTimeTick uint64) {
	segment := s.segments[segmentID]
	if segment == nil {
		return
	}
	if segment.sealedAt != nil {
		segment.flushed = true
		if flushTimeTick > segment.flushTimeTick {
			segment.flushTimeTick = flushTimeTick
		}
		return
	}
	for _, stats := range segment.stats {
		if stats.NumRow() > 0 {
			segment.flushed = true
			if flushTimeTick > segment.flushTimeTick {
				segment.flushTimeTick = flushTimeTick
			}
			return
		}
	}
	// Empty segments retire without a sealed DataVersion or a seal notification.
	// Their zero contribution must not hold up the next aggregate publication.
	delete(s.segments, segmentID)
}

func (s *growingStatsStore) markSealed(segmentID int64, sealedAt qviews.DataVersion) {
	if segmentID == 0 {
		return
	}
	segment := s.getOrCreateSegment(segmentID, 0)
	if segment.sealedAt != nil && !segment.sealedByDrain && !segment.sealedAt.EQ(sealedAt) {
		panic("conflicting sealed data version for BM25 growing segment")
	}
	if segment.sealedAt != nil && segment.sealedByDrain && sealedAt.GT(*segment.sealedAt) {
		return
	}
	v := sealedAt
	segment.sealedAt = &v
	segment.sealedByDrain = false
}

func (s *growingStatsStore) markSplitSourceDrained(drainedAt qviews.DataVersion) {
	for _, segment := range s.segments {
		if !segment.fromSplitSource {
			continue
		}
		if segment.sealedAt == nil || segment.sealedAt.GT(drainedAt) {
			v := drainedAt
			segment.sealedAt = &v
			segment.sealedByDrain = true
		}
	}
}

// selectForDataVersion returns membership and the statistics of changed segments.
// Consume the borrowed statistics under the owner's lock, or during initialization.
func (s *growingStatsStore) selectForDataVersion(
	target qviews.DataVersion,
	targetSealed map[int64]*datapb.StreamingNodeBM25Resource,
	current map[int64]struct{},
) (map[int64]struct{}, map[int64]bm25Stats) {
	next := make(map[int64]struct{})
	stats := make(map[int64]bm25Stats)
	for segmentID, segment := range s.segments {
		_, sealed := targetSealed[segmentID]
		visible := !sealed && (segment.sealedAt == nil || segment.sealedAt.GT(target))
		if visible {
			next[segmentID] = struct{}{}
		}
		_, currentlyVisible := current[segmentID]
		if visible != currentlyVisible {
			stats[segmentID] = segment.stats
		}
	}
	return next, stats
}

func (s *growingStatsStore) cleanup(
	currentDataVersion qviews.DataVersion,
	currentGrowing map[int64]struct{},
	splitSourceGrowingTimeTick uint64,
	hasSplitSourceDrained bool,
) {
	for segmentID, segment := range s.segments {
		if _, ok := currentGrowing[segmentID]; ok {
			continue
		}
		if segment.sealedAt != nil && !segment.sealedAt.GT(currentDataVersion) {
			if segment.fromSplitSource &&
				!hasSplitSourceDrained &&
				splitSourceGrowingTimeTick < math.MaxUint64-1 &&
				(segment.flushTimeTick == 0 || splitSourceGrowingTimeTick <= segment.flushTimeTick) {
				continue
			}
			delete(s.segments, segmentID)
		}
	}
}

type idfDiff struct {
	requiredStreamingVersion int64
	target                   qviews.DataVersion
	positive                 bm25Stats
	negative                 bm25Stats
	nextSealed               map[int64]*datapb.StreamingNodeBM25Resource
}

type materializationCall struct {
	requiredStreamingVersion int64
	target                   qviews.DataVersion
	ctx                      context.Context
	cancel                   context.CancelFunc
	done                     chan struct{}
	err                      error
}

type oracleRuntime struct {
	provider *Provider

	collectionID    int64
	vchannel        string
	partitionIDs    []int64
	loadInfoVersion uint64
	schema          *schemapb.CollectionSchema
	writeSchema     *schemapb.CollectionSchema // WAL frontier; read schema remains immutable.
	fieldIDs        []int64
	barrier         func(context.Context) error
	ctx             context.Context
	cancel          context.CancelFunc

	advanceMu                       sync.Mutex
	mu                              sync.RWMutex
	lazy                            bool
	closed                          bool
	currentVersion                  qviews.DataVersion
	currentRequiredStreamingVersion int64
	// Only replica snapshots can distinguish future flushes from missing seals.
	sealCoverageKnown          bool
	appliedSealedVersion       int64
	splitSealCoverageKnown     bool
	appliedSplitSealedVersion  qviews.DataVersion
	currentStats               bm25Stats
	currentSealed              map[int64]*datapb.StreamingNodeBM25Resource
	currentGrowing             map[int64]struct{}
	materialization            *materializationCall
	growingStore               *growingStatsStore
	splitSourceGrowingTimeTick uint64
	hasSplitSourceDrained      bool
	splitSourceDrainedVersion  qviews.DataVersion

	functionKey string // Owns the exact immutable schema and managed BM25 runners.
	closeOnce   sync.Once
}

type oracleInitialSplitState struct {
	hasDrained     bool
	drainedVersion qviews.DataVersion
	growingTick    uint64
}

func newOracleRuntimeWithSplitState(
	ctx context.Context,
	provider *Provider,
	walView walview.VChannelWALView,
	initialResources []*datapb.StreamingNodeBM25Resource,
	lazy bool,
	splitState oracleInitialSplitState,
) (*oracleRuntime, error) {
	lifetime, cancel := context.WithCancel(context.Background())
	keep := false
	defer func() {
		if !keep {
			cancel()
		}
	}()
	initialSplitTick := max(walView.BaseSplitSourceTimeTick, splitState.growingTick)
	if splitState.hasDrained && math.MaxUint64-1 > initialSplitTick {
		initialSplitTick = math.MaxUint64 - 1
	}
	r := &oracleRuntime{
		provider:                        provider,
		lazy:                            lazy,
		collectionID:                    walView.CollectionID,
		vchannel:                        walView.VChannel,
		partitionIDs:                    slices.Clone(walView.PartitionIDs),
		fieldIDs:                        loadFieldIDs(walView.RequiredFields),
		barrier:                         walView.ResourceEventBarrier,
		ctx:                             lifetime,
		cancel:                          cancel,
		loadInfoVersion:                 walView.LoadInfoVersion,
		schema:                          walView.Schema,
		currentVersion:                  walView.SegmentSnapshot.DataVersion,
		currentRequiredStreamingVersion: walView.RequiredStreamingVersion,
		growingStore:                    newGrowingStatsStore(walView.Schema, loadFieldIDs(walView.RequiredFields)),
		splitSourceGrowingTimeTick:      initialSplitTick,
		hasSplitSourceDrained:           splitState.hasDrained,
		splitSourceDrainedVersion:       splitState.drainedVersion,
	}
	defer func() {
		if !keep && r.functionKey != "" {
			function.GetManager().Release(r.collectionID, r.functionKey)
		}
	}()
	// Prepare before snapshot replay or live publication, including empty shards.
	// The oracle owns its registration independently of any individual View.
	if fields := newBM25StatsFromSchema(r.schema, r.fieldIDs); len(fields) > 0 {
		r.functionKey = "query-idf/" + strconv.FormatUint(oracleRunnerGeneration.Add(1), 10)
		if err := function.GetManager().Alloc(r.collectionID, r.functionKey, r.schema); err != nil {
			return nil, err
		}
		for fieldID := range fields {
			if _, err := function.GetManager().RunWithRunner(ctx, r.collectionID, r.functionKey, fieldID, func(function.FunctionRunner) error { return nil }); err != nil {
				return nil, err
			}
		}
	}
	r.writeSchema = walView.WriteSchema
	if r.writeSchema == nil {
		r.writeSchema = r.schema
	}
	if lazy {
		if err := r.loadInitialGrowing(ctx, walView); err != nil {
			return nil, err
		}
		keep = true
		return r, nil
	}

	r.currentStats = newBM25StatsFromSchema(walView.Schema, r.fieldIDs)
	sealed, err := r.indexResources(initialResources)
	if err != nil {
		return nil, err
	}
	loaded, err := provider.loadSealedContributions(ctx, sealed, r.currentStats)
	if err != nil {
		return nil, err
	}
	for field, stats := range loaded {
		r.currentStats[field] = stats
	}
	r.currentSealed = sealed
	if err := r.loadInitialGrowing(ctx, walView); err != nil {
		return nil, err
	}
	var growingStats map[int64]bm25Stats
	r.currentGrowing, growingStats = r.growingStore.selectForDataVersion(
		walView.SegmentSnapshot.DataVersion,
		r.currentSealed,
		nil,
	)
	for _, stats := range growingStats {
		r.currentStats.merge(stats)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.growingStore.cleanup(r.currentVersion, r.currentGrowing, r.splitSourceGrowingTimeTick, r.hasSplitSourceDrained)
	keep = true
	return r, nil
}

func (r *oracleRuntime) loadInitialGrowing(ctx context.Context, walView walview.VChannelWALView) error {
	for _, segment := range walView.SegmentSnapshot.Segments {
		if !r.includesPartition(segment.PartitionID) {
			continue
		}
		r.growingStore.registerSegment(segment.SegmentID, segment.PartitionID, segment.Assignment.GetStat().GetCreateSegmentTimeTick())
		segStats := r.growingStore.segments[segment.SegmentID]
		if segStats != nil {
			segStats.fromSplitSource = segment.FromSplitSource
			segStats.replaySkipThrough = segment.Assignment.GetCheckpointTimeTick()
		}
		if err := r.collectPersistedGrowingStats(ctx, segment); err != nil {
			return err
		}
		for _, raw := range segment.Data.InsertMessages {
			skipThrough := uint64(0)
			if segStats != nil {
				skipThrough = segStats.replaySkipThrough
			}
			if err := walview.ForEachSegmentInsertMessage(ctx, raw, segment.SegmentID, func(insert walview.SegmentInsertMessage) error {
				if insert.TimeTick <= skipThrough {
					return nil
				}
				stats, err := r.collectInsertStatsForWriteSchema(ctx, segment.Schema, insert)
				if err != nil {
					return err
				}
				return r.growingStore.appendInsert(insert, stats)
			}); err != nil {
				return err
			}
		}
		if segStats != nil && segment.FromSplitSource &&
			walView.BaseSplitSourceTimeTick > segStats.replaySkipThrough &&
			walView.BaseSplitSourceTimeTick < math.MaxUint64-1 {
			segStats.replaySkipThrough = walView.BaseSplitSourceTimeTick
		}
		if segment.SealedAtDataVersion != nil {
			if segStats != nil {
				segStats.flushed = true
				if ckpt := max(segment.Assignment.GetCheckpointTimeTick(), segment.FlushTimeTick); ckpt > segStats.flushTimeTick {
					segStats.flushTimeTick = ckpt
				}
			}
			r.growingStore.markSealed(segment.SegmentID, qviews.FromProtoDataVersion(segment.SealedAtDataVersion))
		} else if segment.Flushed || segment.FlushTimeTick > 0 {
			r.growingStore.markFlushedAt(segment.SegmentID, segment.FlushTimeTick)
		}
	}
	for _, flushed := range walView.SegmentSnapshot.FlushedSegments {
		if !r.includesPartition(flushed.PartitionID) {
			continue
		}
		segStats := r.growingStore.getOrCreateSegment(flushed.SegmentID, flushed.PartitionID)
		segStats.flushed = true
		segStats.fromSplitSource = segStats.fromSplitSource || flushed.FromSplitSource
		if flushed.FlushTimeTick > segStats.flushTimeTick {
			segStats.flushTimeTick = flushed.FlushTimeTick
		}
		if flushed.FlushTimeTick > segStats.replaySkipThrough {
			segStats.replaySkipThrough = flushed.FlushTimeTick
		}
		if flushed.FromSplitSource &&
			walView.BaseSplitSourceTimeTick > segStats.replaySkipThrough &&
			walView.BaseSplitSourceTimeTick < math.MaxUint64-1 {
			segStats.replaySkipThrough = walView.BaseSplitSourceTimeTick
		}
		r.growingStore.markSealed(flushed.SegmentID, flushed.SealedAtDataVersion)
	}
	if r.hasSplitSourceDrained {
		r.growingStore.markSplitSourceDrained(r.splitSourceDrainedVersion)
	}
	return nil
}

func (r *oracleRuntime) collectPersistedGrowingStats(ctx context.Context, segment walview.VisibleSegment) error {
	if r.provider.chunkManager == nil || segment.Data.PersistedStorage == nil {
		return nil
	}
	stats := newBM25StatsFromSchema(r.schema, r.fieldIDs)
	resource := &datapb.StreamingNodeBM25Resource{
		SegmentId:      segment.SegmentID,
		StorageVersion: storage.StorageV2,
		ManifestPath:   segment.Data.PersistedStorage.GetManifestPath(),
	}
	if resource.ManifestPath != "" {
		resource.StorageVersion = storage.StorageV3
	}
	for _, binlogs := range segment.Data.PersistedStorage.GetBinlogs() {
		resource.Bm25Binlogs = append(resource.Bm25Binlogs, binlogs.GetBm25Binlog()...)
	}
	// StorageV3 keeps BM25 paths in the manifest rather than explicit binlogs.
	loaded, err := loadSealedSegmentStats(ctx, r.provider.chunkManager, resource, stats)
	if err != nil {
		return err
	}
	stats.merge(loaded)
	r.growingStore.appendStats(segment.SegmentID, segment.PartitionID, stats)
	return nil
}

func (r *oracleRuntime) BuildIDF(ctx context.Context, _ qviews.DataVersion, fieldID int64, tfs *schemapb.SparseFloatArray) ([][]byte, float64, error) {
	results, err := r.BuildIDFBatch(ctx, []queryresource.IDFRequest{{FieldID: fieldID, TFs: tfs}})
	if err != nil {
		return nil, 0, err
	}
	return results[0].Vectors, results[0].Avgdl, nil
}

func (r *oracleRuntime) PrepareDataVersion(ctx context.Context, target qviews.DataVersion) error {
	return r.prepareDataVersion(ctx, target, 0)
}

func (r *oracleRuntime) prepareDataVersion(ctx context.Context, target qviews.DataVersion, requiredStreamingVersion int64) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	defer stop()
	defer cancel()
	if !r.advanceMu.TryLock() {
		return nodescheduler.ErrDelay
	}
	defer r.advanceMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return context.Canceled
	}
	if !target.GT(r.currentVersion) {
		var stale *materializationCall
		if target.EQ(r.currentVersion) && requiredStreamingVersion > r.currentRequiredStreamingVersion {
			r.currentRequiredStreamingVersion = requiredStreamingVersion
			if call := r.materialization; r.lazy && r.currentStats == nil && call != nil && call.requiredStreamingVersion < requiredStreamingVersion {
				stale = call
			}
		}
		r.mu.Unlock()
		if stale != nil {
			stale.cancel()
		}
		return nil
	}
	if r.lazy && r.currentStats == nil {
		if err := ctx.Err(); err != nil {
			r.mu.Unlock()
			return err
		}
		call := r.materialization
		r.currentVersion = target
		requiredStreamingVersion = max(r.currentRequiredStreamingVersion, requiredStreamingVersion)
		r.currentRequiredStreamingVersion = requiredStreamingVersion
		r.currentGrowing = nil
		r.growingStore.cleanup(target, nil, r.splitSourceGrowingTimeTick, r.hasSplitSourceDrained)
		r.mu.Unlock()
		if call != nil && (!call.target.EQ(target) || call.requiredStreamingVersion < requiredStreamingVersion) {
			call.cancel()
		}
		return nil
	}
	r.mu.Unlock()
	diff, err := r.computeDiff(ctx, target, requiredStreamingVersion)
	if err != nil {
		return err
	}
	return r.commitDiff(ctx, diff)
}

func (r *oracleRuntime) ensureMaterialized(ctx context.Context) (retErr error) {
	timer := bm25Materialized.Begin()
	defer timer.EndError(&retErr)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return context.Canceled
		}
		if r.currentStats != nil {
			r.mu.Unlock()
			return nil
		}
		call := r.materialization
		shared := call != nil
		if call == nil {
			materializationCtx, cancel := context.WithCancel(r.ctx)
			call = &materializationCall{
				target:                   r.currentVersion,
				requiredStreamingVersion: r.currentRequiredStreamingVersion,
				ctx:                      materializationCtx,
				cancel:                   cancel,
				done:                     make(chan struct{}),
			}
			r.materialization = call
			go func() {
				defer cancel()
				_ = r.materialize(call) // The deferred completion publishes the error to waiters.
			}()
		}
		r.mu.Unlock()

		// Only a caller joining another caller's materialization records a shared wait.
		var waitTimer stage.Timer
		if shared {
			waitTimer = bm25SharedWait.Begin()
		}
		select {
		case <-call.done:
			waitTimer.End(call.err)
			if err := ctx.Err(); err != nil {
				return err
			}
			r.mu.RLock()
			targetChanged := !r.currentVersion.EQ(call.target) || r.currentRequiredStreamingVersion != call.requiredStreamingVersion
			r.mu.RUnlock()
			if targetChanged {
				continue
			}
			return call.err
		case <-ctx.Done():
			waitTimer.End(ctx.Err())
			return ctx.Err()
		}
	}
}

func (r *oracleRuntime) materialize(call *materializationCall) (resultErr error) {
	defer func() {
		r.mu.Lock()
		call.err = resultErr
		if r.materialization == call {
			r.materialization = nil
		}
		close(call.done)
		r.mu.Unlock()
	}()
	resources, err := r.provider.getSealedBM25Resources(
		call.ctx,
		r.collectionID,
		r.vchannel,
		call.target,
		r.partitionIDs,
		r.loadInfoVersion,
	)
	if err != nil {
		return merr.Wrapf(err, "get sealed BM25 resources for data version %s", call.target.String())
	}
	stats := newBM25StatsFromSchema(r.schema, r.fieldIDs)
	sealed, err := r.indexResources(resources)
	if err != nil {
		return err
	}
	loaded, err := r.provider.loadSealedContributions(call.ctx, sealed, stats)
	if err != nil {
		return merr.Wrapf(err, "load sealed BM25 stats for data version %s", call.target.String())
	}
	for field, value := range loaded {
		stats[field] = value
	}
	if r.barrier != nil {
		if err := r.barrier(call.ctx); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.materialization != call || r.currentStats != nil || !r.currentVersion.EQ(call.target) ||
		r.currentRequiredStreamingVersion != call.requiredStreamingVersion {
		if err := call.ctx.Err(); err != nil {
			return err
		}
		return context.Canceled
	}
	if r.sealCoverageKnown && r.appliedSealedVersion < call.requiredStreamingVersion {
		return merr.WrapErrServiceNotReadyMsg("BM25 shard seal sync is pending for streaming version %d", call.requiredStreamingVersion)
	}
	splitCovered := r.splitSealCoveredAtLocked(call.target)
	for id, segment := range r.growingStore.segments {
		_, sealedHere := sealed[id]
		if segment.sealedAt == nil && (sealedHere || (segment.flushed && ((segment.fromSplitSource && !splitCovered) || (!segment.fromSplitSource && !r.sealCoverageKnown)))) {
			return merr.WrapErrServiceNotReadyMsg("BM25 segment %d final commit is pending", id)
		}
	}
	growing, growingStats := r.growingStore.selectForDataVersion(call.target, sealed, nil)
	for _, segmentStats := range growingStats {
		stats.merge(segmentStats)
	}
	if err := call.ctx.Err(); err != nil {
		return err
	}
	r.currentStats = stats
	r.currentSealed = sealed
	r.currentGrowing = growing
	r.growingStore.cleanup(call.target, growing, r.splitSourceGrowingTimeTick, r.hasSplitSourceDrained)
	return nil
}

func (r *oracleRuntime) splitSealCoveredAtLocked(target qviews.DataVersion) bool {
	return (r.hasSplitSourceDrained && target.GTE(r.splitSourceDrainedVersion)) ||
		(r.splitSealCoverageKnown && r.appliedSplitSealedVersion.GTE(target))
}

func (r *oracleRuntime) ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return nil
	}
	if event.SplitSourceDrained != nil {
		r.applySplitSourceDrained(event.SplitSourceDrained.DataVersion)
		return nil
	}
	if event.QueryBarrier != nil {
		if event.FromSplitSource {
			r.advanceSplitSourceTimeTick(event.QueryBarrier.TimeTick)
		}
		return nil
	}
	if event.Message != nil {
		if event.FromSplitSource {
			if err := r.applyLiveMessageWithSource(ctx, event.Message, true); err != nil {
				return err
			}
			r.advanceSplitSourceTimeTick(event.Message.TimeTick())
			return nil
		}
		return r.applyLiveMessage(ctx, event.Message)
	}
	if event.SegmentSealed != nil {
		r.applySegmentSealedEvent(*event.SegmentSealed, event.FromSplitSource)
	}
	if event.SealedVersionCovered != nil {
		r.applySealedVersionCovered(event.SealedVersionCovered.StreamingVersion)
	}
	if event.SplitSourceCovered != nil {
		r.applySplitSourceCovered(event.SplitSourceCovered.DataVersion)
	}
	return nil
}

func (r *oracleRuntime) applySealedVersionCovered(version int64) {
	r.mu.Lock()
	r.sealCoverageKnown = true
	r.appliedSealedVersion = max(r.appliedSealedVersion, version)
	r.mu.Unlock()
}

func (r *oracleRuntime) applySplitSourceCovered(version qviews.DataVersion) {
	r.mu.Lock()
	if !r.splitSealCoverageKnown || version.GT(r.appliedSplitSealedVersion) {
		r.splitSealCoverageKnown = true
		r.appliedSplitSealedVersion = version
	}
	r.mu.Unlock()
}

// The old oracle keeps its historical contributions after a function is
// dropped, but must not require new writes to contain the removed input/output.
// The resource dispatcher orders schema changes and inserts on each VChannel.
func (r *oracleRuntime) collectLiveInsertStats(ctx context.Context, insert walview.SegmentInsertMessage) (bm25Stats, error) {
	r.mu.RLock()
	writeSchema := r.writeSchema
	r.mu.RUnlock()
	return r.collectInsertStatsForWriteSchema(ctx, writeSchema, insert)
}

func (r *oracleRuntime) collectInsertStatsForWriteSchema(ctx context.Context, writeSchema *schemapb.CollectionSchema, insert walview.SegmentInsertMessage) (bm25Stats, error) {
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

func (r *oracleRuntime) applyLiveMessage(ctx context.Context, msg message.ImmutableMessage) error {
	return r.applyLiveMessageWithSource(ctx, msg, false)
}

func (r *oracleRuntime) applyLiveMessageWithSource(ctx context.Context, msg message.ImmutableMessage, fromSplitSource bool) error {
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
		if existing := r.growingStore.segments[segmentID]; existing != nil && existing.shouldSkipFlushedReplay(msg.TimeTick()) {
			if fromSplitSource {
				existing.fromSplitSource = true
			}
			if existing.partitionID == 0 {
				existing.partitionID = partitionID
			}
			r.mu.Unlock()
			return nil
		}
		if fromSplitSource && r.hasSplitSourceDrained {
			r.mu.Unlock()
			return nil
		}
		r.growingStore.registerSegment(segmentID, partitionID, msg.TimeTick())
		if fromSplitSource {
			if seg := r.growingStore.segments[segmentID]; seg != nil {
				seg.fromSplitSource = true
			}
		}
		if r.currentStats != nil {
			_, sealed := r.currentSealed[segmentID]
			if _, ok := r.currentGrowing[segmentID]; !ok {
				if !sealed {
					r.currentGrowing[segmentID] = struct{}{}
				}
			}
		}
		r.mu.Unlock()
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeTxn:
		match := func(assignment *messagespb.PartitionSegmentAssignment) bool {
			return r.includesPartition(assignment.GetPartitionId())
		}
		return walview.ForEachInsertMessageMatching(ctx, msg, match, func(insert walview.SegmentInsertMessage) error {
			segmentID := insert.Assignment.GetSegmentAssignment().GetSegmentId()
			r.mu.RLock()
			existing := r.growingStore.segments[segmentID]
			skip := (existing != nil && existing.shouldSkipFlushedReplay(insert.TimeTick)) || (fromSplitSource && r.hasSplitSourceDrained)
			r.mu.RUnlock()
			if skip {
				return nil
			}
			stats, err := r.collectLiveInsertStats(ctx, insert)
			if err != nil {
				return err
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if fromSplitSource && r.hasSplitSourceDrained {
				return nil
			}
			if seg := r.growingStore.segments[segmentID]; seg != nil && seg.shouldSkipFlushedReplay(insert.TimeTick) {
				if fromSplitSource {
					seg.fromSplitSource = true
				}
				return nil
			}
			if err := r.growingStore.appendInsert(insert, stats); err != nil {
				return err
			}
			if fromSplitSource {
				if seg := r.growingStore.segments[segmentID]; seg != nil {
					seg.fromSplitSource = true
				}
			}
			if r.currentStats != nil {
				if _, sealed := r.currentSealed[segmentID]; !sealed {
					r.currentGrowing[segmentID] = struct{}{}
					r.currentStats.merge(stats)
				}
			}
			return nil
		})
	case message.MessageTypeManualFlush, message.MessageTypeFlushAll, message.MessageTypeAlterWAL, message.MessageTypeCreateSnapshot:
		r.mu.Lock()
		for id, segment := range r.growingStore.segments {
			if !segment.fromSplitSource && segment.createTimeTick < msg.TimeTick() {
				r.growingStore.markFlushedAt(id, msg.TimeTick())
			}
		}
		r.mu.Unlock()
	case message.MessageTypeFlush:
		r.mu.Lock()
		segID := message.MustAsImmutableFlushMessageV2(msg).Header().GetSegmentId()
		if fromSplitSource {
			if seg := r.growingStore.segments[segID]; seg != nil {
				seg.fromSplitSource = true
			}
		}
		r.growingStore.markFlushedAt(segID, msg.TimeTick())
		r.mu.Unlock()
	}
	return nil
}

func (r *oracleRuntime) applySegmentSealedEvent(ev walview.SegmentSealedEvent, eventFromSplitSource bool) {
	if ev.SegmentID == 0 {
		return
	}
	fromSplitSource := ev.FromSplitSource || eventFromSplitSource
	r.mu.Lock()
	seg, exists := r.growingStore.segments[ev.SegmentID]
	if !exists {
		if !fromSplitSource {
			r.mu.Unlock()
			return
		}
		seg = r.growingStore.getOrCreateSegment(ev.SegmentID, 0)
		seg.flushed = true
	} else if fromSplitSource || ev.FlushTimeTick > 0 {
		seg.flushed = true
	}
	if fromSplitSource {
		seg.fromSplitSource = true
	}
	if ev.FlushTimeTick > seg.flushTimeTick {
		seg.flushTimeTick = ev.FlushTimeTick
	}
	if ev.FlushTimeTick > seg.replaySkipThrough {
		seg.replaySkipThrough = ev.FlushTimeTick
	}
	r.growingStore.markSealed(ev.SegmentID, ev.SealedAtDataVersion)
	r.growingStore.cleanup(r.currentVersion, r.currentGrowing, r.splitSourceGrowingTimeTick, r.hasSplitSourceDrained)
	r.mu.Unlock()
}

func (r *oracleRuntime) advanceSplitSourceTimeTick(tick uint64) {
	if tick == 0 {
		return
	}
	r.mu.Lock()
	if tick > r.splitSourceGrowingTimeTick {
		r.splitSourceGrowingTimeTick = tick
		r.growingStore.cleanup(r.currentVersion, r.currentGrowing, r.splitSourceGrowingTimeTick, r.hasSplitSourceDrained)
	}
	r.mu.Unlock()
}

func (r *oracleRuntime) applySplitSourceDrained(drainedAt qviews.DataVersion) {
	r.mu.Lock()
	if !r.hasSplitSourceDrained || r.splitSourceDrainedVersion.GT(drainedAt) {
		r.hasSplitSourceDrained = true
		r.splitSourceDrainedVersion = drainedAt
	}
	if math.MaxUint64-1 > r.splitSourceGrowingTimeTick {
		r.splitSourceGrowingTimeTick = math.MaxUint64 - 1
	}
	r.growingStore.markSplitSourceDrained(r.splitSourceDrainedVersion)
	if r.currentStats != nil && len(r.currentGrowing) > 0 {
		var negative bm25Stats
		for id := range r.currentGrowing {
			seg := r.growingStore.segments[id]
			if seg != nil && seg.fromSplitSource && seg.sealedAt != nil && !seg.sealedAt.GT(r.currentVersion) {
				if negative == nil {
					negative = make(bm25Stats)
				}
				negative.merge(seg.stats)
				delete(r.currentGrowing, id)
			}
		}
		for field, rem := range negative {
			if stats := r.currentStats[field]; stats != nil && rem != nil {
				stats.ApplyDelta(storage.NewBM25Stats(), rem)
			}
		}
	}
	r.growingStore.cleanup(r.currentVersion, r.currentGrowing, r.splitSourceGrowingTimeTick, r.hasSplitSourceDrained)
	r.mu.Unlock()
}

func (r *oracleRuntime) Close() {
	r.closeOnce.Do(func() {
		defer func() {
			if r.functionKey != "" {
				function.GetManager().Release(r.collectionID, r.functionKey)
			}
		}()
		r.mu.Lock()
		r.closed = true
		r.cancel()
		call := r.materialization
		r.mu.Unlock()
		if call != nil {
			<-call.done
		}
		r.advanceMu.Lock()
		defer r.advanceMu.Unlock()
		r.mu.Lock()
		defer r.mu.Unlock()
		r.currentStats = nil
		r.currentSealed = nil
		r.currentGrowing = nil
		r.growingStore.segments = nil
	})
}

// sameSealedResource reports whether two descriptors name the same sealed
// statistics. Manifest paths compare by revision: DataCoord spells a revision
// with its recorded manifest size only while it is the segment's current one.
func sameSealedResource(a, b *datapb.StreamingNodeBM25Resource) bool {
	if a == nil || b == nil || a.GetManifestPath() == b.GetManifestPath() {
		return proto.Equal(a, b)
	}
	if !packed.SameManifestPath(a.GetManifestPath(), b.GetManifestPath()) {
		return false
	}
	respelled := proto.Clone(b).(*datapb.StreamingNodeBM25Resource)
	respelled.ManifestPath = a.GetManifestPath()
	return proto.Equal(a, respelled)
}

func (r *oracleRuntime) computeDiff(ctx context.Context, target qviews.DataVersion, requiredStreamingVersion int64) (*idfDiff, error) {
	resources, err := r.provider.getSealedBM25Resources(ctx, r.collectionID, r.vchannel, target, r.partitionIDs, r.loadInfoVersion)
	if err != nil {
		return nil, err
	}
	next, err := r.indexResources(resources)
	if err != nil {
		return nil, err
	}
	r.mu.RLock()
	current := r.currentSealed
	r.mu.RUnlock()
	added, removed := make(map[int64]*datapb.StreamingNodeBM25Resource), make(map[int64]*datapb.StreamingNodeBM25Resource)
	for id, resource := range current {
		if !sameSealedResource(resource, next[id]) {
			removed[id] = resource
		}
	}
	for id, resource := range next {
		if !sameSealedResource(resource, current[id]) {
			added[id] = resource
		}
	}
	fields := newBM25StatsFromSchema(r.schema, r.fieldIDs)
	negative, err := r.provider.loadSealedContributions(ctx, removed, fields)
	if err != nil {
		return nil, err
	}
	positive, err := r.provider.loadSealedContributions(ctx, added, fields)
	if err != nil {
		return nil, err
	}
	return &idfDiff{
		target: target, requiredStreamingVersion: requiredStreamingVersion,
		positive: positive, negative: negative, nextSealed: next,
	}, nil
}

func (r *oracleRuntime) commitDiff(ctx context.Context, diff *idfDiff) error {
	if r.barrier != nil {
		if err := r.barrier(ctx); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !diff.target.GT(r.currentVersion) {
		return nil
	}
	if r.sealCoverageKnown && r.appliedSealedVersion < diff.requiredStreamingVersion {
		return nodescheduler.ErrDelay
	}
	splitCovered := r.splitSealCoveredAtLocked(diff.target)
	for id, segment := range r.growingStore.segments {
		_, sealed := diff.nextSealed[id]
		if segment.sealedAt == nil && (sealed || (segment.flushed && ((segment.fromSplitSource && !splitCovered) || (!segment.fromSplitSource && !r.sealCoverageKnown)))) {
			return nodescheduler.ErrDelay
		}
	}
	nextGrowing, growingStats := r.growingStore.selectForDataVersion(diff.target, diff.nextSealed, r.currentGrowing)
	for id := range r.currentGrowing {
		if _, ok := nextGrowing[id]; !ok {
			diff.negative.merge(growingStats[id])
		}
	}
	for id := range nextGrowing {
		if _, ok := r.currentGrowing[id]; !ok {
			diff.positive.merge(growingStats[id])
		}
	}
	// Validate all fields before changing any part of the aggregate.
	for field, stats := range r.currentStats {
		if err := stats.ValidateDelta(diff.positive.getOrCreate(field), diff.negative.getOrCreate(field)); err != nil {
			return err
		}
	}
	for field, stats := range r.currentStats {
		stats.ApplyDelta(diff.positive[field], diff.negative[field])
	}
	r.currentVersion, r.currentSealed, r.currentGrowing = diff.target, diff.nextSealed, nextGrowing
	r.currentRequiredStreamingVersion = max(r.currentRequiredStreamingVersion, diff.requiredStreamingVersion)
	r.growingStore.cleanup(r.currentVersion, r.currentGrowing, r.splitSourceGrowingTimeTick, r.hasSplitSourceDrained)
	return nil
}

func (p *Provider) getSealedBM25Resources(ctx context.Context, collectionID int64, vchannel string, version qviews.DataVersion, partitions []int64, loadInfo uint64) ([]*datapb.StreamingNodeBM25Resource, error) {
	response, err := p.fetchResources(ctx, collectionID, vchannel, version, partitions, loadInfo)
	if err != nil {
		return nil, err
	}
	return response.GetBm25Resources(), nil
}

func (r *oracleRuntime) includesPartition(id int64) bool {
	return r.partitionIDs == nil || slices.Contains(r.partitionIDs, id)
}

// BuildIDF deliberately ignores the query DataVersion: all views share the
// latest successfully published aggregate.
func (r *oracleRuntime) BuildIDFBatch(ctx context.Context, requests []queryresource.IDFRequest) ([]queryresource.IDFResult, error) {
	if err := r.ensureMaterialized(ctx); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return nil, context.Canceled
	}
	results := make([]queryresource.IDFResult, len(requests))
	for i, req := range requests {
		stats, ok := r.currentStats[req.FieldID]
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("BM25 field %d not found in oracle", req.FieldID)
		}
		result := &results[i]
		result.Avgdl = stats.GetAvgdl()
		// An empty latest corpus does not imply an older query view is empty.
		if result.Avgdl <= 0 {
			result.Avgdl = 1
		}
		for _, tf := range req.TFs.GetContents() {
			result.Vectors = append(result.Vectors, stats.BuildIDF(tf))
		}
	}
	return results, nil
}

// Preparing a query view requests refresh, but never builds a versioned oracle.
func (r *oracleRuntime) indexResources(resources []*datapb.StreamingNodeBM25Resource) (map[int64]*datapb.StreamingNodeBM25Resource, error) {
	indexed := make(map[int64]*datapb.StreamingNodeBM25Resource, len(resources))
	for _, resource := range resources {
		if resource == nil {
			return nil, merr.WrapErrDataIntegrityMsg("nil sealed BM25 resource")
		}
		if !r.includesPartition(resource.GetPartitionId()) {
			continue
		}
		id := resource.GetSegmentId()
		if _, ok := indexed[id]; ok {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate sealed BM25 resource for segment %d", id)
		}
		indexed[id] = proto.Clone(resource).(*datapb.StreamingNodeBM25Resource)
	}
	return indexed, nil
}

func (p *Provider) fetchResources(ctx context.Context, collectionID int64, vchannel string, version qviews.DataVersion, partitions []int64, loadInfo uint64) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
	response, err := p.client.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: collectionID, Vchannel: vchannel, DataVersion: version.IntoProto(), PartitionIds: partitions, LoadInfoVersion: loadInfo,
	})
	if err := merr.CheckRPCCall(response, err); err != nil {
		return nil, err
	}
	if err := validateResourceResponseFor(collectionID, vchannel, version, response); err != nil {
		return nil, err
	}
	return response, nil
}

var (
	bm25Materialized = stage.New("streamingNode", "bm25_stats", "ensure_materialized")
	bm25SharedWait   = stage.New("streamingNode", "bm25_stats", "shared_wait")
)
