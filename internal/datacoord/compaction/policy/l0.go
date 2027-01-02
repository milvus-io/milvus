package policy

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/samber/lo"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Chooses qualified L0 segments to do L0 compaction
type L0CompactionPolicy struct {
	Meta *meta.Meta

	ActiveCollections *activeCollections
	allocator         allocator.Allocator
}

// Ensure l0CompactionPolicy implements CompactionPolicy interface
var _ CompactionPolicy = (*L0CompactionPolicy)(nil)

func NewL0CompactionPolicy(mt *meta.Meta, allocator allocator.Allocator) *L0CompactionPolicy {
	return &L0CompactionPolicy{
		Meta:              mt,
		ActiveCollections: newActiveCollections(),
		allocator:         allocator,
	}
}

func (policy *L0CompactionPolicy) Enable() bool {
	return Params.DataCoordCfg.EnableAutoCompaction.GetAsBool()
}

func (policy *L0CompactionPolicy) Name() string {
	return "L0Compaction"
}

// Notify policy to record the active updated(when adding a new L0 segment) collections.
func (policy *L0CompactionPolicy) OnCollectionUpdate(collectionID int64) {
	policy.ActiveCollections.Record(collectionID)
}

func (policy *L0CompactionPolicy) Trigger(ctx context.Context) (events map[CompactionTriggerType][]view.CompactionView, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var pendingUpdates map[int64]typeutil.Set[string]
	if !Params.ProxyCfg.PKUpdateEnabled.GetAsBool() {
		pendingUpdates = make(map[int64]typeutil.Set[string])
	}
	latestCollSegs := policy.Meta.GetCompactableSegmentGroupByCollection(pendingUpdates)

	// 1. Get active collections
	activeColls := policy.ActiveCollections.GetActiveCollections()

	// 2. Idle collections  = all collections - active collections
	missCached, idleColls := lo.Difference(activeColls, lo.Keys(latestCollSegs))
	policy.ActiveCollections.ClearMissCached(missCached...)

	idleCollsSet := typeutil.NewUniqueSet(idleColls...)
	candidates := make(map[int64][]*meta.SegmentInfo)
	newTriggerID, err := policy.allocator.AllocID(ctx)
	if err != nil {
		mlog.Warn(ctx, "fail to allocate triggerID to trigger l0 compaction", mlog.Err(err))
		return nil, err
	}
	events = make(map[CompactionTriggerType][]view.CompactionView)
	for collID, segments := range latestCollSegs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		collection := policy.Meta.GetCollection(collID)
		if collection == nil || HasPendingTruncateOrSnapshot(collID) {
			continue
		}
		if collection.IsExternal() {
			mlog.Info(ctx, "skip l0 compaction for external collection", mlog.FieldCollectionID(collID))
			continue
		}

		policy.ActiveCollections.Read(collID)
		if len(segments) == 0 {
			continue
		}
		candidates[collID] = segments
	}
	views, err := policy.groupL0Views(ctx, candidates, idleCollsSet, newTriggerID, false, pendingUpdates)
	if err != nil {
		return nil, err
	}
	for _, v := range views {
		kind := TriggerTypeLevelZeroViewChange
		if idleCollsSet.Contain(v.GetGroupLabel().CollectionID) {
			kind = TriggerTypeLevelZeroViewIDLE
		}
		events[kind] = append(events[kind], v)
	}
	return events, err
}

func (policy *L0CompactionPolicy) TriggerOneCollection(ctx context.Context, collectionID int64) ([]view.CompactionView, int64, error) {
	log := mlog.With(mlog.FieldCollectionID(collectionID))
	log.Info(ctx, "start trigger collection l0 compaction")
	if HasPendingTruncateOrSnapshot(collectionID) {
		return nil, 0, nil
	}
	collection := policy.Meta.GetCollection(collectionID)
	if collection == nil {
		log.Warn(ctx, "collection not found in meta")
		return nil, 0, merr.WrapErrCollectionNotLoaded(collectionID, "collection not found")
	}
	if collection.IsExternal() {
		log.Info(ctx, "skip trigger l0 compaction for external collection")
		return nil, 0, nil
	}
	allL0Segments := policy.Meta.SelectSegments(ctx, meta.WithCollection(collectionID), meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
		return meta.IsSegmentHealthy(segment) &&
			meta.IsFlushed(segment) &&
			!segment.IsCompacting && // not compacting now
			!segment.GetIsImporting() && // not importing now
			segment.GetLevel() == datapb.SegmentLevel_L0
	}))

	if len(allL0Segments) == 0 {
		return nil, 0, nil
	}

	newTriggerID, err := policy.allocator.AllocID(ctx)
	if err != nil {
		log.Warn(ctx, "fail to allocate triggerID for l0 compaction", mlog.Err(err))
		return nil, 0, err
	}
	views, err := policy.groupL0Views(ctx, map[int64][]*meta.SegmentInfo{collectionID: allL0Segments}, typeutil.NewUniqueSet(collectionID), newTriggerID, true, nil)
	return views, newTriggerID, err
}

func (policy *L0CompactionPolicy) GroupL0ViewsByPartChan(collectionID UniqueID, levelZeroSegments []*view.SegmentView, triggerID UniqueID) []view.CompactionView {
	partChanView := make(map[string]*view.LevelZeroCompactionView) // "part-chan" as key
	for _, segView := range levelZeroSegments {
		key := segView.Label.Key()
		if _, ok := partChanView[key]; !ok {
			earliestGrowingStartPos := policy.Meta.GetEarliestStartPositionOfGrowingSegments(segView.Label.CollectionID, segView.Label.PartitionID, segView.Label.Channel)
			partChanView[key] = &view.LevelZeroCompactionView{
				Label:           segView.Label,
				L0Segments:      []*view.SegmentView{},
				LatestDeletePos: earliestGrowingStartPos,
				TriggerID:       triggerID,
			}
		}

		l0View := partChanView[key]
		// Only choose segments with position less than or equal to the earliest growing segment position
		if segView.DmlPos.GetTimestamp() <= l0View.LatestDeletePos.GetTimestamp() {
			l0View.Append(segView)
		}
	}

	return lo.Map(lo.Values(partChanView), func(cv *view.LevelZeroCompactionView, _ int) view.CompactionView {
		return cv
	})
}

// Only idle and manual triggers bypass the minimum size and file count.
func shouldTriggerL0(segments []*meta.SegmentInfo) bool {
	var size, count int64
	for _, segment := range segments {
		stats := segment.EnsureStats()
		count += stats.GetDeltaBinlogCount()
		size += stats.GetDeltaBinlogSize()
	}
	return count >= Params.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMinNum.GetAsInt64() ||
		size >= Params.DataCoordCfg.LevelZeroCompactionTriggerMinSize.GetAsInt64()
}

func (policy *L0CompactionPolicy) groupL0Views(ctx context.Context, candidates map[int64][]*meta.SegmentInfo, forced typeutil.UniqueSet, triggerID int64, manual bool, pendingUpdates map[int64]typeutil.Set[string]) ([]view.CompactionView, error) {
	var result []view.CompactionView
	enabled := Params.ProxyCfg.PKUpdateEnabled.GetAsBool()
	pending := make(map[string]int64)
	for collection, segments := range candidates {
		if !enabled && pendingUpdates != nil {
			if blocked := pendingUpdates[collection]; len(blocked) > 0 {
				segments = lo.Filter(segments, func(s *meta.SegmentInfo, _ int) bool {
					return !blocked.Contain(s.GetInsertChannel())
				})
				for channel := range blocked {
					mlog.RatedWarn(ctx, 1, "deferring L0 compaction with pending updates while PK update is disabled", mlog.FieldVChannel(channel))
				}
			}
			result = append(result, policy.GroupL0ViewsByPartChan(collection, view.GetViewsByInfo(segments...), triggerID)...)
			continue
		}
		for channel, group := range lo.GroupBy(segments, func(s *meta.SegmentInfo) string { return s.GetInsertChannel() }) {
			if !enabled {
				if policy.Meta.HasPendingL0Updates(collection, channel) {
					mlog.RatedWarn(ctx, 1, "deferring L0 compaction with pending updates while PK update is disabled", mlog.FieldVChannel(channel))
					continue
				}
				result = append(result, policy.GroupL0ViewsByPartChan(collection, view.GetViewsByInfo(group...), triggerID)...)
			} else if forced.Contain(collection) || shouldTriggerL0(group) {
				pending[channel] = collection
			}
		}
	}
	if len(pending) == 0 || policy.Meta.StreamingNodeCatalog == nil {
		return result, ctx.Err()
	}

	bases, err := policy.Meta.StreamingNodeCatalog.GetVChannelBases(ctx, lo.Keys(pending))
	if err != nil {
		return nil, err
	}
	for channel, collection := range pending {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		base := bases[channel]
		m0 := base.GetTransformMaterializedTimeTick()
		if m0 == 0 || base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_DROPPED {
			continue
		}
		// Re-read live L0s after capturing M. Reserved inputs must not create a hole.
		live := policy.Meta.SelectSegments(ctx, meta.WithChannel(channel), meta.SegmentFilterFunc(func(s *meta.SegmentInfo) bool {
			return s.GetCollectionID() == collection && meta.IsSegmentHealthy(s) && s.GetLevel() == datapb.SegmentLevel_L0
		}))
		groups := make(map[int64][]*meta.SegmentInfo)
		blocked := make(map[int64]bool)
		all, crossesM := false, false
		for _, s := range live {
			start, end := meta.SegmentEffectiveTs(s.SegmentInfo), meta.SegmentEffectiveDmlTs(s.SegmentInfo)
			// Check file bounds before skipping even a future segment.
			validRanges := validL0DeltaRanges(ctx, s, start, end)
			if validRanges && !s.GetIsImporting() && start > m0 && end >= start {
				continue
			}
			part := s.GetPartitionID()
			if part != common.AllPartitionsID && part <= 0 {
				blocked[common.AllPartitionsID] = true
				break
			}
			all = all || part == common.AllPartitionsID
			if !validRanges || start == 0 || end < start || !meta.IsFlushed(s) || s.IsCompacting || s.GetIsImporting() {
				blocked[part] = true
				continue
			}
			crossesM = crossesM || end > m0
			groups[part] = append(groups[part], s)
		}
		if blocked[common.AllPartitionsID] || all && len(blocked) != 0 {
			continue
		}
		if all {
			groups = map[int64][]*meta.SegmentInfo{common.AllPartitionsID: lo.Flatten(lo.Values(groups))}
		}
		for part, segments := range groups {
			if blocked[part] {
				continue
			}
			limit := m0
			if crossesM {
				sortL0Inputs(segments)
				segments, limit = completeL0Inputs(segments, m0)
			}
			if len(segments) == 0 || !forced.Contain(collection) && !shouldTriggerL0(segments) {
				continue
			}
			// A manual trigger drains this snapshot even without another
			// automatic tick. Keep the scope fixed across all its prefixes.
			if !crossesM {
				sortL0Inputs(segments)
			}
			for len(segments) > 0 {
				selected, through := pickL0Prefix(segments, limit)
				result = append(result, &view.LevelZeroCompactionView{
					Label:      &view.CompactionGroupLabel{CollectionID: collection, PartitionID: part, Channel: channel},
					L0Segments: view.GetViewsByInfo(selected...), TriggerID: triggerID,
					LatestDeletePos: &msgpb.MsgPosition{ChannelName: channel, Timestamp: through}, DispatchThrough: through,
				})
				if !manual {
					break
				}
				segments = segments[len(selected):]
			}
		}
	}
	return result, nil
}

// completeL0Inputs trims sorted inputs at the start of the first overlap
// group crossing M. A file ending exactly at the next start belongs to that
// same group. Never certify beyond the last complete group when trimming.
func completeL0Inputs(segments []*meta.SegmentInfo, m0 uint64) ([]*meta.SegmentInfo, uint64) {
	var end, through uint64
	var cut int
	for i, s := range segments {
		if meta.SegmentEffectiveTs(s.SegmentInfo) > end {
			cut, through = i, end
		}
		end = max(end, meta.SegmentEffectiveDmlTs(s.SegmentInfo))
		if end > m0 {
			return segments[:cut], through
		}
	}
	return segments, m0
}

func validL0DeltaRanges(ctx context.Context, segment *meta.SegmentInfo, start, end uint64) bool {
	if err := view.ValidateL0Deltalogs(segment); err != nil {
		mlog.RatedWarn(ctx, 1, "deferring L0 compaction with inconsistent delta metadata",
			mlog.FieldSegmentID(segment.GetID()), mlog.Err(err))
		return false
	}
	for _, field := range segment.GetDeltalogs() {
		for _, file := range field.GetBinlogs() {
			updateKeys := file.GetUpdateKeys()
			from, to := file.GetTimestampFrom(), file.GetTimestampTo()
			if updateKeys == 0 {
				// Imported DELETEs use commit time. Legacy files may omit
				// either bound, so only compare timestamps that are present.
				if segment.GetCommitTimestamp() != 0 {
					continue
				}
				if from == 0 {
					from = start
				}
				if to == 0 {
					to = end
				}
			}
			if updateKeys < 0 || from == 0 || from < start || to < from || to > end {
				mlog.RatedWarn(ctx, 1, "deferring L0 compaction with invalid delta metadata",
					mlog.FieldSegmentID(segment.GetID()), mlog.Int64("logID", file.GetLogID()), mlog.Int64("updateKeys", updateKeys),
					mlog.Uint64("segmentStart", start), mlog.Uint64("segmentEnd", end),
					mlog.Uint64("timestampFrom", from), mlog.Uint64("timestampTo", to))
				return false
			}
		}
	}
	return true
}

func sortL0Inputs(segments []*meta.SegmentInfo) {
	sort.Slice(segments, func(i, j int) bool {
		a, b := meta.SegmentEffectiveTs(segments[i].SegmentInfo), meta.SegmentEffectiveTs(segments[j].SegmentInfo)
		if a == b {
			return segments[i].GetID() < segments[j].GetID()
		}
		return a < b
	})
}

// pickL0Prefix cuts sorted inputs only between disjoint closed time ranges. Even the first
// group may span multiple scopes or files and must be admitted as a whole.
func pickL0Prefix(segments []*meta.SegmentInfo, m0 uint64) ([]*meta.SegmentInfo, uint64) {
	maxSize := Params.DataCoordCfg.LevelZeroCompactionTriggerMaxSize.GetAsInt64()
	maxCount := Params.DataCoordCfg.LevelZeroCompactionTriggerDeltalogMaxNum.GetAsInt64()
	var size, count int64
	var through, groupEnd uint64
	cut := 0
	for i, segment := range segments {
		if meta.SegmentEffectiveTs(segment.SegmentInfo) > groupEnd {
			cut, through = i, groupEnd
		}
		groupEnd = max(groupEnd, meta.SegmentEffectiveDmlTs(segment.SegmentInfo))
		stats := segment.EnsureStats()
		size += stats.GetDeltaBinlogSize()
		count += stats.GetDeltaBinlogCount()
		if cut > 0 && (size > maxSize || count > maxCount) {
			return segments[:cut], through
		}
	}
	return segments, m0
}

type activeCollection struct {
	ID          int64
	LastRefresh time.Time
	ReadCount   *atomic.Int64
}

func newActiveCollection(ID int64) *activeCollection {
	return &activeCollection{
		ID:          ID,
		LastRefresh: time.Now(),
		ReadCount:   atomic.NewInt64(0),
	}
}

type activeCollections struct {
	Collections map[int64]*activeCollection
	collGuard   sync.RWMutex
}

func newActiveCollections() *activeCollections {
	return &activeCollections{
		Collections: make(map[int64]*activeCollection),
	}
}

func (ac *activeCollections) ClearMissCached(collectionIDs ...int64) {
	ac.collGuard.Lock()
	defer ac.collGuard.Unlock()
	lo.ForEach(collectionIDs, func(collID int64, _ int) {
		delete(ac.Collections, collID)
	})
}

func (ac *activeCollections) Record(collectionID int64) {
	ac.collGuard.Lock()
	defer ac.collGuard.Unlock()
	if _, ok := ac.Collections[collectionID]; !ok {
		ac.Collections[collectionID] = newActiveCollection(collectionID)
	} else {
		ac.Collections[collectionID].LastRefresh = time.Now()
		ac.Collections[collectionID].ReadCount.Store(0)
	}
}

func (ac *activeCollections) Read(collectionID int64) {
	ac.collGuard.Lock()
	defer ac.collGuard.Unlock()
	if _, ok := ac.Collections[collectionID]; ok {
		ac.Collections[collectionID].ReadCount.Inc()
		if ac.Collections[collectionID].ReadCount.Load() >= 3 &&
			time.Since(ac.Collections[collectionID].LastRefresh) > 3*paramtable.Get().DataCoordCfg.L0CompactionTriggerInterval.GetAsDuration(time.Second) {
			mlog.Info(context.TODO(), "Active(of deletions) collections become idle", mlog.FieldCollectionID(collectionID))
			delete(ac.Collections, collectionID)
		}
	}
}

func (ac *activeCollections) GetActiveCollections() []int64 {
	ac.collGuard.RLock()
	defer ac.collGuard.RUnlock()

	return lo.Keys(ac.Collections)
}
