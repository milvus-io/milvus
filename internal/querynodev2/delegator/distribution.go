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

package delegator

import (
	"slices"
	"sync"

	"github.com/samber/lo"
	"go.uber.org/atomic"
	"go.uber.org/zap"

	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

const (
	// wildcardNodeID matches any nodeID, used for force distribution correction.
	wildcardNodeID = int64(-1)
	// for growing segment consumed from channel
	initialTargetVersion = int64(0)

	// for growing segment which not exist in target, and it's start position < max sealed dml position
	redundantTargetVersion = int64(-1)

	// for sealed segment which loaded by load segment request, should become readable after sync target version
	unreadableTargetVersion = int64(-2)
)

var (
	closedCh  chan struct{}
	closeOnce sync.Once
)

func getClosedCh() chan struct{} {
	closeOnce.Do(func() {
		closedCh = make(chan struct{})
		close(closedCh)
	})
	return closedCh
}

// channelQueryView maintains the sealed segment list which should be used for search/query.
// for new delegator, will got a new channelQueryView from WatchChannel, and get the queryView update from querycoord before it becomes serviceable
// after delegator becomes serviceable, it only update the queryView by SyncTargetVersion
type channelQueryView struct {
	growingSegments       typeutil.UniqueSet // growing segment list which should be used for search/query
	sealedSegmentRowCount map[int64]int64    // sealed segment list which should be used for search/query, segmentID -> row count
	partitions            typeutil.UniqueSet // partitions list which sealed segments belong to
	version               int64              // version of current query view, same as targetVersion in qc

	loadedRatio            *atomic.Float64 // loaded ratio of current query view, set serviceable to true if loadedRatio == 1.0
	unloadedSealedSegments []SegmentEntry  // workerID -> -1

	syncedByCoord bool // if the query view is synced by coord
}

func NewChannelQueryView(growings []int64, sealedSegmentRowCount map[int64]int64, partitions []int64, version int64) *channelQueryView {
	return &channelQueryView{
		growingSegments:       typeutil.NewUniqueSet(growings...),
		sealedSegmentRowCount: sealedSegmentRowCount,
		partitions:            typeutil.NewUniqueSet(partitions...),
		version:               version,
		loadedRatio:           atomic.NewFloat64(0),
	}
}

func (q *channelQueryView) GetVersion() int64 {
	return q.version
}

func (q *channelQueryView) Serviceable() bool {
	dataReady := q.loadedRatio.Load() >= 1.0
	// for now, we only support collection level target(data view), so we need to wait for the query view is synced by coord
	// incase of delegator become serviceable before current target is ready when memory is not enough.
	// if current target is not ready, segment on delegator will be released at any time, serviceable state is not reliable.
	// Note: after we support channel level target(data view), we can remove this flag
	viewReady := q.syncedByCoord

	return dataReady && viewReady
}

func (q *channelQueryView) GetLoadedRatio() float64 {
	return q.loadedRatio.Load()
}

// distribution is the struct to store segment distribution.
// it contains both growing and sealed segments.
type distribution struct {
	// segments information
	// map[SegmentID]=>segmentEntry
	growingSegments map[UniqueID]SegmentEntry
	sealedSegments  map[UniqueID]SegmentEntry

	// snapshotVersion indicator
	snapshotVersion int64
	snapshots       *typeutil.ConcurrentMap[int64, *snapshot]
	// current is the snapshot for quick usage for search/query
	// generated for each change of distribution
	current *atomic.Pointer[snapshot]

	idfOracle IDFOracle
	// protects current & segments
	mut sync.RWMutex

	closed    *atomic.Bool
	closeOnce sync.Once

	// distribution info
	channelName string
	queryView   *channelQueryView

	leaderViewUpdatedCallback func(channel string)
}

// SegmentEntry stores the segment meta information.
type SegmentEntry struct {
	NodeID        int64
	SegmentID     UniqueID
	PartitionID   UniqueID
	Version       int64
	TargetVersion int64
	Level         datapb.SegmentLevel
	Offline       bool // if delegator failed to execute forwardDelete/Query/Search on segment, it will be offline

	// Candidate for PK existence check (BF query)
	// - For sealed segments: *pkoracle.BloomFilterSet
	// - For growing segments: segments.Segment (LocalSegment)
	// Note: nil for offline segments or L0 segments
	Candidate pkoracle.Candidate
}

func NewDistribution(channelName string, queryView *channelQueryView) *distribution {
	dist := &distribution{
		channelName:     channelName,
		growingSegments: make(map[UniqueID]SegmentEntry),
		sealedSegments:  make(map[UniqueID]SegmentEntry),
		snapshots:       typeutil.NewConcurrentMap[int64, *snapshot](),
		current:         atomic.NewPointer[snapshot](nil),
		queryView:       queryView,
		closed:          atomic.NewBool(false),
	}
	dist.genSnapshot()
	dist.updateServiceable("NewDistribution")
	return dist
}

func (d *distribution) SetIDFOracle(idfOracle IDFOracle) {
	d.mut.Lock()
	defer d.mut.Unlock()
	d.idfOracle = idfOracle
}

// return segment distribution in query view
func (d *distribution) PinReadableSegments(requiredLoadRatio float64, partitions ...int64) (sealed []SnapshotItem, growing []SegmentEntry, sealedRowCount map[int64]int64, version int64, err error) {
	d.mut.RLock()
	defer d.mut.RUnlock()

	requireFullResult := requiredLoadRatio >= 1.0
	loadRatioSatisfy := d.queryView.GetLoadedRatio() >= requiredLoadRatio
	var isServiceable bool
	if requireFullResult {
		isServiceable = d.queryView.Serviceable()
	} else {
		isServiceable = loadRatioSatisfy
	}

	if !isServiceable {
		log.Warn("channel distribution is not serviceable",
			zap.String("channel", d.channelName),
			zap.Float64("requiredLoadRatio", requiredLoadRatio),
			zap.Float64("currentLoadRatio", d.queryView.GetLoadedRatio()),
			zap.Bool("serviceable", d.queryView.Serviceable()),
		)
		return nil, nil, nil, -1, merr.WrapErrChannelNotAvailable(d.channelName, "channel distribution is not serviceable")
	}

	current := d.current.Load()
	// snapshot sanity check
	// if user specified a partition id which is not serviceable, return err
	for _, partition := range partitions {
		if !current.partitions.Contain(partition) {
			return nil, nil, nil, -1, merr.WrapErrPartitionNotLoaded(partition)
		}
	}
	sealed, growing = current.Get(partitions...)
	version = current.version
	sealedRowCount = d.queryView.sealedSegmentRowCount
	unloadedSealedSegments := d.queryView.unloadedSealedSegments
	if d.queryView.Serviceable() {
		// if query view is serviceable, we can use current target version to filter segments
		targetVersion := current.GetTargetVersion()
		filterReadable := d.readableFilter(targetVersion)
		var unreadableSealedSegments []SegmentEntry
		// current.Get returned request-owned slices. Filter them in place and
		// collect unavailable targets in the same pass. Readable segments need
		// neither another allocation nor a row-count map lookup.
		for i := range sealed {
			entries := sealed[i].Segments
			readable := entries[:0]
			for _, entry := range entries {
				if filterReadable(entry, 0) {
					readable = append(readable, entry)
					continue
				}
				if _, inTarget := sealedRowCount[entry.SegmentID]; inTarget && !entry.Offline && entry.Level != datapb.SegmentLevel_L0 {
					// A target segment can arrive after the last sync. It is loaded,
					// but must remain unavailable until the next target sync makes it readable.
					unreadableSealedSegments = append(unreadableSealedSegments, SegmentEntry{
						SegmentID: entry.SegmentID, PartitionID: entry.PartitionID, NodeID: -1,
					})
				}
			}
			clear(entries[len(readable):])
			sealed[i].Segments = readable
		}
		if len(unreadableSealedSegments) > 0 {
			// Append to the request-owned slice, never the shared query view slice.
			unloadedSealedSegments = append(unreadableSealedSegments, unloadedSealedSegments...)
		}
		growing = lo.Filter(growing, filterReadable)
	} else {
		// if query view is not fully loaded, we need to filter segments by query view's segment list to offer partial result
		sealed = lo.Map(sealed, func(item SnapshotItem, _ int) SnapshotItem {
			return SnapshotItem{
				NodeID: item.NodeID,
				Segments: lo.Filter(item.Segments, func(entry SegmentEntry, _ int) bool {
					// Offline segments are appended from unloadedSealedSegments below.
					return !entry.Offline && d.queryView.sealedSegmentRowCount[entry.SegmentID] > 0
				}),
			}
		})
		growing = lo.Filter(growing, func(entry SegmentEntry, _ int) bool {
			return d.queryView.growingSegments.Contain(entry.SegmentID)
		})
	}

	if len(partitions) > 0 {
		unloadedSealedSegments = lo.Filter(unloadedSealedSegments, func(seg SegmentEntry, _ int) bool {
			// SyncAction does not carry partition IDs for segments not yet loaded.
			// Keep those unknown partitions (ID 0) in scope until their distribution
			// arrives, preserving compatibility during rolling upgrades.
			return seg.PartitionID == 0 || slices.Contains(partitions, seg.PartitionID)
		})
	}
	if len(unloadedSealedSegments) > 0 {
		// append distribution of unloaded segment
		sealed = append(sealed, SnapshotItem{
			NodeID:   -1,
			Segments: unloadedSealedSegments,
		})
	}

	return
}

func (d *distribution) PinOnlineSegments(partitions ...int64) (sealed []SnapshotItem, growing []SegmentEntry, version int64) {
	d.mut.RLock()
	defer d.mut.RUnlock()

	current := d.current.Load()
	sealed, growing = current.Get(partitions...)
	filterOnline := func(entry SegmentEntry, _ int) bool {
		return !entry.Offline
	}
	sealed, growing = d.filterSegments(sealed, growing, filterOnline)
	version = current.version
	return
}

func (d *distribution) filterSegments(sealed []SnapshotItem, growing []SegmentEntry, filter func(SegmentEntry, int) bool) ([]SnapshotItem, []SegmentEntry) {
	growing = lo.Filter(growing, filter)
	sealed = lo.Map(sealed, func(item SnapshotItem, _ int) SnapshotItem {
		return SnapshotItem{
			NodeID:   item.NodeID,
			Segments: lo.Filter(item.Segments, filter),
		}
	})

	return sealed, growing
}

// filterSegmentsByPartition gives each HybridSearch sub-request its own outer
// slice for pruning. Segment entries are read-only: reuse an entire slice when
// it matches, and allocate only enough space for retained entries otherwise.
func filterSegmentsByPartition(sealed []SnapshotItem, growing []SegmentEntry, partitions []int64) ([]SnapshotItem, []SegmentEntry) {
	result := slices.Clone(sealed)
	if len(partitions) == 0 {
		return result, growing
	}
	var partitionSet typeutil.Set[int64]
	if len(partitions) > 1 {
		partitionSet = typeutil.NewSet(partitions...)
	}
	contains := func(partition int64) bool {
		// Unknown partitions on unavailable entries remain in scope.
		if partition == 0 {
			return true
		}
		if len(partitions) == 1 {
			return partition == partitions[0]
		}
		return partitionSet.Contain(partition)
	}
	filter := func(entries []SegmentEntry) []SegmentEntry {
		count := 0
		for _, entry := range entries {
			if contains(entry.PartitionID) {
				count++
			}
		}
		if count == len(entries) {
			return entries
		}
		if count == 0 {
			return nil
		}
		filtered := make([]SegmentEntry, 0, count)
		for _, entry := range entries {
			if contains(entry.PartitionID) {
				filtered = append(filtered, entry)
			}
		}
		return filtered
	}
	for i := range result {
		result[i].Segments = filter(result[i].Segments)
	}
	return result, filter(growing)
}

// PeekAllSegments returns current snapshot without increasing inuse count
// show only used by GetDataDistribution.
func (d *distribution) PeekSegments(readable bool, partitions ...int64) (sealed []SnapshotItem, growing []SegmentEntry) {
	current := d.current.Load()
	sealed, growing = current.Peek(partitions...)

	if readable {
		targetVersion := current.GetTargetVersion()
		filterReadable := d.readableFilter(targetVersion)
		sealed, growing = d.filterSegments(sealed, growing, filterReadable)
		return
	}

	return
}

// Unpin notifies snapshot one reference is released.
func (d *distribution) Unpin(version int64) {
	snapshot, ok := d.snapshots.Get(version)
	if ok {
		snapshot.Done(d.getCleanup(snapshot.version))
	}
}

func (d *distribution) getTargetVersion() int64 {
	current := d.current.Load()
	return current.GetTargetVersion()
}

// Serviceable returns wether current snapshot is serviceable.
func (d *distribution) Serviceable() bool {
	return d.queryView.Serviceable()
}

// for now, delegator become serviceable only when watchDmChannel is done
// so we regard all needed growing is loaded and we compute loadRatio based on sealed segments
func (d *distribution) updateServiceable(triggerAction string) {
	oldServiceable := d.queryView.Serviceable()
	loadedSealedSegments := int64(0)
	totalSealedRowCount := int64(0)
	unloadedSealedSegments := make([]SegmentEntry, 0)
	for id, rowCount := range d.queryView.sealedSegmentRowCount {
		if entry, ok := d.sealedSegments[id]; ok && !entry.Offline {
			loadedSealedSegments += rowCount
		} else {
			unloaded := SegmentEntry{SegmentID: id, NodeID: -1}
			if ok {
				unloaded.PartitionID = entry.PartitionID
			}
			unloadedSealedSegments = append(unloadedSealedSegments, unloaded)
		}
		totalSealedRowCount += rowCount
	}

	// unloaded segment entry list for partial result
	d.queryView.unloadedSealedSegments = unloadedSealedSegments

	loadedRatio := 0.0
	if len(d.queryView.sealedSegmentRowCount) == 0 {
		loadedRatio = 1.0
	} else if loadedSealedSegments == 0 {
		loadedRatio = 0.0
	} else {
		loadedRatio = float64(loadedSealedSegments) / float64(totalSealedRowCount)
	}

	d.queryView.loadedRatio.Store(loadedRatio)
	newServiceable := d.queryView.Serviceable()
	if newServiceable != oldServiceable {
		log.Info("channel distribution serviceable changed",
			zap.String("channel", d.channelName),
			zap.Bool("serviceable", newServiceable),
			zap.Float64("loadedRatio", loadedRatio),
			zap.Int64("loadedSealedRowCount", loadedSealedSegments),
			zap.Int64("totalSealedRowCount", totalSealedRowCount),
			zap.Int("unloadedSealedSegmentNum", len(unloadedSealedSegments)),
			zap.Int("totalSealedSegmentNum", len(d.queryView.sealedSegmentRowCount)),
			zap.String("action", triggerAction))
		if d.leaderViewUpdatedCallback != nil {
			d.leaderViewUpdatedCallback(d.channelName)
		}
	}
}

// AddDistributions add multiple segment entries.
func (d *distribution) AddDistributions(entries ...SegmentEntry) {
	var toRefund []pkoracle.Candidate

	d.mut.Lock()
	if d.closed.Load() {
		d.mut.Unlock()
		for _, entry := range entries {
			if entry.Candidate != nil {
				toRefund = append(toRefund, entry.Candidate)
			}
		}
		refundCandidates(toRefund)
		return
	}
	for _, entry := range entries {
		oldEntry, ok := d.sealedSegments[entry.SegmentID]
		if ok && oldEntry.Version >= entry.Version {
			log.Warn("Invalid segment distribution changed, skip it",
				zap.Int64("segmentID", entry.SegmentID),
				zap.Int64("oldVersion", oldEntry.Version),
				zap.Int64("oldNode", oldEntry.NodeID),
				zap.Int64("newVersion", entry.Version),
				zap.Int64("newNode", entry.NodeID),
			)
			// if new entry has candidate but we skip it, refund the new candidate
			if entry.Candidate != nil {
				toRefund = append(toRefund, entry.Candidate)
			}
			continue
		}

		if ok {
			// remain the target version for already loaded segment to void skipping this segment when executing search
			entry.TargetVersion = oldEntry.TargetVersion
			// if old entry has candidate and we're replacing it, refund old candidate
			if oldEntry.Candidate != nil {
				toRefund = append(toRefund, oldEntry.Candidate)
			}
		} else {
			entry.TargetVersion = unreadableTargetVersion
		}
		d.sealedSegments[entry.SegmentID] = entry
	}

	d.genSnapshot()
	d.updateServiceable("AddDistributions")
	d.mut.Unlock()

	// refund old candidates after releasing lock (synchronous to avoid use-after-free)
	refundCandidates(toRefund)
}

// refundCandidates refunds resources for candidates that implement Refundable.
func refundCandidates(candidates []pkoracle.Candidate) {
	for _, c := range candidates {
		if r, ok := c.(pkoracle.Refundable); ok {
			r.Refund()
		}
	}
}

// AddGrowing adds growing segment distribution.
func (d *distribution) AddGrowing(entries ...SegmentEntry) {
	d.mut.Lock()
	defer d.mut.Unlock()

	for _, entry := range entries {
		d.growingSegments[entry.SegmentID] = entry
	}

	d.genSnapshot()
}

// MarkOfflineSegments marks sealed segments still owned by the worker whose RPC failed.
func (d *distribution) MarkOfflineSegments(nodeID int64, segmentIDs []int64) {
	d.markOfflineSegmentsByNode(map[int64][]int64{nodeID: segmentIDs})
}

// MarkOfflineNode marks every sealed segment currently owned by nodeID offline.
// Segments already reassigned to another worker are untouched.
func (d *distribution) MarkOfflineNode(nodeID int64) {
	d.mut.Lock()
	defer d.mut.Unlock()
	if d.closed.Load() {
		return
	}

	var marked []int64
	for segmentID, entry := range d.sealedSegments {
		if entry.NodeID != nodeID || entry.Offline {
			continue
		}
		entry.Offline = true
		entry.Version = unreadableTargetVersion
		entry.NodeID = -1
		d.sealedSegments[segmentID] = entry
		marked = append(marked, segmentID)
	}
	if len(marked) > 0 {
		log.Info("mark sealed segments offline for dead worker",
			zap.String("channelName", d.channelName),
			zap.Int64("nodeID", nodeID),
			zap.Int64s("segmentIDs", marked))
		oldServiceable := d.queryView.Serviceable()
		d.genSnapshot()
		d.updateServiceable("MarkOfflineNode")
		if d.queryView.Serviceable() == oldServiceable && d.leaderViewUpdatedCallback != nil {
			d.leaderViewUpdatedCallback(d.channelName)
		}
	}
}

// Publish all failures from a delete batch in the same snapshot.
func (d *distribution) markOfflineSegmentsByNode(segmentsByNode map[int64][]int64) {
	if len(segmentsByNode) == 0 {
		return
	}
	d.mut.Lock()
	defer d.mut.Unlock()
	if d.closed.Load() {
		return
	}

	updated := false
	for nodeID, segmentIDs := range segmentsByNode {
		var marked []int64
		for _, segmentID := range segmentIDs {
			entry, ok := d.sealedSegments[segmentID]
			if !ok || entry.NodeID != nodeID || entry.Offline {
				continue
			}
			entry.Offline = true
			entry.Version = unreadableTargetVersion
			entry.NodeID = -1
			d.sealedSegments[segmentID] = entry
			marked = append(marked, segmentID)
		}
		if len(marked) > 0 {
			updated = true
			log.Info("mark sealed segment offline from distribution",
				zap.String("channelName", d.channelName),
				zap.Int64("nodeID", nodeID),
				zap.Int64s("segmentIDs", marked))
		}
	}

	if updated {
		d.genSnapshot()
		d.updateServiceable("MarkOfflineSegments")
	}
}

// update readable channel view
// 1. update readable channel view to support partial result before distribution is serviceable
// 2. update readable channel view to support full result after new distribution is serviceable
// Notice: if we don't need to be compatible with 2.5.x, we can just update new query view to support query,
// and new query view will become serviceable automatically, a sync action after distribution is serviceable is unnecessary
func (d *distribution) SyncTargetVersion(action *querypb.SyncAction, partitions []int64) {
	d.mut.Lock()
	defer d.mut.Unlock()

	oldValue := d.queryView.version
	d.queryView = &channelQueryView{
		growingSegments:       typeutil.NewUniqueSet(action.GetGrowingInTarget()...),
		sealedSegmentRowCount: action.GetSealedSegmentRowCount(),
		partitions:            typeutil.NewUniqueSet(partitions...),
		version:               action.GetTargetVersion(),
		loadedRatio:           atomic.NewFloat64(0),
		syncedByCoord:         true,
	}

	sealedSet := typeutil.NewUniqueSet(action.GetSealedInTarget()...)
	droppedSet := typeutil.NewUniqueSet(action.GetDroppedInTarget()...)
	redundantGrowings := make([]int64, 0)
	for _, s := range d.growingSegments {
		// sealed segment already exists or dropped, make growing segment redundant
		if sealedSet.Contain(s.SegmentID) || droppedSet.Contain(s.SegmentID) {
			s.TargetVersion = redundantTargetVersion
			log.Info("set growing segment redundant, wait for release",
				zap.Int64("segmentID", s.SegmentID),
				zap.Int64("targetVersion", s.TargetVersion),
			)
			d.growingSegments[s.SegmentID] = s
			redundantGrowings = append(redundantGrowings, s.SegmentID)
		}
	}

	d.queryView.growingSegments.Range(func(s UniqueID) bool {
		entry, ok := d.growingSegments[s]
		if !ok {
			log.Warn("readable growing segment lost, consume from dml seems too slow",
				zap.Int64("segmentID", s))
			return true
		}
		entry.TargetVersion = action.GetTargetVersion()
		d.growingSegments[s] = entry
		return true
	})

	for id := range d.queryView.sealedSegmentRowCount {
		entry, ok := d.sealedSegments[id]
		if !ok {
			continue
		}
		entry.TargetVersion = action.GetTargetVersion()
		d.sealedSegments[id] = entry
	}

	d.genSnapshot()
	if d.idfOracle != nil {
		// Mark the growing segments replaced by sealed ones before publishing the target: the sync of this
		// target counts their sealed stats and must drop the growing ones in the same step. SetNext syncs the
		// first target before returning and later ones may sync before a mark placed after it.
		d.idfOracle.LazyRemoveGrowings(action.GetTargetVersion(), redundantGrowings...)
		d.idfOracle.SetNext(d.current.Load())
	}
	d.updateServiceable("SyncTargetVersion")

	log.Info("Update channel query view",
		zap.String("channel", d.channelName),
		zap.Int64s("partitions", partitions),
		zap.Int64("oldVersion", oldValue),
		zap.Int64("newVersion", action.GetTargetVersion()),
		zap.Bool("serviceable", d.queryView.Serviceable()),
		zap.Float64("loadedRatio", d.queryView.GetLoadedRatio()),
		zap.Int("growingSegmentNum", len(action.GetGrowingInTarget())),
		zap.Int("sealedSegmentNum", len(action.GetSealedInTarget())),
	)
}

// GetQueryView returns the current query view.
func (d *distribution) GetQueryView() *channelQueryView {
	d.mut.RLock()
	defer d.mut.RUnlock()

	return d.queryView
}

// RemoveDistributions remove segments distributions and returns the clear signal channel.
func (d *distribution) RemoveDistributions(sealedSegments []SegmentEntry, growingSegments []SegmentEntry) chan struct{} {
	d.mut.Lock()
	var toRefund []pkoracle.Candidate

	for _, sealed := range sealedSegments {
		entry, ok := d.sealedSegments[sealed.SegmentID]
		if !ok {
			continue
		}
		if entry.NodeID == sealed.NodeID || sealed.NodeID == wildcardNodeID {
			// collect candidate before deletion
			if entry.Candidate != nil {
				toRefund = append(toRefund, entry.Candidate)
			}
			delete(d.sealedSegments, sealed.SegmentID)
		}
	}

	for _, growing := range growingSegments {
		_, ok := d.growingSegments[growing.SegmentID]
		if !ok {
			continue
		}
		// Note: growing segment's Candidate (LocalSegment) is NOT refunded here
		// because the segment lifecycle is managed by segmentManager
		// The BF inside LocalSegment will be cleaned when segment.Release() is called
		delete(d.growingSegments, growing.SegmentID)
	}

	log.Info("remove segments from distribution",
		zap.String("channelName", d.channelName),
		zap.Int64s("growing", lo.Map(growingSegments, func(s SegmentEntry, _ int) int64 { return s.SegmentID })),
		zap.Int64s("sealed", lo.Map(sealedSegments, func(s SegmentEntry, _ int) int64 { return s.SegmentID })),
		zap.Int("sealedCandidatesRefunded", len(toRefund)),
	)

	d.updateServiceable("RemoveDistributions")
	// wait previous read even not distribution changed
	// in case of segment balance caused segment lost track
	signal := d.genSnapshot()
	d.mut.Unlock()

	// refund sealed segment candidates after releasing lock (synchronous to avoid use-after-free)
	refundCandidates(toRefund)

	return signal
}

// getSnapshot converts current distribution to snapshot format.
// in which, user could use found nodeID=>segmentID list.
// mutex RLock is required before calling this method.
func (d *distribution) genSnapshot() chan struct{} {
	// stores last snapshot
	// ok to be nil
	last := d.current.Load()

	nodeSegments := make(map[int64][]SegmentEntry)
	for _, entry := range d.sealedSegments {
		nodeSegments[entry.NodeID] = append(nodeSegments[entry.NodeID], entry)
	}

	// only store working partition entry in snapshot to reduce calculation
	dist := make([]SnapshotItem, 0, len(nodeSegments))
	for nodeID, items := range nodeSegments {
		dist = append(dist, SnapshotItem{
			NodeID: nodeID,
			Segments: lo.Map(items, func(entry SegmentEntry, _ int) SegmentEntry {
				if !d.queryView.partitions.Contain(entry.PartitionID) {
					entry.TargetVersion = unreadableTargetVersion
				}
				return entry
			}),
		})
	}

	growing := make([]SegmentEntry, 0, len(d.growingSegments))
	for _, entry := range d.growingSegments {
		if !d.queryView.partitions.Contain(entry.PartitionID) {
			entry.TargetVersion = unreadableTargetVersion
		}
		growing = append(growing, entry)
	}

	// update snapshot version
	d.snapshotVersion++
	newSnapShot := NewSnapshot(dist, growing, last, d.snapshotVersion, d.queryView.GetVersion())
	newSnapShot.partitions = d.queryView.partitions

	d.current.Store(newSnapShot)
	// shall be a new one
	d.snapshots.GetOrInsert(d.snapshotVersion, newSnapShot)

	// first snapshot, return closed chan
	if last == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}

	last.Expire(d.getCleanup(last.version))

	return last.cleared
}

func (d *distribution) readableFilter(targetVersion int64) func(entry SegmentEntry, _ int) bool {
	return func(entry SegmentEntry, _ int) bool {
		// segment L0 is not readable for now
		return entry.Level != datapb.SegmentLevel_L0 && (entry.TargetVersion == targetVersion || entry.TargetVersion == initialTargetVersion)
	}
}

// getCleanup returns cleanup snapshots function.
func (d *distribution) getCleanup(version int64) snapshotCleanup {
	return func() {
		d.snapshots.GetAndRemove(version)
	}
}

// SealedSegmentExists checks if a sealed segment exists in distribution.
func (d *distribution) SealedSegmentExists(segmentID int64) bool {
	d.mut.RLock()
	defer d.mut.RUnlock()
	_, ok := d.sealedSegments[segmentID]
	return ok
}

// SealedSegmentExistsOnNode checks if a sealed segment exists on a specific node.
func (d *distribution) SealedSegmentExistsOnNode(segmentID int64, nodeID int64) bool {
	d.mut.RLock()
	defer d.mut.RUnlock()
	entry, ok := d.sealedSegments[segmentID]
	return ok && entry.NodeID == nodeID
}

// GrowingSegmentExists checks if a growing segment exists in distribution.
func (d *distribution) GrowingSegmentExists(segmentID int64) bool {
	d.mut.RLock()
	defer d.mut.RUnlock()
	_, ok := d.growingSegments[segmentID]
	return ok
}

// BatchGetFromSegments performs batch PK existence check on the provided pinned segments.
// This ensures consistency between BF check and delete application by using the same
// segment snapshot. This function operates on explicitly provided segments rather than
// live distribution data, preventing race conditions where new segments could be added
// between PinOnlineSegments and this call.
//
// Parameters:
//   - pks: Primary keys to check
//   - partitionID: Partition filter (use common.AllPartitionsID for all)
//   - sealed: Pinned sealed segments from PinOnlineSegments()
//   - growing: Pinned growing segments from PinOnlineSegments()
//
// Returns:
//   - map[segmentID][]bool: For each segment, a bool slice indicating PK existence
func BatchGetFromSegments(pks []storage.PrimaryKey, partitionID int64, sealed []SnapshotItem, growing []SegmentEntry) map[int64][]bool {
	result := make(map[int64][]bool)
	lc := storage.NewBatchLocationsCache(pks)

	// Check sealed segments from pinned snapshot
	for _, item := range sealed {
		for _, entry := range item.Segments {
			if entry.Offline || entry.Candidate == nil {
				continue
			}
			if partitionID != common.AllPartitionsID && entry.Candidate.Partition() != partitionID {
				continue
			}
			result[entry.SegmentID] = entry.Candidate.BatchPkExist(lc)
		}
	}

	// Check growing segments from pinned snapshot
	for _, entry := range growing {
		if entry.Candidate == nil {
			continue
		}
		if partitionID != common.AllPartitionsID && entry.Candidate.Partition() != partitionID {
			continue
		}
		result[entry.SegmentID] = entry.Candidate.BatchPkExist(lc)
	}

	return result
}

// Close marks the distribution closed so stale updates can be ignored.
func (d *distribution) Close() {
	d.closeOnce.Do(func() {
		d.mut.Lock()
		defer d.mut.Unlock()
		d.closed.Store(true)
	})
}

// RefundAllCandidates refunds resources for all sealed segment candidates.
// Used during shutdown to clean up and refund resources.
// Note: Growing segment candidates (LocalSegment) are managed by segmentManager.
func (d *distribution) RefundAllCandidates() {
	d.mut.Lock()
	var toRefund []pkoracle.Candidate

	// Only refund sealed segment candidates
	// Growing segment candidates (LocalSegment) are managed by segmentManager
	for segmentID, entry := range d.sealedSegments {
		if entry.Candidate != nil {
			toRefund = append(toRefund, entry.Candidate)
			entry.Candidate = nil
			d.sealedSegments[segmentID] = entry
		}
	}
	d.mut.Unlock()

	refundCandidates(toRefund)
}
