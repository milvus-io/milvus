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

package meta

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segmentutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// dcSegmentState holds the DC-only fields that are not part of the shared
// datapb.SegmentInfo proto and therefore never go through MetaStore.
type dcSegmentState struct {
	lastFlushTime   time.Time
	isCompacting    bool
	lastWrittenTime time.Time
}

// SegmentsInfo wraps a map, which maintains ID to SegmentInfo relation.
//
// Reads take no lock. Every change of a segment, to its proto or to its
// dcState, is made by a holder of the segment's writer lock (meta.segmentLocks),
// so dcState entries and compactionTo slices are immutable values replaced
// whole. The shared store may be read directly by other components
// (QueryCoord, through metacache.MetaView); they see segment protos but never
// dcState, and must not touch compactionTo.
//
// Write-path invariant: all segment mutations MUST go through SegmentsInfo
// write entry points (PublishSegments/SetSegment, ModifyProto/SetLevel,
// DropSegment) or bulk recovery followed by RebuildFromStore. Callers MUST NOT
// bypass SegmentsInfo to mutate the underlying MetaStore directly, or dcState,
// compactionTo, quota, and secondaryIndexes will drift out of sync.
type SegmentsInfo struct {
	// store is the primary proto storage. Self-synchronized.
	store metacache.MetaStore

	// dcState holds the DataCoord-only per-segment state.
	dcState *typeutil.ConcurrentMap[UniqueID, *dcSegmentState]

	// map the compact relation, value is the segment which `CompactFrom` contains key.
	// now segment could be compacted to multiple segments.
	// It changes together with the segments, while their write holds the
	// store (see PublishSegments), and is read under store.ViewCollection.
	compactionTo     *typeutil.ConcurrentMap[UniqueID, []UniqueID]
	quota            collectionQuotaCache
	secondaryIndexes segmentSecondaryIndexes

	changeCallbackMu sync.RWMutex
	changeCallbacks  []func(collectionID UniqueID)
}

// RegisterSegmentChangeCallback registers fn to be called whenever a segment of
// a collection is published, modified, dropped, or finishes compacting.
func (s *SegmentsInfo) RegisterSegmentChangeCallback(fn func(collectionID UniqueID)) {
	if s == nil || fn == nil {
		return
	}
	s.changeCallbackMu.Lock()
	s.changeCallbacks = append(s.changeCallbacks, fn)
	s.changeCallbackMu.Unlock()
}

func (s *SegmentsInfo) notifyCollectionChanged(collectionID UniqueID) {
	if s == nil || collectionID <= 0 {
		return
	}
	s.changeCallbackMu.RLock()
	cbs := s.changeCallbacks
	s.changeCallbackMu.RUnlock()
	for _, fn := range cbs {
		fn(collectionID)
	}
}

// SegmentInfo wraps datapb.SegmentInfo and patches some extra info on it
type SegmentInfo struct {
	*datapb.SegmentInfo
	LastFlushTime   time.Time
	IsCompacting    bool
	LastWrittenTime time.Time
	// minRowSize is the minimum number of bytes one row is charged by
	// GetSegmentSize and GetResidualSegmentSize; 0 charges the stored bytes
	// only. It is set with WithMinRowSize on the copies a compaction planner
	// works on, to apply a per-segment row cap through the byte based packing,
	// and is never set on a segment stored in meta.
	minRowSize float64
}

// EnsureStats returns a non-nil Statistics view for read-only aggregate
// queries. It does NOT mutate s — concurrent readers would race otherwise.
// The persisted s.Stats is populated eagerly by NewSegmentInfo on
// construction and by the array-mutating operators (AddBinlogsOperator,
// UpdateBinlogsFromSaveBinlogPathsOperator, UpdateSegmentStats), both of
// which run on a clone under the segment's writer lock. When a
// caller hands us a SegmentInfo built via the struct literal
// `&SegmentInfo{SegmentInfo: ...}` with a nil Stats (the only remaining
// path is now legacy tests), we fall back to a transient recompute so
// readers see the right number; we just don't write it back.
func (s *SegmentInfo) EnsureStats() *datapb.Statistics {
	if s.SegmentInfo == nil {
		return nil
	}
	if stats := s.GetStats(); stats != nil {
		return stats
	}
	return storage.BuildStatsFromFieldBinlogs(s.GetBinlogs(), s.GetStatslogs(), s.GetBm25Statslogs(), s.GetDeltalogs())
}

func (s *SegmentInfo) GetResidualSegmentSize() int64 {
	if s.GetNumOfRows() == 0 {
		return 0
	}
	deltaRatio := float64(s.EnsureStats().GetDeleteNumRows()) / float64(s.GetNumOfRows())
	if deltaRatio >= 1.0 {
		// segments with too many deleted rows should be considered as prioritized segments and be compacted definitely
		return s.GetSegmentSize()
	}
	residualRatio := 1.0 - deltaRatio
	return int64(residualRatio * float64(s.GetSegmentSize()))
}

func (s *SegmentInfo) GetEarliestTs() uint64 {
	// For import segments, row timestamps predate the actual commit time.
	// Use commit_timestamp as the effective data age so compaction priority
	// and TTL decisions are not distorted by stale row timestamps.
	if commitTs := s.GetCommitTimestamp(); commitTs != 0 {
		return commitTs
	}
	// Stats.TimestampFrom is the exact min(TimestampFrom) across all insert
	// binlogs (populated by StatisticsCollector on the writer side, or by
	// BuildStatsFromFieldBinlogs on V2 fallback / migration).
	return s.EnsureStats().GetTimestampFrom()
}

// NewSegmentInfo create `SegmentInfo` wrapper from `datapb.SegmentInfo`
//
// Stats is populated from the FieldBinlog arrays when nil so legacy
// segments (persisted before Statistics existed) and live aggregate
// reads agree without callers needing a fallback. EnsureStats covers the
// struct-literal construction path that bypasses this constructor.
func NewSegmentInfo(info *datapb.SegmentInfo) *SegmentInfo {
	if info.Stats == nil {
		info.Stats = storage.BuildStatsFromFieldBinlogs(info.GetBinlogs(), info.GetStatslogs(), info.GetBm25Statslogs(), info.GetDeltalogs())
	}
	s := &SegmentInfo{
		SegmentInfo: info,
	}
	// setup growing fields
	if s.GetState() == commonpb.SegmentState_Growing {
		s.LastFlushTime = time.Now().Add(-1 * paramtable.Get().DataCoordCfg.SegmentFlushInterval.GetAsDuration(time.Second))
		// A growing segment from recovery can be also considered idle.
		s.LastWrittenTime = GetZeroTime()
	}
	return s
}

// NewSegmentsInfo creates a `SegmentsInfo` instance backed by the
// provided MetaStore as the primary proto storage. DC-only fields are kept
// in a local dcState map. Writers of a segment must hold its writer lock.
func NewSegmentsInfo(store metacache.MetaStore) *SegmentsInfo {
	return &SegmentsInfo{
		store:        store,
		dcState:      typeutil.NewConcurrentMap[UniqueID, *dcSegmentState](),
		compactionTo: typeutil.NewConcurrentMap[UniqueID, []UniqueID](),
	}
}

func (s *SegmentsInfo) watchCollectionQuotaChanges() {
	s.store.OnCollectionAdded(s.invalidateQuotaCollection)
	s.store.OnCollectionRemoved(s.invalidateQuotaCollection)
	s.store.OnCollectionDropping(s.invalidateQuotaCollection)
	s.store.OnCollectionAltered(func(old, current *metacache.CollectionInfo) {
		s.invalidateQuotaCollection(current.ID)
	})
}

// RebuildFromStore initializes the DataCoord-side state for every segment
// already present in the shared store. Recovery loads segments straight into
// the store (MetaStore.LoadFromCatalog), bypassing SetSegment, so without this
// the compaction relations and the per-segment transient state would stay
// empty until each segment happens to be written again.
func (s *SegmentsInfo) RebuildFromStore() {
	var compacted []*datapb.SegmentInfo
	all := s.store.GetAllSegments()
	for id, segProto := range all {
		if len(segProto.GetCompactionFrom()) > 0 {
			compacted = append(compacted, segProto)
		}
		s.dcState.Insert(id, newDCSegmentState(segProto))
	}
	s.updateCompactionTo(nil, compacted)
	s.secondaryIndexes.rebuild(all)
}

// newDCSegmentState seeds the transient state of a segment read back from the
// catalog, mirroring what NewSegmentInfo sets for a growing segment.
func newDCSegmentState(segProto *datapb.SegmentInfo) *dcSegmentState {
	dc := &dcSegmentState{}
	if segProto.GetState() == commonpb.SegmentState_Growing {
		dc.lastFlushTime = time.Now().Add(-1 * paramtable.Get().DataCoordCfg.SegmentFlushInterval.GetAsDuration(time.Second))
		// A growing segment from recovery can be also considered idle.
		dc.lastWrittenTime = GetZeroTime()
	}
	return dc
}

func (s *SegmentsInfo) dcStateOf(segmentID UniqueID) *dcSegmentState {
	dc, _ := s.dcState.Get(segmentID)
	return dc
}

// updateDCState replaces the transient state of a segment with a copy changed
// by update, seeding it when the segment entered memory through the store
// rather than through SetSegment. The caller holds the segment's writer lock.
func (s *SegmentsInfo) updateDCState(segmentID UniqueID, update func(dc *dcSegmentState)) {
	var dc dcSegmentState
	if current, ok := s.dcState.Get(segmentID); ok {
		dc = *current
	} else {
		segProto, ok := s.store.GetSegment(segmentID)
		if !ok {
			return
		}
		dc = *newDCSegmentState(segProto)
	}
	update(&dc)
	s.dcState.Insert(segmentID, &dc)
}

// assemble combines a proto SegmentInfo (from MetaStore) with the DC-only
// state (from dcState) into a *SegmentInfo. dc may be nil.
// Callers MUST NOT mutate the returned SegmentInfo.SegmentInfo proto; use the
// SegmentsInfo setter methods which clone before writing.
func (s *SegmentsInfo) assemble(segProto *datapb.SegmentInfo, dc *dcSegmentState) *SegmentInfo {
	si := &SegmentInfo{}
	s.fill(si, segProto, dc)
	return si
}

func (s *SegmentsInfo) fill(si *SegmentInfo, segProto *datapb.SegmentInfo, dc *dcSegmentState) {
	*si = SegmentInfo{SegmentInfo: segProto}
	if dc != nil {
		si.LastFlushTime = dc.lastFlushTime
		si.IsCompacting = dc.isCompacting
		si.LastWrittenTime = dc.lastWrittenTime
	}
}

// GetSegment returns SegmentInfo
// the logPath in meta is empty
// Callers MUST NOT mutate the returned SegmentInfo.SegmentInfo proto; use the
// SegmentsInfo setter methods which clone before writing.
func (s *SegmentsInfo) GetSegment(segmentID UniqueID) *SegmentInfo {
	segProto, ok := s.store.GetSegment(segmentID)
	if !ok {
		return nil
	}
	return s.assemble(segProto, s.dcStateOf(segmentID))
}

// GetSegmentsByIDs returns the segments of segmentIDs read at one point in time.
func (s *SegmentsInfo) GetSegmentsByIDs(segmentIDs []UniqueID) map[UniqueID]*SegmentInfo {
	protos := s.store.GetSegmentsByIDs(segmentIDs)
	result := make(map[UniqueID]*SegmentInfo, len(protos))
	for id, segProto := range protos {
		result[id] = s.assemble(segProto, s.dcStateOf(id))
	}
	return result
}

// GetSegments iterates internal map and returns all SegmentInfo in a slice
// no deep copy applied
// the logPath in meta is empty
func (s *SegmentsInfo) GetSegments() []*SegmentInfo {
	all := s.store.GetAllSegments()
	result := make([]*SegmentInfo, 0, len(all))
	for id, segProto := range all {
		result = append(result, s.assemble(segProto, s.dcStateOf(id)))
	}
	return result
}

func (s *SegmentsInfo) candidateProtos(criterion *segmentCriterion) map[UniqueID]*datapb.SegmentInfo {
	var protos map[int64]*datapb.SegmentInfo
	switch {
	case criterion.collectionID > 0 && criterion.channel != "":
		collSegs := s.store.GetSegments(criterion.collectionID)
		protos = make(map[int64]*datapb.SegmentInfo)
		for id, seg := range collSegs {
			if seg.GetInsertChannel() == criterion.channel {
				protos[id] = seg
			}
		}
	case criterion.collectionID > 0:
		protos = s.store.GetSegments(criterion.collectionID)
	case criterion.channel != "":
		protos = s.store.GetSegmentsByChannel(criterion.channel)
	default:
		protos = s.store.GetAllSegments()
	}
	return protos
}

func (s *SegmentsInfo) GetSegmentsBySelector(filters ...SegmentFilter) []*SegmentInfo {
	result := make([]*SegmentInfo, 0)
	s.RangeReused(func(segment *SegmentInfo) bool {
		result = append(result, segment.ShadowClone())
		return true
	}, filters...)
	return result
}

// RangeReused visits the selected segments using one wrapper valid only during fn.
// Keep segment.ShadowClone() to retain it. The proto snapshot still comes from
// MetaStore, preserving its per-collection atomic publication guarantees. No
// SegmentInfo is allocated for a segment the visitor does not retain.
func (s *SegmentsInfo) RangeReused(fn func(segment *SegmentInfo) bool, filters ...SegmentFilter) {
	criterion := &segmentCriterion{}
	for _, filter := range filters {
		filter.AddFilter(criterion)
	}
	segment := &SegmentInfo{}
	for id, segProto := range s.candidateProtos(criterion) {
		s.fill(segment, segProto, s.dcStateOf(id))
		if criterion.Match(segment) && !fn(segment) {
			return
		}
	}
}

func (s *SegmentsInfo) GetRealSegmentsForChannel(channel string) []*SegmentInfo {
	protos := s.store.GetSegmentsByChannel(channel)
	var result []*SegmentInfo
	for id, p := range protos {
		if !p.GetIsFake() {
			result = append(result, s.assemble(p, s.dcStateOf(id)))
		}
	}
	return result
}

// GetCompactionTo returns the segment that the provided segment is compacted to.
// Return (nil, false) if given segmentID can not found in the meta and compact to is nil.
// Return (nil, true) if given segmentID can be found with no compaction to.
// Return (notnil, true) if given segmentID can be found and has compaction to.
//
// The relation and the segments are read while no write of the collection is
// in flight, so a compacted segment is never seen without its outputs.
func (s *SegmentsInfo) GetCompactionTo(fromSegmentID int64) ([]*SegmentInfo, bool) {
	from, exist := s.store.GetSegment(fromSegmentID)
	if !exist {
		return s.compactionToOf(fromSegmentID), false
	}
	var result []*SegmentInfo
	s.store.ViewCollection(from.GetCollectionID(), func() {
		_, exist = s.store.GetSegment(fromSegmentID)
		result = s.compactionToOf(fromSegmentID)
	})
	return result, exist
}

func (s *SegmentsInfo) compactionToOf(fromSegmentID int64) []*SegmentInfo {
	compactTos, ok := s.compactionTo.Get(fromSegmentID)
	if !ok {
		return nil
	}
	result := []*SegmentInfo{}
	for _, compactTo := range compactTos {
		segProto, ok := s.store.GetSegment(compactTo)
		if !ok {
			mlog.Warn(context.TODO(), "compactionTo relation is broken", mlog.Int64("from", fromSegmentID), mlog.Int64("to", compactTo))
			return nil
		}
		result = append(result, s.assemble(segProto, s.dcStateOf(compactTo)))
	}
	return result
}

func (s *SegmentsInfo) DropSegment(segmentID UniqueID) {
	seg, ok := s.store.GetSegment(segmentID)
	if !ok {
		return
	}
	s.store.ApplySegments(nil, []int64{segmentID}, func() {
		s.deleteCompactFrom(seg.GetCompactionFrom())
		s.invalidateQuota(seg, nil)
		s.secondaryIndexes.update(seg, nil)
	})
	s.dcState.Remove(segmentID)
	s.notifyCollectionChanged(seg.GetCollectionID())
}

// normalizeSegmentRowCount reconciles a V1/V2 segment's NumOfRows with its
// insert binlogs before the segment enters memory. The catalog applies the same
// correction, but only to the copy it persists (kv_catalog.go), which would
// leave the in-memory segment — the one QueryCoord reads through the shared
// store — carrying the stale count until the next reload.
//
// V3 segments are exempt: their binlog arrays are a pass-through cache that can
// be empty after recovery or contain only an incremental update, so an
// array-derived count would be wrong.
func normalizeSegmentRowCount(segProto *datapb.SegmentInfo) {
	if segProto.GetStorageVersion() == storage.StorageV3 || segProto.GetManifestPath() != "" {
		return
	}
	segmentutil.ReCalcRowCount(segProto, segProto)
}

func (s *SegmentsInfo) SetSegment(segmentID UniqueID, segment *SegmentInfo) {
	s.PublishSegments([]*SegmentInfo{segment})
}

// PublishSegments installs the values of one write together: a reader of
// several segments of the collection, and of its compaction relations, sees
// all of them or none. The caller holds the writer locks of the segments.
func (s *SegmentsInfo) PublishSegments(segments []*SegmentInfo) {
	protos := make([]*datapb.SegmentInfo, len(segments))
	olds := make([]*datapb.SegmentInfo, len(segments))
	for i, segment := range segments {
		normalizeSegmentRowCount(segment.SegmentInfo)
		protos[i] = segment.SegmentInfo
		olds[i], _ = s.store.GetSegment(segment.GetID())
	}
	s.store.ApplySegments(protos, nil, func() {
		s.updateCompactionTo(olds, protos)
		for i, segment := range protos {
			s.invalidateQuota(olds[i], segment)
		}
		s.secondaryIndexes.updateBatch(olds, protos)
	})
	for _, segment := range segments {
		s.dcState.Insert(segment.GetID(), &dcSegmentState{
			lastFlushTime:   segment.LastFlushTime,
			isCompacting:    segment.IsCompacting,
			lastWrittenTime: segment.LastWrittenTime,
		})
	}
	if len(protos) == 1 {
		s.notifyCollectionChanged(protos[0].GetCollectionID())
	} else if len(protos) > 1 {
		var lastColl UniqueID
		var notified map[UniqueID]struct{}
		for i, seg := range protos {
			collID := seg.GetCollectionID()
			if i == 0 {
				lastColl = collID
				s.notifyCollectionChanged(collID)
				continue
			}
			if collID == lastColl {
				continue
			}
			if notified == nil {
				notified = map[UniqueID]struct{}{lastColl: {}}
			}
			if _, ok := notified[collID]; ok {
				continue
			}
			notified[collID] = struct{}{}
			s.notifyCollectionChanged(collID)
		}
	}
}

// modifyProto clones the proto for segmentID, applies fn, and writes it back.
func (s *SegmentsInfo) ModifyProto(segmentID UniqueID, fn func(*datapb.SegmentInfo)) {
	seg, ok := s.store.GetSegment(segmentID)
	if !ok {
		return
	}
	cloned := proto.Clone(seg).(*datapb.SegmentInfo)
	fn(cloned)
	s.store.ApplySegments([]*datapb.SegmentInfo{cloned}, nil, func() {
		// Positions and allocation bookkeeping do not affect quota inputs.
		if seg.GetNumOfRows() != cloned.GetNumOfRows() || seg.GetState() != cloned.GetState() ||
			seg.GetIsImporting() != cloned.GetIsImporting() || seg.GetLevel() != cloned.GetLevel() ||
			seg.GetCollectionID() != cloned.GetCollectionID() || seg.GetPartitionID() != cloned.GetPartitionID() ||
			!proto.Equal(seg.GetStats(), cloned.GetStats()) {
			s.invalidateQuota(seg, cloned)
		}
		s.secondaryIndexes.update(seg, cloned)
	})
	s.notifyCollectionChanged(cloned.GetCollectionID())
}

func (s *SegmentsInfo) SetLastWrittenTime(segmentID UniqueID) {
	s.updateDCState(segmentID, func(dc *dcSegmentState) {
		dc.lastWrittenTime = time.Now()
	})
}

func (s *SegmentsInfo) SetFlushTime(segmentID UniqueID, t time.Time) {
	s.updateDCState(segmentID, func(dc *dcSegmentState) {
		dc.lastFlushTime = t
	})
}

// SetIsCompacting sets compaction status for segment. This is DC-only
// transient state, so it touches dcState and nothing else: the segment proto
// is not rewritten and the store's indexes are not involved. The stale
// secondary-index problem the old implementation had here is gone with the
// indexes themselves, which now live in MetaStore and are maintained on every
// segment write.
func (s *SegmentsInfo) SetIsCompacting(segmentID UniqueID, isCompacting bool) {
	s.updateDCState(segmentID, func(dc *dcSegmentState) {
		dc.isCompacting = isCompacting
	})
	if !isCompacting {
		if segProto, ok := s.store.GetSegment(segmentID); ok {
			s.notifyCollectionChanged(segProto.GetCollectionID())
		}
	}
}

func (s *SegmentInfo) IsDeltaLogExists(logID int64) bool {
	for _, deltaLogs := range s.GetDeltalogs() {
		for _, l := range deltaLogs.GetBinlogs() {
			if l.GetLogID() == logID {
				return true
			}
		}
	}
	return false
}

func (s *SegmentInfo) IsStatsLogExists(logID int64) bool {
	for _, statsLogs := range s.GetStatslogs() {
		for _, l := range statsLogs.GetBinlogs() {
			if l.GetLogID() == logID {
				return true
			}
		}
	}
	return false
}

func (s *SegmentsInfo) SetLevel(segmentID UniqueID, level datapb.SegmentLevel) {
	s.ModifyProto(segmentID, func(seg *datapb.SegmentInfo) { seg.Level = level })
}

// Clone deep clone the segment info and return a new instance. Stats lives
// on the proto and is copied by proto.Clone, so the cloned segment's
// aggregate reads stay consistent with its (cloned) binlog arrays. Opts
// that replace binlogs should also refresh Stats eagerly (recompute via
// storage.BuildStatsFromFieldBinlogs); EnsureStats no longer writes back lazily —
// concurrent RLock readers would race.
func (s *SegmentInfo) Clone(opts ...SegmentInfoOption) *SegmentInfo {
	info := proto.Clone(s.SegmentInfo).(*datapb.SegmentInfo)
	cloned := &SegmentInfo{
		SegmentInfo:     info,
		LastFlushTime:   s.LastFlushTime,
		IsCompacting:    s.IsCompacting,
		LastWrittenTime: s.LastWrittenTime,
		minRowSize:      s.minRowSize,
	}
	for _, opt := range opts {
		opt(cloned)
	}
	return cloned
}

// ShadowClone shadow clone the segment and return a new instance
func (s *SegmentInfo) ShadowClone(opts ...SegmentInfoOption) *SegmentInfo {
	cloned := &SegmentInfo{
		SegmentInfo:     s.SegmentInfo,
		LastFlushTime:   s.LastFlushTime,
		IsCompacting:    s.IsCompacting,
		LastWrittenTime: s.LastWrittenTime,
		minRowSize:      s.minRowSize,
	}
	for _, opt := range opts {
		opt(cloned)
	}
	return cloned
}

// updateCompactionTo applies the compaction relation changes of segments in
// order: for each segments[i], every list named by olds[i].CompactionFrom (olds
// may be shorter or hold nil) is dropped whole, then segments[i] joins the list
// of each segment it was compacted from. Each changed list is copied and stored
// once, so a list that many of the segments share (a clustering compaction's
// inputs) is not copied once per segment. A stored list is never appended to in
// place.
func (s *SegmentsInfo) updateCompactionTo(olds, segments []*datapb.SegmentInfo) {
	lists := make(map[UniqueID][]UniqueID)
	for i, segment := range segments {
		if i < len(olds) {
			for _, from := range olds[i].GetCompactionFrom() {
				lists[from] = nil
			}
		}
		for _, from := range segment.GetCompactionFrom() {
			list, ok := lists[from]
			if !ok {
				stored, _ := s.compactionTo.Get(from)
				list = slices.Clip(stored)
			}
			lists[from] = append(list, segment.GetID())
		}
	}
	for from, list := range lists {
		if len(list) == 0 {
			s.compactionTo.Remove(from)
		} else {
			s.compactionTo.Insert(from, list)
		}
	}
}

func (s *SegmentsInfo) deleteCompactFrom(compactionFrom []int64) {
	for _, from := range compactionFrom {
		s.compactionTo.Remove(from)
	}
}

// SegmentInfoOption is the option to set fields in segment info
type SegmentInfoOption func(segment *SegmentInfo)

// WithMinRowSize makes GetSegmentSize and GetResidualSegmentSize of the copy
// charge at least minRowSize bytes per row. See SegmentInfo.minRowSize.
func WithMinRowSize(minRowSize float64) SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.minRowSize = minRowSize
	}
}

// SetRowCount is the option to set row count for segment info
func SetRowCount(rowCount int64) SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.NumOfRows = rowCount
	}
}

// SetState is the option to set state for segment info
func SetState(state commonpb.SegmentState) SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.State = state
	}
}

// SetDmlPosition is the option to set dml position for segment info
func SetDmlPosition(pos *msgpb.MsgPosition) SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.DmlPosition = pos
	}
}

// SetStartPosition is the option to set start position for segment info
func SetStartPosition(pos *msgpb.MsgPosition) SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.StartPosition = pos
	}
}

// SetLastWrittenTime is the option to set last writtent time for segment info
func SetLastWrittenTime() SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.LastWrittenTime = time.Now()
	}
}

// SetFlushTime is the option to set flush time for segment info
func SetFlushTime(t time.Time) SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.LastFlushTime = t
	}
}

// SetIsCompacting is the option to set compaction state for segment info
func SetIsCompacting(isCompacting bool) SegmentInfoOption {
	return func(segment *SegmentInfo) {
		segment.IsCompacting = isCompacting
	}
}

func (s *SegmentInfo) GetSegmentSize() int64 {
	stats := s.EnsureStats()
	size := stats.GetInsertBinlogSize() + stats.GetStatsBinlogSize() + stats.GetDeltaBinlogSize()
	if s.minRowSize > 0 {
		size = max(size, int64(float64(s.GetNumOfRows())*s.minRowSize))
	}
	return size
}

// RecordedFieldSize is the bytes meta recorded for one field of the segment:
// its own FieldBinlog (or the column group that contains it) in storage v1/v2,
// and, for a StorageV3 manifest segment that persists no FieldBinlog arrays,
// the matching column group in Stats.LoadResource (GroupId or member FieldIds).
// It is 0 when meta holds nothing for the field, so the caller can decide what
// to fall back to.
func (s *SegmentInfo) RecordedFieldSize(fieldID int64) int64 {
	var size int64
	for _, binlogs := range s.GetBinlogs() {
		if binlogs.GetFieldID() == fieldID {
			for _, l := range binlogs.GetBinlogs() {
				size += l.GetMemorySize()
			}
		} else {
			for _, childFieldID := range binlogs.GetChildFields() {
				if childFieldID == fieldID {
					for _, l := range binlogs.GetBinlogs() {
						size += l.GetMemorySize()
					}
				}
			}
		}
	}
	// StorageV3 manifest segments persist no FieldBinlog arrays (the manifest
	// is the source of truth), so the loop above sums nothing for them. Their
	// per-column-group sizes ship inside Stats.LoadResource instead; mirror the
	// array matching rules (GroupId or member FieldIds) so both storage
	// versions size the same field the same.
	if size <= 0 {
		for _, group := range s.EnsureStats().GetLoadResource().GetColumnGroups() {
			if group.GetGroupId() == fieldID || slices.Contains(group.GetFieldIds(), fieldID) {
				size += group.GetMemorySize()
			}
		}
	}
	return size
}

// GetFieldBinlogSize is RecordedFieldSize with the whole segment as the
// fallback for a field meta knows nothing about.
func (s *SegmentInfo) GetFieldBinlogSize(fieldID int64) int64 {
	if size := s.RecordedFieldSize(fieldID); size > 0 {
		return size
	}
	return s.GetSegmentSize()
}

func (s *SegmentInfo) getDeltaCount() int64 {
	return s.EnsureStats().GetDeleteNumRows()
}

// GetL0DeltaCount counts DELETE and UPDATE PK operations in an L0 backlog.
func (s *SegmentInfo) GetL0DeltaCount() int64 {
	stats := s.EnsureStats()
	return stats.GetDeleteNumRows() + stats.GetUpdateNumRows()
}

// SegmentInfoSelector is the function type to select SegmentInfo from meta
type SegmentInfoSelector func(*SegmentInfo) bool

// ValidateManifestSegment checks that segments with manifest_path have empty
// legacy stats fields. Returns a descriptive message if validation fails,
// or empty string if the segment is valid.
func ValidateManifestSegment(info *SegmentInfo) string {
	if info.GetManifestPath() == "" {
		return ""
	}

	var nonEmpty []string
	if len(info.GetStatslogs()) > 0 {
		nonEmpty = append(nonEmpty, fmt.Sprintf("statslogs(%d)", len(info.GetStatslogs())))
	}
	if len(info.GetBm25Statslogs()) > 0 {
		nonEmpty = append(nonEmpty, fmt.Sprintf("bm25statslogs(%d)", len(info.GetBm25Statslogs())))
	}
	if len(info.GetTextStatsLogs()) > 0 {
		nonEmpty = append(nonEmpty, fmt.Sprintf("textStatsLogs(%d)", len(info.GetTextStatsLogs())))
	}
	if len(info.GetJsonKeyStats()) > 0 {
		nonEmpty = append(nonEmpty, fmt.Sprintf("jsonKeyStats(%d)", len(info.GetJsonKeyStats())))
	}

	if len(nonEmpty) > 0 {
		return fmt.Sprintf("segment %d has manifest_path but non-empty legacy stats fields: %v",
			info.GetID(), nonEmpty)
	}
	return ""
}

// segmentEffectiveTs returns the start-position timestamp that governs temporal
// decisions for a segment. For import segments with a non-zero commit_timestamp,
// commit_timestamp overrides start_position.Timestamp because the data was not
// "officially present" until the import was committed.
func SegmentEffectiveTs(seg *datapb.SegmentInfo) uint64 {
	if ts := seg.GetCommitTimestamp(); ts != 0 {
		return ts
	}
	return seg.GetStartPosition().GetTimestamp()
}

// segmentEffectiveDmlTs returns the DML-position timestamp for temporal decisions.
// Same override logic as segmentEffectiveTs but for dml_position consumers
// (GC eligibility, TruncateChannelByTime).
func SegmentEffectiveDmlTs(seg *datapb.SegmentInfo) uint64 {
	if ts := seg.GetCommitTimestamp(); ts != 0 {
		return ts
	}
	return seg.GetDmlPosition().GetTimestamp()
}
