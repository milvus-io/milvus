package growingruntime

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func loadFieldIDs(fields []*viewpb.LoadFieldConfig) []int64 {
	if len(fields) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(fields))
	for _, field := range fields {
		ids = append(ids, field.GetFieldId())
	}
	return ids
}

// Builder converts WAL-side growing state into queryable csegment-backed
// resources for the requested latest DataVersion.
type Builder interface {
	NewRuntime() (*Runtime, error)
}

type pendingSeal struct {
	sealedAt        qviews.DataVersion
	flushTimeTick   uint64
	fromSplitSource bool
}

// Runtime is the csegment-backed growing side prepared for one DataVersion.
type Runtime struct {
	prepareMu sync.Mutex
	eventMu   sync.Mutex
	eventCond *sync.Cond
	refresh   *partitionRefresh
	view      walview.VChannelWALView

	mu         sync.RWMutex
	closed     bool
	collection *segcore.CCollection
	// Each replay owns its ordered write schema, even when partition refresh
	// borrows a collection whose serving dispatcher has already advanced.
	writeSchema                  *schemapb.CollectionSchema
	loadedPartitions             map[int64]struct{} // nil: unrestricted; empty: none
	segments                     map[int64]*growingSegment
	pendingSeals                 map[int64]pendingSeal
	segmentIDs                   []int64
	truncateDataVersion          qviews.DataVersion
	hasTruncateDataVersion       bool
	closeOnce                    sync.Once
	queryRefs                    int
	growingWatermark             syncutil.WatermarkNotifier
	transformWatermark           syncutil.WatermarkNotifier
	splitSourceGrowingWatermark  syncutil.WatermarkNotifier
	splitSourceGrowingTimeTick   atomic.Uint64
	splitSourceTransformTimeTick atomic.Uint64
	hasPendingRelease            atomic.Bool
	hasSplitSource               atomic.Bool
	splitSourceDrainedVersion    qviews.DataVersion
	hasSplitSourceDrained        bool
}

func newRuntime() *Runtime {
	runtime := &Runtime{
		segments:     make(map[int64]*growingSegment),
		pendingSeals: make(map[int64]pendingSeal),
	}
	runtime.eventCond = sync.NewCond(&runtime.eventMu)
	return runtime
}

func (r *Runtime) AppliedGrowingTimeTick() uint64 {
	if r == nil {
		return 0
	}
	return r.growingWatermark.Current()
}

func (r *Runtime) AppliedTransformTimeTick() uint64 {
	if r == nil {
		return 0
	}
	return r.transformWatermark.Current()
}

func (r *Runtime) Segment(segmentID int64) (segcore.CSegment, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	segment := r.segments[segmentID]
	r.mu.RUnlock()
	if segment == nil {
		return nil, false
	}
	return segment.csegment()
}

func (r *Runtime) SegmentFlushed(segmentID int64) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	segment := r.segments[segmentID]
	r.mu.RUnlock()
	return segment != nil && segment.isFlushed()
}

func (r *Runtime) SegmentIDs() []int64 {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]int64(nil), r.segmentIDs...)
}

func (r *Runtime) Truncate(minDataVersion qviews.DataVersion) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.hasTruncateDataVersion || minDataVersion.GT(r.truncateDataVersion) {
		r.truncateDataVersion = minDataVersion
		r.hasTruncateDataVersion = true
	}
	segmentsToRelease := r.collectSegmentsToReleaseLocked()
	r.mu.Unlock()
	for _, segment := range segmentsToRelease {
		segment.release()
	}
}

func (r *Runtime) Advance(minDataVersion qviews.DataVersion) {
	r.Truncate(minDataVersion)
}

func (r *Runtime) removeSegmentMetadataLocked(segmentID int64) {
	delete(r.segments, segmentID)
	for i, id := range r.segmentIDs {
		if id == segmentID {
			r.segmentIDs = append(r.segmentIDs[:i], r.segmentIDs[i+1:]...)
			return
		}
	}
}

func (r *Runtime) pendingSealsPrunableLocked(appliedGrowingTimeTick, appliedSplitGrowingTimeTick uint64) bool {
	if appliedGrowingTimeTick == 0 {
		return false
	}
	if r.hasSplitSource.Load() || appliedSplitGrowingTimeTick > 0 {
		return appliedSplitGrowingTimeTick >= math.MaxUint64-1
	}
	return true
}

func (r *Runtime) collectSegmentsToReleaseLocked() []*growingSegment {
	if !r.hasTruncateDataVersion {
		return nil
	}
	var segmentsToRelease []*growingSegment
	// Publish interest before reading the frontier so a concurrent advance
	// either enters collection or is observed by this scan.
	r.hasPendingRelease.Store(true)
	appliedGrowingTimeTick := r.growingWatermark.Current()
	appliedSplitGrowingTimeTick := r.splitSourceGrowingTimeTick.Load()
	pending := false
	for segmentID, segment := range r.segments {
		frontier := appliedGrowingTimeTick
		if segment.isFromSplitSource() {
			frontier = appliedSplitGrowingTimeTick
		}
		release, wait := segment.releaseAt(r.truncateDataVersion, frontier)
		pending = pending || wait
		if release {
			segmentsToRelease = append(segmentsToRelease, segment)
			r.removeSegmentMetadataLocked(segmentID)
		}
	}
	prunable := r.pendingSealsPrunableLocked(appliedGrowingTimeTick, appliedSplitGrowingTimeTick)
	for id, ps := range r.pendingSeals {
		if !ps.sealedAt.GT(r.truncateDataVersion) {
			if prunable {
				delete(r.pendingSeals, id)
			} else {
				pending = true
			}
		}
	}
	r.hasPendingRelease.Store(pending)
	return segmentsToRelease
}

func (r *Runtime) Close() {
	if r == nil {
		return
	}
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.hasPendingRelease.Store(false)
		segments := make([]*growingSegment, 0, len(r.segments))
		for _, segment := range r.segments {
			segments = append(segments, segment)
		}
		r.segments = nil
		r.segmentIDs = nil
		collection := r.releaseCollectionIfIdleLocked()
		r.mu.Unlock()
		err := viewerror.NewViewInvalidated("growing runtime is closed")
		r.growingWatermark.Close(err)
		r.transformWatermark.Close(err)
		r.splitSourceGrowingWatermark.Close(err)
		for _, segment := range segments {
			segment.release()
		}
		if collection != nil {
			collection.Release()
		}
	})
}

func (r *Runtime) pinQueryLocked() bool {
	if r.closed {
		return false
	}
	r.queryRefs++
	return true
}

func (r *Runtime) unpinQuery() {
	r.mu.Lock()
	r.queryRefs--
	collection := r.releaseCollectionIfIdleLocked()
	r.mu.Unlock()
	if collection != nil {
		collection.Release()
	}
}

func (r *Runtime) releaseCollectionIfIdleLocked() *segcore.CCollection {
	if !r.closed || r.queryRefs > 0 || r.collection == nil {
		return nil
	}
	collection := r.collection
	r.collection = nil
	return collection
}

// WriteSchemaVersion is the schema already applied on the serialized WAL path.
func (r *Runtime) WriteSchemaVersion() int32 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.writeSchema.GetVersion()
}
