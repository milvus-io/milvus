package sqscheduler

import (
	"sort"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// PinnedSegment identifies the concrete read bound by the provider. A nil
// identity excludes the segment from batching. Non-nil identities are comparable.
type PinnedSegment struct {
	Segment      segments.Segment
	ReadIdentity any
}

type PinnedSegments struct {
	HitStore      *hitpin.Store
	hits          map[int64]*PinnedHit
	Collection    *segments.Collection
	Scope         querypb.DataScope
	ReadTimestamp uint64
	VChannel      string
	Segments      []PinnedSegment
	refs          atomic.Int64
	release       func()
}

func NewPinnedSegments(collection *segments.Collection, scope querypb.DataScope, timestamp uint64, channel string, selected []PinnedSegment, release func()) *PinnedSegments {
	sort.Slice(selected, func(i, j int) bool { return selected[i].Segment.ID() < selected[j].Segment.ID() })
	reads := &PinnedSegments{Collection: collection, Scope: scope, ReadTimestamp: timestamp, VChannel: channel, Segments: selected, release: release}
	reads.refs.Store(1)
	return reads
}

// Retain requires a live reference. Each owner releases its reference once.
func (r *PinnedSegments) Retain() *PinnedSegments {
	r.refs.Add(1)
	return r
}

func (r *PinnedSegments) Release() {
	if r.refs.Add(-1) == 0 && r.release != nil {
		r.release()
	}
}

func (r *PinnedSegments) IDs() []int64 {
	ids := make([]int64, len(r.Segments))
	for i, seg := range r.Segments {
		ids[i] = seg.Segment.ID()
	}
	return ids
}

func (r *PinnedSegments) Selected() []segments.Segment {
	selected := make([]segments.Segment, len(r.Segments))
	for i, seg := range r.Segments {
		selected[i] = seg.Segment
	}
	return selected
}

// PinnedHit shares ownership of exactly one native read with the scheduler.
type PinnedHit struct {
	Collection *segments.Collection
	Segment    segments.Segment
	Handle     hitpin.Handle
	refs       atomic.Int64
}

func (h *PinnedHit) ID() int64 { return h.Handle.ID() }
func (h *PinnedHit) Release() {
	if h.refs.Add(-1) == 0 {
		h.Handle.Release()
	}
}

// NewSearchHitReadSet takes ownership of the supplied handles. Winners can
// outlive this read set, while each losing handle is released with the scan.
func NewSearchHitReadSet[T hitpin.Handle](collection *segments.Collection, scope querypb.DataScope, timestamp uint64, channel string, selected []PinnedSegment, handles []T, store *hitpin.Store) *PinnedSegments {
	hits := make(map[int64]*PinnedHit, len(handles))
	for i, h := range handles {
		hit := &PinnedHit{Collection: collection, Segment: selected[i].Segment, Handle: h}
		hit.refs.Store(1)
		hits[h.ID()] = hit
	}
	reads := NewPinnedSegments(collection, scope, timestamp, channel, selected, func() {
		for _, h := range hits {
			h.Release()
		}
	})
	reads.HitStore = store
	reads.hits = hits
	return reads
}

func (r *PinnedSegments) TakeHitHandles(wanted map[int64]struct{}) []hitpin.Handle {
	out := make([]hitpin.Handle, 0, len(wanted))
	for id := range wanted {
		if h := r.hits[id]; h != nil {
			h.refs.Add(1)
			out = append(out, h)
		}
	}
	return out
}
