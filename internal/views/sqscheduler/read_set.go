package sqscheduler

import (
	"sort"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// PinnedSegment identifies the concrete read bound by the provider. A nil
// identity excludes the segment from batching. Non-nil identities are comparable.
type PinnedSegment struct {
	Segment         segments.Segment
	ReadIdentity    any
	CanReadHitField func(int64) bool
}

type PinnedSegments struct {
	HitKey        [32]byte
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
