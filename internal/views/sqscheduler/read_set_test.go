package sqscheduler

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type countedReadHandle struct {
	id       int64
	releases int
}

func (h *countedReadHandle) ID() int64 { return h.id }
func (h *countedReadHandle) Release()  { h.releases++ }

func TestHitPinKeepsOnlyWinningScheduledReads(t *testing.T) {
	loser, winner := &countedReadHandle{id: 12}, &countedReadHandle{id: 9}
	a, b := segments.NewMockSegment(t), segments.NewMockSegment(t)
	a.EXPECT().ID().Return(loser.id)
	b.EXPECT().ID().Return(winner.id)
	var store hitpin.Store
	reads := NewSearchHitReadSet(nil, querypb.DataScope_Historical, 11, "ch", []PinnedSegment{{Segment: a}, {Segment: b}}, []*countedReadHandle{loser, winner}, &store)
	scan := reads.Retain()
	pins := reads.TakeHitHandles(map[int64]struct{}{winner.id: {}})
	require.Len(t, pins, 1)
	require.Same(t, b, pins[0].(*PinnedHit).Segment)
	reads.Release()
	require.Zero(t, loser.releases)
	scan.Release()
	require.Equal(t, 1, loser.releases)
	require.Zero(t, winner.releases)
	pins[0].Release()
	require.Equal(t, 1, winner.releases)
}
