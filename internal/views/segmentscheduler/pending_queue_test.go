package segmentscheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFIFOSegmentQueue(t *testing.T) {
	key := 1
	other := 2
	a := &SegmentSQTask{identity: key}
	b := &SegmentSQTask{identity: other}
	c := &SegmentSQTask{identity: key}
	d := &SegmentSQTask{identity: key}
	query := &SegmentSQTask{}
	q := new(fifoPendingQueue)

	for _, entry := range []*SegmentSQTask{a, b, c, d, query} {
		entry.request = &sqRequest{}
	}
	require.Nil(t, q.peek())
	q.push([]*SegmentSQTask{a})
	q.push([]*SegmentSQTask{b, c, d, query})
	require.Equal(t, 5, q.order.Len())
	q.push(nil)
	require.Same(t, a, q.peek())
	require.Equal(t, []*SegmentSQTask{c, d}, q.candidates(a, 10))
	require.Equal(t, []*SegmentSQTask{c}, q.candidates(a, 1))
	require.Empty(t, q.candidates(query, 5))
	require.Empty(t, q.candidates(b, 5))
	require.True(t, q.remove(c))
	require.False(t, q.remove(c))
	require.Equal(t, []*SegmentSQTask{d}, q.candidates(a, 10))

	q.push([]*SegmentSQTask{c})
	for _, want := range []*SegmentSQTask{a, b, d, query, c} {
		require.Same(t, want, q.peek())
		require.True(t, q.remove(want))
	}
	require.Empty(t, q.bySegment)
	require.Nil(t, q.peek())
}
