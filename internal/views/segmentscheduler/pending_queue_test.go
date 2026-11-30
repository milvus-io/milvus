package segmentscheduler

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestFIFOSegmentQueue(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize
	old := cfg.SwapTempValue("2")
	defer cfg.SwapTempValue(old)

	key := 1
	other := 2
	a := &SegmentSQTask{identity: key}
	b := &SegmentSQTask{identity: other}
	c := &SegmentSQTask{identity: key}
	d := &SegmentSQTask{identity: key}
	query := &SegmentSQTask{}
	q := new(fifoPendingQueue)

	require.Nil(t, q.peek())
	require.NoError(t, q.pushBatch([]*SegmentSQTask{a}))
	require.NoError(t, q.pushBatch([]*SegmentSQTask{b, c, d, query}))
	require.Equal(t, 5, q.order.Len())
	require.ErrorIs(t, q.pushBatch([]*SegmentSQTask{{}, {}}), merr.ErrServiceTooManyRequests)
	require.NoError(t, q.pushBatch(nil))
	require.Same(t, a, q.peek())
	require.Equal(t, []*SegmentSQTask{c, d}, q.candidates(a, 10))
	require.Equal(t, []*SegmentSQTask{c}, q.candidates(a, 1))
	require.Empty(t, q.candidates(query, 5))
	require.Empty(t, q.candidates(b, 5))
	require.True(t, q.remove(c))
	require.False(t, q.remove(c))
	require.Equal(t, []*SegmentSQTask{d}, q.candidates(a, 10))

	cfg.SwapTempValue("0")
	require.NoError(t, q.pushBatch([]*SegmentSQTask{c}))
	for _, want := range []*SegmentSQTask{a, b, d, query, c} {
		require.Same(t, want, q.peek())
		require.True(t, q.remove(want))
	}
	require.Empty(t, q.bySegment)
	require.Nil(t, q.peek())
}
