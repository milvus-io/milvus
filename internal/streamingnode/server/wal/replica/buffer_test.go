package replica

import (
	"context"
	"io"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestIdleRangeOnlyReleasesQueries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBuffer(100)
		b.QueryMVCC().SeedReplica(100, map[string]*viewpb.QueryPlanMVCC{
			"v": {GrowingTimetick: 98, TransformingTimetick: 90},
		})
		query, handoff := make(chan error, 1), make(chan error, 1)
		go func() { query <- b.WaitQueryThrough(t.Context(), 400) }()
		go func() { handoff <- b.WaitThrough(t.Context(), 400) }()
		synctest.Wait()
		require.Empty(t, query)
		b.ObserveEmptyRange(1, 100, 500)
		synctest.Wait()
		require.NoError(t, <-query)
		require.NoError(t, b.WaitQueryThrough(t.Context(), 400))
		require.Empty(t, handoff)
		require.EqualValues(t, 500, b.QueryThrough())
		require.EqualValues(t, 100, b.Through())
		b.Truncate(500)
		floor, _ := b.Floor()
		require.EqualValues(t, 100, floor)
		pair, ok := b.QueryMVCC().ReplicaSnapshot("v", 400)
		require.True(t, ok)
		require.EqualValues(t, 98, pair.GrowingTimetick)
		require.EqualValues(t, 90, pair.TransformingTimetick)
		b.Observe(nil, 550)
		require.NoError(t, <-handoff)
		require.EqualValues(t, 550, b.QueryThrough())
		b.Close()
		b.ObserveEmptyRange(1, 550, 600)
		require.EqualValues(t, 550, b.QueryThrough())
		require.ErrorIs(t, b.WaitQueryThrough(t.Context(), 400), io.EOF)
	})
}

func TestQueryThroughRetainsEarlierProof(t *testing.T) {
	b := NewBuffer(100)
	defer b.Close()
	b.ObserveEmptyRange(1, 100, 500)
	b.ObserveEmptyRange(1, 550, 550)
	require.EqualValues(t, 500, b.QueryThrough())
	require.EqualValues(t, 100, b.Through())
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // Only waits that already have coverage can succeed.
	require.NoError(t, b.WaitQueryThrough(ctx, 450))
	require.ErrorIs(t, b.WaitThrough(ctx, 450), context.Canceled)
	b.Observe(nil, 200)
	require.EqualValues(t, 500, b.QueryThrough())
	require.ErrorIs(t, b.WaitQueryThrough(ctx, 501), context.Canceled)
}

func TestEmptyRangeWaitsForScannedLowerBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBuffer(100)
		defer b.Close()
		b.ObserveEmptyRange(1, 150, 200)
		b.ObserveEmptyRange(1, 0, 0)
		b.ObserveEmptyRange(1, 100, 190)
		b.ObserveEmptyRange(1, 100, 200)
		require.EqualValues(t, 100, b.QueryThrough())
		done := make(chan error, 1)
		go func() { done <- b.WaitQueryThrough(t.Context(), 180) }()
		synctest.Wait()
		require.Empty(t, done)
		b.Observe(nil, 149)
		synctest.Wait()
		require.Empty(t, done)
		b.Observe(observed(150), 150)
		require.NoError(t, <-done)
		require.EqualValues(t, 200, b.QueryThrough())
		require.EqualValues(t, 150, b.Through())
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, b.WaitQueryThrough(canceled, 201), context.Canceled)
		require.ErrorIs(t, b.WaitThrough(canceled, 180), context.Canceled)
	})
}

func observed(ticks ...uint64) []message.ImmutableMessage {
	msgs := make([]message.ImmutableMessage, 0, len(ticks))
	for _, ts := range ticks {
		msgs = append(msgs, message.NewMutableMessageBeforeAppend(nil, map[string]string{}).WithTimeTick(ts).IntoImmutableMessage(nil))
	}
	return msgs
}

func TestBufferTruncateAtPublishedCheckpoint(t *testing.T) {
	b := NewBuffer(10)
	defer b.Close()
	b.Observe(observed(9, 10, 11, 15), 15)
	query, floor, err := b.Pin(false)
	require.NoError(t, err)
	require.EqualValues(t, 10, floor)
	window, err := query.Window(t.Context(), 15, "")
	require.NoError(t, err)
	require.Len(t, window, 2)

	_, changed := b.Floor()
	b.Truncate(20)
	b.Truncate(10)
	b.Observe(observed(15), 15)
	b.Observe(observed(16, 19, 21), 21)
	floor, same := b.Floor()
	require.EqualValues(t, 10, floor)
	require.Equal(t, changed, same)

	query.Close()
	select {
	case <-changed:
	default:
		t.Fatal("expected a floor notification after releasing the cursor")
	}
	require.EqualValues(t, 11, window[0].TimeTick())
	require.EqualValues(t, 15, window[1].TimeTick())
	next, floor, err := b.Pin(false)
	require.NoError(t, err)
	defer next.Close()
	require.EqualValues(t, 20, floor)
	window, err = next.Window(t.Context(), 21, "")
	require.NoError(t, err)
	require.Len(t, window, 1)
	require.EqualValues(t, 21, window[0].TimeTick())
}

func TestIdleRangeWriterFencing(t *testing.T) {
	b := NewBuffer(100)
	defer b.Close()
	b.ObserveEmptyRange(1, 100, 500)
	b.ObserveEmptyRange(2, 0, 0)
	b.ObserveEmptyRange(1, 100, 600)
	require.EqualValues(t, 100, b.QueryThrough())
	b.ObserveEmptyRange(2, 100, 400)
	b.Observe(observed(200), 210)
	require.EqualValues(t, 210, b.QueryThrough())
	b.ObserveEmptyRange(2, 210, 500)
	b.ObserveEmptyRange(2, 550, 600)
	barrier := message.NewRecoveryBarrierMessageBuilderV2().WithAllVChannel().WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).MustBuildMutable().WithTimeTick(300)
	b.Observe([]message.ImmutableMessage{barrier.IntoImmutableMessage(nil)}, 300)
	require.EqualValues(t, 300, b.QueryThrough())
	b.Observe(nil, 550)
	require.EqualValues(t, 550, b.QueryThrough())
}
