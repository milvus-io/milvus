package replica

import (
	"context"
	"io"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestReplicaWaitThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewBuffer(100)
		done := make(chan error, 1)
		go func() { done <- b.WaitThrough(t.Context(), 150) }()
		b.Observe(nil, 149)
		synctest.Wait()
		require.Empty(t, done)
		b.Observe(observed(150), 150)
		require.NoError(t, <-done)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, b.WaitThrough(ctx, 151), context.Canceled)
		b.Close()
		require.ErrorIs(t, b.WaitThrough(t.Context(), 150), io.EOF)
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
