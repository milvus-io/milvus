package adaptor

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchantempstore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	mock_message "github.com/milvus-io/milvus/pkg/v3/mocks/streaming/util/mock_message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/helper"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestOldVersionLastConfirmedTracker_DefaultWindowSize(t *testing.T) {
	tracker := newOldVersionLastConfirmedTracker(0)
	assert.Equal(t, 30, tracker.windowSize)
}

func TestOldVersionLastConfirmedTracker_BeforeWindowFull(t *testing.T) {
	tracker := newOldVersionLastConfirmedTracker(3)

	ids := make([]*mock_message.MockMessageID, 3)
	for i := range ids {
		ids[i] = mock_message.NewMockMessageID(t)
	}

	// First message: should return itself (the first one)
	result := tracker.Track(ids[0])
	assert.Equal(t, ids[0], result)

	// Second message: still returns the first one (window not full)
	result = tracker.Track(ids[1])
	assert.Equal(t, ids[0], result)

	// Third message: still returns the first one (window size = 3, need 4th to start sliding)
	result = tracker.Track(ids[2])
	assert.Equal(t, ids[0], result)
}

func TestOldVersionLastConfirmedTracker_WindowSliding(t *testing.T) {
	tracker := newOldVersionLastConfirmedTracker(3)

	ids := make([]*mock_message.MockMessageID, 6)
	for i := range ids {
		ids[i] = mock_message.NewMockMessageID(t)
	}

	// Fill the window: track ids[0], ids[1], ids[2]
	tracker.Track(ids[0])
	tracker.Track(ids[1])
	tracker.Track(ids[2])

	// 4th message (ids[3]): window is now [ids[0], ids[1], ids[2], ids[3]]
	// len=4 > windowSize=3, return ids[4-3-1] = ids[0]
	result := tracker.Track(ids[3])
	assert.Equal(t, ids[0], result, "should return the message 3 positions back")

	// 5th message (ids[4]): window is [ids[0]..ids[4]]
	// return ids[5-3-1] = ids[1]
	result = tracker.Track(ids[4])
	assert.Equal(t, ids[1], result, "should return the message 3 positions back")

	// 6th message (ids[5]): window is [ids[0]..ids[5]]
	// return ids[6-3-1] = ids[2]
	result = tracker.Track(ids[5])
	assert.Equal(t, ids[2], result, "should return the message 3 positions back")
}

func TestOldVersionLastConfirmedTracker_WindowSizeOne(t *testing.T) {
	tracker := newOldVersionLastConfirmedTracker(1)

	ids := make([]*mock_message.MockMessageID, 3)
	for i := range ids {
		ids[i] = mock_message.NewMockMessageID(t)
	}

	// First message: returns itself
	result := tracker.Track(ids[0])
	assert.Equal(t, ids[0], result)

	// Second message: returns the one 1 position back = ids[0]
	result = tracker.Track(ids[1])
	assert.Equal(t, ids[0], result)

	// Third message: returns ids[1]
	result = tracker.Track(ids[2])
	assert.Equal(t, ids[1], result)
}

func TestOldVersionLastConfirmedTracker_LargeWindow(t *testing.T) {
	windowSize := 30
	tracker := newOldVersionLastConfirmedTracker(windowSize)

	totalMessages := 100
	ids := make([]*mock_message.MockMessageID, totalMessages)
	for i := range ids {
		ids[i] = mock_message.NewMockMessageID(t)
	}

	for i := 0; i < totalMessages; i++ {
		result := tracker.Track(ids[i])
		if i < windowSize {
			// Before window is full, always return the first ID
			assert.Equal(t, ids[0], result, "before window full, should return first ID at i=%d", i)
		} else {
			// After window is full, return the ID from windowSize positions back
			expected := ids[i-windowSize]
			assert.Equal(t, expected, result, "should return ID from %d positions back at i=%d", windowSize, i)
		}
	}
}

// interruptedScanner reports a read failure after its buffered prefix is drained.
type interruptedScanner struct {
	*helper.ScannerHelper
	ch chan message.ImmutableMessage
}

func (s *interruptedScanner) Chan() <-chan message.ImmutableMessage { return s.ch }

func newInterruptedScanner(msgs ...message.ImmutableMessage) *interruptedScanner {
	s := &interruptedScanner{helper.NewScannerHelper("interrupted"), make(chan message.ImmutableMessage, len(msgs))}
	for _, msg := range msgs {
		s.ch <- msg
	}
	close(s.ch)
	s.Finish(io.ErrUnexpectedEOF)
	return s
}

func TestCatchupReconnectPosition(t *testing.T) {
	id := walimplstest.NewTestMessageID
	confirmed := timetick.NewTimeTickMsg(120, id(2), 0, true).IntoImmutableMessage(id(3))
	idle := timetick.NewTimeTickMsg(130, id(3), 0, false).IntoImmutableMessage(id(4))
	last := timetick.NewTimeTickMsg(140, nil, 0, true).IntoImmutableMessage(id(5))
	buffer := wab.NewWriteAheadBuffer(t.Name(), mlog.With(), 1024, time.Minute, last)
	defer buffer.Close()
	out := make(chan message.ImmutableMessage, 3)
	reader := newFirstTimeTickWALImpls(nil)
	s := newSwithableScanner(t.Name(), mlog.With(), reader, buffer, options.DeliverPolicyAll(), out).(*catchupScanner)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := s.consumeWithScanner(ctx, newInterruptedScanner(confirmed, idle))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.EqualValues(t, 120, s.exclusiveStartTimeTick)
	require.Equal(t, options.DeliverPolicyStartFrom(id(2)), s.deliverPolicy)

	// A reopened reader must never inherit v0 IDs from the previous read.
	s.oldVersionLastConfirmedTracker = newOldVersionLastConfirmedTracker(3)
	s.oldVersionLastConfirmedTracker.Track(id(1))
	defer mockey.Mock((*firstTimeTickWALImpls).Read).Return(newInterruptedScanner(last), nil).Build().UnPatch()
	switched, err := s.Do(ctx)
	require.NoError(t, err)
	require.IsType(t, &tailingScanner{}, switched)
	require.Nil(t, s.oldVersionLastConfirmedTracker)
	require.EqualValues(t, 140, s.exclusiveStartTimeTick)
}

func TestCatchupLegacyConversionInterrupted(t *testing.T) {
	s := newSwithableScanner(t.Name(), mlog.With(), newFirstTimeTickWALImpls(nil), nil, options.DeliverPolicyAll(), nil).(*catchupScanner)
	legacy := message.NewImmutableMesasge(walimplstest.NewTestMessageID(1), nil, nil)
	defer mockey.Mock(newOldVersionImmutableMessage).Return(mockey.Sequence(nil, vchantempstore.ErrNotFound).Then(nil, context.Canceled)).Build().UnPatch()
	_, err := s.consumeWithScanner(t.Context(), newInterruptedScanner(legacy, legacy))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, s.exclusiveStartTimeTick)
}

func TestCatchupReconnectPhysicalStart(t *testing.T) {
	id := walimplstest.NewTestMessageID
	invalid := options.DeliverPolicyStartFrom(id(10))
	invalid.GetStartFrom().Id = "invalid"
	require.Nil(t, extractDeliverPolicyStartMessageID(invalid))

	for _, tc := range []struct {
		name   string
		policy options.DeliverPolicy
		want   message.MessageID
	}{
		{"start_from", options.DeliverPolicyStartFrom(id(10)), id(10)},
		{"all", options.DeliverPolicyAll(), id(5)},
		{"latest", options.DeliverPolicyLatest(), id(5)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSwithableScanner(t.Name(), mlog.With(), nil, nil, tc.policy, nil).(*catchupScanner)
			s.advanceReconnectPosition(timetick.NewTimeTickMsg(120, id(5), 0, true).IntoImmutableMessage(id(11)))
			require.Equal(t, options.DeliverPolicyStartFrom(tc.want), s.deliverPolicy)
			require.Equal(t, tc.want, s.deliverStartMessageID)
			require.EqualValues(t, 120, s.exclusiveStartTimeTick)

			// The physical and logical bounds advance independently.
			s.advanceReconnectPosition(timetick.NewTimeTickMsg(110, id(11), 0, true).IntoImmutableMessage(id(12)))
			require.EqualValues(t, 120, s.exclusiveStartTimeTick)
			require.Equal(t, id(11), s.deliverStartMessageID)
			s.advanceReconnectPosition(timetick.NewTimeTickMsg(140, nil, 0, true).IntoImmutableMessage(rmq.NewRmqID(13)))
			require.EqualValues(t, 140, s.exclusiveStartTimeTick)
			require.Equal(t, id(11), s.deliverStartMessageID)
			require.Equal(t, options.DeliverPolicyStartFrom(id(11)), s.deliverPolicy)
		})
	}
}

func TestTailingEvictionPreservesReconnectStart(t *testing.T) {
	id := walimplstest.NewTestMessageID
	last := timetick.NewTimeTickMsg(120, id(10), 0, true).IntoImmutableMessage(id(11))
	buffer := wab.NewWriteAheadBuffer(t.Name(), mlog.With(), 1, time.Minute, last)
	defer buffer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader, err := buffer.ReadFromExclusiveTimeTick(ctx, last.TimeTick())
	require.NoError(t, err)
	// With room for only the latest tick, the second append evicts the reader's next offset.
	buffer.Append(nil, timetick.NewTimeTickMsg(140, id(11), 0, true).IntoImmutableMessage(id(12)))
	buffer.Append(nil, timetick.NewTimeTickMsg(160, id(12), 0, true).IntoImmutableMessage(id(13)))
	s := &tailingScanner{
		switchableScannerImpl: switchableScannerImpl{logger: mlog.With(), writeAheadBuffer: buffer},
		reader:                reader,
		lastConsumedMessage:   last,
	}
	next, err := s.Do(ctx)
	require.NoError(t, err)
	catchup := next.(*catchupScanner)
	require.Equal(t, id(10), catchup.deliverStartMessageID)
	require.Equal(t, options.DeliverPolicyStartFrom(id(10)), catchup.deliverPolicy)
	require.EqualValues(t, 120, catchup.exclusiveStartTimeTick)
}
