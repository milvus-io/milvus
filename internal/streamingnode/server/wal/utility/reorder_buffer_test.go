package utility

import (
	"math/rand"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestReOrderByTimeTickBuffer(t *testing.T) {
	buf := NewReOrderBuffer()
	timeticks := rand.Perm(25)
	for i, timetick := range timeticks {
		result, err := buf.Push(newInsertMessage(t, nil, uint64(timetick+1)))
		require.NoError(t, err)
		require.False(t, result.Dropped)
		assert.Equal(t, i+1, buf.Len())
	}

	result := buf.PopUtilTimeTick(0)
	assert.Len(t, result, 0)
	result = buf.PopUtilTimeTick(1)
	assert.Len(t, result, 1)
	for _, msg := range result {
		assert.LessOrEqual(t, msg.TimeTick(), uint64(1))
	}

	result = buf.PopUtilTimeTick(10)
	assert.Len(t, result, 9)
	for _, msg := range result {
		assert.LessOrEqual(t, msg.TimeTick(), uint64(10))
		assert.Greater(t, msg.TimeTick(), uint64(1))
	}

	result = buf.PopUtilTimeTick(25)
	assert.Len(t, result, 15)
	for _, msg := range result {
		assert.Greater(t, msg.TimeTick(), uint64(10))
		assert.LessOrEqual(t, msg.TimeTick(), uint64(25))
	}
}

func TestReorderBufferPhysicalRetry(t *testing.T) {
	buf := NewReOrderBuffer()
	insert := func(id message.MessageID, data string) message.ImmutableMessage {
		return message.NewInsertMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{CollectionName: data}).
			MustBuildMutable().WithTimeTick(110).WithLastConfirmedUseMessageID().IntoImmutableMessage(id)
	}
	first := insert(walimplstest.NewTestMessageID(9), "")
	retry := insert(walimplstest.NewTestMessageID(10), "larger")
	require.Greater(t, retry.EstimateSize(), first.EstimateSize())
	result, err := buf.Push(first)
	require.NoError(t, err)
	require.False(t, result.Dropped)
	require.Equal(t, first.EstimateSize(), buf.Bytes())

	// A repeated ID still takes the existing error path.
	result, err = buf.Push(first)
	require.Error(t, err)
	require.False(t, result.Dropped)

	checkRetry := func(incoming, dropped message.ImmutableMessage) {
		t.Helper()
		result, err := buf.Push(incoming)
		require.NoError(t, err)
		require.True(t, result.Dropped)
		require.Equal(t, ReOrderByTimeTickBufferDropReasonDuplicateTimeTick, result.DropReason)
		require.Equal(t, dropped.MessageID(), result.DroppedMessageID)
	}
	checkRetry(retry, first)
	require.Equal(t, retry.EstimateSize(), buf.Bytes())
	require.True(t, buf.messageIDs.Contain(retry.MessageID().Marshal()))
	require.False(t, buf.messageIDs.Contain(first.MessageID().Marshal()))
	checkRetry(first, first) // A reconnect before confirmation can replay an older ID.
	other := insert(rmq.NewRmqID(11), "")
	checkRetry(other, other) // IDs from different WALs cannot be compared.
	require.Equal(t, 1, buf.Len())
	require.Equal(t, retry.EstimateSize(), buf.Bytes())
	require.Equal(t, []message.ImmutableMessage{retry}, buf.PopUtilTimeTick(110))
	require.Empty(t, buf.seenTimeTicks)
	require.Empty(t, buf.messageIDs)
	late := insert(walimplstest.NewTestMessageID(12), "")
	checkRetry(late, late)
	require.Zero(t, buf.Len())
	require.Zero(t, buf.Bytes())

	require.Empty(t, buf.PopUtilTimeTick(100))
	require.EqualValues(t, 110, buf.lastPopTimeTick)
	checkRetry(late, late)
	_, err = buf.Push(newInsertMessage(t, nil, 105))
	require.ErrorIs(t, err, ErrTimeTickVoilation)
}

func TestReorderBufferSharedTimeTicks(t *testing.T) {
	buf := NewReOrderBuffer()
	push := func(msg message.ImmutableMessage) {
		t.Helper()
		result, err := buf.Push(msg)
		require.NoError(t, err)
		require.False(t, result.Dropped)
	}
	push(newInsertMessage(t, nil, 0))
	require.Len(t, buf.PopUtilTimeTick(0), 1)

	// 2.x split inserts and confirmation records can share a timestamp,
	// including at the confirmed boundary.
	pushShared := func(id int64) {
		t.Helper()
		for i := id; i < id+2; i++ {
			push(message.NewInsertMessageBuilderV1().WithVChannel("v1").
				WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).
				MustBuildMutable().WithOldVersion().WithTimeTick(110).
				IntoImmutableMessage(walimplstest.NewTestMessageID(i)))
			push(message.NewTimeTickMessageBuilderV1().WithAllVChannel().
				WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
				MustBuildMutable().WithTimeTick(110).
				IntoImmutableMessage(walimplstest.NewTestMessageID(i + 2)))
		}
		require.Empty(t, buf.seenTimeTicks)
	}
	pushShared(1)
	push(catchUpInsert(110, "v1", nil))
	require.Len(t, buf.PopUtilTimeTick(110), 5)
	pushShared(5)
	require.Len(t, buf.PopUtilTimeTick(110), 4)
}

func TestWALSwitchReorderBufferPhysicalRetry(t *testing.T) {
	paramtable.Init()
	channel := types.PChannelInfo{Name: t.Name()}
	scan := metricsutil.NewScanMetrics(channel)
	defer scan.Close()
	reader := newWALSwitchCatchUpReader(channel.Name, "v1", mlog.With(), scan.NewScannerMetrics(), nil)
	defer reader.Metrics.Close()
	first := newInsertMessage(t, nil, 110)
	retry := newInsertMessage(t, nil, 110)
	require.NoError(t, reader.bufferMessage(first, false))
	require.NoError(t, reader.bufferMessage(retry, false))
	drops := metrics.WALIdempotencyReaderDedupDropTotal.WithLabelValues(paramtable.GetStringNodeID(), channel.Name, metrics.WALScannerModelCatchup)
	require.Equal(t, float64(1), testutil.ToFloat64(drops))
	require.NoError(t, reader.bufferMessage(catchUpAlterWAL(120), true))
	require.Equal(t, 2, reader.PendingQueue.Len())
	require.Equal(t, retry, reader.PendingQueue.Next())
	require.Error(t, reader.bufferMessage(newInsertMessage(t, nil, 110), false))
}
