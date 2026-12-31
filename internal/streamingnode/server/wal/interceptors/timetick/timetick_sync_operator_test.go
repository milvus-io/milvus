package timetick

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/mock_wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/ack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestTimeTickSyncOperator(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	ctx := context.Background()

	walFuture := syncutil.NewFuture[wal.WAL]()
	l := mock_wal.NewMockWAL(t)
	l.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, mm message.MutableMessage) (*types.AppendResult, error) {
		hint := utility.GetNotPersisted(ctx)
		assert.NotNil(t, hint)
		return &types.AppendResult{
			MessageID: hint.MessageID,
			TimeTick:  mm.TimeTick(),
		}, nil
	})
	walFuture.Set(l)
	msgID := walimplstest.NewTestMessageID(1)
	channel := types.PChannelInfo{Name: "test", Term: 1}
	ts, _ := resource.Resource().TSOAllocator().Allocate(ctx)
	lastMsg := NewTimeTickMsg(ts, nil, 0, true)
	immutablelastMsg := lastMsg.IntoImmutableMessage(msgID)

	param := &interceptors.InterceptorBuildParam{
		ChannelInfo:         channel,
		WAL:                 walFuture,
		LastTimeTickMessage: immutablelastMsg,
		WriteAheadBuffer: wab.NewWriteAheadBuffer(
			channel.Name,
			resource.Resource().Logger().With(),
			1024,
			30*time.Second,
			immutablelastMsg,
		),
		MVCCManager: mvcc.NewMVCCManager(ts),
	}
	operator := newTimeTickSyncOperator(param)
	assert.Equal(t, "test", operator.Channel().Name)
	defer operator.Close()
	wb := operator.WriteAheadBuffer()

	ctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()

	newTs, _ := resource.Resource().TSOAllocator().Allocate(ctx)
	r, err := wb.ReadFromExclusiveTimeTick(ctx, newTs)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Nil(t, r)
	// should not trigger any wal operation, but only update the timetick.
	operator.Sync(context.Background(), false)
	r, err = wb.ReadFromExclusiveTimeTick(context.Background(), newTs)
	assert.NoError(t, err)
	// should not block because timetick updates.
	msg, err := r.Next(context.Background())
	assert.NoError(t, err)
	assert.NotNil(t, msg)
	assert.Greater(t, msg.TimeTick(), ts)

	// A forced idle sync must return the timestamp of the actual durable append.
	var appended uint64
	l.EXPECT().Append(mock.Anything, mock.Anything).Unset()
	l.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, mm message.MutableMessage) (*types.AppendResult, error) {
		assert.Nil(t, utility.GetNotPersisted(ctx))
		appended = mm.TimeTick()
		return &types.AppendResult{
			MessageID: walimplstest.NewTestMessageID(1),
			TimeTick:  mm.TimeTick(),
		}, nil
	})
	tick, err := operator.sync(context.Background(), syncRequest{persist: true})
	assert.NoError(t, err)
	assert.Greater(t, tick, ts)
	assert.Equal(t, appended, tick)

	// An unresolved earlier append prevents the next ACK prefix from advancing.
	// Returning the preceding sync's tick would falsely confirm this attempt.
	pending, err := operator.AckManager().Allocate(context.Background())
	assert.NoError(t, err)
	defer pending.Ack(ack.OptSync())
	tick, err = operator.sync(context.Background(), syncRequest{persist: true})
	assert.NoError(t, err)
	assert.Zero(t, tick)
}
