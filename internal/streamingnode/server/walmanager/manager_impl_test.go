package walmanager

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/mock_wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/idempotency"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/partialupdate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	internaltypes "github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestMain(m *testing.M) {
	paramtable.Init()
	m.Run()
}

func TestOpenManager(t *testing.T) {
	resource.InitForTest(t)

	m, err := OpenManager()
	assert.NoError(t, err)
	assert.NotNil(t, m)
	m.Close()
}

func TestPartialUpdateInterceptorRunsAfterShard(t *testing.T) {
	builders := newInterceptorBuilders()
	assert.Len(t, builders, 7)
	assert.IsType(t, shard.NewInterceptorBuilder(), builders[5])
	assert.IsType(t, partialupdate.NewInterceptorBuilder(), builders[6])
}

func TestIdempotencyInterceptorRunsOutermost(t *testing.T) {
	// A duplicate must be answered from the window before anything downstream
	// can retry it: behind redo, a retry of a write that already landed would
	// be redone as a second write.
	builders := newInterceptorBuilders()
	require.NotEmpty(t, builders)
	assert.IsType(t, idempotency.NewInterceptorBuilder(), builders[0])
}

func TestManager(t *testing.T) {
	mixcoord := mocks.NewMockMixCoordClient(t)
	fMixcoord := syncutil.NewFuture[internaltypes.MixCoordClient]()
	fMixcoord.Set(mixcoord)
	resource.InitForTest(
		t,
		resource.OptMixCoordClient(fMixcoord),
	)

	opener := mock_wal.NewMockOpener(t)
	opener.EXPECT().Open(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, oo *wal.OpenOption) (wal.WAL, error) {
			l := mock_wal.NewMockWAL(t)
			l.EXPECT().Metrics().Return(types.RWWALMetrics{}).Maybe()
			l.EXPECT().Channel().Return(oo.Channel)
			l.EXPECT().IsAvailable().Return(true).Maybe()
			l.EXPECT().Close().Return()
			l.EXPECT().IsAvailable().Return(true).Maybe()
			l.EXPECT().Metrics().Return(types.RWWALMetrics{})
			return l, nil
		})
	opener.EXPECT().Close().Return()

	m := newManager(opener)
	channelName := "ch1"

	l, err := m.GetAvailableWAL(types.PChannelInfo{Name: channelName, Term: 1})
	assertErrorChannelNotExist(t, err)
	assert.Nil(t, l)

	h, err := m.Metrics()
	assert.NoError(t, err)
	assert.Len(t, h.WALMetrics, 0)

	err = m.Remove(context.Background(), types.PChannelInfo{Name: channelName, Term: 1})
	assert.NoError(t, err)

	l, err = m.GetAvailableWAL(types.PChannelInfo{Name: channelName, Term: 1})
	assertErrorChannelNotExist(t, err)
	assert.Nil(t, l)

	err = m.Open(context.Background(), types.PChannelInfo{
		Name: channelName,
		Term: 1,
	})
	assertErrorOperationIgnored(t, err)

	err = m.Open(context.Background(), types.PChannelInfo{
		Name: channelName,
		Term: 2,
	})
	assert.NoError(t, err)

	err = m.Remove(context.Background(), types.PChannelInfo{Name: channelName, Term: 1})
	assertErrorOperationIgnored(t, err)

	l, err = m.GetAvailableWAL(types.PChannelInfo{Name: channelName, Term: 1})
	assertErrorTermExpired(t, err)
	assert.Nil(t, l)

	l, err = m.GetAvailableWAL(types.PChannelInfo{Name: channelName, Term: 2})
	assert.NoError(t, err)
	assert.NotNil(t, l)

	h, err = m.Metrics()
	assert.NoError(t, err)
	assert.Len(t, h.WALMetrics, 1)

	err = m.Open(context.Background(), types.PChannelInfo{
		Name: "term2",
		Term: 3,
	})
	assert.NoError(t, err)

	h, err = m.Metrics()
	assert.NoError(t, err)
	assert.Len(t, h.WALMetrics, 2)

	m.Close()

	h, err = m.Metrics()
	assertShutdownError(t, err)
	assert.Nil(t, h)

	err = m.Open(context.Background(), types.PChannelInfo{
		Name: "term2",
		Term: 4,
	})
	assertShutdownError(t, err)

	err = m.Remove(context.Background(), types.PChannelInfo{Name: channelName, Term: 2})
	assertShutdownError(t, err)

	l, err = m.GetAvailableWAL(types.PChannelInfo{Name: channelName, Term: 2})
	assertShutdownError(t, err)
	assert.Nil(t, l)
}

func assertShutdownError(t *testing.T, err error) {
	assert.Error(t, err)
	e := status.AsStreamingError(err)
	assert.Equal(t, e.Code, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN)
}

func TestManagerCloseCancelsOpen(t *testing.T) {
	mixcoord := mocks.NewMockMixCoordClient(t)
	fMixcoord := syncutil.NewFuture[internaltypes.MixCoordClient]()
	fMixcoord.Set(mixcoord)
	resource.InitForTest(
		t,
		resource.OptMixCoordClient(fMixcoord),
	)

	openStarted := make(chan struct{})
	opener := mock_wal.NewMockOpener(t)
	opener.EXPECT().Open(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, oo *wal.OpenOption) (wal.WAL, error) {
			close(openStarted)
			<-ctx.Done()
			return nil, ctx.Err()
		})
	opener.EXPECT().Close().Return()

	m := newManager(opener)
	openErr := make(chan error, 1)
	go func() {
		openErr <- m.Open(context.Background(), types.PChannelInfo{Name: "ch1", Term: 1})
	}()
	<-openStarted

	closed := make(chan struct{})
	go func() {
		m.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("manager close is blocked by the in-progress wal open")
	}
	assert.ErrorIs(t, <-openErr, context.Canceled)
}

func TestDemotedReplicaRejectsTermlessWriterRoute(t *testing.T) {
	resource.InitForTest(t)
	m := newManager(nil)
	defer m.cancelOpening()
	channel := types.PChannelInfo{Name: "p", WALReplicaID: 1, AccessMode: types.AccessModeRO}
	replica := &replicaTestWAL{channel: channel}
	m.replicas = &ReplicaControl{locals: map[string]*localReplica{"p": {instance: replica}}}
	_, err := m.GetAvailableWAL(channel)
	require.NoError(t, err)
	channel.AccessMode = types.AccessModeRW
	_, err = m.GetAvailableWAL(channel)
	assertErrorChannelNotExist(t, err)
}

func TestRawReadDuringForcedWriterDrain(t *testing.T) {
	resource.InitForTest(t)
	m := newManager(nil)
	defer m.cancelOpening()
	reader := &handoffTestWAL{}
	reader.channel = types.PChannelInfo{Name: "p", WALReplicaID: 1, AccessMode: types.AccessModeRO}
	writer := &replicaTestWriter{}
	writer.reader = reader
	writer.channel = types.PChannelInfo{Name: "p", WALReplicaID: 1, AccessMode: types.AccessModeRW, Term: 3}
	m.replicas = &ReplicaControl{locals: map[string]*localReplica{"p": {instance: writer}}}
	raw, err := m.GetAvailableRawWALByPChannel("p")
	require.NoError(t, err)
	require.Same(t, writer, raw)
	writer.closed.Store(true)
	raw, err = m.GetAvailableRawWALByPChannel("p")
	require.NoError(t, err)
	require.Same(t, reader, raw)
	_, err = m.GetAvailableWAL(writer.channel)
	assertErrorChannelNotExist(t, err)
	reader.closed.Store(true)
	_, err = m.GetAvailableRawWALByPChannel("p")
	assertErrorChannelNotExist(t, err)
}
