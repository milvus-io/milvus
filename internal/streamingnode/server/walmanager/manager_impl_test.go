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
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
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

	m, err := OpenManager(func(context.Context, map[string]int64) error { return nil })
	assert.NoError(t, err)
	assert.NotNil(t, m)
	m.Close()
}

func TestPartialUpdateInterceptorRunsAfterShard(t *testing.T) {
	builders := newInterceptorBuilders()
	assert.Len(t, builders, 8)
	assert.IsType(t, shard.NewInterceptorBuilder(), builders[6])
	assert.IsType(t, partialupdate.NewInterceptorBuilder(), builders[7])
}

func TestPKIndexInterceptorRunsBetweenReplicateAndTimeTick(t *testing.T) {
	// It may turn one append into a transaction, whose messages each need their
	// own time tick, and it must run under the lock of the original append.
	builders := newInterceptorBuilders()
	require.Len(t, builders, 8)
	assert.IsType(t, replicate.NewInterceptorBuilder(), builders[3])
	assert.IsType(t, pkindex.NewInterceptorBuilder(), builders[4])
	assert.IsType(t, timetick.NewInterceptorBuilder(), builders[5])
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

type sessionWriter struct {
	wal.WAL
	channel types.PChannelInfo
	fenced  chan struct{}
}

func (w *sessionWriter) Channel() types.PChannelInfo { return w.channel }
func (w *sessionWriter) IsAvailable() bool {
	select {
	case <-w.fenced:
		return false
	default:
		return true
	}
}
func (w *sessionWriter) Close() {}

type sessionOpener struct {
	wal.Opener
	writers map[types.PChannelInfo]*sessionWriter
}

func (o *sessionOpener) Open(_ context.Context, opt *wal.OpenOption) (wal.WAL, error) {
	if w := o.writers[opt.Channel]; w != nil {
		return w, nil
	}
	return nil, context.DeadlineExceeded
}
func (o *sessionOpener) Close() {}

func TestPublishWriterUntilRemove(t *testing.T) {
	resource.InitForTest(t)
	writer := &sessionWriter{channel: types.PChannelInfo{Name: "p", Term: 7}, fenced: make(chan struct{})}
	other := &sessionWriter{channel: types.PChannelInfo{Name: "q", Term: 1}}
	next := &sessionWriter{channel: types.PChannelInfo{Name: "p", Term: 8}}
	m := newManager(&sessionOpener{writers: map[types.PChannelInfo]*sessionWriter{
		writer.channel: writer, other.channel: other, next.channel: next,
	}})
	defer m.Close()
	published := make(chan map[string]int64, 8)
	failed := false
	m.startPublishing(func(_ context.Context, terms map[string]int64) error {
		if !failed {
			failed = true
			return context.DeadlineExceeded
		}
		published <- terms
		return nil
	})
	require.NoError(t, m.Open(t.Context(), writer.channel))
	expect := func(terms map[string]int64) {
		t.Helper()
		select {
		case got := <-published:
			require.Equal(t, terms, got)
		case <-time.After(5 * time.Second):
			t.Fatal("missing WAL announcement")
		}
	}
	expect(map[string]int64{"p": 7})
	close(writer.fenced)
	_, err := m.GetAvailableWAL(writer.channel)
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsWrongStreamingNode())

	// Force a new full snapshot while p is unavailable and an unrelated open has failed.
	require.Error(t, m.Open(t.Context(), types.PChannelInfo{Name: "failed", Term: 1}))
	require.NoError(t, m.Open(t.Context(), other.channel))
	expect(map[string]int64{"p": 7, "q": 1})
	require.NoError(t, m.Remove(t.Context(), writer.channel))
	expect(map[string]int64{"q": 1})
	require.NoError(t, m.Open(t.Context(), next.channel))
	expect(map[string]int64{"p": 8, "q": 1})
	require.Error(t, m.Remove(t.Context(), writer.channel))
	_, err = m.GetAvailableWAL(next.channel)
	require.NoError(t, err)
}
