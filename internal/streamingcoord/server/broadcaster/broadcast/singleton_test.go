package broadcast

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newMockBalancerForTest(t *testing.T) *mock_balancer.MockBalancer {
	mb := mock_balancer.NewMockBalancer(t)
	mb.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, cb balancer.WatchChannelAssignmentsCallback) error {
		<-ctx.Done()
		return ctx.Err()
	}).Maybe()
	mb.EXPECT().GetAllStreamingNodes(mock.Anything).Return(map[int64]*types.StreamingNodeInfoWithResourceGroup{}, nil).Maybe()
	mb.EXPECT().GetAvailableStreamingNodes(mock.Anything).Return(map[int64]*types.StreamingNodeInfoWithResourceGroup{}, nil).Maybe()
	return mb
}

func TestBroadcastCanceledBeforeBalancerRegistration(t *testing.T) {
	balance.ResetBalancer()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	api, err := StartBroadcastWithResourceKeys(ctx)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, api)
	api, err = StartUnreplicableBroadcastWithResourceKeys(ctx)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, api)
}

func TestStartUnreplicableBroadcastWithResourceKeys(t *testing.T) {
	paramtable.Init()
	snmanager.ResetDoNothingStreamingNodeManager(t)
	ResetBroadcaster()
	bc := mock_broadcaster.NewMockBroadcaster(t)
	bc.EXPECT().Close().Return()
	Register(bc)
	t.Cleanup(ResetBroadcaster)

	key := message.NewExclusiveClusterResourceKey()
	shutdown := status.NewOnShutdownError("broadcaster is closing")
	bc.EXPECT().WithUnreplicableResourceKeys(mock.Anything, key).Return(nil, shutdown).Once()
	api, err := StartUnreplicableBroadcastWithResourceKeys(t.Context(), key)
	assert.Nil(t, api)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.ErrorIs(t, err, shutdown)
	assert.True(t, merr.Status(err).GetRetriable())

	bc.EXPECT().WithUnreplicableResourceKeys(mock.Anything, key).Return(nil, context.Canceled).Once()
	api, err = StartUnreplicableBroadcastWithResourceKeys(t.Context(), key)
	assert.Nil(t, api)
	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, merr.Status(err).GetRetriable())
}

func TestStartBroadcastWithSecondaryClusterResourceKey(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		paramtable.Init()
		ResetBroadcaster()
		snmanager.ResetStreamingNodeManager()

		mb := newMockBalancerForTest(t)

		balance.Register(mb)

		mba := mock_broadcaster.NewMockBroadcastAPI(t)
		mba.EXPECT().Close().Return().Maybe()

		mbc := mock_broadcaster.NewMockBroadcaster(t)
		mbc.EXPECT().WithSecondaryClusterResourceKey(mock.Anything).Return(mba, nil).Maybe()
		mbc.EXPECT().Close().Return().Maybe()
		Register(mbc)

		api, err := StartBroadcastWithSecondaryClusterResourceKey(context.Background())
		assert.NoError(t, err)
		assert.NotNil(t, api)
		api.Close()
	})

	t.Run("broadcaster_error", func(t *testing.T) {
		paramtable.Init()
		ResetBroadcaster()
		snmanager.ResetStreamingNodeManager()

		mb := newMockBalancerForTest(t)

		balance.Register(mb)

		mbc := mock_broadcaster.NewMockBroadcaster(t)
		mbc.EXPECT().WithSecondaryClusterResourceKey(mock.Anything).Return(nil, broadcaster.ErrNotSecondary).Maybe()
		mbc.EXPECT().Close().Return().Maybe()
		Register(mbc)

		api, err := StartBroadcastWithSecondaryClusterResourceKey(context.Background())
		assert.Error(t, err)
		assert.True(t, errors.Is(err, ErrNotSecondary))
		assert.Nil(t, api)
	})
}

func TestStartBroadcastWithResourceKeys(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		paramtable.Init()
		ResetBroadcaster()
		snmanager.ResetStreamingNodeManager()

		mb := newMockBalancerForTest(t)

		balance.Register(mb)

		mba := mock_broadcaster.NewMockBroadcastAPI(t)
		mba.EXPECT().Close().Return().Maybe()

		mbc := mock_broadcaster.NewMockBroadcaster(t)
		mbc.EXPECT().WithResourceKeys(mock.Anything, mock.Anything).Return(mba, nil).Maybe()
		mbc.EXPECT().Close().Return().Maybe()
		Register(mbc)

		api, err := StartBroadcastWithResourceKeys(context.Background(), message.NewExclusiveClusterResourceKey())
		assert.NoError(t, err)
		assert.NotNil(t, api)
		api.Close()
	})

	t.Run("not_primary", func(t *testing.T) {
		paramtable.Init()
		ResetBroadcaster()
		snmanager.ResetStreamingNodeManager()

		mb := newMockBalancerForTest(t)

		balance.Register(mb)

		mbc := mock_broadcaster.NewMockBroadcaster(t)
		mbc.EXPECT().WithResourceKeys(mock.Anything, mock.Anything).Return(nil, broadcaster.ErrNotPrimary).Maybe()
		mbc.EXPECT().Close().Return().Maybe()
		Register(mbc)

		api, err := StartBroadcastWithResourceKeys(context.Background(), message.NewExclusiveClusterResourceKey())
		assert.Error(t, err)
		assert.True(t, errors.Is(err, ErrNotPrimary))
		assert.Nil(t, api)
	})
}

type mockNonBlockingBroadcaster struct {
	*mock_broadcaster.MockBroadcaster
	tryFn func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, bool, error)
}

func (m *mockNonBlockingBroadcaster) TryWithResourceKeys(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, bool, error) {
	return m.tryFn(ctx, keys...)
}

func TestTryStartBroadcastWithResourceKeys(t *testing.T) {
	paramtable.Init()
	key := message.NewExclusiveCollectionNameResourceKey("default", "c")

	// Canceled context before balancer registration returns context.Canceled immediately.
	balance.ResetBalancer()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	api, acquired, err := TryStartBroadcastWithResourceKeys(ctx, key)
	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, acquired)
	assert.Nil(t, api)

	// NonBlockingBroadcaster delegates directly to TryWithResourceKeys for success, contention, and errors.
	ResetBroadcaster()
	snmanager.ResetStreamingNodeManager()
	mb := newMockBalancerForTest(t)
	balance.Register(mb)
	mba := mock_broadcaster.NewMockBroadcastAPI(t)
	mba.EXPECT().Close().Return().Once()
	base := mock_broadcaster.NewMockBroadcaster(t)
	base.EXPECT().Close().Return().Maybe()
	var tryAcquired bool = true
	var tryErr error
	nbb := &mockNonBlockingBroadcaster{
		MockBroadcaster: base,
		tryFn: func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, bool, error) {
			if tryErr != nil || !tryAcquired {
				return nil, tryAcquired, tryErr
			}
			return mba, true, nil
		},
	}
	Register(nbb)
	t.Cleanup(ResetBroadcaster)

	api, acquired, err = TryStartBroadcastWithResourceKeys(t.Context(), key)
	assert.NoError(t, err)
	assert.True(t, acquired)
	assert.Same(t, mba, api)
	api.Close()

	tryAcquired = false
	api, acquired, err = TryStartBroadcastWithResourceKeys(t.Context(), key)
	assert.NoError(t, err)
	assert.False(t, acquired)
	assert.Nil(t, api)

	tryErr = merr.WrapErrServiceNotReadyMsg("not primary")
	api, acquired, err = TryStartBroadcastWithResourceKeys(t.Context(), key)
	assert.Nil(t, api)
	assert.False(t, acquired)
	assert.ErrorIs(t, err, merr.ErrServiceNotReady)

	// Plain Broadcaster without NonBlockingBroadcaster falls back to WithResourceKeys.
	ResetBroadcaster()
	plain := mock_broadcaster.NewMockBroadcaster(t)
	plain.EXPECT().Close().Return().Maybe()
	plain.EXPECT().WithResourceKeys(mock.Anything, key).Return(mba, nil).Once()
	Register(plain)
	api, acquired, err = TryStartBroadcastWithResourceKeys(t.Context(), key)
	assert.NoError(t, err)
	assert.True(t, acquired)
	assert.Same(t, mba, api)
}
