package assignment

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"google.golang.org/grpc/resolver"

	"github.com/milvus-io/milvus/internal/mocks/util/streamingutil/service/mock_resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/attributes"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestWatcher(t *testing.T) {
	r := mock_resolver.NewMockResolver(t)

	ch := make(chan discoverer.VersionedState)
	r.EXPECT().Watch(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, f func(s discoverer.VersionedState) error) error {
		for {
			select {
			case v, ok := <-ch:
				if !ok {
					return nil
				}
				f(v)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	w := NewWatcher(r)
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	a := w.Get(ctx, "test_pchannel")
	assert.Nil(t, a)
	err := w.Watch(ctx, "test_pchannel", nil)
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	ch <- discoverer.VersionedState{
		Version: typeutil.VersionInt64(1),
		State: resolver.State{
			Addresses: []resolver.Address{
				{
					Addr: "test_addr",
					BalancerAttributes: attributes.WithChannelAssignmentInfo(
						new(attributes.Attributes),
						&types.StreamingNodeAssignment{
							NodeInfo: types.StreamingNodeInfo{
								ServerID: 1,
								Address:  "test_addr",
							},
							Channels: map[string]types.PChannelInfo{
								"test_pchannel": {
									Name: "test_pchannel",
									Term: 1,
								},
								"test_pchannel_2": {
									Name: "test_pchannel_2",
									Term: 2,
								},
							},
						},
					),
				},
			},
		},
	}
	err = w.Watch(context.Background(), "test_pchannel", nil)
	assert.NoError(t, err)
	a = w.Get(ctx, "test_pchannel")
	assert.NotNil(t, a)
	assert.Equal(t, int64(1), a.Channel.Term)

	err = w.Watch(context.Background(), "test_pchannel_2", nil)
	assert.NoError(t, err)
	a = w.Get(ctx, "test_pchannel_2")
	assert.NotNil(t, a)
	assert.Equal(t, int64(2), a.Channel.Term)

	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	err = w.Watch(ctx, "test_pchannel", a)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestWatcherWALReplicas(t *testing.T) {
	w := &watcherImpl{cond: *syncutil.NewContextCond(&sync.Mutex{})}
	ctx := t.Context()
	for _, writer := range []int64{2, 1, 0, 3} {
		var state discoverer.VersionedState
		for _, id := range []int64{3, 1, 2} {
			node := types.StreamingNodeAssignment{NodeInfo: types.StreamingNodeInfo{ServerID: id}}
			ch := types.PChannelInfo{Name: "p", WALReplicaID: id + 10, AccessMode: types.AccessModeRO}
			if id == writer {
				ch.Term, ch.AccessMode = 9, types.AccessModeRW
				node.Channels = map[string]types.PChannelInfo{"p": ch}
			} else {
				node.ReadOnlyChannels = map[string]types.PChannelInfo{"p": ch}
			}
			state.State.Addresses = append(state.State.Addresses, resolver.Address{BalancerAttributes: attributes.WithChannelAssignmentInfo(new(attributes.Attributes), &node)})
		}
		w.updateAssignment(state)
		if writer == 0 {
			assert.Nil(t, w.Get(ctx, "p"))
		} else {
			assert.Equal(t, writer, w.Get(ctx, "p").Node.ServerID)
		}
		routes := w.GetAllReplicas(ctx, "p")
		assert.Len(t, routes, 3)
		for i, route := range routes {
			id := int64(i + 1)
			assert.Equal(t, id, route.Node.ServerID)
			assert.True(t, w.HasReplica(ctx, "p", id, id+10))
			assert.False(t, w.HasReplica(ctx, "p", id, 100))
		}
		routes[0].Node.ServerID = 0
		assert.True(t, w.HasReplica(ctx, "p", 1, 11))
	}
	w.updateAssignment(discoverer.VersionedState{})
	assert.False(t, w.HasReplica(ctx, "p", 1, 11))
}
