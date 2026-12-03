package querycoordv2

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type viewNodeDiscovery struct {
	mu       sync.Mutex
	initial  *qnmanager.NodeInfo
	listener func(int64, *qnmanager.NodeInfo)
}

func (d *viewNodeDiscovery) RegisterQueryNodeListener(ctx context.Context, listener func(int64, *qnmanager.NodeInfo)) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.listener = listener
	if d.initial != nil {
		listener(1, d.initial)
	}
	return func() { d.mu.Lock(); defer d.mu.Unlock(); d.listener = nil }, nil
}

func (d *viewNodeDiscovery) remove() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.listener != nil {
		d.listener(1, nil)
	}
}

func TestQueryViewNodeLiveness(t *testing.T) {
	for _, initialMissing := range []bool{false, true} {
		for _, empty := range []bool{false, true} {
			name := "live"
			if initialMissing {
				name = "missing"
			}
			if empty {
				name += "_empty"
			}
			t.Run(name, func(t *testing.T) {
				shard := qviews.ShardID{ReplicaID: 1000, VChannel: "by-dev-rootcoord-dml_100v0"}
				view := testPersistedQueryView(100, shard)
				partition := &viewpb.QueryViewOfPartition{PartitionId: 10}
				if !empty {
					partition.SegmentIds = []int64{100}
				}
				view.QueryNode = []*viewpb.QueryViewOfQueryNode{{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{partition}}}
				server, _, syncer := newReadinessTestServer(t, view)
				registry := server.qviewsRuntime.shardViewRegistry
				source := &viewNodeDiscovery{}
				if !initialMissing {
					source.initial = &qnmanager.NodeInfo{Stopping: true}
				}
				stop, err := watchQueryViewNodes(t.Context(), source, registry)
				require.NoError(t, err)
				t.Cleanup(stop)
				if !initialMissing {
					select {
					case <-syncer.sent:
						t.Fatal("Stopping and missing RG labels must not retire a live view")
					case <-time.After(20 * time.Millisecond):
					}
					require.NotNil(t, registry.Get(shard).Stats().UpVersion)
					source.remove()
				}
				down := receiveReadinessSync(t, syncer, qviews.QueryViewStateDown)
				require.Equal(t, shard, down.View.QueryViewKey().ShardID)
				require.Nil(t, registry.Get(shard).Stats().UpVersion)
				stop()
				stop()
				source.mu.Lock()
				require.Nil(t, source.listener)
				source.mu.Unlock()
			})
		}
	}
}

func TestQueryViewNodeLivenessCanceledRegistration(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stop, err := watchQueryViewNodes(ctx, &viewNodeDiscovery{}, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, stop)
}
