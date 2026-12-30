package server

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestServer(t *testing.T) {
	paramtable.Init()

	params := paramtable.Get()

	channel.RecoverPChannelStatsManager([]string{})

	endpoints := params.EtcdCfg.Endpoints.GetValue()
	etcdEndpoints := strings.Split(endpoints, ",")
	c, err := etcd.GetRemoteEtcdClient(etcdEndpoints)
	assert.NoError(t, err)
	assert.NotNil(t, c)

	b := NewServerBuilder()
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	metaKV := etcdkv.NewEtcdKV(c, "test-streaming-server-"+uuid.NewString())
	t.Cleanup(func() { require.NoError(t, metaKV.RemoveWithPrefix(context.Background(), "")) })
	stopCChannel := cchannel.Register(t.Context(), metaKV)
	defer stopCChannel()
	f := syncutil.NewFuture[types.MixCoordClient]()
	s := sessionutil.NewMockSession(t)
	sessions := mockey.Mock((*sessionutil.MockSession).GetSessions).Return(map[string]*sessionutil.Session{}, int64(1), nil).Build()
	defer sessions.UnPatch()
	s.EXPECT().GetRegisteredRevision().Return(int64(1))
	newServer := b.WithETCD(c).
		WithMetaKV(metaKV).
		WithSession(s).
		WithMixCoordClient(f).
		Build()

	ctx := t.Context()
	require.NoError(t, metaKV.Save(ctx, streamingcoord.BuildPChannelInfoPath("p"), "\xff"))
	require.ErrorIs(t, newServer.Start(ctx), merr.ErrDataIntegrity)
	require.NoError(t, streamingcoord.NewCataLog(metaKV).SavePChannels(ctx, []*streamingpb.PChannelMeta{{
		Channel: &streamingpb.PChannelInfo{Name: "p", Term: 5},
	}}))
	catalog := streamingcoord.NewReplicaTopologyCatalog(metaKV)
	t.Run("migration is durable before either recovery starts", func(t *testing.T) {
		broadcastRead := make(chan error, 1)
		broadcast := mockey.Mock(broadcaster.RecoverBroadcaster).To(func(ctx context.Context) (broadcaster.Broadcaster, error) {
			_, err := catalog.Get(ctx, "p")
			broadcastRead <- err
			return nil, context.DeadlineExceeded
		}).Build()
		defer broadcast.UnPatch()
		var balancerRead error
		balance := mockey.Mock(balancer.RecoverBalancer).To(func(ctx context.Context, _ balancer.ChannelProvider) (balancer.Balancer, error) {
			_, balancerRead = catalog.Get(ctx, "p")
			return nil, context.DeadlineExceeded
		}).Build()
		defer balance.UnPatch()
		require.ErrorIs(t, newServer.Start(ctx), context.DeadlineExceeded)
		require.NoError(t, balancerRead)
		require.NoError(t, <-broadcastRead)
	})
	t.Run("canceled startup joins both recovery tasks", func(t *testing.T) {
		defer mockey.Mock((*streamingcoord.ReplicaTopologyCatalog).MigrateLegacyPChannels).Return(nil).Build().UnPatch()
		defer mockey.Mock(balancer.RecoverBalancer).Return(nil, context.Canceled).Build().UnPatch()
		synctest.Test(t, func(t *testing.T) {
			recovering := make(chan struct{})
			defer mockey.Mock(broadcaster.RecoverBroadcaster).To(func(context.Context) (broadcaster.Broadcaster, error) {
				<-recovering
				return nil, context.Canceled
			}).Build().UnPatch()
			done := make(chan error, 1)
			go func() { done <- newServer.Start(t.Context()) }()
			synctest.Wait()
			assert.Empty(t, done, "Start returned while the broadcaster was still recovering")
			close(recovering)
			require.ErrorIs(t, <-done, context.Canceled)
		})
	})
	require.NoError(t, newServer.Start(ctx))
	defer newServer.Stop()
	topology, err := catalog.Get(ctx, "p")
	require.NoError(t, err)
	require.EqualValues(t, 5, topology.WriterTerm)
}
