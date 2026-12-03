package server

import (
	"context"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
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
	metaKV := etcdkv.NewEtcdKV(c, "test")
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

	ctx := context.Background()
	err = newServer.Start(ctx)
	assert.NoError(t, err)
	newServer.Stop()
}
