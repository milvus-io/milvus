package cchannel

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	ticlient "github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv"
	"google.golang.org/protobuf/proto"

	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tikv"
)

func TestControlChannelTiKV(t *testing.T) {
	paramtable.Init()
	p := &paramtable.Get().MetaStoreCfg.MetaStoreType
	old := p.SwapTempValue("tikv")
	defer p.SwapTempValue(old)
	rpc, cluster, pd, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	testutils.BootstrapWithSingleStore(cluster)
	backend, err := ticlient.NewTestTiKVStore(rpc, pd, nil, nil, 0)
	require.NoError(t, err)
	defer mockey.Mock(tikv.GetTiKVClient).Return(&txnkv.Client{KVStore: backend}, nil).Build().UnPatch()
	store, closeStore, err := kvfactory.OpenMetaKV()
	require.NoError(t, err)
	defer closeStore()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	defer mockey.Mock(kvfactory.OpenMetaKV).Return(store, func() {}, nil).Build().UnPatch()
	loader := NewLoader(t.Context())
	defer loader.Close()
	wait, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	_, err = loader.Get(wait)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	data, err := proto.Marshal(&streamingpb.CChannelMeta{Pchannel: "legacy"})
	require.NoError(t, err)
	require.NoError(t, store.Save(ctx, streamingcatalog.CChannelMetaKey+"/", string(data)))
	name, err := loader.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "legacy_vcchan", name)
	// A read-only client must leave historical key repair to the coordinator.
	_, err = store.Load(ctx, streamingcatalog.CChannelMetaKey+"/")
	require.NoError(t, err)
	data, err = proto.Marshal(&streamingpb.CChannelMeta{Pchannel: "second"})
	require.NoError(t, err)
	require.NoError(t, store.Save(ctx, streamingcatalog.CChannelMetaKey+"/", string(data)))
	second := NewLoader(t.Context())
	defer second.Close()
	name, err = second.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "second_vcchan", name)
	second.Close()
	_, err = second.Get(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, store.Remove(ctx, streamingcatalog.CChannelMetaKey+"/"))
	name, err = loader.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "legacy_vcchan", name)
}
