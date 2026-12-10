package cchannel

import (
	"context"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	ticlient "github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv"
	"google.golang.org/protobuf/proto"

	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tikv"
)

func openStore(t *testing.T, backend string) kv.MetaKv {
	t.Helper()
	paramtable.Init()
	params := paramtable.Get()
	previous := params.MetaStoreCfg.MetaStoreType.SwapTempValue(backend)
	t.Cleanup(func() { params.MetaStoreCfg.MetaStoreType.SwapTempValue(previous) })
	if backend == util.MetaStoreTypeEtcd {
		client, root := kvfactory.GetEtcdAndPath()
		defer mockey.Mock(kvfactory.GetEtcdAndPath).Return(client, path.Join(root, "tests", uuid.NewString())).Build().UnPatch()
	} else {
		rpc, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		testutils.BootstrapWithSingleStore(cluster)
		store, err := ticlient.NewTestTiKVStore(rpc, pd, nil, nil, 0)
		require.NoError(t, err)
		defer mockey.Mock(tikv.GetTiKVClient).Return(&txnkv.Client{KVStore: store}, nil).Build().UnPatch()
	}
	store, closeStore, err := kvfactory.OpenMetaKV()
	require.NoError(t, err)
	t.Cleanup(closeStore)
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	return store
}

func TestCChannelLifecycle(t *testing.T) {
	for _, backend := range []string{util.MetaStoreTypeEtcd, util.MetaStoreTypeTiKV} {
		t.Run(backend, func(t *testing.T) {
			store := openStore(t, backend)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			stop := Register(ctx, store)
			defer stop()
			waitCtx, stopWaiting := context.WithTimeout(ctx, 50*time.Millisecond)
			defer stopWaiting()
			_, err := Get(waitCtx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			_, err = Initialize(ctx)
			require.ErrorIs(t, err, merr.ErrIoKeyNotFound)

			meta, err := Initialize(ctx, "first", "other")
			require.NoError(t, err)
			require.Equal(t, "first", meta.Pchannel)
			meta, err = Initialize(ctx, "other")
			require.NoError(t, err)
			require.Equal(t, "first", meta.Pchannel)
			name, err := Get(ctx)
			require.NoError(t, err)
			require.Equal(t, "first_vcchan", name)
			require.NoError(t, store.Remove(ctx, key))
			name, err = Get(ctx)
			require.NoError(t, err)
			require.Equal(t, "first_vcchan", name)
		})
	}
}

func TestCChannelRecovery(t *testing.T) {
	store := openStore(t, util.MetaStoreTypeEtcd)
	ctx := t.Context()
	encoded := func(channel string) string {
		b, err := proto.Marshal(&streamingpb.CChannelMeta{Pchannel: channel})
		require.NoError(t, err)
		return string(b)
	}
	for _, tc := range []struct {
		name, canonical, legacy, want string
		fails                         bool
	}{
		{"legacy only", "", "old", "old", false},
		{"canonical wins", "current", "old", "current", false},
		{"invalid legacy", "", "invalid", "", true},
		{"invalid canonical", "invalid", "old", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, store.RemoveWithPrefix(ctx, ""))
			for k, v := range map[string]string{key: tc.canonical, key + "/": tc.legacy} {
				if v == "" {
					continue
				}
				if v != "invalid" {
					v = encoded(v)
				}
				require.NoError(t, store.Save(ctx, k, v))
			}
			stop := Register(ctx, store)
			defer stop()
			meta, err := Initialize(ctx, "candidate")
			if tc.fails {
				require.Error(t, err)
				_, err = store.Load(ctx, key+"/")
				require.NoError(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, meta.Pchannel)
			_, err = store.Load(ctx, key+"/")
			require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		})
	}
}

func TestCChannelLoaderShutdown(t *testing.T) {
	store := openStore(t, util.MetaStoreTypeEtcd)
	_, err := Get(t.Context())
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	_, err = Initialize(t.Context(), "p")
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	ctx, cancel := context.WithCancel(t.Context())
	stop := Register(ctx, store)
	defer stop()
	cancel()
	_, err = Get(t.Context())
	require.ErrorIs(t, err, context.Canceled)
}

// observedStore records the first completed read so that callers can exercise
// cancellation and repair while the loader is waiting to retry.
type observedStore struct {
	kv.MetaKv
	once sync.Once
	read chan struct{}
}

func (s *observedStore) LoadWithPrefix(ctx context.Context, key string) ([]string, []string, error) {
	keys, data, err := s.MetaKv.LoadWithPrefix(ctx, key)
	s.once.Do(func() { close(s.read) })
	return keys, data, err
}

func TestCChannelLoaderRetriesAfterRepair(t *testing.T) {
	store := &observedStore{MetaKv: openStore(t, util.MetaStoreTypeEtcd), read: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, store.Save(ctx, key, ""))
	stop := Register(ctx, store)
	defer stop()
	select {
	case <-store.read:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waiter, cancelWait := context.WithCancel(ctx)
	cancelWait()
	_, err := Get(waiter)
	require.ErrorIs(t, err, context.Canceled)
	data, err := proto.Marshal(&streamingpb.CChannelMeta{Pchannel: "repaired"})
	require.NoError(t, err)
	require.NoError(t, store.Save(ctx, key, string(data)))
	name, err := Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "repaired_vcchan", name)
}
