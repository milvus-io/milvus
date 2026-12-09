package streamingcoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func migrationStore(t *testing.T) (kv.MetaKv, *clientv3.Client) {
	t.Helper()
	paramtable.Init()
	client, err := etcd.GetRemoteEtcdClient(paramtable.Get().EtcdCfg.Endpoints.GetAsStrings())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	store := etcdkv.NewEtcdKV(client, "test-pchannel-migration/"+uuid.NewString())
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	return store, client
}

func TestMigrateLegacyPChannels(t *testing.T) {
	ctx := t.Context()
	store, client := migrationStore(t)
	limit := &paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum
	old := limit.SwapTempValue("4")
	defer limit.SwapTempValue(old)
	catalog := NewReplicaTopologyCatalog(store)
	metas := []*streamingpb.PChannelMeta{
		{
			Channel: &streamingpb.PChannelInfo{Name: "a", Term: 3}, State: streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED,
			Node: &streamingpb.StreamingNodeInfo{ServerId: 12}, Histories: []*streamingpb.PChannelAssignmentLog{{Term: 9}, {Term: 1}},
		},
		{
			Channel: &streamingpb.PChannelInfo{Name: "b", Term: 7}, State: streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNING,
			Histories: []*streamingpb.PChannelAssignmentLog{{Term: 5}},
		},
		{Channel: &streamingpb.PChannelInfo{Name: "c"}, State: streamingpb.PChannelMetaState_PCHANNEL_META_STATE_UNINITIALIZED},
	}
	require.NoError(t, NewCataLog(store).SavePChannels(ctx, metas))
	require.NoError(t, catalog.MigrateLegacyPChannels(ctx))

	var revisions []int64
	for i, term := range []int64{9, 7, 0} {
		name := metas[i].Channel.Name
		topology, err := catalog.Get(ctx, name)
		require.NoError(t, err)
		require.True(t, proto.Equal(&streamingpb.WALReplicaTopology{Pchannel: name, Revision: 1, WriterTerm: term}, topology))
		main, err := client.Get(ctx, store.GetPath(BuildPChannelInfoPath(name)))
		require.NoError(t, err)
		index, err := client.Get(ctx, store.GetPath(TopologyRevisionKey(name)))
		require.NoError(t, err)
		require.Len(t, main.Kvs, 1)
		require.Len(t, index.Kvs, 1)
		require.Equal(t, "1", string(index.Kvs[0].Value))
		require.Equal(t, main.Kvs[0].ModRevision, index.Kvs[0].ModRevision)
		revisions = append(revisions, main.Kvs[0].ModRevision)
	}
	require.Equal(t, revisions[0], revisions[1])
	require.Greater(t, revisions[2], revisions[1])
}

func TestMigrationResumesAfterCASConflict(t *testing.T) {
	ctx := t.Context()
	store, client := migrationStore(t)
	limit := &paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum
	old := limit.SwapTempValue("4")
	defer limit.SwapTempValue(old)
	catalog := NewReplicaTopologyCatalog(store)
	legacy := NewCataLog(store)
	var metas []*streamingpb.PChannelMeta
	for _, name := range []string{"a", "b", "c", "d"} {
		metas = append(metas, &streamingpb.PChannelMeta{Channel: &streamingpb.PChannelInfo{Name: name, Term: 2}})
	}
	require.NoError(t, legacy.SavePChannels(ctx, metas))
	existing := &streamingpb.WALReplicaTopology{
		Pchannel: "e", Revision: 17, WriterTerm: 5, WriterReplicaId: 11,
		Members: []*streamingpb.WALReplicaPlacement{{NodeId: 3, WalReplicaId: 11}},
	}
	require.NoError(t, catalog.Save(ctx, nil, existing))

	// Return the snapshot from before a concurrent assignment changed d. The
	// real etcd CAS must reject both c and d in the second transaction.
	keys, values, err := store.LoadWithPrefix(ctx, PChannelMetaPrefix)
	require.NoError(t, err)
	metas[3].Channel.Term = 8
	require.NoError(t, legacy.SavePChannels(ctx, metas[3:]))
	func() {
		scan := mockey.Mock(mockey.GetMethod(store, "LoadWithPrefix")).Return(keys, values, nil).Build()
		defer scan.UnPatch()
		err := catalog.MigrateLegacyPChannels(ctx)
		require.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
		require.Equal(t, 1, scan.Times())
	}()
	for _, meta := range metas[2:] {
		value, err := store.Load(ctx, BuildPChannelInfoPath(meta.Channel.Name))
		require.NoError(t, err)
		var stored streamingpb.PChannelMeta
		require.NoError(t, proto.Unmarshal([]byte(value), &stored))
		require.True(t, proto.Equal(meta, &stored))
		found, err := store.Has(ctx, TopologyRevisionKey(meta.Channel.Name))
		require.NoError(t, err)
		require.False(t, found)
	}
	revision := func(key string) int64 {
		t.Helper()
		resp, err := client.Get(ctx, store.GetPath(key))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		return resp.Kvs[0].ModRevision
	}
	before := map[string]int64{}
	for _, name := range []string{"a", "b", "e"} {
		for _, key := range []string{BuildPChannelInfoPath(name), TopologyRevisionKey(name)} {
			before[key] = revision(key)
		}
	}
	require.NoError(t, catalog.MigrateLegacyPChannels(ctx))
	for key, modRevision := range before {
		require.Equal(t, modRevision, revision(key), key)
	}
	for _, meta := range metas {
		got, err := catalog.Get(ctx, meta.Channel.Name)
		require.NoError(t, err)
		require.Equal(t, meta.Channel.Term, got.WriterTerm)
	}
}

func TestMigrationRejectsInvalidRecords(t *testing.T) {
	store, _ := migrationStore(t)
	key := BuildPChannelInfoPath("p")
	for _, tc := range []struct {
		name string
		meta *streamingpb.PChannelMeta
	}{
		{name: "corrupt bytes"},
		{name: "wrong channel", meta: &streamingpb.PChannelMeta{Channel: &streamingpb.PChannelInfo{Name: "q"}}},
		{name: "negative maximum", meta: &streamingpb.PChannelMeta{Channel: &streamingpb.PChannelInfo{Name: "p", Term: -2}, Histories: []*streamingpb.PChannelAssignmentLog{{Term: -1}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte{0xff}
			if tc.meta != nil {
				var err error
				raw, err = proto.Marshal(tc.meta)
				require.NoError(t, err)
			}
			require.NoError(t, store.Save(t.Context(), key, string(raw)))
			require.ErrorIs(t, NewReplicaTopologyCatalog(store).MigrateLegacyPChannels(t.Context()), merr.ErrDataIntegrity)
			stored, err := store.Load(t.Context(), key)
			require.NoError(t, err)
			require.Equal(t, string(raw), stored)
		})
	}
}

func TestMigrationEmptyPrefix(t *testing.T) {
	store, _ := migrationStore(t)
	write := mockey.Mock(mockey.GetMethod(store, "MultiSaveAndRemove")).Return(context.DeadlineExceeded).Build()
	defer write.UnPatch()
	require.NoError(t, NewReplicaTopologyCatalog(store).MigrateLegacyPChannels(t.Context()))
	require.Zero(t, write.Times())
}
