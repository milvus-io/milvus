package streamingcoord

import (
	"context"
	"slices"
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
	for _, maxOps := range []string{"6", "2"} {
		t.Run("limit="+maxOps, func(t *testing.T) {
			ctx := t.Context()
			store, client := migrationStore(t)
			limit := &paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum
			old := limit.SwapTempValue(maxOps)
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
			require.NoError(t, SaveLegacyPChannels(ctx, store, metas))
			require.NoError(t, catalog.MigrateLegacyPChannels(ctx))

			var revisions []int64
			for i, term := range []int64{9, 7, 0} {
				name := metas[i].Channel.Name
				topology, err := catalog.Get(ctx, name)
				require.NoError(t, err)
				require.True(t, proto.Equal(&streamingpb.WALReplicaTopology{Pchannel: name, Revision: 1, WriterTerm: term}, topology))
				main, err := client.Get(ctx, store.GetPath(TopologyKey(name)))
				require.NoError(t, err)
				index, err := client.Get(ctx, store.GetPath(TopologyRevisionKey(name)))
				require.NoError(t, err)
				require.Len(t, main.Kvs, 1)
				require.Len(t, index.Kvs, 1)
				require.Equal(t, "1", string(index.Kvs[0].Value))
				rev := main.Kvs[0].ModRevision
				require.Equal(t, rev, main.Kvs[0].CreateRevision)
				require.Equal(t, rev, index.Kvs[0].CreateRevision)
				require.Equal(t, rev, index.Kvs[0].ModRevision)
				oldKey := store.GetPath(BuildPChannelInfoPath(name))
				before, err := client.Get(ctx, oldKey, clientv3.WithRev(rev-1))
				require.NoError(t, err)
				require.Len(t, before.Kvs, 1)
				after, err := client.Get(ctx, oldKey, clientv3.WithRev(rev))
				require.NoError(t, err)
				require.Empty(t, after.Kvs)
				revisions = append(revisions, rev)
			}
			if maxOps == "6" {
				require.Equal(t, revisions[0], revisions[1])
			} else {
				require.Greater(t, revisions[1], revisions[0])
			}
			require.Greater(t, revisions[2], revisions[1])
			scan := mockey.Mock(mockey.GetMethod(store, "LoadWithPrefix")).Build()
			defer scan.UnPatch()
			write := mockey.Mock(mockey.GetMethod(store, "MultiSaveAndRemove")).Return(context.DeadlineExceeded).Build()
			defer write.UnPatch()
			require.NoError(t, catalog.MigrateLegacyPChannels(ctx))
			require.Equal(t, 1, scan.Times())
			require.Zero(t, write.Times())
		})
	}
}

func TestMigrationResumesAfterCASConflict(t *testing.T) {
	ctx := t.Context()
	store, client := migrationStore(t)
	limit := &paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum
	old := limit.SwapTempValue("6")
	defer limit.SwapTempValue(old)
	catalog := NewReplicaTopologyCatalog(store)
	var metas []*streamingpb.PChannelMeta
	for _, name := range []string{"a", "b", "c", "d"} {
		metas = append(metas, &streamingpb.PChannelMeta{Channel: &streamingpb.PChannelInfo{Name: name, Term: 2}})
	}
	require.NoError(t, SaveLegacyPChannels(ctx, store, metas))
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
	require.NoError(t, SaveLegacyPChannels(ctx, store, metas[3:]))
	func() {
		scan := mockey.Mock(mockey.GetMethod(store, "LoadWithPrefix")).When(func(_ context.Context, prefix string) bool {
			return prefix == PChannelMetaPrefix
		}).Return(keys, values, nil).Build()
		defer scan.UnPatch()
		err := catalog.MigrateLegacyPChannels(ctx)
		require.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
		require.Equal(t, 2, scan.Times())
	}()
	for _, meta := range metas[2:] {
		value, err := store.Load(ctx, BuildPChannelInfoPath(meta.Channel.Name))
		require.NoError(t, err)
		var stored streamingpb.PChannelMeta
		require.NoError(t, proto.Unmarshal([]byte(value), &stored))
		require.True(t, proto.Equal(meta, &stored))
		for _, key := range []string{TopologyKey(meta.Channel.Name), TopologyRevisionKey(meta.Channel.Name)} {
			found, err := store.Has(ctx, key)
			require.NoError(t, err)
			require.False(t, found)
		}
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
		for _, key := range []string{TopologyKey(name), TopologyRevisionKey(name)} {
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

func TestMigrationPreservesExistingTopology(t *testing.T) {
	ctx := t.Context()
	store, client := migrationStore(t)
	catalog := NewReplicaTopologyCatalog(store)
	require.NoError(t, SaveLegacyPChannels(ctx, store, []*streamingpb.PChannelMeta{{Channel: &streamingpb.PChannelInfo{Name: "p", Term: 2}}}))
	existing := &streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 7, WriterTerm: 4, WriterReplicaId: 1}
	require.NoError(t, catalog.Save(ctx, nil, existing))
	before, err := client.Get(ctx, store.GetPath(MetaPrefix), clientv3.WithPrefix())
	require.NoError(t, err)
	require.Len(t, before.Kvs, 3)
	err = catalog.MigrateLegacyPChannels(ctx)
	require.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
	after, err := client.Get(ctx, store.GetPath(MetaPrefix), clientv3.WithPrefix())
	require.NoError(t, err)
	require.Equal(t, before.Kvs, after.Kvs)
}

func TestMigrationRejectsInvalidRecords(t *testing.T) {
	store, _ := migrationStore(t)
	// The valid assignment sorts into an earlier batch than the corrupt record.
	limit := &paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum
	old := limit.SwapTempValue("2")
	defer limit.SwapTempValue(old)
	require.NoError(t, SaveLegacyPChannels(t.Context(), store, []*streamingpb.PChannelMeta{{Channel: &streamingpb.PChannelInfo{Name: "a", Term: 1}}}))
	key := BuildPChannelInfoPath("p")
	for _, tc := range []struct {
		name string
		meta proto.Message
	}{
		{name: "corrupt bytes"},
		{name: "topology under legacy key", meta: &streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 1}},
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
			keys, _, err := store.LoadWithPrefix(t.Context(), PChannelMetaPrefix)
			require.NoError(t, err)
			require.Len(t, keys, 2)
			for _, prefix := range []string{WALTopologyPrefix, WALTopologyRevisionPrefix} {
				keys, _, err := store.LoadWithPrefix(t.Context(), prefix)
				require.NoError(t, err)
				require.Empty(t, keys)
			}
		})
	}
}

func TestReplicaTopologyCatalogKeys(t *testing.T) {
	ctx := t.Context()
	store, _ := migrationStore(t)
	catalog := NewReplicaTopologyCatalog(store)
	require.Equal(t, "streamingcoord-meta/wal-topology/p", TopologyKey("p"))
	require.Equal(t, "streamingcoord-meta/wal-topology-revision/p", TopologyRevisionKey("p"))
	require.NoError(t, store.Save(ctx, BuildPChannelInfoPath("p"), "legacy"))
	_, err := catalog.Get(ctx, "p")
	require.Error(t, err)
	valid := &streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 1}
	require.NoError(t, catalog.Save(ctx, nil, valid))
	listed, err := catalog.List(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.True(t, proto.Equal(valid, listed["p"]))

	invalid := &streamingpb.WALReplicaTopology{Pchannel: "\xff", Revision: 1}
	require.Error(t, catalog.Save(ctx, invalid, valid))
	require.Error(t, catalog.Save(ctx, nil, invalid))
	for _, raw := range []string{"\xff", ""} {
		require.NoError(t, store.Save(ctx, TopologyKey("p"), raw))
		_, err := catalog.List(ctx)
		require.Error(t, err)
		_, err = catalog.Get(ctx, "p")
		require.Error(t, err)
	}
	require.Error(t, catalog.MigrateLegacyPChannels(ctx))
	scan := mockey.Mock(mockey.GetMethod(store, "LoadWithPrefix")).Return(nil, nil, context.DeadlineExceeded).Build()
	defer scan.UnPatch()
	// the catalog lists etcd one snapshot page at a time
	page := mockey.Mock(mockey.GetMethod(store, "WalkPrefixPage")).Return(int64(0), false, context.DeadlineExceeded).Build()
	defer page.UnPatch()
	_, err = catalog.List(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, catalog.MigrateLegacyPChannels(ctx), context.DeadlineExceeded)
}

func TestMigrationPreservesLatestAssignedOwner(t *testing.T) {
	ctx := t.Context()
	store, _ := migrationStore(t)
	catalog := NewReplicaTopologyCatalog(store)
	owner := &streamingpb.PChannelMeta{
		Channel:   &streamingpb.PChannelInfo{Name: "p", Term: 7},
		State:     streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED,
		Node:      &streamingpb.StreamingNodeInfo{ServerId: 12},
		Histories: []*streamingpb.PChannelAssignmentLog{{Term: 7}},
	}
	unavailable := proto.Clone(owner).(*streamingpb.PChannelMeta)
	unavailable.Channel.Name = "q"
	unavailable.State = streamingpb.PChannelMetaState_PCHANNEL_META_STATE_UNAVAILABLE
	missing := proto.Clone(owner).(*streamingpb.PChannelMeta)
	missing.Channel.Name = "r"
	missing.Node = nil
	zero := proto.Clone(owner).(*streamingpb.PChannelMeta)
	zero.Channel = &streamingpb.PChannelInfo{Name: "s"}
	zero.Histories = nil
	require.NoError(t, NewCataLog(store).SavePChannels(ctx, []*streamingpb.PChannelMeta{owner, unavailable, missing, zero}))
	require.NoError(t, catalog.MigrateLegacyPChannels(ctx))
	require.NoError(t, catalog.MigrateLegacyPChannels(ctx))
	listed, err := catalog.List(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 4)
	for name, topology := range listed {
		got, err := catalog.Get(ctx, name)
		require.NoError(t, err)
		require.True(t, proto.Equal(topology, got))
		term, guard, err := LoadAssignedWriterTerm(ctx, name, func(ctx context.Context, key string) (string, bool, error) {
			value, err := store.Load(ctx, key)
			return value, true, err
		})
		require.NoError(t, err)
		if name == "p" {
			require.EqualValues(t, 7, term)
			require.NotNil(t, guard)
			require.True(t, proto.Equal(&streamingpb.WALReplicaTopology{Pchannel: "p", Revision: 1, WriterTerm: 7, WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{NodeId: 12, WalReplicaId: 1}}}, got))
		} else {
			require.Zero(t, term)
			require.Nil(t, guard)
			require.Empty(t, got.Members)
			require.Zero(t, got.WriterReplicaId)
		}
	}
}

func TestMigrationAssignsSmallIDsInChannelOrder(t *testing.T) {
	for _, tc := range []struct {
		name string
		want []int64
	}{
		{"fresh", []int64{1, 2, 3}},
		{"resume", []int64{2, 4, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, _ := migrationStore(t)
			catalog := NewReplicaTopologyCatalog(store)
			if tc.name == "resume" {
				const realID = 456000000000000001
				require.NoError(t, catalog.Save(ctx, nil, &streamingpb.WALReplicaTopology{
					Pchannel: "old", Revision: 1, WriterTerm: 5, WriterReplicaId: 1,
					Members: []*streamingpb.WALReplicaPlacement{{NodeId: 1, WalReplicaId: 1}},
				}))
				require.NoError(t, catalog.Save(ctx, nil, &streamingpb.WALReplicaTopology{
					Pchannel: "other", Revision: 9, WriterTerm: 6, WriterReplicaId: realID,
					Members: []*streamingpb.WALReplicaPlacement{{NodeId: 2, WalReplicaId: realID}, {NodeId: 3, WalReplicaId: 3}},
				}))
			}
			var metas []*streamingpb.PChannelMeta
			for i, name := range []string{"a", "b", "c"} {
				metas = append(metas, &streamingpb.PChannelMeta{
					Channel: &streamingpb.PChannelInfo{Name: name, Term: 7},
					State:   streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED,
					Node:    &streamingpb.StreamingNodeInfo{ServerId: int64(10 + i)},
				})
			}
			require.NoError(t, NewCataLog(store).SavePChannels(ctx, metas))
			// A backend need not provide etcd's ascending scan order.
			keys, values, err := store.LoadWithPrefix(ctx, PChannelMetaPrefix)
			require.NoError(t, err)
			slices.Reverse(keys)
			slices.Reverse(values)
			scan := mockey.Mock(mockey.GetMethod(store, "LoadWithPrefix")).When(func(_ context.Context, prefix string) bool {
				return prefix == PChannelMetaPrefix
			}).Return(keys, values, nil).Build()
			defer scan.UnPatch()
			require.NoError(t, catalog.MigrateLegacyPChannels(ctx))
			for i, meta := range metas {
				got, err := catalog.Get(ctx, meta.Channel.Name)
				require.NoError(t, err)
				require.Equal(t, tc.want[i], got.WriterReplicaId)
				require.Len(t, got.Members, 1)
				require.Equal(t, tc.want[i], got.Members[0].WalReplicaId)
				require.Equal(t, meta.Node.ServerId, got.Members[0].NodeId)
			}
		})
	}
}
