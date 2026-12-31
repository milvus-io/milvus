package queryview

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func legacyTestKV(t *testing.T) kv.MetaKv {
	t.Helper()
	paramtable.Init()
	client, _ := kvfactory.GetEtcdAndPath()
	base := etcdkv.NewEtcdKV(client, "legacy-load-"+uuid.NewString())
	t.Cleanup(func() { require.NoError(t, base.RemoveWithPrefix(context.Background(), "")) })
	return base
}

func TestLegacyLoadPriority(t *testing.T) {
	field := func(v uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(nil, 9, protowire.VarintType), v)
	}
	other := protowire.AppendString(protowire.AppendTag(nil, 21, protowire.BytesType), "other")
	for _, tc := range []struct {
		wire []byte
		want commonpb.LoadPriority
	}{
		{nil, commonpb.LoadPriority_HIGH},
		{field(0), commonpb.LoadPriority_HIGH},
		{field(1), commonpb.LoadPriority_LOW},
		{field(2), commonpb.LoadPriority_HIGH},
		{append(other, field(1)...), commonpb.LoadPriority_LOW},
		{append(field(1), field(0)...), commonpb.LoadPriority_HIGH},
	} {
		replica := new(querypb.Replica)
		require.NoError(t, proto.Unmarshal(tc.wire, replica))
		require.Equal(t, tc.want, legacyLoadPriority(replica))
	}
}

func TestLegacyLoadInfoSnapshot(t *testing.T) {
	ctx := t.Context()
	base := legacyTestKV(t)
	store := NewLegacyLoadInfoStore(base)
	replica := &querypb.Replica{ID: 7, CollectionID: 1, ResourceGroup: "rg"}
	replica.ProtoReflect().SetUnknown([]byte{0x48, 1})
	records := map[string]proto.Message{
		"querycoord-collection-loadinfo/1":  &querypb.CollectionLoadInfo{CollectionID: 1, ReplicaNumber: 2},
		"querycoord-partition-loadinfo/1/5": &querypb.PartitionLoadInfo{CollectionID: 1, PartitionID: 5},
		"querycoord-replica/1/7":            replica,
		"queryCoord-ReplicaMeta/8":          &milvuspb.ReplicaInfo{CollectionID: 1, ReplicaID: 8},
	}
	var keys []string
	for key, record := range records {
		value, err := proto.Marshal(record)
		require.NoError(t, err)
		require.NoError(t, base.Save(ctx, key, string(value)))
		keys = append(keys, key)
	}
	require.NoError(t, base.Save(ctx, legacyTargetPrefix+"1", "invalid compressed target"))
	require.NoError(t, base.Save(ctx, "queryCoord-Collection-Target-other/1", "keep"))
	snapshot, err := store.ListLegacyLoadInfo(ctx)
	require.NoError(t, err)
	require.Len(t, snapshot, 1)
	l := snapshot[1]
	require.ElementsMatch(t, keys, l.Keys)
	require.EqualValues(t, 2, l.Collection.ReplicaNumber)
	require.Equal(t, []int64{5}, l.PartitionIDs)
	require.Equal(t, []int64{8}, l.ReplicaIDsV1)
	require.Len(t, l.Replicas, 1)
	require.EqualValues(t, 7, l.Replicas[0].ReplicaId)
	require.Equal(t, "rg", l.Replicas[0].ResourceGroupName)
	require.Equal(t, commonpb.LoadPriority_LOW, l.Replicas[0].Priority)
	require.NoError(t, store.RemoveLegacyKeys(ctx, l.Keys))
	snapshot, err = store.ListLegacyLoadInfo(ctx)
	require.NoError(t, err)
	require.True(t, snapshot.IsEmpty())
	require.NoError(t, store.RemoveLegacyCollectionTargets(ctx))
	require.NoError(t, store.RemoveLegacyCollectionTargets(ctx))
	remaining, _, err := base.LoadWithPrefix(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []string{base.GetPath("queryCoord-Collection-Target-other/1")}, remaining)
}

func TestLegacyWalksConcurrentAndRelative(t *testing.T) {
	base := legacyTestKV(t)
	store := NewLegacyLoadInfoStore(base)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var started atomic.Int32
	all := make(chan struct{})
	walk := mockey.Mock(mockey.GetMethod(base, "WalkWithPrefix")).To(func(ctx context.Context, prefix string, _ int, visit func([]byte, []byte) error) error {
		if started.Add(1) == 4 {
			close(all)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-all:
		}
		if prefix == "querycoord-collection-loadinfo/" {
			return visit([]byte(prefix+"1"), []byte{8, 1})
		}
		return nil
	}).Build()
	defer walk.UnPatch()
	snapshot, err := store.ListLegacyLoadInfo(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 4, started.Load())
	require.Equal(t, []string{"querycoord-collection-loadinfo/1"}, snapshot[1].Keys)
}

func TestLegacyLoadInfoCorruption(t *testing.T) {
	ctx := t.Context()
	base := legacyTestKV(t)
	store := NewLegacyLoadInfoStore(base)
	for key, value := range map[string]string{
		"querycoord-collection-loadinfo/1":  "\xff",
		"querycoord-collection-loadinfo/0":  "",
		"querycoord-collection-loadinfo/2":  "\x08\x01",
		"querycoord-partition-loadinfo/1/0": "\x08\x01",
		"querycoord-replica/1/0":            "\x10\x01",
		"queryCoord-ReplicaMeta/0":          "",
	} {
		require.NoError(t, base.Save(ctx, key, value))
		got, err := store.ListLegacyLoadInfo(ctx)
		require.ErrorIs(t, err, merr.ErrDataIntegrity, key)
		require.Nil(t, got)
		require.NoError(t, base.Remove(ctx, key))
	}
}

func TestLegacyLoadCommitOrder(t *testing.T) {
	ctx := t.Context()
	base := legacyTestKV(t)
	store := NewLegacyLoadInfoStore(base)
	info := &viewpb.CollectionLoadConfig{CollectionID: 1, Version: 2}
	key := collectionLoadInfoVersionKey(1, 2)
	limit := base.MaxTxnOps()
	keys := make([]string, limit+1)
	for i := range keys {
		keys[i] = fmt.Sprintf("querycoord-partition-loadinfo/1/%d", i+1)
	}
	var batches [][]string
	var atomic bool
	patch := mockey.Mock((*kv.ReliableWriteMetaKv).MultiSaveAndRemove).To(func(ctx context.Context, saves map[string]string, removals []string, _ ...predicates.Predicate) error {
		batches = append(batches, removals)
		if atomic {
			require.Contains(t, saves, key)
		} else {
			require.Empty(t, saves)
			has, err := base.Has(ctx, key)
			require.NoError(t, err)
			require.True(t, has, "version must already be durable before any remove batch")
		}
		return base.MultiSaveAndRemove(ctx, saves, removals)
	}).Build()
	defer patch.UnPatch()
	require.NoError(t, store.MigrateCollection(ctx, info, keys))
	require.Equal(t, [][]string{keys[:limit], keys[limit:]}, batches)
	atomic = true
	batches = nil
	require.NoError(t, store.MigrateCollection(ctx, info, keys[:limit-1]))
	require.Equal(t, [][]string{keys[:limit-1]}, batches)
	info.Replicas = []*viewpb.LoadReplicaConfig{{ResourceGroupName: "\xff"}}
	require.Error(t, store.MigrateCollection(ctx, info, keys))
}
