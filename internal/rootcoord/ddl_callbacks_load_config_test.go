package rootcoord

import (
	"context"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestAlterCallbacksApplyLoadConfigDirectly(t *testing.T) {
	for _, database := range []bool{false, true} {
		name := "collection"
		if database {
			name = "database"
		}
		t.Run(name, func(t *testing.T) {
			for _, p := range []*mockey.Mocker{
				mockey.Mock((*MetaTable).AlterCollection).Return(nil).Build(),
				mockey.Mock((*MetaTable).AlterDatabase).Return(nil).Build(),
				mockey.Mock((*DDLCallback).ExpireCaches).Return(nil).Build(),
			} {
				t.Cleanup(func() { p.UnPatch() })
			}
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			cfg := &loadmgr.LoadConfig{CollectionID: 1, PartitionIDs: []int64{10}, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 11, ResourceGroup: "rg"}}}
			require.NoError(t, store.Put(t.Context(), cfg))
			published := 0
			store.RegisterObserver(func(id int64, released bool) {
				require.EqualValues(t, 1, id)
				require.False(t, released)
				require.Len(t, store.GetConfig(id).Replicas, 2)
				published++
			})
			allocated := int64(11)
			for _, p := range []*mockey.Mocker{
				mockey.Mock((*testReplicaResources).ContainResourceGroup).Return(true).Build(),
				mockey.Mock((*testReplicaResources).AllocateReplicaID).To(func(*testReplicaResources, context.Context) (int64, error) {
					allocated++
					return allocated, nil
				}).Build(),
			} {
				t.Cleanup(func() { p.UnPatch() })
			}
			r := &qvresource.Resources{LoadConfigs: store, LoadManager: loadmgr.NewCollectionLoadManager(store, nil, &testReplicaResources{})}
			p := mockey.Mock(qvresource.Resource).Return(r).Build()
			t.Cleanup(func() { p.UnPatch() })
			// No MixCoord client or broadcaster is installed. The callbacks must
			// use the existing manager directly under their enclosing DDL guard.
			c := &DDLCallback{Core: &Core{meta: &MetaTable{}}}
			apply := func() error { return alterReplicaProperties(t, c, database, false) }
			persistErr := merr.WrapErrServiceUnavailableMsg("catalog unavailable")
			catalog := catalogkv.NewCollectionLoadInfoCatalog(nil)
			failure := mockey.Mock(mockey.GetMethod(catalog, "Save")).Return(persistErr).Build()
			t.Cleanup(func() { failure.UnPatch() })
			require.ErrorIs(t, apply(), persistErr)
			require.Len(t, store.GetConfig(1).Replicas, 1)
			require.Zero(t, published)
			failure.UnPatch()
			require.NoError(t, apply())
			require.NoError(t, apply(), "callback replay is a no-op")
			require.Equal(t, 1, published)
			require.EqualValues(t, 13, allocated, "failed persistence may consume an ID; successful replay allocates none")
			require.Equal(t, []int64{10}, store.GetConfig(1).PartitionIDs)
			require.False(t, store.Contains(2), "ALTER must not load an unloaded collection")
		})
	}
}

// alterReplicaProperties runs the ack callback of a property change to two
// replicas in "rg", for collection 1 or for collections 1 and 2 of a database.
func alterReplicaProperties(t *testing.T, c *DDLCallback, database, replicated bool) error {
	t.Helper()
	channel := funcutil.GetControlChannel("test")
	deliver := func(msg message.BroadcastMutableMessage) message.BroadcastMutableMessage {
		if replicated {
			return replicatedShard(msg.WithBroadcastID(1), channel, 200).IntoBroadcastMutableMessage()
		}
		return msg
	}
	if database {
		msg := message.NewAlterDatabaseMessageBuilderV2().WithHeader(&messagespb.AlterDatabaseMessageHeader{DbId: 1, DbName: "db"}).
			WithBody(&messagespb.AlterDatabaseMessageBody{AlterLoadConfig: &messagespb.AlterLoadConfigOfAlterDatabase{
				CollectionIds: []int64{1, 2}, ReplicaNumber: 2, ResourceGroups: []string{"rg"},
			}}).WithBroadcast([]string{channel}).MustBuildBroadcast()
		return c.alterDatabaseV1AckCallback(t.Context(), message.BroadcastResultAlterDatabaseMessageV2{
			Message: message.MustAsBroadcastAlterDatabaseMessageV2(deliver(msg)), Results: map[string]*message.AppendResult{channel: {}},
		})
	}
	msg := message.NewAlterCollectionMessageBuilderV2().WithHeader(&messagespb.AlterCollectionMessageHeader{CollectionId: 1}).
		WithBody(&messagespb.AlterCollectionMessageBody{Updates: &messagespb.AlterCollectionMessageUpdates{
			AlterLoadConfig: &messagespb.AlterLoadConfigOfAlterCollection{ReplicaNumber: 2, ResourceGroups: []string{"rg"}},
		}}).WithBroadcast([]string{channel}).MustBuildBroadcast()
	return c.alterCollectionV2AckCallback(t.Context(), message.BroadcastResultAlterCollectionMessageV2{Message: message.MustAsBroadcastAlterCollectionMessageV2(deliver(msg))})
}

// A property change that fits the replicas on both clusters must still not move
// those of a secondary that places replicas by its own config.
func TestReplicatedPropertyChangeKeepsLocalReplicas(t *testing.T) {
	paramtable.Init()
	useLocal := &paramtable.Get().StreamingCfg.ReplicationUseLocalReplicaConfig
	for _, database := range []bool{false, true} {
		for _, tc := range []struct {
			name              string
			replicated, local bool
			keep              bool // the replicas stay as they are
		}{
			{name: "secondary with local config", replicated: true, local: true, keep: true},
			{name: "secondary that follows the primary", replicated: true},
			{name: "own change", local: true},
		} {
			t.Run(map[bool]string{false: "collection", true: "database"}[database]+"/"+tc.name, func(t *testing.T) {
				require.NoError(t, paramtable.Get().Save(useLocal.Key, strconv.FormatBool(tc.local)))
				t.Cleanup(func() { paramtable.Get().Reset(useLocal.Key) })
				store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
				require.NoError(t, err)
				saved, expired := 0, 0
				nextID := int64(11)
				for _, p := range []*mockey.Mocker{
					mockey.Mock((*MetaTable).AlterCollection).To(func(*MetaTable, context.Context, message.BroadcastResultAlterCollectionMessageV2) error {
						saved++
						return nil
					}).Build(),
					mockey.Mock((*MetaTable).AlterDatabase).To(func(*MetaTable, context.Context, *model.Database, typeutil.Timestamp) error {
						saved++
						return nil
					}).Build(),
					mockey.Mock((*DDLCallback).ExpireCaches).To(func(*DDLCallback, context.Context, any) error {
						expired++
						return nil
					}).Build(),
					mockey.Mock((*testReplicaResources).ContainResourceGroup).Return(true).Build(),
					mockey.Mock((*testReplicaResources).AllocateReplicaID).To(func(*testReplicaResources, context.Context) (int64, error) {
						nextID++
						return nextID, nil
					}).Build(),
					mockey.Mock(qvresource.Resource).Return(&qvresource.Resources{LoadConfigs: store, LoadManager: loadmgr.NewCollectionLoadManager(store, nil, &testReplicaResources{})}).Build(),
				} {
					t.Cleanup(func() { p.UnPatch() })
				}
				require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{CollectionID: 1, PartitionIDs: []int64{10}, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 11, ResourceGroup: "local"}}}))
				before := store.Get(1)

				require.NoError(t, alterReplicaProperties(t, &DDLCallback{Core: &Core{meta: &MetaTable{}}}, database, tc.replicated))
				require.Equal(t, 1, saved, "the properties are replicated in any case")
				require.Equal(t, 1, expired)
				if tc.keep {
					require.Equal(t, before, store.Get(1), "the local placement and its version are kept")
					return
				}
				require.Equal(t, []*loadmgr.ReplicaAssignment{{ReplicaID: 12, ResourceGroup: "rg"}, {ReplicaID: 13, ResourceGroup: "rg"}}, store.GetConfig(1).SortedReplicas())
			})
		}
	}
}

// Dependency implementations are patched with mockey in each test.
type testReplicaResources struct{}

func (*testReplicaResources) AllocateReplicaID(context.Context) (int64, error) {
	panic("mock with mockey")
}

func (*testReplicaResources) ContainResourceGroup(context.Context, string) bool {
	panic("mock with mockey")
}

func mockReplicaConfigUpdate(t *testing.T, err error) {
	t.Helper()
	for _, p := range []*mockey.Mocker{
		mockey.Mock(qvresource.Resource).Return(&qvresource.Resources{LoadManager: &loadmgr.CollectionLoadManager{}}).Build(),
		mockey.Mock((*loadmgr.CollectionLoadManager).UpdateReplicaConfig).Return(err).Build(),
	} {
		t.Cleanup(func() { p.UnPatch() })
	}
}
