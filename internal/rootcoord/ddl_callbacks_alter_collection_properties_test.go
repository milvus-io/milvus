// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package rootcoord

import (
	"context"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/metastore/model"
	imocks "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/proxypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/ce"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDDLCallbacksAlterCollectionProperties(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	core.broker.(*mockBroker).ShowResourceGroupsFunc = func(ctx context.Context) ([]string, error) {
		return []string{"rg1", "rg2"}, nil
	}

	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	// Cannot alter collection with empty properties and delete keys.
	resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// Cannot alter collection properties with delete keys at same time.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionReplicaNumber, Value: "1"}},
		DeleteKeys:     []string{common.CollectionReplicaNumber},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// cipher related properties are not allowed to be altered.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EncryptionEnabledKey, Value: "1"}},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// cipher related properties are not allowed to be altered.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// cipher related properties are not allowed to be altered.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EncryptionRootKeyKey, Value: "1"}},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// Alter a database that does not exist should return error.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		DeleteKeys:     []string{common.CollectionReplicaNumber},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrDatabaseNotFound)

	// Alter a collection that does not exist should return error.
	resp, err = core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{
		DbName: util.DefaultDBName,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         util.DefaultDBName,
		CollectionName: collectionName,
		DeleteKeys:     []string{common.CollectionReplicaNumber},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrCollectionNotFound)

	// atler a property of a collection.
	createCollectionAndAliasForTest(t, ctx, core, dbName, collectionName)
	assertReplicaNumber(t, ctx, core, dbName, collectionName, 1)

	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionReplicaNumber, Value: "2"},
			{Key: common.CollectionResourceGroups, Value: "rg1,rg2"},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertReplicaNumber(t, ctx, core, dbName, collectionName, 2)
	assertResourceGroups(t, ctx, core, dbName, collectionName, []string{"rg1", "rg2"})

	// delete a property of a collection.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		DeleteKeys:     []string{common.CollectionReplicaNumber, common.CollectionResourceGroups},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertReplicaNumber(t, ctx, core, dbName, collectionName, 0)
	assertResourceGroups(t, ctx, core, dbName, collectionName, []string{})

	// alter consistency level and description of a collection.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.ConsistencyLevel, Value: commonpb.ConsistencyLevel_Eventually.String()},
			{Key: common.CollectionDescription, Value: "description2"},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertConsistencyLevel(t, ctx, core, dbName, collectionName, commonpb.ConsistencyLevel_Eventually)
	assertDescription(t, ctx, core, dbName, collectionName, "description2")

	// alter collection should be idempotent.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.ConsistencyLevel, Value: commonpb.ConsistencyLevel_Eventually.String()},
			{Key: common.CollectionDescription, Value: "description2"},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertConsistencyLevel(t, ctx, core, dbName, collectionName, commonpb.ConsistencyLevel_Eventually)
	assertDescription(t, ctx, core, dbName, collectionName, "description2")
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 0) // schema version should not be changed with alter collection properties.

	// update dynamic schema property with other properties should return error.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "true"}, {Key: common.CollectionReplicaNumber, Value: "1"}},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
}

func newIsolatedEtcdClient(t *testing.T) *clientv3.Client {
	t.Helper()
	endpoint := func() url.URL {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		address := listener.Addr().String()
		require.NoError(t, listener.Close())
		return url.URL{Scheme: "http", Host: address}
	}
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{endpoint()}
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.ListenPeerUrls = []url.URL{endpoint()}
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	server, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	t.Cleanup(server.Close)
	select {
	case <-server.Server.ReadyNotify():
	case <-time.After(10 * time.Second):
		t.Fatal("embedded etcd did not become ready")
	}
	client := v3client.New(server.Server)
	t.Cleanup(func() { client.Close() })
	return client
}

func TestCollectionAutoReleaseTTIPropertiesDDL(t *testing.T) {
	client := newIsolatedEtcdClient(t)
	getEtcd := mockey.Mock(kvfactory.GetEtcdAndPath).Return(client, "isolated-tti").Build()
	t.Cleanup(func() { getEtcd.UnPatch() })
	core := initStreamingSystemAndCore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	core.scheduler = &mockScheduler{AddTaskFunc: func(task task) error {
		task.NotifyDone(task.Execute(ctx))
		return nil
	}}
	createCollectionForTest(t, ctx, core, "tti_db", "tti_collection", &commonpb.KeyValuePair{
		Key: common.CollectionAutoReleaseTTIKey, Value: "invalid",
	})
	collection, err := core.meta.GetCollectionByName(ctx, "tti_db", "tti_collection", typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	// No QueryCoord operation is expected while altering this property.
	core.mixCoord = imocks.NewMixCoord(t)
	for i, value := range []string{"invalid", "20", "5", "-1", "0", "invalid", ""} {
		if i > 0 {
			request := &milvuspb.AlterCollectionRequest{DbName: "tti_db", CollectionName: "tti_collection"}
			if value == "" {
				request.DeleteKeys = []string{common.CollectionAutoReleaseTTIKey}
			} else {
				request.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionAutoReleaseTTIKey, Value: value}}
			}
			status, err := core.AlterCollection(ctx, request)
			require.NoError(t, merr.CheckRPCCall(status, err))
		}
		response, err := core.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_DescribeCollection}, CollectionID: collection.CollectionID,
		})
		require.NoError(t, merr.CheckRPCCall(response, err))
		properties := common.CloneKeyValuePairs(response.GetProperties()).ToMap()
		internalProperties, err := core.GetCollectionProperties(ctx, collection.CollectionID)
		require.NoError(t, err)
		require.Equal(t, properties, common.CloneKeyValuePairs(internalProperties).ToMap())
		if value == "" {
			require.NotContains(t, properties, common.CollectionAutoReleaseTTIKey)
		} else {
			require.Equal(t, value, properties[common.CollectionAutoReleaseTTIKey])
		}
		// Read the persisted record independently of the live metadata map.
		persisted, err := core.meta.(*MetaTable).catalog.GetCollectionByID(ctx, collection.DBID, typeutil.MaxTimestamp, collection.CollectionID)
		require.NoError(t, err)
		require.Equal(t, properties, common.CloneKeyValuePairs(persisted.Properties).ToMap())
		require.Equal(t, collection.SchemaVersion, persisted.SchemaVersion)
	}
}

func TestAlterCollectionRejectsReservedMaxFieldIDProperty(t *testing.T) {
	for _, tc := range []struct {
		name       string
		properties []*commonpb.KeyValuePair
		deleteKeys []string
	}{
		{
			name:       "alter",
			properties: []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "999"}},
		},
		{
			name:       "delete",
			deleteKeys: []string{common.MaxFieldIDKey},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streaming.SetupNoopWALForTest()
			defer streaming.SetWALForTest(nil)

			coll := new(DDLCallbacksCollectionFunctionTestSuite).createTestCollection()
			mockMeta := mockrootcoord.NewIMetaTable(t)
			mockMeta.EXPECT().GetCollectionByName(mock.Anything, "test_db", "test_collection", typeutil.MaxTimestamp, mock.Anything).Return(coll, nil).Maybe()
			core := newTestCore(withHealthyCode(), withMeta(mockMeta), withBroker(newValidMockBroker()))

			mockBroadcaster := mock_broadcaster.NewMockBroadcastAPI(t)
			mockBroadcaster.EXPECT().Close().Maybe()
			mockBroadcaster.EXPECT().Broadcast(mock.Anything, mock.Anything).Return(&types.BroadcastAppendResult{}, nil).Maybe()
			lockMocker := mockey.Mock((*Core).startBroadcastWithAliasOrCollectionLock).Return(mockBroadcaster, nil).Build()
			defer lockMocker.UnPatch()
			cacheMocker := mockey.Mock((*Core).getCacheExpireForCollection).Return(nil, nil).Build()
			defer cacheMocker.UnPatch()

			err := core.broadcastAlterCollectionForAlterCollection(context.Background(), &milvuspb.AlterCollectionRequest{
				DbName:         "test_db",
				CollectionName: "test_collection",
				Properties:     tc.properties,
				DeleteKeys:     tc.deleteKeys,
			})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, common.MaxFieldIDKey)
		})
	}
}

func TestDDLCallbacksAlterCollectionV2AckCallback_ApplyLoadConfigError(t *testing.T) {
	patchCreatedCollectionForDDL(t)
	ctx := context.Background()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(nil)

	mockReplicaConfigUpdate(t, merr.WrapErrServiceUnavailableMsg("store unavailable"))

	c := newTestCore(
		withMeta(meta),
		withValidProxyManager(),
		withBroker(&mockBroker{}),
	)
	cb := &DDLCallback{Core: c}

	raw := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&messagespb.AlterCollectionMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&messagespb.AlterCollectionMessageBody{
			Updates: &messagespb.AlterCollectionMessageUpdates{
				AlterLoadConfig: &messagespb.AlterLoadConfigOfAlterCollection{
					ReplicaNumber:  1,
					ResourceGroups: []string{"rg1"},
				},
			},
		}).
		WithBroadcast([]string{funcutil.GetControlChannel("test")}).
		MustBuildBroadcast()
	msg := message.MustAsBroadcastAlterCollectionMessageV2(raw)

	err := cb.alterCollectionV2AckCallback(ctx, message.BroadcastResultAlterCollectionMessageV2{
		Message: msg,
		Results: map[string]*message.AppendResult{},
	})
	require.Error(t, err)
}

func TestDDLCallbacksAlterCollectionV2AckCallback_UpdateLoadConfigNonRGNotFoundError(t *testing.T) {
	patchCreatedCollectionForDDL(t)
	ctx := context.Background()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(nil)

	mockReplicaConfigUpdate(t, merr.WrapErrServiceInternalMsg("apply failed"))

	c := newTestCore(
		withMeta(meta),
		withValidProxyManager(),
		withBroker(&mockBroker{}),
	)
	cb := &DDLCallback{Core: c}

	raw := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&messagespb.AlterCollectionMessageHeader{
			CollectionId: 1,
		}).
		WithBody(&messagespb.AlterCollectionMessageBody{
			Updates: &messagespb.AlterCollectionMessageUpdates{
				AlterLoadConfig: &messagespb.AlterLoadConfigOfAlterCollection{
					ReplicaNumber:  1,
					ResourceGroups: []string{"rg1"},
				},
			},
		}).
		WithBroadcast([]string{funcutil.GetControlChannel("test")}).
		MustBuildBroadcast()
	msg := message.MustAsBroadcastAlterCollectionMessageV2(raw)

	err := cb.alterCollectionV2AckCallback(ctx, message.BroadcastResultAlterCollectionMessageV2{
		Message: msg,
		Results: map[string]*message.AppendResult{},
	})
	require.Error(t, err)
	require.False(t, errors.Is(err, merr.ErrResourceGroupNotFound))
}

func TestDDLCallbacksAlterCollectionV2AckCallback_StopRetryOnResourceGroupNotFound(t *testing.T) {
	patchCreatedCollectionForDDL(t)
	ctx := context.Background()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(nil)

	mockReplicaConfigUpdate(t, merr.WrapErrResourceGroupNotFound("rg_not_exist"))

	c := newTestCore(
		withMeta(meta),
		withValidProxyManager(),
		withTsoAllocator(newMockTsoAllocator()),
		withBroker(&mockBroker{}),
	)
	cb := &DDLCallback{Core: c}
	notifyErr := merr.WrapErrServiceUnavailableMsg("proxy temporarily unavailable")
	var notifications []*proxypb.InvalidateCollMetaCacheRequest
	proxy := newMockProxy()
	proxy.InvalidateCollectionMetaCacheFunc = func(_ context.Context, req *proxypb.InvalidateCollMetaCacheRequest) (*commonpb.Status, error) {
		notifications = append(notifications, req)
		return merr.Status(notifyErr), nil
	}
	c.proxyClientManager.GetProxyClients().Insert(TestProxyID, proxy)

	raw := message.NewAlterCollectionMessageBuilderV2().
		WithHeader(&messagespb.AlterCollectionMessageHeader{
			CollectionId: 1,
			CacheExpirations: ce.NewBuilder().WithLegacyProxyCollectionMetaCache(
				ce.OptLPCMDBName("db"), ce.OptLPCMCollectionName("coll"),
				ce.OptLPCMCollectionID(1), ce.OptLPCMMsgType(commonpb.MsgType_AlterCollection),
			).Build(),
		}).
		WithBody(&messagespb.AlterCollectionMessageBody{
			Updates: &messagespb.AlterCollectionMessageUpdates{
				Properties: []*commonpb.KeyValuePair{{Key: common.CollectionReplicaNumber, Value: "1"}},
				AlterLoadConfig: &messagespb.AlterLoadConfigOfAlterCollection{
					ReplicaNumber:  1,
					ResourceGroups: []string{"rg_not_exist"},
				},
			},
		}).
		WithBroadcast([]string{funcutil.GetControlChannel("test")}).
		MustBuildBroadcast()
	msg := message.MustAsBroadcastAlterCollectionMessageV2(raw)

	err := cb.alterCollectionV2AckCallback(ctx, message.BroadcastResultAlterCollectionMessageV2{
		Message: msg,
		Results: map[string]*message.AppendResult{},
	})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Len(t, notifications, 1)
	require.Equal(t, int64(1), notifications[0].GetCollectionID())
	require.Equal(t, commonpb.MsgType_AlterCollection, notifications[0].GetBase().GetMsgType())

	notifyErr = nil
	err = cb.alterCollectionV2AckCallback(ctx, message.BroadcastResultAlterCollectionMessageV2{
		Message: msg,
		Results: map[string]*message.AppendResult{},
	})
	require.NoError(t, err)
	require.Len(t, notifications, 2)
}

func TestCore_getAlterLoadConfigOfAlterCollection(t *testing.T) {
	core := &Core{}

	t.Run("no changes", func(t *testing.T) {
		cfg := core.getAlterLoadConfigOfAlterCollection(
			[]*commonpb.KeyValuePair{
				{Key: common.CollectionReplicaNumber, Value: "1"},
				{Key: common.CollectionResourceGroups, Value: "rg1"},
			},
			[]*commonpb.KeyValuePair{
				{Key: common.CollectionReplicaNumber, Value: "1"},
				{Key: common.CollectionResourceGroups, Value: "rg1"},
			},
		)
		require.Nil(t, cfg)
	})

	t.Run("replica changed", func(t *testing.T) {
		cfg := core.getAlterLoadConfigOfAlterCollection(
			[]*commonpb.KeyValuePair{
				{Key: common.CollectionReplicaNumber, Value: "1"},
				{Key: common.CollectionResourceGroups, Value: "rg1"},
			},
			[]*commonpb.KeyValuePair{
				{Key: common.CollectionReplicaNumber, Value: "2"},
				{Key: common.CollectionResourceGroups, Value: "rg1"},
			},
		)
		require.NotNil(t, cfg)
		require.Equal(t, int32(2), cfg.ReplicaNumber)
		require.Equal(t, []string{"rg1"}, cfg.ResourceGroups)
	})

	t.Run("rg changed", func(t *testing.T) {
		cfg := core.getAlterLoadConfigOfAlterCollection(
			[]*commonpb.KeyValuePair{
				{Key: common.CollectionReplicaNumber, Value: "1"},
				{Key: common.CollectionResourceGroups, Value: "rg1"},
			},
			[]*commonpb.KeyValuePair{
				{Key: common.CollectionReplicaNumber, Value: "1"},
				{Key: common.CollectionResourceGroups, Value: "rg2"},
			},
		)
		require.NotNil(t, cfg)
		require.Equal(t, int32(1), cfg.ReplicaNumber)
		require.Equal(t, []string{"rg2"}, cfg.ResourceGroups)
	})
}

func TestDDLCallbacksAlterCollectionPropertiesForDynamicField(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	createCollectionAndAliasForTest(t, ctx, core, dbName, collectionName)

	// update dynamic schema property with other properties should return error.
	resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "true"}, {Key: common.CollectionReplicaNumber, Value: "1"}},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// update dynamic schema property with invalid value should return error.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "123123"}},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// update dynamic schema property with other properties should return error.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "true"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertDynamicSchema(t, ctx, core, dbName, collectionName, true)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1) // add dynamic field should increment schema version.

	// update dynamic schema property with other properties should be idempotent.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "true"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertDynamicSchema(t, ctx, core, dbName, collectionName, true)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	// disable dynamic schema property should succeed.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "false"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertDynamicSchema(t, ctx, core, dbName, collectionName, false)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2) // drop dynamic field should increment schema version.

	// disable dynamic schema property should be idempotent.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "false"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertDynamicSchema(t, ctx, core, dbName, collectionName, false)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)

	// re-enable dynamic schema property should succeed with a new field ID.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "true"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertDynamicSchema(t, ctx, core, dbName, collectionName, true)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 3)
	// The re-enabled $meta field should have a new FieldID (102, not 101).
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	dynamicField := coll.Fields[len(coll.Fields)-1]
	require.True(t, dynamicField.IsDynamic)
	require.Equal(t, int64(102), dynamicField.FieldID)
	assertMaxFieldIDProperty(t, ctx, core, dbName, collectionName, 102)
}

func TestDDLCallbacksAlterCollectionPropertiesDisableDynamicFieldWaitsForSchemaDropReady(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	createCollectionAndAliasForTest(t, ctx, core, dbName, collectionName)
	resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "true"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertDynamicSchema(t, ctx, core, dbName, collectionName, true)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	barrierErr := errors.New("proxy version barrier")
	b := mock_balancer.NewMockBalancer(t)
	b.EXPECT().WaitUntilSchemaDropReady(mock.Anything).Return(barrierErr).Once()
	b.EXPECT().Close().Return().Maybe()
	balance.ResetBalancer()
	balance.Register(b)

	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "false"}},
	})
	require.Error(t, merr.CheckRPCCall(resp, err))
	require.Contains(t, resp.GetDetail(), "failed to wait until schema drop ready")
	assertDynamicSchema(t, ctx, core, dbName, collectionName, true)
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)
}

func TestDDLCallbacksAlterCollectionProperties_TTLFieldShouldBroadcastSchema(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()

	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollectionTTLField" + funcutil.RandomString(10)

	// Create collection with a ttl field.
	resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{
		DbName: dbName,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))

	testSchema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "description",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			{Name: "field1", DataType: schemapb.DataType_Int64},
			{Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
			{Name: "ttl_next", DataType: schemapb.DataType_Timestamptz, Nullable: true},
		},
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)
	resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collectionName,
		Properties:       []*commonpb.KeyValuePair{{Key: common.CollectionReplicaNumber, Value: "1"}},
		Schema:           schemaBytes,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 0)

	// A changed TTL field must publish a new snapshot through the schema update path.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	// Repeating the same property is a no-op, including its schema version.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName: dbName, CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 1)

	// Switching to another field must also replace the runtime schema.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName: dbName, CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl_next"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)

	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName: dbName, CollectionName: collectionName,
		DeleteKeys: []string{common.CollectionTTLFieldKey},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 3)

	for _, tc := range []struct {
		value   string
		version int32
	}{{"60", 4}, {"60", 4}, {"120", 5}} {
		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName: dbName, CollectionName: collectionName,
			Properties: []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: tc.value}},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		assertSchemaVersion(t, ctx, core, dbName, collectionName, tc.version)
	}
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName: dbName, CollectionName: collectionName,
		DeleteKeys: []string{common.CollectionTTLConfigKey},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 6)
}

func TestDDLCallbacksAlterCollectionProperties_TTLFieldPreservesExternalSpec(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()

	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollectionTTLExtSpec" + funcutil.RandomString(10)

	resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{
		DbName: dbName,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))

	// Create as external collection with both source and spec atomically set.
	// Alter is no longer permitted to mutate source/spec; the TTL alter must
	// nevertheless preserve them when it triggers a schema snapshot rebuild.
	testSchema := &schemapb.CollectionSchema{
		Name:           collectionName,
		Description:    "description",
		AutoID:         false,
		ExternalSource: "s3://bucket/ttl-path",
		ExternalSpec:   `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`,
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "id"},
			{Name: "ttl", DataType: schemapb.DataType_Timestamptz, ExternalField: "ttl"},
			{
				Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec",
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)
	resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collectionName,
		Properties:       []*commonpb.KeyValuePair{{Key: common.CollectionReplicaNumber, Value: "1"}},
		Schema:           schemaBytes,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		ShardsNum:        1,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertExternalSource(t, ctx, core, dbName, collectionName, "s3://bucket/ttl-path")
	assertExternalSpec(t, ctx, core, dbName, collectionName, `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`)

	// Alter TTL field only — must preserve previously persisted external source/spec.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: "ttl"},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertExternalSource(t, ctx, core, dbName, collectionName, "s3://bucket/ttl-path")
	assertExternalSpec(t, ctx, core, dbName, collectionName, `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`)

	// TTL with invalid field name still rejected.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: "nonexistent_field"},
		},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
}

func assertExternalSource(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, expectedSource string) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, expectedSource, coll.ExternalSource)
}

func assertExternalSpec(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, expectedSpec string) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, expectedSpec, coll.ExternalSpec)
}

func TestDDLCallbacksAlterCollectionProperties_TTLImmutabilityWithPKIndex(t *testing.T) {
	ctx := context.Background()

	setupCollection := func(t *testing.T, core *Core, initProps ...*commonpb.KeyValuePair) (string, string) {
		t.Helper()
		dbName := "testDB" + funcutil.RandomString(8)
		collName := "testColPKTTL" + funcutil.RandomString(8)
		resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		schema := &schemapb.CollectionSchema{
			Name: collName,
			Fields: []*schemapb.FieldSchema{
				{Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
				{Name: "ttl2", DataType: schemapb.DataType_Timestamptz, Nullable: true},
			},
		}
		schemaBytes, err := proto.Marshal(schema)
		require.NoError(t, err)
		resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			DbName:           dbName,
			CollectionName:   collName,
			Schema:           schemaBytes,
			Properties:       initProps,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		return dbName, collName
	}

	mockUniqueKV := func(t *testing.T, state commonpb.IndexState) *imocks.MixCoord {
		mixc := imocks.NewMixCoord(t)
		mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexInfos: []*indexpb.IndexInfo{{
				IndexName: "pk_idx",
				State:     state,
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: common.KVIndexType},
					{Key: common.IndexUniqueKey, Value: "true"},
				},
			}},
		}, nil).Maybe()
		return mixc
	}

	t.Run("non-TTL collection with KV(unique=true): enable rejected; no-op 0/-1 allowed", func(t *testing.T) {
		for _, state := range []commonpb.IndexState{commonpb.IndexState_Finished, commonpb.IndexState_Failed} {
			t.Run(state.String(), func(t *testing.T) {
				core := initStreamingSystemAndCore(t)
				dbName, collName := setupCollection(t, core)
				core.mixCoord = mockUniqueKV(t, state)

				resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
					DbName:         dbName,
					CollectionName: collName,
					Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}},
				})
				require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

				resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
					DbName:         dbName,
					CollectionName: collName,
					Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}},
				})
				require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

				// No-op 0/-1 on already-non-TTL collection has no effective TTL change -> allowed.
				for _, disabled := range []string{"0", "-1"} {
					resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
						DbName:         dbName,
						CollectionName: collName,
						Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: disabled}},
					})
					require.NoError(t, merr.CheckRPCCall(resp, err))
				}
			})
		}
	})

	t.Run("active collection.ttl.seconds with KV(unique=true): modify/disable/delete rejected; idempotent and unrelated allowed", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName, collName := setupCollection(t, core, &commonpb.KeyValuePair{Key: common.CollectionTTLConfigKey, Value: "60"})
		core.mixCoord = mockUniqueKV(t, commonpb.IndexState_Finished)

		for _, val := range []string{"120", "0", "-1"} {
			resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName,
				CollectionName: collName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: val}},
			})
			require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		}

		resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			DeleteKeys:     []string{common.CollectionTTLConfigKey},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

		// Idempotent same value and unrelated property allowed.
		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))

		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionDescription, Value: "updated"}},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("active ttl_field with KV(unique=true): switch/delete rejected", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName, collName := setupCollection(t, core, &commonpb.KeyValuePair{Key: common.CollectionTTLFieldKey, Value: "ttl"})
		core.mixCoord = mockUniqueKV(t, commonpb.IndexState_Finished)

		resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl2"}},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			DeleteKeys:     []string{common.CollectionTTLFieldKey},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	})

	t.Run("non-unique KV or INVERTED index does not block TTL changes", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName, collName := setupCollection(t, core)

		mixc := imocks.NewMixCoord(t)
		mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexInfos: []*indexpb.IndexInfo{
				{
					IndexName: "kv_non_unique",
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: common.KVIndexType},
						{Key: common.IndexUniqueKey, Value: "false"},
					},
				},
				{
					IndexName: "inverted_idx",
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: "INVERTED"},
					},
				},
			},
		}, nil).Maybe()
		core.mixCoord = mixc

		resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
	})
}

func TestDDLCallbacksAlterCollectionProperties_TTLValidation(t *testing.T) {
	ctx := context.Background()

	setupCollection := func(t *testing.T, core *Core, initProps ...*commonpb.KeyValuePair) (string, string) {
		t.Helper()
		dbName := "testDB" + funcutil.RandomString(8)
		collName := "testColTTLVal" + funcutil.RandomString(8)
		resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		schema := &schemapb.CollectionSchema{
			Name: collName,
			Fields: []*schemapb.FieldSchema{
				{Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
			},
		}
		schemaBytes, err := proto.Marshal(schema)
		require.NoError(t, err)
		resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			DbName:           dbName,
			CollectionName:   collName,
			Schema:           schemaBytes,
			Properties:       initProps,
			ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
		return dbName, collName
	}

	t.Run("non-timestamptz, empty, and nonexistent ttl_field rejected", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName, collName := setupCollection(t, core)

		for _, badField := range []string{"pk", "", "nonexistent"} {
			resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName,
				CollectionName: collName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: badField}},
			})
			require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid, "badField=%q", badField)
		}
	})

	t.Run("dual-TTL mutual exclusion enforced; 0 and -1 do not falsely reject", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName, collName := setupCollection(t, core)

		// Setting both in a single request is rejected.
		resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "60"},
				{Key: common.CollectionTTLFieldKey, Value: "ttl"},
			},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

		// Setting collection.ttl.seconds=60 then adding ttl_field is rejected.
		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))

		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

		// Disabling collection.ttl.seconds (0 or -1) alongside setting ttl_field succeeds.
		for _, disabled := range []string{"0", "-1"} {
			resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName,
				CollectionName: collName,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.CollectionTTLConfigKey, Value: disabled},
					{Key: common.CollectionTTLFieldKey, Value: "ttl"},
				},
			})
			require.NoError(t, merr.CheckRPCCall(resp, err), "disabled=%s", disabled)
		}

		// With ttl_field active, setting collection.ttl.seconds > 0 is rejected.
		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	})

	appendLegacyProperty := func(t *testing.T, core *Core, dbName, collName string, kv *commonpb.KeyValuePair) {
		t.Helper()
		mt := core.meta.(*MetaTable)
		coll, err := mt.GetCollectionByName(ctx, dbName, collName, typeutil.MaxTimestamp, false)
		require.NoError(t, err)
		mt.ddLock.Lock()
		stored := mt.collID2Meta[coll.CollectionID]
		stored.Properties = append(stored.Properties, kv)
		mt.ddLock.Unlock()
	}

	t.Run("legacy broken ttl_field does not block unrelated alters or cleanup deletes", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName, collName := setupCollection(t, core, &commonpb.KeyValuePair{Key: common.CollectionTTLConfigKey, Value: "60"})

		// Simulate a legacy collection that already persisted a non-Timestamptz ttl_field.
		appendLegacyProperty(t, core, dbName, collName, &commonpb.KeyValuePair{Key: common.CollectionTTLFieldKey, Value: "pk"})

		// Unrelated property alter must succeed.
		resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))

		// Deleting collection.ttl.seconds to resolve legacy dual-TTL must not be blocked by untouched broken ttl_field.
		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			DeleteKeys:     []string{common.CollectionTTLConfigKey},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))

		// Deleting the broken ttl_field itself must succeed.
		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			DeleteKeys:     []string{common.CollectionTTLFieldKey},
		})
		require.NoError(t, merr.CheckRPCCall(resp, err))
	})

	t.Run("CreateCollection validates ttl_field, ttl.seconds, and dual-TTL", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName := "testDB" + funcutil.RandomString(8)
		resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
		require.NoError(t, merr.CheckRPCCall(resp, err))

		tryCreate := func(props []*commonpb.KeyValuePair) error {
			collName := "testCreateTTL" + funcutil.RandomString(8)
			schema := &schemapb.CollectionSchema{
				Name: collName,
				Fields: []*schemapb.FieldSchema{
					{Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
				},
			}
			schemaBytes, err := proto.Marshal(schema)
			require.NoError(t, err)
			r, err := core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
				DbName:           dbName,
				CollectionName:   collName,
				Schema:           schemaBytes,
				Properties:       props,
				ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
			})
			return merr.CheckRPCCall(r, err)
		}

		// Invalid ttl_field (non-Timestamptz, empty, missing, duplicate keys).
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "pk"}}), merr.ErrParameterInvalid)
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: ""}}), merr.ErrParameterInvalid)
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "missing"}}), merr.ErrParameterInvalid)
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: "ttl"},
			{Key: common.CollectionTTLFieldKey, Value: "ttl"},
		}), merr.ErrParameterInvalid)
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: "ttl"},
			{Key: common.CollectionTTLFieldKey, Value: "pk"},
		}), merr.ErrParameterInvalid)

		// Invalid or duplicate collection.ttl.seconds.
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "abc"}}), merr.ErrParameterInvalid)
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "-2"}}), merr.ErrParameterInvalid)
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "60"},
			{Key: common.CollectionTTLConfigKey, Value: "120"},
		}), merr.ErrParameterInvalid)

		// Dual-TTL rejected.
		require.ErrorIs(t, tryCreate([]*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "60"},
			{Key: common.CollectionTTLFieldKey, Value: "ttl"},
		}), merr.ErrParameterInvalid)

		// Disabled collection.ttl.seconds (0 / -1) with valid ttl_field allowed.
		require.NoError(t, tryCreate([]*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "0"},
			{Key: common.CollectionTTLFieldKey, Value: "ttl"},
		}))
		require.NoError(t, tryCreate([]*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "-1"},
			{Key: common.CollectionTTLFieldKey, Value: "ttl"},
		}))
	})

	t.Run("AlterCollection rejects duplicate TTL property keys", func(t *testing.T) {
		core := initStreamingSystemAndCore(t)
		dbName, collName := setupCollection(t, core)

		resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "60"},
				{Key: common.CollectionTTLConfigKey, Value: "120"},
			},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

		resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
			DbName:         dbName,
			CollectionName: collName,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLFieldKey, Value: "ttl"},
				{Key: common.CollectionTTLFieldKey, Value: "ttl"},
			},
		})
		require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
	})

	t.Run("legacy persisted duplicate TTL keys trigger schema refresh, KV-index guard, and ttl_field type validation", func(t *testing.T) {
		t.Run("non-indexed deduplication publishes schema refresh", func(t *testing.T) {
			core := initStreamingSystemAndCore(t)
			dbName, collName := setupCollection(t, core, &commonpb.KeyValuePair{Key: common.CollectionTTLConfigKey, Value: "60"})
			appendLegacyProperty(t, core, dbName, collName, &commonpb.KeyValuePair{Key: common.CollectionTTLConfigKey, Value: "120"})
			assertSchemaVersion(t, ctx, core, dbName, collName, 0)

			resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName,
				CollectionName: collName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
			})
			require.NoError(t, merr.CheckRPCCall(resp, err))
			assertSchemaVersion(t, ctx, core, dbName, collName, 1)
		})

		t.Run("KV(unique=true)-indexed deduplication rejected", func(t *testing.T) {
			coreIdx := initStreamingSystemAndCore(t)
			dbName2, collName2 := setupCollection(t, coreIdx, &commonpb.KeyValuePair{Key: common.CollectionTTLConfigKey, Value: "60"})
			appendLegacyProperty(t, coreIdx, dbName2, collName2, &commonpb.KeyValuePair{Key: common.CollectionTTLConfigKey, Value: "120"})
			mixc := imocks.NewMixCoord(t)
			mixc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{{
					IndexName: "pk_idx",
					State:     commonpb.IndexState_Finished,
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: common.KVIndexType},
						{Key: common.IndexUniqueKey, Value: "true"},
					},
				}},
			}, nil).Maybe()
			coreIdx.mixCoord = mixc

			resp, err := coreIdx.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName2,
				CollectionName: collName2,
				Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
			})
			require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		})

		t.Run("duplicate ttl_field deduplicating to non-timestamptz rejected", func(t *testing.T) {
			coreField := initStreamingSystemAndCore(t)
			dbName3, collName3 := setupCollection(t, coreField, &commonpb.KeyValuePair{Key: common.CollectionTTLFieldKey, Value: "ttl"})
			appendLegacyProperty(t, coreField, dbName3, collName3, &commonpb.KeyValuePair{Key: common.CollectionTTLFieldKey, Value: "pk"})

			resp, err := coreField.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName3,
				CollectionName: collName3,
				Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
			})
			require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)
		})
	})
}

// TestDDLCallbacksAlterCollectionProperties_AcceptExternalSourceSpec verifies
// rootcoord accepts external_source/external_spec updates via AlterCollection.
// User-facing rejection lives in the proxy layer (see issue #49335); rootcoord
// trusts internal callers so the refresh-completion sync path
// (updateExternalSchemaViaWAL) can persist a new tuple after a successful
// override refresh.
func TestDDLCallbacksAlterCollectionProperties_AcceptExternalSourceSpec(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()

	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testAcceptExt" + funcutil.RandomString(10)

	resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	testSchema := &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{Name: "field1", DataType: schemapb.DataType_Int64, ExternalField: "field1"},
		},
		ExternalSource: "s3://bucket/old/",
		ExternalSpec:   `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`,
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)
	resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collectionName,
		Schema:           schemaBytes,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertExternalSource(t, ctx, core, dbName, collectionName, "s3://bucket/old/")

	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName: dbName, CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionExternalSource, Value: "s3://bucket/new/"},
			{Key: common.CollectionExternalSpec, Value: `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertExternalSource(t, ctx, core, dbName, collectionName, "s3://bucket/new/")
	assertExternalSpec(t, ctx, core, dbName, collectionName, `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`)
}

// Regression for #49335: refresh override path may carry source-only updates
// (or spec-only) since the tuple is preserved by the refresh manager. A
// partial alter must not blank the unspecified half by writing an empty
// string into the schema snapshot.
func TestDDLCallbacksAlterCollectionProperties_PartialExternalUpdatePreservesOther(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()

	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testPartialExt" + funcutil.RandomString(10)

	resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	testSchema := &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{Name: "field1", DataType: schemapb.DataType_Int64, ExternalField: "field1"},
		},
		ExternalSource: "s3://bucket/old/",
		ExternalSpec:   `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`,
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)
	resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collectionName,
		Schema:           schemaBytes,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))

	// Source-only update; spec must be preserved verbatim.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName: dbName, CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionExternalSource, Value: "s3://bucket/new/"},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertExternalSource(t, ctx, core, dbName, collectionName, "s3://bucket/new/")
	assertExternalSpec(t, ctx, core, dbName, collectionName, `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`)
}

// Regression for #49335: alter that mixes external_source with a regular
// property (e.g. consistency level or replica number) must update both halves
// — the external tuple goes to the schema snapshot and the regular property
// to the Properties map. Neither side may swallow the other.
func TestDDLCallbacksAlterCollectionProperties_MixedExternalAndRegular(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()

	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testMixedExt" + funcutil.RandomString(10)

	resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{DbName: dbName})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	testSchema := &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{Name: "field1", DataType: schemapb.DataType_Int64, ExternalField: "field1"},
		},
		ExternalSource: "s3://bucket/old/",
		ExternalSpec:   `{"format":"parquet","extfs":{"anonymous":"true","region":"us-east-1","cloud_provider":"aws"}}`,
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)
	resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collectionName,
		Properties:       []*commonpb.KeyValuePair{{Key: common.CollectionReplicaNumber, Value: "1"}},
		Schema:           schemaBytes,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))

	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName: dbName, CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionExternalSource, Value: "s3://bucket/new/"},
			{Key: common.CollectionReplicaNumber, Value: "2"},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertExternalSource(t, ctx, core, dbName, collectionName, "s3://bucket/new/")
	assertReplicaNumber(t, ctx, core, dbName, collectionName, 2)
}

func createCollectionForTest(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, properties ...*commonpb.KeyValuePair) {
	createCollectionForTestWithFields(t, ctx, core, dbName, collectionName, []*schemapb.FieldSchema{
		{
			Name:     "field1",
			DataType: schemapb.DataType_Int64,
		},
	}, properties...)
}

// createCollectionWithVectorForTest creates the test collection with a vector
// field as well. A collection created without a vector field cannot gain one,
// so tests that add a vector-output function or a struct vector sub-field
// start from this one.
func createCollectionWithVectorForTest(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, properties ...*commonpb.KeyValuePair) {
	createCollectionForTestWithFields(t, ctx, core, dbName, collectionName, []*schemapb.FieldSchema{
		{
			Name:     "field1",
			DataType: schemapb.DataType_Int64,
		},
		{
			Name:       "fixture_vector",
			DataType:   schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		},
	}, properties...)
}

func createCollectionForTestWithFields(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, fields []*schemapb.FieldSchema, properties ...*commonpb.KeyValuePair) {
	resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{
		DbName: dbName,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	testSchema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "description",
		AutoID:      false,
		Fields:      fields,
	}
	schemaBytes, err := proto.Marshal(testSchema)
	require.NoError(t, err)
	resp, err = core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: append([]*commonpb.KeyValuePair{
			{Key: common.CollectionReplicaNumber, Value: "1"},
		}, properties...),
		Schema:           schemaBytes,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertReplicaNumber(t, ctx, core, dbName, collectionName, 1)
	assertConsistencyLevel(t, ctx, core, dbName, collectionName, commonpb.ConsistencyLevel_Bounded)
	assertDescription(t, ctx, core, dbName, collectionName, "description")
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 0)
}

func createCollectionAndAliasForTest(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string) {
	createCollectionForTest(t, ctx, core, dbName, collectionName)

	// add an alias to the collection.
	aliasName := collectionName + "_alias"
	resp, err := core.CreateAlias(ctx, &milvuspb.CreateAliasRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Alias:          aliasName,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertReplicaNumber(t, ctx, core, dbName, aliasName, 1)
	assertConsistencyLevel(t, ctx, core, dbName, aliasName, commonpb.ConsistencyLevel_Bounded)
	assertDescription(t, ctx, core, dbName, aliasName, "description")
}

func assertReplicaNumber(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, replicaNumber int64) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	replicaNum, err := common.CollectionLevelReplicaNumber(coll.Properties)
	if replicaNumber == 0 {
		require.Error(t, err)
		return
	}
	require.NoError(t, err)
	require.Equal(t, replicaNumber, replicaNum)
}

func assertResourceGroups(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, resourceGroups []string) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	rgs, err := common.CollectionLevelResourceGroups(coll.Properties)
	if len(resourceGroups) == 0 {
		require.Error(t, err)
		return
	}
	require.NoError(t, err)
	require.ElementsMatch(t, resourceGroups, rgs)
}

func assertConsistencyLevel(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, consistencyLevel commonpb.ConsistencyLevel) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, consistencyLevel, coll.ConsistencyLevel)
}

func assertDescription(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, description string) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, description, coll.Description)
}

func assertSchemaVersion(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, schemaVersion int32) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, schemaVersion, coll.SchemaVersion)
}

func assertDynamicSchema(t *testing.T, ctx context.Context, core *Core, dbName string, collectionName string, dynamicSchema bool) {
	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	require.Equal(t, dynamicSchema, coll.EnableDynamicField)
	if !dynamicSchema {
		// Verify no dynamic field exists.
		for _, field := range coll.Fields {
			require.False(t, field.IsDynamic, "expected no dynamic field after disabling")
		}
		return
	}
	require.True(t, coll.Fields[len(coll.Fields)-1].IsDynamic)
	require.Equal(t, coll.Fields[len(coll.Fields)-1].DataType, schemapb.DataType_JSON)
}

func patchCreatedCollectionForDDL(t *testing.T) {
	t.Helper()
	patch := mockey.Mock((*mockrootcoord.IMetaTable).GetCollectionByID).Return(&model.Collection{}, nil).Build()
	t.Cleanup(func() { patch.UnPatch() })
}
