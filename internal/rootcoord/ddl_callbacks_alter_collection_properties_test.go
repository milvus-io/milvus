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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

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
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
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

	// namespace.sharding.enabled is immutable after collection creation.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.NamespaceShardingEnabledKey, Value: "true"}},
	})
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrParameterInvalid)

	// namespace.sharding.enabled cannot be deleted after collection creation.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		DeleteKeys:     []string{common.NamespaceShardingEnabledKey},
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

	for _, tc := range []struct {
		name       string
		properties []*commonpb.KeyValuePair
		deleteKeys []string
	}{
		{
			name:       "set namespace mode",
			properties: []*commonpb.KeyValuePair{{Key: common.NamespaceModeKey, Value: common.NamespaceModePartition}},
		},
		{
			name:       "delete namespace mode",
			deleteKeys: []string{common.NamespaceModeKey},
		},
	} {
		t.Run("reject "+tc.name, func(t *testing.T) {
			resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				Properties:     tc.properties,
				DeleteKeys:     tc.deleteKeys,
			})
			alterErr := merr.CheckRPCCall(resp, err)
			require.ErrorIs(t, alterErr, merr.ErrParameterInvalid)
			require.ErrorContains(t, alterErr, common.NamespaceModeKey)
		})
	}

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

func TestValidateNamespaceModeImmutable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		properties []*commonpb.KeyValuePair
		deleteKeys []string
	}{
		{
			name:       "set namespace mode",
			properties: []*commonpb.KeyValuePair{{Key: common.NamespaceModeKey, Value: common.NamespaceModePartition}},
		},
		{
			name:       "set namespace mode with wrong case",
			properties: []*commonpb.KeyValuePair{{Key: "Namespace.Mode", Value: common.NamespaceModePartition}},
		},
		{
			name:       "delete namespace mode",
			deleteKeys: []string{common.NamespaceModeKey},
		},
		{
			name:       "delete namespace mode with wrong case",
			deleteKeys: []string{"Namespace.Mode"},
		},
	} {
		t.Run("reject "+tc.name, func(t *testing.T) {
			err := validateNamespaceModeImmutable(tc.properties, tc.deleteKeys)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, common.NamespaceModeKey)
		})
	}

	require.NoError(t, validateNamespaceModeImmutable(
		[]*commonpb.KeyValuePair{{Key: common.CollectionReplicaNumber, Value: "2"}},
		nil,
	))
	require.NoError(t, validateNamespaceModeImmutable(
		nil,
		[]string{common.CollectionReplicaNumber},
	))
}

func TestDDLCallbacksAlterCollectionV2AckCallback_UpdateLoadConfigRPCError(t *testing.T) {
	ctx := context.Background()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(nil)

	mixc := imocks.NewMixCoord(t)
	mixc.On("UpdateLoadConfig", mock.Anything, mock.Anything).Return(nil, errors.New("rpc error"))

	c := newTestCore(
		withMeta(meta),
		withMixCoord(mixc),
		withValidProxyManager(),
		withBroker(&mockBroker{
			BroadcastAlteredCollectionFunc: func(ctx context.Context, collectionID int64) error {
				return nil
			},
		}),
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
	ctx := context.Background()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(nil)

	mixc := imocks.NewMixCoord(t)
	mixc.On("UpdateLoadConfig", mock.Anything, mock.Anything).Return(merr.Status(errors.New("mock error")), nil)

	c := newTestCore(
		withMeta(meta),
		withMixCoord(mixc),
		withValidProxyManager(),
		withBroker(&mockBroker{
			BroadcastAlteredCollectionFunc: func(ctx context.Context, collectionID int64) error {
				return nil
			},
		}),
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
	ctx := context.Background()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(nil)

	mixc := imocks.NewMixCoord(t)
	mixc.On("UpdateLoadConfig", mock.Anything, mock.Anything).Return(
		merr.Status(merr.WrapErrResourceGroupNotFound("rg_not_exist")),
		nil,
	)

	c := newTestCore(
		withMeta(meta),
		withMixCoord(mixc),
		withValidProxyManager(),
		withTsoAllocator(newMockTsoAllocator()),
		withBroker(&mockBroker{
			BroadcastAlteredCollectionFunc: func(ctx context.Context, collectionID int64) error {
				return nil
			},
		}),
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

func TestDDLCallbacksAlterCollectionV2AckCallback_BroadcastAlteredCollectionError(t *testing.T) {
	ctx := context.Background()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.EXPECT().AlterCollection(mock.Anything, mock.Anything).Return(nil)

	// UpdateLoadConfig is never reached: the schema broadcast now runs first
	// (before the bound-index apply and load-config update) and fails here.
	mixc := imocks.NewMixCoord(t)

	c := newTestCore(
		withMeta(meta),
		withMixCoord(mixc),
		withValidProxyManager(),
		withBroker(&mockBroker{
			BroadcastAlteredCollectionFunc: func(ctx context.Context, collectionID int64) error {
				return errors.New("broadcast error")
			},
		}),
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
	b.EXPECT().WaitUntilWALbasedDDLReady(mock.Anything).Return(nil).Maybe()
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

func TestDDLCallbacksAlterCollectionProperties_TTLVersionAdvancement(t *testing.T) {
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
			{Name: "ttl2", DataType: schemapb.DataType_Timestamptz, Nullable: true},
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

	callback := &DDLCallback{Core: core}
	for _, test := range []struct {
		name       string
		properties []*commonpb.KeyValuePair
		deleteKeys []string
		version    int32
	}{
		{"set", common.NewKeyValuePairs(map[string]string{common.CollectionTTLFieldKey: "ttl"}), nil, 1},
		{"set_again", common.NewKeyValuePairs(map[string]string{common.CollectionTTLFieldKey: "ttl"}), nil, 1},
		{"change", common.NewKeyValuePairs(map[string]string{common.CollectionTTLFieldKey: "ttl2"}), nil, 2},
		{"unrelated_property", common.NewKeyValuePairs(map[string]string{common.TimezoneKey: "UTC"}), nil, 2},
		{"delete", nil, []string{common.CollectionTTLFieldKey}, 3},
		{"delete_again", nil, []string{common.CollectionTTLFieldKey}, 3},
		{"duration_set", common.NewKeyValuePairs(map[string]string{common.CollectionTTLConfigKey: "3600"}), nil, 4},
		{"duration_set_again", common.NewKeyValuePairs(map[string]string{common.CollectionTTLConfigKey: "3600"}), nil, 4},
		{"duration_change", common.NewKeyValuePairs(map[string]string{common.CollectionTTLConfigKey: "600"}), nil, 5},
		{"duration_disable", common.NewKeyValuePairs(map[string]string{common.CollectionTTLConfigKey: "0"}), nil, 6},
		{"duration_disable_again", common.NewKeyValuePairs(map[string]string{common.CollectionTTLConfigKey: "0"}), nil, 6},
		{"duration_delete", nil, []string{common.CollectionTTLConfigKey}, 7},
		{"duration_delete_again", nil, []string{common.CollectionTTLConfigKey}, 7},
		{"both_set", common.NewKeyValuePairs(map[string]string{common.CollectionTTLFieldKey: "ttl", common.CollectionTTLConfigKey: "1800"}), nil, 8},
		{"both_set_again", common.NewKeyValuePairs(map[string]string{common.CollectionTTLFieldKey: "ttl", common.CollectionTTLConfigKey: "1800"}), nil, 8},
		{"duration_change_with_field", common.NewKeyValuePairs(map[string]string{common.CollectionTTLConfigKey: "600"}), nil, 9},
		{"duration_delete_with_field", nil, []string{common.CollectionTTLConfigKey}, 10},
		{"both_change", common.NewKeyValuePairs(map[string]string{common.CollectionTTLFieldKey: "ttl2", common.CollectionTTLConfigKey: "3600"}), nil, 11},
		{"both_delete", nil, []string{common.CollectionTTLFieldKey, common.CollectionTTLConfigKey}, 12},
		{"both_delete_again", nil, []string{common.CollectionTTLFieldKey, common.CollectionTTLConfigKey}, 12},
	} {
		t.Run(test.name, func(t *testing.T) {
			resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				Properties:     test.properties,
				DeleteKeys:     test.deleteKeys,
			})
			require.NoError(t, merr.CheckRPCCall(resp, err))
			assertSchemaVersion(t, ctx, core, dbName, collectionName, test.version)
			coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
			require.NoError(t, err)
			properties := common.CloneKeyValuePairs(coll.Properties).ToMap()
			for _, property := range test.properties {
				require.Equal(t, property.GetValue(), properties[property.GetKey()])
			}
			for _, key := range test.deleteKeys {
				require.NotContains(t, properties, key)
			}
		})
	}

	for _, test := range []struct {
		name           string
		properties     map[string]string
		withSchema     bool
		advanceVersion bool
	}{
		{"legacy_ttl_field", map[string]string{common.CollectionTTLFieldKey: "ttl"}, true, false},
		{"legacy_ttl_duration", map[string]string{common.CollectionTTLConfigKey: "3600"}, false, false},
		{"versioned_ttl_field", map[string]string{common.CollectionTTLFieldKey: "ttl2"}, true, true},
		{"versioned_ttl_duration", map[string]string{common.CollectionTTLConfigKey: "600"}, true, true},
	} {
		t.Run("callback_replay_retains_payload_version/"+test.name, func(t *testing.T) {
			coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
			require.NoError(t, err)
			properties := common.CloneKeyValuePairs(coll.Properties).ToMap()
			for key, value := range test.properties {
				properties[key] = value
			}
			version := coll.SchemaVersion
			if test.advanceVersion {
				version++
			}
			paths := []string{message.FieldMaskCollectionProperties}
			var schema *schemapb.CollectionSchema
			if test.withSchema {
				schema = coll.ToCollectionSchemaPB()
				schema.Version = version
				schema.Properties = common.NewKeyValuePairs(properties)
				paths = append(paths, message.FieldMaskCollectionSchema)
			}
			// Recovery reuses the persisted payload, including legacy property-only TTL tasks.
			raw := message.NewAlterCollectionMessageBuilderV2().
				WithHeader(&message.AlterCollectionMessageHeader{
					CollectionId:     coll.CollectionID,
					CacheExpirations: ce.NewBuilder().Build(),
					UpdateMask:       &fieldmaskpb.FieldMask{Paths: paths},
				}).
				WithBody(&message.AlterCollectionMessageBody{Updates: &messagespb.AlterCollectionMessageUpdates{
					Schema: schema, Properties: common.NewKeyValuePairs(properties),
				}}).
				WithBroadcast(coll.VirtualChannelNames).MustBuildBroadcast()
			persisted := raw.IntoMessageProto()
			for _, timestamp := range []uint64{coll.UpdateTimestamp + 1, coll.UpdateTimestamp + 2} {
				recovered := message.NewBroadcastMutableMessageBeforeAppend(persisted.Payload, persisted.Properties)
				require.NoError(t, callback.alterCollectionV2AckCallback(ctx, message.BroadcastResultAlterCollectionMessageV2{
					Message: message.MustAsBroadcastAlterCollectionMessageV2(recovered),
					Results: map[string]*message.AppendResult{coll.VirtualChannelNames[0]: {TimeTick: timestamp}},
				}))
				updated, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
				require.NoError(t, err)
				require.Equal(t, version, updated.SchemaVersion)
				require.Equal(t, properties, common.CloneKeyValuePairs(updated.Properties).ToMap())
			}
		})
	}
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

	// A duration-only change advances the version and preserves the external source/spec.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertSchemaVersion(t, ctx, core, dbName, collectionName, 2)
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
	resp, err := core.CreateDatabase(ctx, &milvuspb.CreateDatabaseRequest{
		DbName: dbName,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	testSchema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "description",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			{
				Name:     "field1",
				DataType: schemapb.DataType_Int64,
			},
		},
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

func TestNoRawDataRootCoordRejectsModeAlter(t *testing.T) {
	lock := mockey.Mock((*Core).startBroadcastWithAliasOrCollectionLock).
		Return(nil, merr.WrapErrServiceInternalMsg("unexpected collection lock")).Build()
	defer lock.UnPatch()
	for _, tc := range []struct {
		name   string
		props  []*commonpb.KeyValuePair
		delete []string
	}{
		{"set false", []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "false"}}, nil},
		{"delete", nil, []string{common.ExternalCollectionNoRawDataModeKey}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := (&Core{}).broadcastAlterCollectionForAlterCollection(context.Background(), &milvuspb.AlterCollectionRequest{
				CollectionName: "test", Properties: tc.props, DeleteKeys: tc.delete,
			})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, common.ExternalCollectionNoRawDataModeKey)
		})
	}
}

func TestNoRawDataRootCoordPropertyPublication(t *testing.T) {
	coll := &model.Collection{
		CollectionID: 1, Name: "test", DBName: "default", SchemaVersion: 7,
		VirtualChannelNames: []string{"p_1v0"}, ExternalSource: "s3://bucket/data/",
		ExternalSpec: `{"format":"parquet"}`,
		Properties:   []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields: []*model.Field{
			{FieldID: 100, Name: "ttl", DataType: schemapb.DataType_Timestamptz, ExternalField: "ttl", Nullable: true},
			{
				FieldID: 101, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8192"}},
			},
		},
	}
	api := &createAdmissionBroadcaster{}
	lock := mockey.Mock((*Core).startBroadcastWithAliasOrCollectionLock).Return(api, nil).Build()
	defer lock.UnPatch()
	collLock := mockey.Mock((*Core).startBroadcastWithCollectionLock).Return(api, nil).Build()
	defer collLock.UnPatch()
	closeAPI := mockey.Mock((*createAdmissionBroadcaster).Close).Return().Build()
	defer closeAPI.UnPatch()
	getColl := mockey.Mock((*noRawDataScanMeta).GetCollectionByName).Return(coll, nil).Build()
	defer getColl.UnPatch()
	expire := mockey.Mock((*Core).getCacheExpireForCollection).Return(nil, nil).Build()
	defer expire.UnPatch()

	var sent *schemapb.CollectionSchema
	mockBroadcast := mockey.Mock((*createAdmissionBroadcaster).Broadcast).To(func(_ *createAdmissionBroadcaster, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		alter := message.MustAsMutableAlterCollectionMessageV2(msg)
		updated := coll.Clone()
		updated.ApplyUpdates(alter.Header(), alter.MustBody())
		sent = updated.ToCollectionSchemaPB()
		return &types.BroadcastAppendResult{}, nil
	}).Build()
	defer mockBroadcast.UnPatch()

	core := &Core{meta: &noRawDataScanMeta{}}
	for _, tc := range []struct {
		name, key, value, wantErr string
	}{
		{"ttl field", common.CollectionTTLFieldKey, "ttl", ""},
		{"non parquet source", common.CollectionExternalSpec, `{"format":"lance-table"}`, "Parquet"},
		{"parquet source update", common.CollectionExternalSource, "s3://bucket/next/", ""},
		{"unrelated schema refresh", common.CollectionTTLConfigKey, "60", ""},
		{"enable dynamic field", common.EnableDynamicSchemaKey, "true", "dynamic fields"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sent = nil
			err := core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
				DbName: coll.DBName, CollectionName: coll.Name,
				Properties: []*commonpb.KeyValuePair{{Key: tc.key, Value: tc.value}},
			})
			if tc.wantErr != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, sent)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, sent)
			require.NoError(t, typeutil.ValidateNoRawDataCollectionSchema(sent))
			require.True(t, proto.Equal(model.MarshalFieldModel(coll.Fields[1]), sent.Fields[1]))
			if tc.key == common.CollectionExternalSource {
				require.Equal(t, tc.value, sent.GetExternalSource())
			} else {
				require.Equal(t, tc.value, common.CloneKeyValuePairs(sent.GetProperties()).ToMap()[tc.key])
			}
		})
	}

	// Frozen no-raw-data collections still allow DataCoord's internal external
	// source/spec publication for Parquet refreshes, while rejecting non-Parquet
	// specs, mixed property updates, and deletes.
	coll.Properties = append(coll.Properties, &commonpb.KeyValuePair{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"})
	t.Run("frozen parquet source sync allowed", func(t *testing.T) {
		sent = nil
		err := core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
			DbName: coll.DBName, CollectionName: coll.Name,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionExternalSource, Value: "s3://bucket/v2/"},
				{Key: common.CollectionExternalSpec, Value: `{"format":"parquet"}`},
			},
		})
		require.NoError(t, err)
		require.NotNil(t, sent)
		require.Equal(t, "s3://bucket/v2/", sent.GetExternalSource())
		require.Equal(t, `{"format":"parquet"}`, sent.GetExternalSpec())
	})
	t.Run("frozen non parquet source sync rejected", func(t *testing.T) {
		sent = nil
		err := core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
			DbName: coll.DBName, CollectionName: coll.Name,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionExternalSource, Value: "s3://bucket/v2/"},
				{Key: common.CollectionExternalSpec, Value: `{"format":"milvus-table"}`},
			},
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "Parquet")
		require.Nil(t, sent)
	})
	t.Run("frozen mixed source and property rejected", func(t *testing.T) {
		sent = nil
		err := core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
			DbName: coll.DBName, CollectionName: coll.Name,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionExternalSource, Value: "s3://bucket/v2/"},
				{Key: common.CollectionDescription, Value: "nope"},
			},
		})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "read-only")
		require.Nil(t, sent)
	})
}

type noRawDataFreezeValidatorMixCoord struct {
	*imocks.MixCoord
	err    error
	calls  int
	fenced bool
}

func (m *noRawDataFreezeValidatorMixCoord) AcquireNoRawDataFreezeFence(context.Context, int64) (func(), error) {
	m.calls++
	if m.err != nil {
		return nil, m.err
	}
	m.fenced = true
	return func() { m.fenced = false }, nil
}

func TestNoRawDataRootCoordFreezeTransition(t *testing.T) {
	coll := &model.Collection{
		CollectionID: 1, Name: "test", DBName: "default", SchemaVersion: 7,
		VirtualChannelNames: []string{"p_1v0"}, ExternalSource: "s3://bucket/data/",
		ExternalSpec: `{"format":"parquet"}`,
		Properties:   []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"}},
		Fields: []*model.Field{
			{FieldID: 100, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec", Nullable: true},
			{
				FieldID: 101, Name: common.SourceLocationFieldName, DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8192"}},
			},
		},
	}
	api := &createAdmissionBroadcaster{}
	lock := mockey.Mock((*Core).startBroadcastWithAliasOrCollectionLock).Return(api, nil).Build()
	defer lock.UnPatch()
	collLock := mockey.Mock((*Core).startBroadcastWithCollectionLock).Return(api, nil).Build()
	defer collLock.UnPatch()
	closeAPI := mockey.Mock((*createAdmissionBroadcaster).Close).Return().Build()
	defer closeAPI.UnPatch()
	getColl := mockey.Mock((*noRawDataScanMeta).GetCollectionByName).Return(coll, nil).Build()
	defer getColl.UnPatch()
	expire := mockey.Mock((*Core).getCacheExpireForCollection).Return(nil, nil).Build()
	defer expire.UnPatch()

	validator := &noRawDataFreezeValidatorMixCoord{}
	var broadcastErr error
	var cancelRequest context.CancelFunc
	var sent *schemapb.CollectionSchema
	mockBroadcast := mockey.Mock((*createAdmissionBroadcaster).Broadcast).To(func(_ *createAdmissionBroadcaster, ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		require.True(t, validator.fenced)
		if cancelRequest != nil {
			cancelRequest()
			require.NoError(t, ctx.Err())
		}
		if broadcastErr != nil {
			return nil, broadcastErr
		}
		alter := message.MustAsMutableAlterCollectionMessageV2(msg)
		updated := coll.Clone()
		updated.ApplyUpdates(alter.Header(), alter.MustBody())
		sent = updated.ToCollectionSchemaPB()
		return &types.BroadcastAppendResult{}, nil
	}).Build()
	defer mockBroadcast.UnPatch()

	core := &Core{meta: &noRawDataScanMeta{}, mixCoord: validator}

	// 1. Freeze blocked when validator reports index/data not ready.
	validator.err = merr.WrapErrServiceNotReadyMsg("index still building")
	err := core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name,
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"}},
	})
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Nil(t, sent)
	require.Equal(t, 1, validator.calls)

	// 2. Freeze succeeds and persists external.no_raw_data_frozen=true when ready.
	validator.err = nil
	reqCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cancelRequest = cancel
	err = core.broadcastAlterCollectionForAlterCollection(reqCtx, &milvuspb.AlterCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name,
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"}},
	})
	require.NoError(t, err)
	require.NotNil(t, sent)
	require.True(t, typeutil.IsExternalCollectionNoRawDataFrozen(sent))
	require.Equal(t, 2, validator.calls)

	require.False(t, validator.fenced)
	broadcastErr = merr.ErrServiceUnavailable
	err = core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name, Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"}},
	})
	require.ErrorIs(t, err, broadcastErr)
	require.False(t, validator.fenced)

	// 3. Once frozen, re-freezing alone is an idempotent no-op without calling validator again,
	// while any other property or dynamic-field alteration is rejected.
	coll.Properties = append(coll.Properties, &commonpb.KeyValuePair{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"})
	sent = nil
	err = core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name,
		Properties: []*commonpb.KeyValuePair{{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"}},
	})
	require.ErrorIs(t, err, errIgnoredAlterCollection)
	require.Nil(t, sent)
	require.Equal(t, 3, validator.calls)

	err = core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name,
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionDescription, Value: "nope"}},
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "read-only")

	err = core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name,
		Properties: []*commonpb.KeyValuePair{{Key: common.EnableDynamicSchemaKey, Value: "false"}},
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "read-only")

	// External refresh schema update with a stale CollectionID (drop + recreate race) must fail closed.
	sent = nil
	err = core.broadcastAlterCollectionForAlterCollection(t.Context(), &milvuspb.AlterCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name, CollectionID: coll.CollectionID + 999,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionExternalSource, Value: "s3://bucket/stale/"},
			{Key: common.CollectionExternalSpec, Value: `{"format":"parquet"}`},
		},
	})
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	require.Nil(t, sent)

	// 4. Truncate, CreatePartition, DropPartition, and RenameCollection are also rejected on frozen collections.
	err = core.broadcastTruncateCollection(t.Context(), &milvuspb.TruncateCollectionRequest{
		DbName: coll.DBName, CollectionName: coll.Name,
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "read-only")

	_, err = core.broadcastCreatePartition(t.Context(), &milvuspb.CreatePartitionRequest{
		DbName: coll.DBName, CollectionName: coll.Name, PartitionName: "p2",
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "read-only")

	err = core.broadcastDropPartition(t.Context(), &milvuspb.DropPartitionRequest{
		DbName: coll.DBName, CollectionName: coll.Name, PartitionName: "p2",
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "read-only")

	bcastRks := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(api, nil).Build()
	defer bcastRks.UnPatch()
	checkRenamable := mockey.Mock((*noRawDataScanMeta).CheckIfCollectionRenamable).Return(nil).Build()
	defer checkRenamable.UnPatch()
	getDB := mockey.Mock((*noRawDataScanMeta).GetDatabaseByName).Return(&model.Database{ID: 1, Name: coll.DBName}, nil).Build()
	defer getDB.UnPatch()

	err = core.broadcastAlterCollectionForRenameCollection(t.Context(), &milvuspb.RenameCollectionRequest{
		DbName: coll.DBName, OldName: coll.Name, NewDBName: coll.DBName, NewName: "renamed_coll",
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "read-only")
}
