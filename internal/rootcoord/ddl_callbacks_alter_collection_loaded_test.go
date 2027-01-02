// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestAlterCollectionRejectsMmapAndWarmupWhenLoaded(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)

	createCollectionForTest(t, ctx, core, dbName, collectionName)

	// Unloaded collection allows altering mmap and warmup properties.
	resp, err := core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.MmapEnabledKey, Value: "false"},
			{Key: common.WarmupScalarFieldKey, Value: common.WarmupDisable},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))

	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)

	// Simulate a concurrent LoadCollection committing its LoadConfig before
	// AlterCollection acquires the collection broadcast lock.
	require.NoError(t, qvresource.Resource().LoadConfigs.Put(ctx, &loadmgr.LoadConfig{
		CollectionID: coll.CollectionID,
		PartitionIDs: []int64{coll.Partitions[0].PartitionID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "rg"}},
	}))

	// Altering mmap.enabled on a loaded collection must be rejected.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
	})
	rpcErr := merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not alter mmap properties if collection loaded")

	// Altering warmup properties on a loaded collection must be rejected.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.WarmupVectorFieldKey, Value: common.WarmupSync}},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not alter warmup properties if collection loaded")

	// Deleting mmap.enabled on a loaded collection must be rejected.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		DeleteKeys:     []string{common.MmapEnabledKey},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not delete mmap properties if collection loaded")

	// Deleting warmup properties on a loaded collection must be rejected.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		DeleteKeys:     []string{common.WarmupScalarFieldKey},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not delete warmup.scalarField properties if collection loaded")

	// No-op mmap alter (same value) on a loaded collection must still be rejected, matching Proxy.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "false"}},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not alter mmap properties if collection loaded")

	// Verify metadata was not modified by any rejected alter.
	collAfter, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	mmapVal, ok := common.GetStringValue(collAfter.Properties, common.MmapEnabledKey)
	require.True(t, ok)
	require.Equal(t, "false", mmapVal)

	// Altering non-mmap/non-warmup properties on a loaded collection remains allowed.
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionDescription, Value: "updated-desc"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertDescription(t, ctx, core, dbName, collectionName, "updated-desc")

	// Simulate a concurrent ReleaseCollection withdrawing desired state via StopPlanning
	// before AlterCollection acquires the lock: Contains flips false, so alter succeeds.
	qvresource.Resource().LoadConfigs.StopPlanning(coll.CollectionID)
	resp, err = core.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	collAfterRelease, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	mmapVal, ok = common.GetStringValue(collAfterRelease.Properties, common.MmapEnabledKey)
	require.True(t, ok)
	require.Equal(t, "true", mmapVal)
}

func TestAlterCollectionFieldRejectsMmapAndWarmupWhenLoaded(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collectionName := "testCollection" + funcutil.RandomString(10)
	fieldName := "field1"

	createCollectionForTest(t, ctx, core, dbName, collectionName)

	// Unloaded collection allows altering field mmap and warmup properties.
	resp, err := core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.MmapEnabledKey, Value: "false"},
			{Key: common.WarmupKey, Value: common.WarmupDisable},
		},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertFieldProperties(t, ctx, core, dbName, collectionName, fieldName, common.MmapEnabledKey, "false")
	assertFieldProperties(t, ctx, core, dbName, collectionName, fieldName, common.WarmupKey, common.WarmupDisable)

	coll, err := core.meta.GetCollectionByName(ctx, dbName, collectionName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)

	// Mark the collection as loaded in LoadConfigs.
	require.NoError(t, qvresource.Resource().LoadConfigs.Put(ctx, &loadmgr.LoadConfig{
		CollectionID: coll.CollectionID,
		PartitionIDs: []int64{coll.Partitions[0].PartitionID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "rg"}},
	}))

	// Altering field mmap.enabled on a loaded collection must be rejected.
	resp, err = core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
	})
	rpcErr := merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not alter collection field properties if collection loaded")

	// Altering field warmup on a loaded collection must be rejected.
	resp, err = core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupSync}},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not alter warmup if collection loaded")

	// Deleting field mmap.enabled on a loaded collection must be rejected.
	resp, err = core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		DeleteKeys:     []string{common.MmapEnabledKey},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not drop collection field properties if collection loaded")

	// Deleting field warmup on a loaded collection must be rejected.
	resp, err = core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		DeleteKeys:     []string{common.WarmupKey},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not drop collection field properties if collection loaded")

	// No-op field mmap alter (same value) on a loaded collection must still be rejected.
	resp, err = core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "false"}},
	})
	rpcErr = merr.CheckRPCCall(resp, err)
	require.ErrorIs(t, rpcErr, merr.ErrCollectionLoaded)
	require.ErrorContains(t, rpcErr, "can not alter collection field properties if collection loaded")

	// Field properties remain unchanged.
	assertFieldProperties(t, ctx, core, dbName, collectionName, fieldName, common.MmapEnabledKey, "false")
	assertFieldProperties(t, ctx, core, dbName, collectionName, fieldName, common.WarmupKey, common.WarmupDisable)

	// Non-mmap/non-warmup field alters remain allowed on a loaded collection.
	prepareSchemaPatch := mockey.Mock((*qvresource.Resources).PrepareSchema).Return(nil).Build()
	t.Cleanup(func() { prepareSchemaPatch.UnPatch() })
	resp, err = core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		Properties:     []*commonpb.KeyValuePair{{Key: "custom_key", Value: "custom_val"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertFieldProperties(t, ctx, core, dbName, collectionName, fieldName, "custom_key", "custom_val")

	// Collection-level warmup keys are outside field warmup scope (common.IsFieldWarmupKey).
	require.NoError(t, validateCollectionLoadedForAlterFieldProperties(
		ctx,
		coll.CollectionID,
		collectionName,
		[]*commonpb.KeyValuePair{{Key: common.WarmupScalarFieldKey, Value: common.WarmupSync}},
		nil,
	))
	require.NoError(t, validateCollectionLoadedForAlterFieldProperties(
		ctx,
		coll.CollectionID,
		collectionName,
		nil,
		[]string{common.WarmupVectorFieldKey},
	))

	// After StopPlanning withdraws desired load state, field mmap alters succeed.
	qvresource.Resource().LoadConfigs.StopPlanning(coll.CollectionID)
	resp, err = core.AlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
		DbName:         dbName,
		CollectionName: collectionName,
		FieldName:      fieldName,
		Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	assertFieldProperties(t, ctx, core, dbName, collectionName, fieldName, common.MmapEnabledKey, "true")
}

func TestValidateCollectionLoadedFailsClosedWhenLoadConfigsUninitialized(t *testing.T) {
	ctx := context.Background()
	orig := qvresource.Resource()
	t.Cleanup(func() { qvresource.Init(orig) })

	for _, tc := range []struct {
		name string
		res  *qvresource.Resources
	}{
		{name: "nil_resources", res: nil},
		{name: "nil_load_configs", res: &qvresource.Resources{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qvresource.Init(tc.res)

			err := validateCollectionLoadedForAlterProperties(
				ctx, 100, "coll",
				[]*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}, nil,
			)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.ErrorContains(t, err, "load config store not initialized")

			err = validateCollectionLoadedForAlterFieldProperties(
				ctx, 100, "coll",
				[]*commonpb.KeyValuePair{{Key: common.WarmupKey, Value: common.WarmupSync}}, nil,
			)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.ErrorContains(t, err, "load config store not initialized")

			// Non-restricted alters bypass LoadConfigs and remain unaffected.
			require.NoError(t, validateCollectionLoadedForAlterProperties(
				ctx, 100, "coll",
				[]*commonpb.KeyValuePair{{Key: common.CollectionDescription, Value: "desc"}}, nil,
			))
			require.NoError(t, validateCollectionLoadedForAlterFieldProperties(
				ctx, 100, "coll",
				[]*commonpb.KeyValuePair{{Key: "custom_key", Value: "custom_val"}}, nil,
			))
		})
	}
}

type aliasLockTestMeta struct {
	IMetaTable
	getByName func(ctx context.Context, dbName, name string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error)
}

func (m *aliasLockTestMeta) GetCollectionByName(ctx context.Context, dbName string, collectionName string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error) {
	return m.getByName(ctx, dbName, collectionName, ts, allowUnavailable)
}

type aliasLockTestBroadcast struct {
	broadcaster.BroadcastAPI
	name   string
	closed int
}

func (b *aliasLockTestBroadcast) Close() {
	b.closed++
}

func TestStartBroadcastWithAliasOrCollectionLockAndGetCollection(t *testing.T) {
	t.Run("retries when alias redirects to another collection", func(t *testing.T) {
		collA := &model.Collection{CollectionID: 101, Name: "coll_a", DBName: "default"}
		collB := &model.Collection{CollectionID: 102, Name: "coll_b", DBName: "default"}
		seq := []*model.Collection{collA, collB, collB, collB}
		calls := 0
		meta := &aliasLockTestMeta{
			getByName: func(ctx context.Context, dbName, name string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error) {
				require.Equal(t, "default", dbName)
				require.Equal(t, "alias_x", name)
				idx := calls
				calls++
				return seq[idx], nil
			},
		}

		var lockedNames []string
		var apis []*aliasLockTestBroadcast
		lockPatch := mockey.Mock((*Core).startBroadcastWithCollectionLock).To(func(_ *Core, _ context.Context, dbName, collName string) (broadcaster.BroadcastAPI, error) {
			require.Equal(t, "default", dbName)
			lockedNames = append(lockedNames, collName)
			api := &aliasLockTestBroadcast{name: collName}
			apis = append(apis, api)
			return api, nil
		}).Build()
		defer lockPatch.UnPatch()

		core := &Core{meta: meta}
		bc, coll, err := core.startBroadcastWithAliasOrCollectionLockAndGetCollection(context.Background(), "default", "alias_x")
		require.NoError(t, err)
		require.Equal(t, []string{"coll_a", "coll_b"}, lockedNames)
		require.Len(t, apis, 2)
		require.Equal(t, 1, apis[0].closed, "stale lock on coll_a must be released before retry")
		require.Equal(t, 0, apis[1].closed, "matched lock on coll_b must stay open for caller")
		require.Same(t, apis[1], bc)
		require.Equal(t, collB.CollectionID, coll.CollectionID)
		require.Equal(t, collB.Name, coll.Name)
	})

	t.Run("retries when collection ID changes under same name", func(t *testing.T) {
		collOld := &model.Collection{CollectionID: 101, Name: "coll_a", DBName: "default"}
		collNew := &model.Collection{CollectionID: 202, Name: "coll_a", DBName: "default"}
		seq := []*model.Collection{collOld, collNew, collNew, collNew}
		calls := 0
		meta := &aliasLockTestMeta{
			getByName: func(ctx context.Context, dbName, name string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error) {
				idx := calls
				calls++
				return seq[idx], nil
			},
		}

		var apis []*aliasLockTestBroadcast
		lockPatch := mockey.Mock((*Core).startBroadcastWithCollectionLock).To(func(_ *Core, _ context.Context, _, collName string) (broadcaster.BroadcastAPI, error) {
			api := &aliasLockTestBroadcast{name: collName}
			apis = append(apis, api)
			return api, nil
		}).Build()
		defer lockPatch.UnPatch()

		core := &Core{meta: meta}
		bc, coll, err := core.startBroadcastWithAliasOrCollectionLockAndGetCollection(context.Background(), "default", "coll_a")
		require.NoError(t, err)
		require.Len(t, apis, 2)
		require.Equal(t, 1, apis[0].closed)
		require.Equal(t, 0, apis[1].closed)
		require.Same(t, apis[1], bc)
		require.Equal(t, collNew.CollectionID, coll.CollectionID)
	})

	t.Run("closes lock on post-lock lookup error", func(t *testing.T) {
		collA := &model.Collection{CollectionID: 101, Name: "coll_a", DBName: "default"}
		calls := 0
		meta := &aliasLockTestMeta{
			getByName: func(ctx context.Context, dbName, name string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error) {
				calls++
				if calls == 1 {
					return collA, nil
				}
				return nil, merr.WrapErrCollectionNotFound(name)
			},
		}

		api := &aliasLockTestBroadcast{name: "coll_a"}
		lockPatch := mockey.Mock((*Core).startBroadcastWithCollectionLock).Return(api, nil).Build()
		defer lockPatch.UnPatch()

		core := &Core{meta: meta}
		bc, coll, err := core.startBroadcastWithAliasOrCollectionLockAndGetCollection(context.Background(), "default", "alias_x")
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		require.Nil(t, bc)
		require.Nil(t, coll)
		require.Equal(t, 1, api.closed)
	})

	t.Run("returns error on pre-lock lookup failure", func(t *testing.T) {
		meta := &aliasLockTestMeta{
			getByName: func(ctx context.Context, dbName, name string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error) {
				return nil, merr.WrapErrCollectionNotFound(name)
			},
		}
		core := &Core{meta: meta}
		bc, coll, err := core.startBroadcastWithAliasOrCollectionLockAndGetCollection(context.Background(), "default", "missing")
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		require.Nil(t, bc)
		require.Nil(t, coll)
	})

	t.Run("returns error on lock acquisition failure", func(t *testing.T) {
		collA := &model.Collection{CollectionID: 101, Name: "coll_a", DBName: "default"}
		meta := &aliasLockTestMeta{
			getByName: func(ctx context.Context, dbName, name string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error) {
				return collA, nil
			},
		}
		lockErr := merr.WrapErrServiceUnavailableMsg("lock unavailable")
		lockPatch := mockey.Mock((*Core).startBroadcastWithCollectionLock).Return(nil, lockErr).Build()
		defer lockPatch.UnPatch()

		core := &Core{meta: meta}
		bc, coll, err := core.startBroadcastWithAliasOrCollectionLockAndGetCollection(context.Background(), "default", "alias_x")
		require.ErrorIs(t, err, lockErr)
		require.Nil(t, bc)
		require.Nil(t, coll)
	})

	t.Run("stops retrying when context is canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		core := &Core{meta: &aliasLockTestMeta{}}
		bc, coll, err := core.startBroadcastWithAliasOrCollectionLockAndGetCollection(ctx, "default", "alias_x")
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, bc)
		require.Nil(t, coll)
	})
}

func TestAlterCollectionAndFieldRejectLoadedTargetAfterAliasRedirect(t *testing.T) {
	core := initStreamingSystemAndCore(t)
	ctx := context.Background()
	dbName := "testDB" + funcutil.RandomString(10)
	collAName := "testCollA" + funcutil.RandomString(10)
	collBName := "testCollB" + funcutil.RandomString(10)
	aliasName := "testAlias" + funcutil.RandomString(10)

	createCollectionForTest(t, ctx, core, dbName, collAName)
	schemaBytes, err := proto.Marshal(&schemapb.CollectionSchema{
		Name:        collBName,
		Description: "description",
		Fields: []*schemapb.FieldSchema{
			{Name: "field1", DataType: schemapb.DataType_Int64},
		},
	})
	require.NoError(t, err)
	resp, err := core.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName:           dbName,
		CollectionName:   collBName,
		Properties:       []*commonpb.KeyValuePair{{Key: common.CollectionReplicaNumber, Value: "1"}},
		Schema:           schemaBytes,
		ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))

	collA, err := core.meta.GetCollectionByName(ctx, dbName, collAName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)
	collB, err := core.meta.GetCollectionByName(ctx, dbName, collBName, typeutil.MaxTimestamp, false)
	require.NoError(t, err)

	// Mark only collB as loaded; collA stays unloaded.
	require.NoError(t, qvresource.Resource().LoadConfigs.Put(ctx, &loadmgr.LoadConfig{
		CollectionID: collB.CollectionID,
		PartitionIDs: []int64{collB.Partitions[0].PartitionID},
		Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "rg"}},
	}))

	// Point alias to collB, then simulate a concurrent AlterAlias race where the
	// first pre-lock resolution returns collA while subsequent lookups see collB.
	resp, err = core.CreateAlias(ctx, &milvuspb.CreateAliasRequest{
		DbName:         dbName,
		CollectionName: collBName,
		Alias:          aliasName,
	})
	require.NoError(t, merr.CheckRPCCall(resp, err))

	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{
			name: "alter_collection",
			run: func() error {
				return core.broadcastAlterCollectionForAlterCollection(ctx, &milvuspb.AlterCollectionRequest{
					DbName:         dbName,
					CollectionName: aliasName,
					Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
				})
			},
		},
		{
			name: "alter_collection_field",
			run: func() error {
				return core.broadcastAlterCollectionV2ForAlterCollectionField(ctx, &milvuspb.AlterCollectionFieldRequest{
					DbName:         dbName,
					CollectionName: aliasName,
					FieldName:      "field1",
					Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origMeta := core.meta
			t.Cleanup(func() { core.meta = origMeta })

			aliasLookups := 0
			core.meta = &aliasLockTestMeta{
				IMetaTable: origMeta,
				getByName: func(ctx context.Context, db, name string, ts typeutil.Timestamp, allowUnavailable bool) (*model.Collection, error) {
					if name == aliasName {
						aliasLookups++
						if aliasLookups == 1 {
							return collA, nil
						}
					}
					return origMeta.GetCollectionByName(ctx, db, name, ts, allowUnavailable)
				},
			}

			var locked []string
			lockPatch := mockey.Mock((*Core).startBroadcastWithCollectionLock).To(func(_ *Core, ctx context.Context, db, collName string) (broadcaster.BroadcastAPI, error) {
				locked = append(locked, collName)
				return broadcast.StartBroadcastWithResourceKeys(ctx,
					message.NewSharedDBNameResourceKey(db),
					message.NewExclusiveCollectionNameResourceKey(db, collName),
				)
			}).Build()
			t.Cleanup(func() { lockPatch.UnPatch() })

			err := tc.run()
			require.ErrorIs(t, err, merr.ErrCollectionLoaded)
			require.Equal(t, []string{collAName, collBName}, locked)
		})
	}
}
