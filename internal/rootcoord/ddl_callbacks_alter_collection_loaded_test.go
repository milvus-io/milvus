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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	imocks "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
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
}

func TestIsCollectionLoadedForAlterFallback(t *testing.T) {
	ctx := context.Background()
	patch := mockey.Mock(qvresource.Resource).Return(&qvresource.Resources{}).Build()
	t.Cleanup(func() { patch.UnPatch() })

	t.Run("nil mixCoord returns not loaded", func(t *testing.T) {
		core := &Core{}
		loaded, err := core.isCollectionLoadedForAlter(ctx, 100)
		require.NoError(t, err)
		require.False(t, loaded)
	})

	t.Run("ShowLoadCollections returns loaded collection", func(t *testing.T) {
		mixCoord := imocks.NewMixCoord(t)
		mixCoord.EXPECT().ShowLoadCollections(mock.Anything, &querypb.ShowCollectionsRequest{
			CollectionIDs: []int64{100},
		}).Return(&querypb.ShowCollectionsResponse{
			Status:        merr.Success(),
			CollectionIDs: []int64{100},
		}, nil).Once()

		core := &Core{mixCoord: mixCoord}
		loaded, err := core.isCollectionLoadedForAlter(ctx, 100)
		require.NoError(t, err)
		require.True(t, loaded)
	})

	t.Run("ShowLoadCollections returns ErrCollectionNotLoaded", func(t *testing.T) {
		mixCoord := imocks.NewMixCoord(t)
		mixCoord.EXPECT().ShowLoadCollections(mock.Anything, &querypb.ShowCollectionsRequest{
			CollectionIDs: []int64{100},
		}).Return(&querypb.ShowCollectionsResponse{
			Status: merr.Status(merr.WrapErrCollectionNotLoaded(100)),
		}, nil).Once()

		core := &Core{mixCoord: mixCoord}
		loaded, err := core.isCollectionLoadedForAlter(ctx, 100)
		require.NoError(t, err)
		require.False(t, loaded)
	})

	t.Run("ShowLoadCollections propagates error to validators", func(t *testing.T) {
		expectedErr := merr.WrapErrServiceUnavailableMsg("querycoord unavailable")
		mixCoord := imocks.NewMixCoord(t)
		mixCoord.EXPECT().ShowLoadCollections(mock.Anything, &querypb.ShowCollectionsRequest{
			CollectionIDs: []int64{100},
		}).Return(&querypb.ShowCollectionsResponse{
			Status: merr.Status(expectedErr),
		}, nil).Times(2)

		core := &Core{mixCoord: mixCoord}
		err := core.validateCollectionLoadedForAlterProperties(
			ctx,
			100,
			"test_coll",
			[]*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
			nil,
		)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)

		err = core.validateCollectionLoadedForAlterFieldProperties(
			ctx,
			100,
			"test_coll",
			[]*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
			nil,
		)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	})
}
