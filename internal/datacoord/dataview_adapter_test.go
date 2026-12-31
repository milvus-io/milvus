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

package datacoord

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDataViewAdapterRequiresInitializedManager(t *testing.T) {
	server := &Server{}
	_, err := server.CreateCollectionDataView(context.Background(), 1, []string{"ch-1"})
	require.Error(t, err)
	_, err = server.CreateCollectionDataViewWithTransformStarts(t.Context(), dataViewCreationResult(&schemapb.CollectionSchema{Version: 7}))
	require.Error(t, err)
	require.Error(t, server.DropCollectionDataView(context.Background(), 1))
}

func TestCreateCollectionDataViewPreservesSchemaVersion(t *testing.T) {
	for _, version := range []int32{0, 7} {
		t.Run(strconv.Itoa(int(version)), func(t *testing.T) {
			catalog := datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), "")
			manager := recoverCreationTestDataViews(t, catalog)
			server := &Server{dataViewManager: manager}
			result := dataViewCreationResult(&schemapb.CollectionSchema{Version: version})
			_, err := server.CreateCollectionDataViewWithTransformStarts(t.Context(), result)
			require.NoError(t, err)
			ref, err := manager.Latest(t.Context(), 1)
			require.NoError(t, err)
			defer ref.Deref()
			require.Equal(t, version, ref.DataView().GetSchemaVersion())
			require.Equal(t, uint64(100), ref.DataView().Shards[0].GrowingTransformStartAfterTimetick)
			require.Len(t, ref.DataView().Shards, 2, "control channel is excluded from the DataView")
			require.Equal(t, uint64(101), ref.DataView().Shards[1].GrowingTransformStartAfterTimetick)
			// A duplicate creation must preserve a later schema and its initial frontiers.
			_, err = manager.AdvanceSchema(t.Context(), 1, version+1, nil)
			require.NoError(t, err)
			result.Results["v1"].TimeTick = 200
			_, err = server.CreateCollectionDataViewWithTransformStarts(t.Context(), result)
			require.NoError(t, err)
			recovered := recoverCreationTestDataViews(t, catalog)
			after, err := recovered.Latest(t.Context(), 1)
			require.NoError(t, err)
			defer after.Deref()
			require.Equal(t, version+1, after.DataView().GetSchemaVersion())
			require.Equal(t, uint64(100), after.DataView().Shards[0].GrowingTransformStartAfterTimetick)
			require.Equal(t, version, ref.DataView().GetSchemaVersion(), "an old reference is immutable")
		})
	}
}

func TestCreateCollectionDataViewLegacyZeroVersion(t *testing.T) {
	manager := recoverCreationTestDataViews(t, datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), ""))
	server := &Server{dataViewManager: manager}
	_, err := server.CreateCollectionDataView(t.Context(), 1, []string{"v1"})
	require.NoError(t, err)
	ref, err := manager.Latest(t.Context(), 1)
	require.NoError(t, err)
	defer ref.Deref()
	require.Zero(t, ref.DataView().GetSchemaVersion())
}

func TestGlobalStatsActivationIsolatesWaitingCollection(t *testing.T) {
	limit := &Params.MetaStoreCfg.ReadConcurrency
	prev := limit.SwapTempValue("2")
	t.Cleanup(func() { limit.SwapTempValue(prev) })
	m := meta.NewEmptyTestMeta()
	s := &Server{meta: m, metaStore: m.MetaStore}
	for _, id := range []int64{1, 2} {
		m.MetaStore.PutCollection(&meta.CollectionInfo{ID: id, Schema: meta.GlobalStatsTestSchema(102)})
	}
	started := make(chan int64, 2)
	register := mockey.Mock((*Server).registerGlobalStats).To(func(_ *Server, ctx context.Context, coll *meta.CollectionInfo) error {
		started <- coll.ID
		<-ctx.Done()
		return nil
	}).Build()
	defer register.UnPatch()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.activateGlobalStats(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	var ids []int64
	for len(ids) < 2 {
		select {
		case id := <-started:
			ids = append(ids, id)
		case <-time.After(5 * time.Second):
			t.Fatal("one waiting collection blocked activation of another")
		}
	}
	require.ElementsMatch(t, []int64{1, 2}, ids)
}

func TestGlobalStatsGateReprojectsIdleCollection(t *testing.T) {
	ctx := t.Context()
	gate := &Params.DataCoordCfg.EnableGlobalStats
	prev := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(prev) })
	catalog := datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := meta.NewMetaStoreWithCollections(catalog)
	schema := meta.GlobalStatsTestSchema(102)
	store.PutCollection(&meta.CollectionInfo{ID: 1, Schema: schema, VChannelNames: []string{"v1", "v2"}})
	projections := 0
	sn := mock_metastore.NewMockStreamingNodeCataLog(t)
	recoverServer := func() *Server {
		mt, err := meta.NewMeta(ctx, catalog, nil, store, nil, meta.NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(mt.CloseManifestCommitExecutor)
		mt.StreamingNodeCatalog = sn
		manager, err := dataview.RecoverManager(ctx, catalog, func(context.Context, int64) (bool, error) {
			return true, nil
		}, mt.LoadableProjection, nil, nil, dataview.WithGlobalStatsProjector(func(ctx context.Context, id int64, prev *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, []*viewpb.GlobalStatsInfo, error) {
			projections++
			return mt.LoadableProjectionWithGlobalStats(ctx, id, prev)
		}))
		require.NoError(t, err)
		return &Server{meta: mt, dataViewManager: manager}
	}
	server := recoverServer()
	_, err := server.CreateCollectionDataViewWithTransformStarts(ctx, dataViewCreationResult(schema))
	require.NoError(t, err)
	old, err := server.dataViewManager.Latest(ctx, 1)
	require.NoError(t, err)
	defer old.Deref()
	require.Empty(t, old.DataView().GetGlobalStatsLoadInfo())

	coll := server.meta.GetCollection(1)
	require.NoError(t, server.registerGlobalStats(ctx, coll), "uninitialized fields need no WAL notification")
	base := &streamingpb.VChannelMeta{}
	for _, channel := range coll.VChannelNames {
		sn.EXPECT().GetVChannelBase(mock.Anything, funcutil.ToPhysicalChannel(channel), channel).Return(base, nil)
	}
	bc := meta.NewMockBroadcastAPIImpl()
	lock := mockey.Mock((*ddl.Callbacks).StartLocalFlushBroadcast).Return(bc, nil).Build()
	defer lock.UnPatch()
	gate.SwapTempValue("true")
	bc.BroadcastErr = merr.WrapErrServiceUnavailableMsg("flush unavailable")
	require.ErrorIs(t, server.registerGlobalStats(ctx, coll), merr.ErrServiceUnavailable)
	failedKey := message.IdempotencyKeyOf(bc.CapturedMsg)
	require.NotEmpty(t, failedKey)

	// Crash after registration but before the writer has persisted a start.
	// Recovery must still notify the writer when new registrations are disabled.
	gate.SwapTempValue("false")
	server = recoverServer()
	manager := server.dataViewManager
	bc.CapturedMsg = nil
	bc.BroadcastErr = nil
	require.NoError(t, server.registerGlobalStats(ctx, coll))
	msg := message.MustAsBroadcastManualFlushMessageV2(bc.CapturedMsg)
	require.True(t, msg.IsUnreplicable())
	require.Equal(t, failedKey, message.IdempotencyKeyOf(bc.CapturedMsg))
	require.Equal(t, message.BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode)
	require.ElementsMatch(t, coll.VChannelNames, msg.BroadcastHeader().VChannels)
	targets := msg.MustBody().GetGlobalStatsTargets()
	require.Len(t, targets, 1)
	require.EqualValues(t, 102, targets[0].FieldId)
	require.Equal(t, "map", targets[0].Format)
	require.Empty(t, targets[0].GlobalIds)
	current, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	defer current.Deref()
	require.NotEqual(t, old.DataView().GetDataVersion(), current.DataView().GetDataVersion())
	require.Empty(t, old.DataView().GetGlobalStatsLoadInfo())
	require.Len(t, current.DataView().GetGlobalStatsLoadInfo(), 2)
	for _, shard := range current.DataView().GetShards() {
		require.Len(t, shard.GetGlobalStats(), 1)
		require.Zero(t, shard.GetGlobalStats()[0].GetVersion())
	}
	base.GlobalStatsStarts = []*streamingpb.GlobalStatsStart{{FieldId: 102, Format: "map", StartTimeTick: 100}}
	bc.CapturedMsg = nil
	before := projections
	require.NoError(t, server.registerGlobalStats(ctx, coll))
	require.Nil(t, bc.CapturedMsg, "restart must not flush an already active collection")
	require.Equal(t, before, projections, "an already registered View must skip segment projection")
	same, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	defer same.Deref()
	require.Equal(t, current.DataView().GetDataVersion(), same.DataView().GetDataVersion())

	// A new output on the same collection needs a different broadcast.
	next := append(targets, &datapb.GlobalStatsDiffTarget{FieldId: 103, Format: "map"})
	require.NoError(t, server.broadcastManualFlush(ctx, bc, coll, 0, next...))
	require.NotEqual(t, failedKey, message.IdempotencyKeyOf(bc.CapturedMsg))
}

func TestGlobalStatsRegistrationOnCreateAlterAndRecovery(t *testing.T) {
	previousGate := Params.DataCoordCfg.EnableGlobalStats.SwapTempValue("true")
	t.Cleanup(func() { Params.DataCoordCfg.EnableGlobalStats.SwapTempValue(previousGate) })
	ctx := t.Context()
	catalog := datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), "")
	store := meta.NewMetaStoreWithCollections(catalog)
	recoverMeta := func() *meta.Meta {
		m, err := meta.NewMeta(ctx, catalog, nil, store, nil, meta.NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(m.CloseManifestCommitExecutor)
		return m
	}
	m := recoverMeta()
	manager := recoverCreationTestDataViews(t, catalog)
	server := &Server{meta: m, dataViewManager: manager}
	server.UpdateStateCode(commonpb.StateCode_Healthy)
	schema := meta.GlobalStatsTestSchema(102)
	result := dataViewCreationResult(schema)
	_, err := server.CreateCollectionDataViewWithTransformStarts(ctx, result)
	require.NoError(t, err)
	_, descriptors, err := m.LoadableProjectionWithGlobalStats(ctx, 1, nil)
	require.NoError(t, err)
	require.Len(t, descriptors, 2)
	first, err := manager.Latest(ctx, 1)
	require.NoError(t, err)
	defer first.Deref()
	require.Len(t, first.DataView().GetGlobalStatsLoadInfo(), 2)
	for _, shard := range first.DataView().GetShards() {
		require.Len(t, shard.GetGlobalStats(), 1)
		ref := shard.GetGlobalStats()[0]
		require.EqualValues(t, 102, ref.GetFieldId())
		require.EqualValues(t, 1, ref.GetGlobalId())
		require.Zero(t, ref.GetVersion())
	}
	infos, err := metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Len(t, infos, 2)
	for _, info := range infos {
		require.Zero(t, info.Version)
	}

	require.NoError(t, m.TruncateChannelByTime(ctx, 1, "v1", 10))
	_, err = server.CreateCollectionDataViewWithTransformStarts(ctx, result)
	require.NoError(t, err)
	coll := &meta.CollectionInfo{ID: 1, Schema: schema, VChannelNames: []string{"v1", "v2"}}
	store.PutCollection(coll)
	target := meta.GlobalStatsTestSchema(102, 103)
	target.Version = 1
	require.NoError(t, server.PrepareDataViewSchema(ctx, 1, schema, target))
	require.NoError(t, m.TruncateChannelByTime(ctx, 1, "v2", 20))
	infos, err = metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Len(t, infos, 4)
	for _, info := range infos {
		if info.Key.VChannel == "v1" && info.Key.FieldID == 103 {
			require.Zero(t, info.Version)
		} else {
			require.EqualValues(t, 1, info.Version)
		}
		require.EqualValues(t, 1, info.Key.GlobalID)
	}

	// A closed upgrade gate must recover idle fields from the catalog too.
	Params.DataCoordCfg.EnableGlobalStats.SwapTempValue("false")
	store.PutCollection(&meta.CollectionInfo{ID: 1, Schema: target, VChannelNames: coll.VChannelNames})
	m = recoverMeta()
	_, descriptors, err = m.LoadableProjectionWithGlobalStats(ctx, 1, nil)
	require.NoError(t, err)
	require.Len(t, descriptors, 4)
	for _, descriptor := range descriptors {
		ref := descriptor.GetRef()
		if ref.GetVchannel() == "v1" && ref.GetField().GetFieldId() == 103 {
			require.Zero(t, ref.GetField().GetVersion(), "v1 field 103 is still empty")
		} else {
			require.EqualValues(t, 1, ref.GetField().GetVersion())
		}
	}
	require.NoError(t, m.TruncateChannelByTime(ctx, 1, "v1", 30))
	infos, err = metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Len(t, infos, 4)
	for _, info := range infos {
		if info.Key.VChannel == "v1" && info.Key.FieldID == 102 {
			require.EqualValues(t, 2, info.Version)
		} else {
			require.EqualValues(t, 1, info.Version)
		}
	}
}

func dataViewCreationResult(schema *schemapb.CollectionSchema) message.BroadcastResultCreateCollectionMessageV1 {
	msg := message.NewCreateCollectionMessageBuilderV1().
		WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1}).
		WithBody(&message.CreateCollectionRequest{
			CollectionSchema: schema, VirtualChannelNames: []string{"v1", "v2"},
		}).WithBroadcast([]string{"v1", "v2"}).MustBuildBroadcast()
	msg = message.WithBroadcastControlChannel(msg, funcutil.GetControlChannel("p0"))
	return message.BroadcastResultCreateCollectionMessageV1{
		Message: message.MustAsBroadcastCreateCollectionMessageV1(msg),
		Results: map[string]*message.AppendResult{
			"v1": {TimeTick: 100}, "v2": {TimeTick: 101}, funcutil.GetControlChannel("p0"): {TimeTick: 1000},
		},
	}
}

func recoverCreationTestDataViews(t *testing.T, catalog metastore.GenericCatalog) dataview.Manager {
	t.Helper()
	manager, err := dataview.RecoverManager(t.Context(), catalog, func(context.Context, int64) (bool, error) {
		return true, nil
	}, nil, nil, nil)
	require.NoError(t, err)
	return manager
}
