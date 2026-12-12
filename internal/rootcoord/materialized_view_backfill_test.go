package rootcoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type materializedViewTestCoord struct {
	types.MixCoord
	materializedViewBackfill
}

func TestMaterializedViewDuplicateWaitsOutsideLock(t *testing.T) {
	ctx := t.Context()
	meta := newMockMetaTable()
	c := newTestCore(withHealthyCode(), withMeta(meta))
	source := newViewTestCollection()
	req := &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: "target", Query: &milvuspb.MaterializedViewQuery{
		CollectionName: source.Name, OutputFields: []string{"pk"},
	}}
	info, _, err := bindMaterializedView(source, req)
	require.NoError(t, err)
	info.Meta.MaterializedViewId = 200
	target := &model.Collection{Name: "target", CollectionID: 200, State: etcdpb.CollectionState_CollectionCreated, MaterializedView: info}
	meta.GetCollectionByNameFunc = func(_ context.Context, name string, _ Timestamp, _ bool) (*model.Collection, error) {
		if name == source.Name {
			return source, nil
		}
		return target, nil
	}
	sender := &materializedViewTestBroadcast{}
	lock := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(sender, nil).Build()
	defer lock.UnPatch()
	resp, err := c.CreateMaterializedView(ctx, req)
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(resp.Status), merr.ErrServiceNotReady)
	c.mixCoord = materializedViewTestCoord{materializedViewBackfill: &datacoord.Server{}}
	var waitErr error
	wait := mockey.Mock((*datacoord.Server).WaitMaterializedViewBackfill).To(func(_ *datacoord.Server, actual context.Context, id int64) error {
		require.True(t, sender.closed)
		require.Equal(t, ctx, actual)
		require.EqualValues(t, 200, id)
		return waitErr
	}).Build()
	defer wait.UnPatch()
	for _, waitErr = range []error{merr.ErrServiceUnavailable, nil} {
		sender.closed = false
		resp, err := c.CreateMaterializedView(ctx, req)
		require.NoError(t, err)
		require.Nil(t, sender.sent)
		require.ErrorIs(t, merr.Error(resp.Status), waitErr)
		if waitErr == nil {
			require.EqualValues(t, 200, resp.MaterializedViewId)
		} else {
			require.Zero(t, resp.MaterializedViewId)
		}
	}
}

func TestMaterializedViewAckOrdering(t *testing.T) {
	ctx := t.Context()
	c := &DDLCallback{Core: newTestCore(withMeta(newMockMetaTable()))}
	c.mixCoord = materializedViewTestCoord{materializedViewBackfill: &datacoord.Server{}}
	source := newViewTestCollection()
	info, _, err := bindMaterializedView(source, &milvuspb.CreateMaterializedViewRequest{
		MaterializedViewName: "target", Query: &milvuspb.MaterializedViewQuery{OutputFields: []string{"pk"}},
	})
	require.NoError(t, err)
	info.Meta.MaterializedViewId = 200
	info.Meta.Shards = []*etcdpb.MaterializedViewShard{{PhysicalChannel: "p"}}
	results := map[string]*message.AppendResult{"p_vcchan": {TimeTick: 99}, "p_100v0": {TimeTick: 70}}
	create := func(anchored bool) error {
		builder := message.NewCreateMaterializedViewMessageBuilderV1().
			WithHeader(&message.CreateMaterializedViewMessageHeader{MaterializedViewId: 200}).
			WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: info})
		if anchored {
			builder.WithBroadcast([]string{"p_100v0"}, message.OptBuildBroadcastAckBarrier(), message.OptBuildBroadcastDataViewAnchor(100))
		} else {
			builder.WithBroadcast([]string{"p_100v0"}, message.OptBuildBroadcastAckSyncUp())
		}
		msg := builder.MustBuildBroadcast().WithBroadcastID(3)
		return c.createMaterializedViewAck(ctx, message.BroadcastResultCreateMaterializedViewMessageV1{
			Message: message.MustAsBroadcastCreateMaterializedViewMessageV1(msg), Results: results,
		})
	}
	var calls []string
	var prepareErr, createErr error
	prepare := mockey.Mock((*datacoord.Server).PrepareMaterializedViewBackfill).To(func(_ *datacoord.Server, _ context.Context, frozen *etcdpb.MaterializedViewInfo, acks map[string]*message.AppendResult) error {
		require.EqualValues(t, 70, frozen.Meta.Shards[0].CreateTimetick)
		require.EqualValues(t, 99, frozen.Meta.CreateTimetick)
		require.Equal(t, results, acks)
		calls = append(calls, "prepare")
		return prepareErr
	}).Build()
	defer prepare.UnPatch()
	apply := mockey.Mock((*DDLCallback).applyCollectionCreationWithDefinition).To(func(_ *DDLCallback, _ context.Context, r message.BroadcastResultCreateCollectionMessageV1, _ etcdpb.CollectionState, _ *etcdpb.MaterializedViewInfo) error {
		require.EqualValues(t, 70, r.Results["p_200v0"].TimeTick)
		calls = append(calls, "catalog")
		return createErr
	}).Build()
	defer apply.UnPatch()
	start := mockey.Mock((*datacoord.Server).StartMaterializedViewBackfill).To(func(_ *datacoord.Server, _ context.Context, id int64) error {
		require.EqualValues(t, 200, id)
		calls = append(calls, "start")
		return nil
	}).Build()
	defer start.UnPatch()
	require.NoError(t, create(false))
	require.Equal(t, []string{"catalog"}, calls)
	calls = nil
	jobs := c.mixCoord
	c.mixCoord = nil
	require.ErrorIs(t, create(true), merr.ErrServiceNotReady)
	c.mixCoord = jobs
	prepareErr = merr.ErrServiceUnavailable
	require.ErrorIs(t, create(true), prepareErr)
	require.Equal(t, []string{"prepare"}, calls)
	calls = nil
	prepareErr, createErr = nil, merr.ErrServiceUnavailable
	require.ErrorIs(t, create(true), createErr)
	require.Equal(t, []string{"prepare", "catalog"}, calls)
	calls = nil
	createErr = nil
	require.NoError(t, create(true))
	require.Equal(t, []string{"prepare", "catalog", "start"}, calls)
	cancel := mockey.Mock((*datacoord.Server).CancelMaterializedViewBackfill).Return(merr.ErrServiceUnavailable).Build()
	defer cancel.UnPatch()
	require.ErrorIs(t, c.releaseMaterializedCollection(ctx, &model.Collection{CollectionID: 200}, results, 4), merr.ErrServiceUnavailable)
}

func TestMaterializedViewDropDrainsBeforeTeardown(t *testing.T) {
	ctx := t.Context()
	meta := newMockMetaTable()
	meta.ListAliasesByIDFunc = func(_ context.Context, id int64) []string {
		require.EqualValues(t, 200, id)
		return []string{"alias"}
	}
	c := &DDLCallback{Core: newTestCore(withMeta(meta))}
	c.mixCoord = materializedViewTestCoord{materializedViewBackfill: &datacoord.Server{}}
	results := map[string]*message.AppendResult{"p_vcchan": {TimeTick: 99}, "p_100v0": {TimeTick: 70}}
	target := &model.Collection{CollectionID: 200, Name: "target", VirtualChannelNames: []string{"p_200v0"}}
	var calls []string
	cancel := mockey.Mock((*datacoord.Server).CancelMaterializedViewBackfill).To(func(_ *datacoord.Server, _ context.Context, id int64) error {
		require.EqualValues(t, 200, id)
		calls = append(calls, "drain")
		return nil
	}).Build()
	defer cancel.UnPatch()
	dropAlias := mockey.Mock((*DDLCallback).dropAliasV2AckCallback).To(func(_ *DDLCallback, _ context.Context, r message.BroadcastResultDropAliasMessageV2) error {
		require.Equal(t, "alias", r.Message.Header().Alias)
		calls = append(calls, "alias")
		return nil
	}).Build()
	defer dropAlias.UnPatch()
	dropCollection := mockey.Mock((*DDLCallback).dropCollectionV1AckCallback).To(func(_ *DDLCallback, _ context.Context, r message.BroadcastResultDropCollectionMessageV1) error {
		require.EqualValues(t, 200, r.Message.Header().CollectionId)
		require.Same(t, results["p_vcchan"], r.Results["p_vcchan"])
		require.Same(t, results["p_100v0"], r.Results["p_200v0"])
		require.NotContains(t, r.Results, "p_100v0")
		calls = append(calls, "collection")
		return nil
	}).Build()
	defer dropCollection.UnPatch()
	require.NoError(t, c.releaseMaterializedCollection(ctx, target, results, 4))
	require.Equal(t, []string{"drain", "alias", "collection"}, calls)
	dropAlias.Return(merr.ErrServiceUnavailable)
	require.ErrorIs(t, c.releaseMaterializedCollection(ctx, target, results, 4), merr.ErrServiceUnavailable)
}
