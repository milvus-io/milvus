package coordview

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type globalResourceRef struct {
	stubDataViewRef
	data *viewpb.DataViewOfCollection
}

func (r globalResourceRef) DataView() *viewpb.DataViewOfCollection { return r.data }

type globalResourceProvider struct {
	views map[qviews.DataVersion]*viewpb.DataViewOfCollection
}

func (p *globalResourceProvider) Get(_ context.Context, _ int64, version *viewpb.DataVersion) (qviews.DataViewRef, error) {
	key := qviews.FromProtoDataVersion(version)
	view := p.views[key]
	if view == nil {
		return nil, nil
	}
	return globalResourceRef{stubDataViewRef: stubDataViewRef{version: key}, data: view}, nil
}

func globalResourceData(version int64) *viewpb.DataViewOfCollection {
	field := &viewpb.FieldGlobalStatsRef{FieldId: 102, GlobalId: 1, Version: version}
	return &viewpb.DataViewOfCollection{
		CollectionId: testCollectionID, DataVersion: &viewpb.DataVersion{StreamingVersion: version},
		Shards:              []*viewpb.DataViewOfShard{{Vchannel: testVChannel, GlobalStats: []*viewpb.FieldGlobalStatsRef{field}}},
		GlobalStatsLoadInfo: []*viewpb.GlobalStatsInfo{{Ref: &viewpb.GlobalStatsRef{CollectionId: testCollectionID, Vchannel: testVChannel, Field: proto.CloneOf(field)}, Format: "map", Main: version * 10}},
	}
}

func TestGlobalStatsQueryViewBindsOnlyItsVChannel(t *testing.T) {
	data := globalResourceData(3)
	first := data.GlobalStatsLoadInfo[0]
	peer := proto.CloneOf(first)
	peer.Ref.Vchannel = "peer"
	peer.Main, peer.Ref.Field.Version = 91, 9
	data.Shards = append(data.Shards, &viewpb.DataViewOfShard{Vchannel: peer.Ref.Vchannel})
	// The two channels use the same field and Global ID, with independent versions and files.
	dataview.BindGlobalStats(data, []*viewpb.GlobalStatsInfo{first, peer})
	for _, want := range []*viewpb.GlobalStatsInfo{first, peer} {
		meta := qviews.NewQueryViewAtCoordBuilder(1, data, want.Ref.Vchannel).Build().GetMeta()
		require.Len(t, meta.GlobalStats, 1)
		require.True(t, proto.Equal(want.Ref.Field, meta.GlobalStats[0]))
	}
}

func TestRecoverPreGlobalViewAndPrepareEmptyBaseline(t *testing.T) {
	old, next := globalResourceData(3), globalResourceData(4)
	old.Shards[0].GlobalStats, old.GlobalStatsLoadInfo = nil, nil
	next.Shards[0].GlobalStats[0].Version = 0
	next.GlobalStatsLoadInfo[0].Ref.Field.Version = 0
	next.GlobalStatsLoadInfo[0].Main = 0
	provider := &globalResourceProvider{views: map[qviews.DataVersion]*viewpb.DataViewOfCollection{
		{StreamingVersion: 3}: old, {StreamingVersion: 4}: next,
	}}
	view := testBuilder(3, 0, 1).SetQueryVersion(1).Build()
	view.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	manager, err := RecoverShardViewManager(t.Context(), testShardID, &capturedDirtyViewEventSubmitter{}, provider, []*viewpb.QueryViewOfShard{view})
	require.NoError(t, err)
	defer manager.abortRecovery()

	fields := []*viewpb.LoadFieldConfig{{FieldId: 102}}
	missing := testBuilder(3, 0, 1)
	require.ErrorIs(t, missing.SelectGlobalStats(fields, []int64{102}), merr.ErrServiceNotReady)
	require.Nil(t, manager.Stats().PreparingVersion)
	require.Empty(t, manager.views[testVersion(3, 0, 1)].View().Meta.GlobalStats)
	builder := testBuilder(4, 0, 1).SetGlobalStats(next.Shards[0].GlobalStats)
	require.NoError(t, builder.SelectGlobalStats(fields, []int64{102}))
	require.NoError(t, manager.AddPreparing(t.Context(), builder))
	require.Equal(t, qviews.QueryViewStateUp, manager.views[testVersion(3, 0, 1)].State())
	refs := manager.views[testVersion(4, 0, 1)].View().Meta.GlobalStats
	require.Len(t, refs, 1)
	require.True(t, proto.Equal(next.Shards[0].GlobalStats[0], refs[0]))
}

func TestGlobalStatsRecoveryPreservesViewLifecycle(t *testing.T) {
	for _, state := range []qviews.QueryViewState{qviews.QueryViewStatePreparing, qviews.QueryViewStateUp, qviews.QueryViewStateDown, qviews.QueryViewStateUnrecoverable} {
		t.Run(state.String(), func(t *testing.T) {
			old, latest := globalResourceData(3), globalResourceData(4)
			// Only the durable View snapshot survives the coordinator process.
			blob, err := proto.Marshal(old)
			require.NoError(t, err)
			old = &viewpb.DataViewOfCollection{}
			require.NoError(t, proto.Unmarshal(blob, old))
			provider := &globalResourceProvider{views: map[qviews.DataVersion]*viewpb.DataViewOfCollection{
				{StreamingVersion: 3}: old, {StreamingVersion: 4}: latest,
			}}
			view := testBuilder(3, 0, 1).SetGlobalStats(old.Shards[0].GlobalStats).SetQueryVersion(1).Build()
			view.Meta.State = viewpb.QueryViewState(state)
			events := &capturedDirtyViewEventSubmitter{}
			manager, err := RecoverShardViewManager(t.Context(), testShardID, events, provider, []*viewpb.QueryViewOfShard{view})
			require.NoError(t, err)
			defer manager.abortRecovery()
			sm := manager.views[testVersion(3, 0, 1)]
			require.Equal(t, state, sm.State(), "Global must not force replan, Down or Dropping")
			require.EqualValues(t, 3, sm.View().Meta.GlobalStats[0].Version)
			for _, event := range events.snapshot() {
				for _, sync := range event.syncs {
					require.EqualValues(t, 3, sync.View.IntoProto().Meta.GlobalStats[0].Version)
				}
			}
			require.NoError(t, manager.AddPreparing(t.Context(), testBuilder(4, 0, 1).SetGlobalStats(latest.Shards[0].GlobalStats)))
			require.EqualValues(t, 4, manager.views[testVersion(4, 0, 1)].View().Meta.GlobalStats[0].Version)
		})
	}
}
