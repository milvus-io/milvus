package idf

import (
	"context"
	"os"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestRuntimeInitializationFailures(t *testing.T) {
	schema := fieldTestSchema(1, 102)
	view := walview.VChannelWALView{Schema: schema}
	for _, tc := range []struct {
		name    string
		runtime *StatsManager
	}{
		{"missing provider", &StatsManager{}},
		{"missing future", &StatsManager{future: NewFutureProvider(nil)}},
		{"missing client", &StatsManager{provider: NewProvider(nil)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding, err := prepareTestView(t, tc.runtime, view)
			require.Error(t, err)
			if binding != nil {
				binding.Release()
			}
			tc.runtime.Close()
		})
	}
	pending := NewFutureProvider(syncutil.NewFuture[types.MixCoordClient]())
	module, err := pending.NewRuntime()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, module.Prepare(ctx, view), context.Canceled)
}

func TestResourceResponseMustMatchRequestedView(t *testing.T) {
	version := qviews.DataVersion{StreamingVersion: 10}
	response := &datapb.GetStreamingNodeQueryViewResourcesResponse{CollectionId: 1, Vchannel: "v1", DataVersion: version.IntoProto()}
	require.NoError(t, validateResourceResponseFor(1, "v1", version, response))
	for _, tc := range []struct {
		name   string
		mutate func(*datapb.GetStreamingNodeQueryViewResourcesResponse)
	}{
		{"collection", func(r *datapb.GetStreamingNodeQueryViewResourcesResponse) { r.CollectionId = 2 }},
		{"channel", func(r *datapb.GetStreamingNodeQueryViewResourcesResponse) { r.Vchannel = "v2" }},
		{"missing version", func(r *datapb.GetStreamingNodeQueryViewResourcesResponse) { r.DataVersion = nil }},
		{"wrong version", func(r *datapb.GetStreamingNodeQueryViewResourcesResponse) { r.DataVersion.StreamingVersion++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := proto.Clone(response).(*datapb.GetStreamingNodeQueryViewResourcesResponse)
			tc.mutate(changed)
			require.Error(t, validateResourceResponseFor(1, "v1", version, changed))
		})
	}
}

func TestRuntimeCloseDuringGrowingPreparation(t *testing.T) {
	runtime := &StatsManager{provider: NewProvider(&mocks.MockMixCoordClient{})}
	view := walview.VChannelWALView{CollectionID: 1, VChannel: "v1", Schema: fieldTestSchema(1, 102)}
	view.CaptureQueryView = func(_ *viewpb.QueryViewMeta, capture func(walview.VChannelWALView)) bool {
		capture(view)
		runtime.Close()
		return true
	}
	binding, err := prepareTestView(t, runtime, view)
	require.ErrorIs(t, err, context.Canceled)
	binding.Release()
	require.Empty(t, runtime.fields)
}

func TestRuntimeResourceFetchFailureIsNotReady(t *testing.T) {
	client := &mocks.MockMixCoordClient{}
	schema := fieldTestSchema(1, 102)
	view := walview.VChannelWALView{CollectionID: 1, VChannel: "v1", Schema: schema}
	for _, tc := range []struct {
		name     string
		response *datapb.GetStreamingNodeQueryViewResourcesResponse
		err      error
	}{
		{name: "RPC canceled", err: context.Canceled},
		{name: "wrong data version", response: &datapb.GetStreamingNodeQueryViewResourcesResponse{Status: merr.Success(), CollectionId: 1, Vchannel: "v1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patch := mockey.Mock((*mocks.MockMixCoordClient).GetStreamingNodeQueryViewResources).Return(tc.response, tc.err).Build()
			defer patch.UnPatch()
			runtime := &StatsManager{provider: NewProvider(client)}
			binding, err := prepareTestView(t, runtime, view)
			require.Error(t, err)
			binding.Release()
			require.Empty(t, runtime.fields)
			runtime.Close()
		})
	}
}

// A recovered pre-Global View must use its exact DataVersion, even with a newer response.
func TestLegacyViewRejectsUnrequestedCoordinatorVersion(t *testing.T) {
	target := qviews.DataVersion{StreamingVersion: 11}
	responseVersion := qviews.DataVersion{StreamingVersion: 12}
	patch := mockey.Mock((*mocks.MockMixCoordClient).GetStreamingNodeQueryViewResources).To(func(_ *mocks.MockMixCoordClient, _ context.Context, req *datapb.GetStreamingNodeQueryViewResourcesRequest, _ ...grpc.CallOption) (*datapb.GetStreamingNodeQueryViewResourcesResponse, error) {
		require.Equal(t, target, qviews.FromProtoDataVersion(req.GetDataVersion()))
		return &datapb.GetStreamingNodeQueryViewResourcesResponse{
			Status: merr.Success(), CollectionId: req.GetCollectionId(), Vchannel: req.GetVchannel(), DataVersion: responseVersion.IntoProto(),
		}, nil
	}).Build()
	defer patch.UnPatch()
	r := &StatsManager{provider: NewProvider(&mocks.MockMixCoordClient{})}
	defer r.Close()
	binding, err := prepareTestView(t, r, walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: fieldTestSchema(1, 102),
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: target},
	})
	defer binding.Release()
	require.Error(t, err)
	require.False(t, binding.resolved)
	responseVersion = target
	require.NoError(t, binding.Prepare(t.Context(), nil))
}

func TestProviderCreatesNoopRuntimeWhenBM25IsNotLoaded(t *testing.T) {
	runtime, err := NewProvider(nil).NewRuntime()
	require.NoError(t, err)
	binding, err := prepareTestView(t, runtime.(*StatsManager), walview.VChannelWALView{CollectionID: 1, VChannel: "ch", Schema: &schemapb.CollectionSchema{}, SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 10}}})
	require.NoError(t, err)
	require.Empty(t, binding.fields)
	require.NoError(t, runtime.(*StatsManager).BeforeRelease(t.Context(), qviews.DataVersion{StreamingVersion: 11}, 0))
	binding.Release()
	runtime.Close()
}

func TestMain(m *testing.M) { paramtable.Init(); os.Exit(m.Run()) }
