//go:build test && dynamic

package qvresource

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueryViewSegmentResourceEstimator_DelegatesToLoader(t *testing.T) {
	reservation := &fakeQVResourceReservation{}
	loader := &fakeQVResourceLoader{reservation: reservation}
	estimator := newQueryViewSegmentResourceEstimator(loader)
	info := &querypb.SegmentLoadInfo{SegmentID: 10}

	got, err := estimator.Reserve(context.Background(), info, fakeQVCollectionRuntime{collectionID: 1})
	require.NoError(t, err)
	assert.Same(t, info, loader.info)
	assert.Same(t, reservation, got)
}

type reopenTestLoader struct{ fakeQVResourceLoader }

func (*reopenTestLoader) PrepareReopen(context.Context, *segments.LocalSegment, segments.ReadState, *querypb.SegmentLoadInfo, *segments.Collection, string) (segments.ReadState, error) {
	panic("unpatched")
}

func TestQueryViewReopenModes(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	old := cfg.TieredEvictionEnabled.SwapTempValue("false")
	defer cfg.TieredEvictionEnabled.SwapTempValue(old)
	estimator := newQueryViewSegmentResourceEstimator(&reopenTestLoader{})
	local := &segments.LocalSegment{}
	base := newQueryViewTransformSegment(&qvLocalSegment{segment: local}, "v1", 50)
	runtime := fakeQVCollectionRuntime{schema: &schemapb.CollectionSchema{}, collection: &segments.Collection{}}
	info := &querypb.SegmentLoadInfo{SegmentID: 10}
	defer mockey.Mock((*reopenTestLoader).PrepareReopen).To(func(_ *reopenTestLoader, _ context.Context, got *segments.LocalSegment, _ segments.ReadState, target *querypb.SegmentLoadInfo, collection *segments.Collection, mode string) (segments.ReadState, error) {
		require.Same(t, local, got)
		require.Same(t, info, target)
		require.Same(t, runtime.collection, collection)
		require.Equal(t, cfg.ReopenResourceEstimateMode.GetValue(), mode)
		return nil, assert.AnError
	}).Build().UnPatch()
	for _, mode := range []string{"full", "invalid", "compare", "incremental"} {
		t.Run(mode, func(t *testing.T) {
			previous := cfg.ReopenResourceEstimateMode.SwapTempValue(mode)
			defer cfg.ReopenResourceEstimateMode.SwapTempValue(previous)
			_, handled, err := estimator.TryReopen(t.Context(), base, nil, info, runtime)
			require.Equal(t, mode == "compare" || mode == "incremental", handled)
			if handled {
				require.ErrorIs(t, err, assert.AnError)
			} else {
				require.NoError(t, err)
			}
			cfg.TieredEvictionEnabled.SwapTempValue("true")
			defer cfg.TieredEvictionEnabled.SwapTempValue("false")
			_, handled, err = estimator.TryReopen(t.Context(), base, nil, info, runtime)
			require.NoError(t, err)
			require.False(t, handled)
		})
	}
}
