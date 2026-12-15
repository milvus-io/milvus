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
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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

func (*reopenTestLoader) PrepareReopen(context.Context, *segments.LocalSegment, segments.ReadState, *querypb.SegmentLoadInfo, *segments.Collection) (segments.ReadState, error) {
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
	require.Equal(t, "incremental", cfg.ReopenResourceEstimateMode.DefaultValue)
	require.Equal(t, "incremental", cfg.ReopenResourceEstimateMode.GetValue())
	defer mockey.Mock((*reopenTestLoader).PrepareReopen).To(func(_ *reopenTestLoader, _ context.Context, got *segments.LocalSegment, _ segments.ReadState, target *querypb.SegmentLoadInfo, collection *segments.Collection) (segments.ReadState, error) {
		require.Same(t, local, got)
		require.Same(t, info, target)
		require.Same(t, runtime.collection, collection)
		return nil, assert.AnError
	}).Build().UnPatch()
	for _, mode := range []string{"full", "invalid", "compare", "incremental"} {
		t.Run(mode, func(t *testing.T) {
			previous := cfg.ReopenResourceEstimateMode.SwapTempValue(mode)
			defer cfg.ReopenResourceEstimateMode.SwapTempValue(previous)
			reopen := estimator.ReopenPreparation(t.Context(), info, runtime)
			if mode == "incremental" {
				require.NotNil(t, reopen)
				// An in-flight operation keeps its original decision.
				cfg.ReopenResourceEstimateMode.SwapTempValue("full")
				_, handled, err := reopen(base, nil)
				require.True(t, handled)
				require.ErrorIs(t, err, assert.AnError)
				cfg.ReopenResourceEstimateMode.SwapTempValue(mode)
			} else {
				require.Nil(t, reopen)
				// Full and unrecognized values bypass even the planning inputs.
				require.Nil(t, estimator.ReopenPreparation(t.Context(), nil, nil))
			}
			cfg.TieredEvictionEnabled.SwapTempValue("true")
			defer cfg.TieredEvictionEnabled.SwapTempValue("false")
			require.Nil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
		})
	}
}

func TestQueryViewReopenMissingManifestStats(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	old := cfg.TieredEvictionEnabled.SwapTempValue("false")
	defer cfg.TieredEvictionEnabled.SwapTempValue(old)
	estimator := newQueryViewSegmentResourceEstimator(&reopenTestLoader{})
	runtime := fakeQVCollectionRuntime{schema: &schemapb.CollectionSchema{}}
	info := &querypb.SegmentLoadInfo{ManifestPath: "manifest", SegmentID: 1, StorageVersion: storage.StorageV3}
	manifest := &packed.LoadManifest{}
	defer mockey.Mock(packed.LoadManifestFromContext).Return(manifest).Build().UnPatch()
	var paths []string
	defer mockey.Mock((*packed.LoadManifest).DeltaPaths).To(func(*packed.LoadManifest) []string { return paths }).Build().UnPatch()
	resource := &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{100}, MemorySize: 25}}}
	previous := cfg.ReopenResourceEstimateMode.SwapTempValue("incremental")
	defer cfg.ReopenResourceEstimateMode.SwapTempValue(previous)
	paths = []string{"delta"}
	// Sort compaction retains insert paths until catalog recovery. An L0
	// merge advances the manifest but does not remove those paths.
	info.BinlogPaths = []*datapb.FieldBinlog{{FieldID: 100}}
	for _, stats := range []*datapb.Statistics{
		nil,
		{DeltaBinlogSize: 1},
		{LoadResource: resource},
		{DeltaBinlogSize: 1, LoadResource: &datapb.LoadResourceStatistics{}},
		{DeltaBinlogSize: 16, LoadResource: resource},
		{DeleteNumRows: 1, LoadResource: resource},
	} {
		info.Stats = stats
		require.Nil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
	}
	info.Stats = &datapb.Statistics{DeltaBinlogSize: 16, DeleteNumRows: 1, LoadResource: resource}
	require.NotNil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
	cfg.ReopenResourceEstimateMode.SwapTempValue("full")
	require.Nil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
	cfg.ReopenResourceEstimateMode.SwapTempValue("incremental")
	info.StorageVersion = storage.StorageV2
	require.Nil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
	info.StorageVersion = storage.StorageV3
	info.BinlogPaths = nil
	require.NotNil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
	paths = nil
	require.Nil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
	info.Stats = &datapb.Statistics{LoadResource: resource}
	require.NotNil(t, estimator.ReopenPreparation(t.Context(), info, runtime))
}
