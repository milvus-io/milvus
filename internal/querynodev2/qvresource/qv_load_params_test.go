package qvresource

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func diskANNLoadInfo() *querypb.SegmentLoadInfo {
	return &querypb.SegmentLoadInfo{
		CollectionID: 1, SegmentID: 10, PartitionID: 100,
		IndexInfos: []*querypb.FieldIndexInfo{{
			FieldID: 101, IndexID: 1000, NumRows: 5000,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: "index_type", Value: "DISKANN"},
				{Key: "dim", Value: "128"},
			},
		}},
	}
}

func TestQueryViewLoadPreparesPrivateInfoBeforeConstruction(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().QueryNodeCfg.InternalCollectionUseTakeForOutputScalar.Key
	require.NoError(t, paramtable.Get().Save(key, "true"))
	t.Cleanup(func() { paramtable.Get().Reset(key) })

	info := diskANNLoadInfo()
	original := proto.Clone(info)
	runtime := preparedQVRuntime()
	var constructed *querypb.SegmentLoadInfo
	patch := mockey.Mock(segments.NewSegment).To(func(_ context.Context, _ *segments.Collection, _ segments.SegmentManager, _ segments.SegmentType, _ int64, prepared *querypb.SegmentLoadInfo) (*segments.LocalSegment, error) {
		require.NotSame(t, info, prepared)
		constructed = prepared
		return &segments.LocalSegment{}, nil
	}).Build()
	defer patch.UnPatch()
	plan := mockey.Mock((*segmentload.Loader).PrepareBase).To(func(_ *segmentload.Loader, _ context.Context, _ *segments.LocalSegment, prepared *querypb.SegmentLoadInfo) (*segmentload.Plan, error) {
		require.Same(t, constructed, prepared)
		return &segmentload.Plan{}, nil
	}).Build()
	defer plan.UnPatch()
	release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
	defer release.UnPatch()
	task, err := (physicalSegmentLoader{}).PrepareLoad(t.Context(), qnview.LoadRequest{Collection: runtime, LoadInfo: info}, &qnview.LoadResult{})
	require.NoError(t, err)
	defer task.Close()
	require.Same(t, constructed, task.(*physicalLoadPlan).info)
	require.NotNil(t, constructed)
	require.True(t, constructed.GetUseTakeForOutput())
	params := funcutil.KeyValuePair2Map(constructed.GetIndexInfos()[0].GetIndexParams())
	require.NotEmpty(t, params[indexparams.NumLoadThreadKey])
	require.NotEmpty(t, params[indexparams.SearchCacheBudgetKey])
	require.True(t, proto.Equal(original, info), "watch snapshot must stay immutable")
}

func TestQueryViewLoadPreparationFailurePreservesSnapshot(t *testing.T) {
	paramtable.Init()
	info := diskANNLoadInfo()
	info.IndexInfos[0].IndexParams = info.IndexInfos[0].IndexParams[:1] // Missing required dimension.
	original := proto.Clone(info)
	constructor := mockey.Mock(segments.NewSegment).Return(nil, assert.AnError).Build()
	defer constructor.UnPatch()
	_, err := (physicalSegmentLoader{}).PrepareLoad(t.Context(), qnview.LoadRequest{Collection: preparedQVRuntime(), LoadInfo: info}, &qnview.LoadResult{})
	require.Error(t, err)
	require.Zero(t, constructor.Times())
	require.True(t, proto.Equal(original, info))
}

func TestQueryViewReadPreparationOwnsMetadata(t *testing.T) {
	mockey.PatchConvey("existing base prepares a private plan even without a reusable read", t, func() {
		paramtable.Init()
		info := diskANNLoadInfo()
		original := proto.Clone(info)
		physical := physicalSegmentLoader{}
		base := newQueryViewTransformSegment(&segments.LocalSegment{}, "v1", 50)
		wrapper := &testTransformSegmentWrapper{TransformSegment: base}
		var calls int
		mockey.Mock((*segmentload.Loader).PrepareRead).To(func(_ *segmentload.Loader, _ context.Context, _ *segments.LocalSegment, reuse segments.ReadState, prepared *querypb.SegmentLoadInfo, _ *segments.Collection) (*segmentload.Plan, error) {
			calls++
			require.Nil(t, reuse)
			require.NotSame(t, info, prepared)
			require.NotEmpty(t, funcutil.KeyValuePair2Map(prepared.IndexInfos[0].IndexParams)[indexparams.NumLoadThreadKey])
			prepared.IndexInfos[0].IndexParams = nil
			return &segmentload.Plan{}, nil
		}).Build()
		task, err := physical.PrepareLoad(t.Context(), qnview.LoadRequest{Collection: preparedQVRuntime(), Base: wrapper, LoadInfo: info}, &qnview.LoadResult{})
		require.NoError(t, err)
		task.Close()
		require.Equal(t, 1, calls)
		require.True(t, proto.Equal(original, info))
	})
}
