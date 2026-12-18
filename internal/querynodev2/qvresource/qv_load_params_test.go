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
	key := paramtable.Get().QueryNodeCfg.InternalCollectionUseTakeForOutput.Key
	require.NoError(t, paramtable.Get().Save(key, "true"))
	t.Cleanup(func() { paramtable.Get().Reset(key) })

	info := diskANNLoadInfo()
	original := proto.Clone(info)
	runtime := preparedQVRuntime()
	var constructed *querypb.SegmentLoadInfo
	patch := mockey.Mock(realQVSegmentLoader.NewSegment).To(func(_ realQVSegmentLoader, _ context.Context, _ qnview.CollectionRuntime, prepared *querypb.SegmentLoadInfo) (qvLoadedSegment, error) {
		require.NotSame(t, info, prepared)
		constructed = prepared
		return &qvLocalSegment{segment: &segments.LocalSegment{}, collection: runtime.collection}, nil
	}).Build()
	defer patch.UnPatch()
	plan := mockey.Mock(segments.PreparePhysicalLoad).To(func(_ context.Context, _ segments.Loader, _ segments.Segment, prepared *querypb.SegmentLoadInfo) (*segments.PreparedPhysicalLoad, error) {
		require.Same(t, constructed, prepared)
		return &segments.PreparedPhysicalLoad{}, nil
	}).Build()
	defer plan.UnPatch()
	release := mockey.Mock((*qvLocalSegment).Release).Return(nil).Build()
	defer release.UnPatch()
	task, err := (realQVSegmentLoader{}).PrepareLoad(t.Context(), qnview.LoadRequest{Collection: runtime, LoadInfo: info}, &qnview.LoadResult{})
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
	constructor := mockey.Mock(realQVSegmentLoader.NewSegment).Return(nil, assert.AnError).Build()
	defer constructor.UnPatch()
	_, err := (realQVSegmentLoader{}).PrepareLoad(t.Context(), qnview.LoadRequest{Collection: preparedQVRuntime(), LoadInfo: info}, &qnview.LoadResult{})
	require.Error(t, err)
	require.Zero(t, constructor.Times())
	require.True(t, proto.Equal(original, info))
}

func TestQueryViewReadPreparationOwnsMetadata(t *testing.T) {
	mockey.PatchConvey("existing base prepares a private plan even without a reusable read", t, func() {
		paramtable.Init()
		info := diskANNLoadInfo()
		original := proto.Clone(info)
		physical := realQVSegmentLoader{}
		base := newQueryViewTransformSegment(&qvLocalSegment{segment: &segments.LocalSegment{}}, "v1", 50)
		wrapper := &testTransformSegmentWrapper{TransformSegment: base}
		var calls int
		mockey.Mock(segments.PreparePhysicalRead).To(func(_ context.Context, _ segments.Loader, _ *segments.LocalSegment, reuse segments.ReadState, prepared *querypb.SegmentLoadInfo, _ *segments.Collection, initialL0 bool) (*segments.PreparedPhysicalRead, error) {
			calls++
			require.Nil(t, reuse)
			require.False(t, initialL0)
			require.NotSame(t, info, prepared)
			require.NotEmpty(t, funcutil.KeyValuePair2Map(prepared.IndexInfos[0].IndexParams)[indexparams.NumLoadThreadKey])
			prepared.IndexInfos[0].IndexParams = nil
			return &segments.PreparedPhysicalRead{}, nil
		}).Build()
		task, err := physical.PrepareLoad(t.Context(), qnview.LoadRequest{Collection: preparedQVRuntime(), Base: wrapper, LoadInfo: info}, &qnview.LoadResult{})
		require.NoError(t, err)
		task.Close()
		require.Equal(t, 1, calls)
		require.True(t, proto.Equal(original, info))
	})
}
