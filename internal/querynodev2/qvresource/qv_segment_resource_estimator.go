package qvresource

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type qvSegmentResourceLoader interface {
	ReserveLoadResourceWithSchema(ctx context.Context, schema *schemapb.CollectionSchema, infos ...*querypb.SegmentLoadInfo) (segments.LoadResourceReservation, error)
}

type queryViewSegmentResourceEstimator struct {
	loader qvSegmentResourceLoader
}

func newQueryViewSegmentResourceEstimator(loader qvSegmentResourceLoader) *queryViewSegmentResourceEstimator {
	return &queryViewSegmentResourceEstimator{loader: loader}
}

func (e *queryViewSegmentResourceEstimator) Reserve(ctx context.Context, info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime) (qnview.ResourceReservation, error) {
	return e.loader.ReserveLoadResourceWithSchema(ctx, collection.Schema(), info)
}

func (e *queryViewSegmentResourceEstimator) TryReopen(ctx context.Context, segment qnview.TransformSegment, reuse segments.ReadState, info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime) (segments.ReadState, bool, error) {
	cfg := &paramtable.Get().QueryNodeCfg
	mode := cfg.ReopenResourceEstimateMode.GetValue()
	loader, ok := e.loader.(segments.ReopenLoader)
	if !ok || (mode != "incremental" && mode != "compare") || cfg.TieredEvictionEnabled.GetAsBool() ||
		typeutil.IsExternalCollection(collection.Schema()) || len(collection.Schema().GetStructArrayFields()) != 0 ||
		len(info.GetChildManifestPaths()) != 0 {
		return nil, false, nil
	}
	transform := qnview.UnwrapTransformSegment(segment).(*queryViewTransformSegment)
	local, ok := transform.QuerySegment().(*segments.LocalSegment)
	if !ok {
		return nil, false, nil
	}
	read, err := loader.PrepareReopen(ctx, local, reuse, info, collection.Collection(), mode)
	return read, true, err
}
