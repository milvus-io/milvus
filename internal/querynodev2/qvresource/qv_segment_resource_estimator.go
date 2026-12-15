package qvresource

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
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

func (e *queryViewSegmentResourceEstimator) ReopenPreparation(ctx context.Context, info *querypb.SegmentLoadInfo, collection qnview.CollectionRuntime) qnview.ReopenPreparation {
	cfg := &paramtable.Get().QueryNodeCfg
	mode := cfg.ReopenResourceEstimateMode.GetValue()
	if mode != "incremental" && mode != "compare" {
		return nil
	}
	loader, ok := e.loader.(segments.ReopenLoader)
	if !ok || cfg.TieredEvictionEnabled.GetAsBool() ||
		typeutil.IsExternalCollection(collection.Schema()) || len(collection.Schema().GetStructArrayFields()) != 0 ||
		len(info.GetChildManifestPaths()) != 0 {
		return nil
	}
	if path := info.GetManifestPath(); path != "" {
		// Older or copied manifests can permanently lack group or delete
		// statistics. Admit them exactly as ordinary loads, even in compare mode.
		manifest := packed.LoadManifestFromContext(ctx, path)
		stats := info.GetStats()
		if manifest == nil || len(info.GetBinlogPaths()) != 0 || len(stats.GetLoadResource().GetColumnGroups()) == 0 {
			return nil
		}
		paths := manifest.DeltaPaths()
		if len(paths) > 0 {
			if stats.GetDeltaBinlogSize() <= 0 || stats.GetDeleteNumRows() <= 0 {
				return nil
			}
		} else if stats.GetDeltaBinlogSize() != 0 || stats.GetDeleteNumRows() != 0 || stats.GetDeltaBinlogCount() != 0 {
			return nil
		}
	}
	return func(segment qnview.TransformSegment, reuse segments.ReadState) (segments.ReadState, bool, error) {
		transform := qnview.UnwrapTransformSegment(segment).(*queryViewTransformSegment)
		local, ok := transform.QuerySegment().(*segments.LocalSegment)
		if !ok {
			return nil, false, nil
		}
		read, err := loader.PrepareReopen(ctx, local, reuse, info, collection.Collection(), mode)
		return read, true, err
	}
}
