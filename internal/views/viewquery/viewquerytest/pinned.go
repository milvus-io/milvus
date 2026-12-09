//go:build test && dynamic

package viewquerytest

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	sq "github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type provider struct{ reads *sq.PinnedSegments }

func (p provider) OpenScope(context.Context, viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	return &viewquery.OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sq.PinnedSegments, error) { return p.reads, nil }}, nil
}

func (p provider) SearchHitPins(context.Context, qviews.ShardID) (*hitpin.Store, error) {
	return p.reads.HitStore, nil
}
func HitReader(s *sq.SQScheduler, reads *sq.PinnedSegments) *viewquery.Framework {
	return viewquery.NewFramework(provider{reads}, optimizer.NewNoopLocalOptimizer(), s)
}
func Search(ctx context.Context, s *sq.SQScheduler, reads *sq.PinnedSegments, req *querypb.SearchRequest, mvcc *viewpb.QueryPlanMVCC) (*internalpb.SearchResults, error) {
	server := viewquery.NewFramework(provider{reads}, optimizer.NewNoopLocalOptimizer(), s)
	out, err := server.SearchOnView(ctx, &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: reads.VChannel}, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}, Mvcc: mvcc, LegacyReq: req.Req, ExecutionOptions: &viewpb.SearchExecutionOptions{RetainHitLocations: reads.HitStore != nil, FilterOnly: req.FilterOnly, EnableExprCache: req.EnableExprCache}})
	return out.GetLegacyResults(), err
}

func Query(ctx context.Context, s *sq.SQScheduler, reads *sq.PinnedSegments, req *querypb.QueryRequest, mvcc *viewpb.QueryPlanMVCC) (*internalpb.RetrieveResults, error) {
	server := viewquery.NewFramework(provider{reads}, optimizer.NewNoopLocalOptimizer(), s)
	out, err := server.QueryOnView(ctx, &viewpb.QueryOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: reads.VChannel}, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}, Mvcc: mvcc, LegacyReq: req.Req})
	return out.GetLegacyResults(), err
}
