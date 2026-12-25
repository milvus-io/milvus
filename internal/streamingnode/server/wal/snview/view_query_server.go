package snview

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/queryplan/provider"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type PChannelSegmentProvider struct{ manager provider.WALManager }

func NewPChannelSegmentProvider(manager provider.WALManager) *PChannelSegmentProvider {
	return &PChannelSegmentProvider{manager}
}

func (p *PChannelSegmentProvider) OpenScope(ctx context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	segments, err := p.segmentProvider(ctx, scope.ShardID.VChannel, false)
	if err != nil {
		return nil, err
	}
	return segments.OpenScope(ctx, scope)
}

func (p *PChannelSegmentProvider) Prewarm(ctx context.Context, req *viewpb.PrewarmOnViewRequest) error {
	segments, err := p.segmentProvider(ctx, req.GetShardId().GetVchannel(), true)
	if err != nil {
		return err
	}
	return segments.Prewarm(ctx, req)
}

func (p *PChannelSegmentProvider) segmentProvider(ctx context.Context, vchannel string, requireTerm bool) (viewquery.SegmentHandleProvider, error) {
	if p.manager == nil {
		return nil, viewerror.NewOnShutdownError("view query service is unavailable")
	}
	raw, err := provider.QueryWriter(ctx, p.manager, vchannel, requireTerm)
	if err != nil {
		return nil, err
	}
	segments, ok := raw.(viewquery.SegmentHandleProvider)
	if !ok {
		return nil, viewerror.NewUnknownError("local WAL for %s does not implement segment provider", vchannel)
	}
	return segments, nil
}
