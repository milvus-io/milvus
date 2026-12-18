package snview

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/queryplan/provider"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
)

type PChannelSegmentProvider struct{ manager provider.WALManager }

func NewPChannelSegmentProvider(manager provider.WALManager) *PChannelSegmentProvider {
	return &PChannelSegmentProvider{manager}
}

func (p *PChannelSegmentProvider) OpenScope(ctx context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	raw, err := resolveViewWAL(ctx, p.manager, scope.ShardID.VChannel)
	if err != nil && viewerror.AsViewError(err).IsNotPrimary() {
		return nil, viewerror.NewViewInvalidated("WAL replica removed after query planning")
	}
	if err != nil {
		return nil, err
	}
	segProvider, ok := raw.(viewquery.SegmentHandleProvider)
	if !ok {
		return nil, viewerror.NewUnknownError("local WAL for %s does not implement segment provider", scope.ShardID.VChannel)
	}
	return segProvider.OpenScope(ctx, scope)
}

func resolveViewWAL(ctx context.Context, manager provider.WALManager, vchannel string) (wal.WAL, error) {
	if manager == nil {
		return nil, viewerror.NewOnShutdownError("view query service is unavailable")
	}
	return provider.QueryTarget(ctx, manager, vchannel, false)
}
