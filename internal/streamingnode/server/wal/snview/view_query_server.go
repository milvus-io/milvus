package snview

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type PChannelSegmentProvider struct{ manager pchannelWALProvider }

func NewPChannelSegmentProvider(manager pchannelWALProvider) *PChannelSegmentProvider {
	return &PChannelSegmentProvider{manager}
}

func (p *PChannelSegmentProvider) Acquire(ctx context.Context, scope viewquery.ReadScope) (*segmentscheduler.PinnedSegments, error) {
	raw, err := resolveViewWAL(ctx, p.manager, scope.ShardID.VChannel)
	if err != nil {
		return nil, err
	}
	provider, ok := raw.(viewquery.SegmentHandleProvider)
	if !ok {
		return nil, viewerror.NewUnknownError("local WAL for %s does not implement segment provider", scope.ShardID.VChannel)
	}
	return provider.Acquire(ctx, scope)
}

func resolveViewWAL(ctx context.Context, manager pchannelWALProvider, vchannel string) (wal.WAL, error) {
	if manager == nil {
		return nil, viewerror.NewOnShutdownError("view query service is unavailable")
	}
	if vchannel == "" {
		return nil, viewerror.NewUnknownError("empty vchannel")
	}
	pchannel, err := worknodehandler.DecodeQueryViewPChannelFromIncomingContext(ctx)
	if err != nil {
		return nil, viewerror.NewUnknownError("%s", err.Error())
	}
	expectedPChannel := funcutil.ToPhysicalChannel(vchannel)
	if pchannel.Name != expectedPChannel {
		return nil, viewerror.NewUnknownError("query view pchannel metadata mismatch, expected %s, got %s", expectedPChannel, pchannel.Name)
	}
	rawWAL, err := manager.GetAvailableWAL(pchannel)
	if err != nil {
		return nil, viewerror.NewOnShutdownError("local WAL for vchannel %s is unavailable: %s", vchannel, err.Error())
	}
	return wal.Unwrap(rawWAL), nil
}

type pchannelWALProvider interface {
	GetAvailableWAL(channel types.PChannelInfo) (wal.WAL, error)
}
