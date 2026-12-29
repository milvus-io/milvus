package provider

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type QueryPlanProvider interface {
	GetQueryPlan(ctx context.Context, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
	GetMVCCTimestamp(ctx context.Context, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error)
}

type WALManager interface {
	GetAvailableWAL(channel types.PChannelInfo) (wal.WAL, error)
	GetAvailableRawWALByPChannel(string) (wal.WAL, error)
}

// QueryTarget fences Strong reads by writer term. Other plans and all
// execution scopes belong to a physical replica across role changes.
func QueryTarget(ctx context.Context, manager WALManager, vchannel string, requireWriter bool) (wal.WAL, error) {
	if vchannel == "" {
		return nil, viewerror.NewUnknownError("empty vchannel")
	}
	route, err := worknodehandler.DecodeQueryViewPChannelFromIncomingContext(ctx)
	if err != nil {
		return nil, viewerror.NewUnknownError("%s", err.Error())
	}
	if expected := funcutil.ToPhysicalChannel(vchannel); route.Name != expected {
		return nil, viewerror.NewUnknownError("query view pchannel metadata mismatch, expected %s, got %s", expected, route.Name)
	}
	if (requireWriter && route.Term <= 0) || ((requireWriter || route.WALReplicaID == 0) && route.AccessMode != types.AccessModeRW) {
		return nil, viewerror.NewNotPrimaryError("query requires the serving writer for %s", route.Name)
	}
	var target wal.WAL
	if requireWriter || (route.WALReplicaID == 0 && route.Term > 0) {
		// Legacy deployments identify the writer by term alone.
		target, err = manager.GetAvailableWAL(route)
	} else {
		target, err = manager.GetAvailableRawWALByPChannel(route.Name)
		if err == nil {
			owner := target.Channel()
			if owner.WALReplicaID != route.WALReplicaID || (route.WALReplicaID == 0 && owner.AccessMode != types.AccessModeRW) {
				return nil, viewerror.NewNotPrimaryError("WAL replica changed for %s", route.Name)
			}
		}
	}
	if err != nil {
		return nil, viewerror.NewOnShutdownError("local WAL for vchannel %s is unavailable: %s", vchannel, err.Error())
	}
	return wal.Unwrap(target), nil
}
