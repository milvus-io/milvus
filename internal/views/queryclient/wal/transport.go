package wal

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// Transport exposes WAL discovery and one RPC per explicit route.
// WALReplicas returns a private snapshot and signals assignment changes, including RO membership.
type Transport interface {
	WALReplicas(pchannel string) ([]types.PChannelInfoAssigned, <-chan struct{})
	UnavailableNodes() ([]int64, <-chan struct{})
	ReportAssignmentError(ctx context.Context, pchannel types.PChannelInfo, err error) error
	GetQueryPlan(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error)
	GetMVCCTimestamp(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.GetMVCCTimestampRequest) (*viewpb.GetMVCCTimestampResponse, error)
	SearchOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	SearchOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.SearchOnViewRequest) (reduce.ReduceStream[*internalpb.SearchResults], error)
	QueryOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	QueryOnViewStream(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.QueryOnViewRequest) (reduce.ReduceStream[*internalpb.RetrieveResults], error)
	ReadHitsOnView(ctx context.Context, route types.PChannelInfoAssigned, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error)
}

// PlanOptions binds a shard's WAL selection and hedge admission to one plan.
type PlanOptions struct {
	FailFast, WriterFirst            bool
	ExcludedReplica, PreviousReplica *types.PChannelInfoAssigned
	HedgeSlot                        ha.HedgeSlot
}

// Target belongs to exactly one worker RPC. Search offsets must be read
// from Executed, which may differ from Source after WAL failover.
type Target struct {
	qviews.StreamingNode
	Source, Executed *types.PChannelInfoAssigned
}

func WrapNode(node qviews.WorkNode, source *types.PChannelInfoAssigned) qviews.WorkNode {
	if sn, ok := node.(qviews.StreamingNode); ok {
		return &Target{StreamingNode: sn, Source: source}
	}
	return node
}

func SourceOf(node qviews.WorkNode) *types.PChannelInfoAssigned {
	if target, ok := node.(*Target); ok {
		if target.Executed != nil {
			return target.Executed
		}
		return target.Source
	}
	return nil
}

type walGroupOverload struct{ error }

func (e *walGroupOverload) Unwrap() error { return e.error }

// MarkGroupOverload preserves the worker status while identifying backpressure
// shared by every QueryView replica on the same PChannel.
func MarkGroupOverload(err error) error {
	return &walGroupOverload{err}
}

func IsGroupOverload(err error) bool {
	var overload *walGroupOverload
	return errors.As(err, &overload)
}
