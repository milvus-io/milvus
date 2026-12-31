package queryclient

import (
	"context"
	"io"
	"sync"

	"github.com/cockroachdb/errors"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// openVchannelStreams coordinates cancellation only until all shard streams open.
// The registered worker contexts outlive setup and are owned by their shard streams.
func openVchannelStreams[T any](ctx context.Context, count int, open func(context.Context, func(context.CancelFunc), int) (T, *ShardPlan, error), closeStream func(T)) ([]T, []ShardPlan, []*ShardPlan, error) {
	streams := make([]T, count)
	plans := make([]ShardPlan, count)
	streamPlans := make([]*ShardPlan, count)
	// setupCtx cancels shard setup on failure; worker contexts must outlive it on success.
	var mu sync.Mutex // Serializes failure with worker cancellation registration.
	var failed bool
	var cancels []context.CancelFunc // Worker cancels retained only while vchannel setup is in progress.
	// A worker registered after failure must be canceled immediately.
	register := func(cancel context.CancelFunc) {
		mu.Lock()
		defer mu.Unlock()
		if failed {
			cancel()
		} else {
			cancels = append(cancels, cancel)
		}
	}
	if err := fanOut(ctx, count, func(setupCtx context.Context, i int) error {
		stream, plan, err := open(setupCtx, register, i)
		if err != nil {
			mu.Lock()
			if !failed {
				failed = true
				for _, cancel := range cancels {
					cancel()
				}
			}
			mu.Unlock()
			return err
		}
		streams[i], plans[i], streamPlans[i] = stream, *plan, plan
		return nil
	}); err != nil {
		for _, stream := range streams {
			closeStream(stream)
		}
		return nil, nil, nil, err
	}
	return streams, plans, streamPlans, nil
}

func (c *legacyClient) searchStream(ctx context.Context, req *LegacySearchRequest, chunkBytes int) (*LegacySearchResult, error) {
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.GetCollectionID())
	if err != nil {
		return nil, err
	}

	requests := []*internalpb.SearchRequest{req.Req}
	var round *hybridReceiveRound
	if req.Req.GetIsAdvanced() {
		round = &hybridReceiveRound{}
		requests, err = viewquery.BuildSubSearchRequests(req.Req)
		if err != nil {
			return nil, err
		}
	}
	vchannelStreams, shardPlans, streamPlans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) ([]searchreducestream.ReduceStream, *ShardPlan, error) {
			return c.shardClient.SearchStreams(ctx, &ShardSearchRequest{
				TotalChannelNum: int32(len(vchannels)),
				VChannel:        vchannels[i],
				Req:             req.Req,
				MVCC:            req.MVCC,
				BarrierMVCC:     req.BarrierMVCC,
				wholeRetry:      len(req.RetryErrors) > 0,
				setupCtx:        setupCtx,
				registerCancel:  register,
				round:           round,
			}, chunkBytes)
		}, func(streams []searchreducestream.ReduceStream) {
			for _, stream := range streams {
				if closeErr := stream.Close(); closeErr != nil {
					mlog.Warn(ctx, "failed to close Search vchannel stream after setup failure", mlog.Err(closeErr))
				}
			}
		})
	if err != nil {
		return nil, err
	}

	finalStreams := make([]searchreducestream.ReduceStream, len(requests))
	for index, request := range requests {
		children := make([]searchreducestream.ReduceStream, len(vchannels))
		for i := range vchannels {
			children[i] = vchannelStreams[i][index]
		}
		if req.Req.GetIsAdvanced() && (req.Req.GetGroupByFieldId() > 0 || len(req.Req.GetGroupByFieldIds()) > 0 || request.GetGroupByFieldId() > 0 || len(request.GetGroupByFieldIds()) > 0) {
			finalStreams[index], err = searchreducestream.NewHybridGroupReduceStream(request, children, chunkBytes)
		} else {
			finalStreams[index], err = searchreducestream.NewReduceStream(request, children, chunkBytes)
		}
		if err != nil {
			for _, streams := range vchannelStreams {
				for _, stream := range streams {
					if closeErr := stream.Close(); closeErr != nil {
						mlog.Warn(ctx, "failed to close Search vchannel stream after reducer setup failure", mlog.Err(closeErr))
					}
				}
			}
			return nil, err
		}
	}
	for i, stream := range finalStreams {
		finalStreams[i] = &publicStream[*internalpb.SearchResults]{ReduceStream: stream, retry: QueryRetryContextFromContext(ctx), round: round}
	}
	if req.Req.GetIsAdvanced() {
		return &LegacySearchResult{round: round, SubStreams: finalStreams, Plans: shardPlans, streamPlans: streamPlans}, nil
	}
	return &LegacySearchResult{Stream: finalStreams[0], Plans: shardPlans, streamPlans: streamPlans}, nil
}

func (c *legacyClient) queryStream(ctx context.Context, req *LegacyQueryRequest, chunkBytes int) (*LegacyQueryResult, error) {
	vchannels, err := c.shardResolver.ResolveVChannels(ctx, req.Req.GetCollectionID())
	if err != nil {
		return nil, err
	}

	vchannelStreams, shardPlans, streamPlans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) (queryreducestream.ReduceStream, *ShardPlan, error) {
			return c.shardClient.QueryStream(ctx, &ShardQueryRequest{
				VChannel:       vchannels[i],
				Req:            req.Req,
				Schema:         req.Schema,
				MVCC:           req.MVCC,
				BarrierMVCC:    req.BarrierMVCC,
				wholeRetry:     len(req.RetryErrors) > 0,
				setupCtx:       setupCtx,
				registerCancel: register,
			}, chunkBytes)
		}, func(stream queryreducestream.ReduceStream) {
			if stream != nil {
				if closeErr := stream.Close(); closeErr != nil {
					mlog.Warn(ctx, "failed to close Query vchannel stream after setup failure", mlog.Err(closeErr))
				}
			}
		})
	if err != nil {
		return nil, err
	}

	finalStream, err := queryreducestream.NewReduceStream(ctx, req.Req, req.Schema, vchannelStreams, chunkBytes)
	if err != nil {
		for _, stream := range vchannelStreams {
			if closeErr := stream.Close(); closeErr != nil {
				mlog.Warn(ctx, "failed to close Query vchannel stream after reducer setup failure", mlog.Err(closeErr))
			}
		}
		return nil, err
	}
	return &LegacyQueryResult{Stream: &publicStream[*internalpb.RetrieveResults]{ReduceStream: finalStream, retry: QueryRetryContextFromContext(ctx)}, Plans: shardPlans, streamPlans: streamPlans}, nil
}

// publicStream is the collection-level boundary. Worker evidence has been
// recorded and shard-local recovery has finished before this conversion.
type publicStream[T any] struct {
	reduce.ReduceStream[T]
	retry *QueryRetryContext
	round *hybridReceiveRound
}

func (s *publicStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil || errors.IsAny(err, io.EOF, io.ErrClosedPipe) {
		return chunk, err
	}
	if s.round != nil {
		// The final reducer may hide a veto from another vchannel. Defer all
		// Hybrid retry charges until the owner has joined the entire round.
		return chunk, ToMilvusError(err)
	}
	return chunk, s.retry.publicStreamError(err)
}
