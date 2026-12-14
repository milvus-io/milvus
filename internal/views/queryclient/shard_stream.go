package queryclient

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// A shard can replace its plan until the first chunk. Read the winning
// snapshots only after all result streams have been closed and joined.
type streamPlans []*ShardPlan

func (p streamPlans) snapshots() []ShardPlan {
	plans := make([]ShardPlan, len(p))
	for i, plan := range p {
		plans[i] = *plan
	}
	return plans
}

// openVchannelStreams coordinates cancellation only until all shard streams open.
// The registered worker contexts outlive setup and are owned by their shard streams.
func openVchannelStreams[T any](ctx context.Context, count int, open func(context.Context, func(context.CancelFunc), int) (T, *ShardPlan, error), closeStream func(T)) ([]T, streamPlans, error) {
	streams := make([]T, count)
	plans := make(streamPlans, count)
	// setupCtx cancels shard setup on failure; worker contexts must outlive it on success.
	group, setupCtx := errgroup.WithContext(ctx)
	var mu sync.Mutex                // Serializes failure with worker cancellation registration.
	var firstErr error               // Preserves the initiating error instead of a sibling's cancellation.
	var cancels []context.CancelFunc // Worker cancels retained only while vchannel setup is in progress.
	// A worker registered after failure must be canceled immediately.
	register := func(cancel context.CancelFunc) {
		mu.Lock()
		defer mu.Unlock()
		if firstErr != nil {
			cancel()
		} else {
			cancels = append(cancels, cancel)
		}
	}
	for i := 0; i < count; i++ {
		group.Go(func() error {
			stream, plan, err := open(setupCtx, register, i)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					for _, cancel := range cancels {
						cancel()
					}
				}
				mu.Unlock()
				return err
			}
			streams[i], plans[i] = stream, plan
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		for _, stream := range streams {
			closeStream(stream)
		}
		return nil, nil, firstErr
	}
	return streams, plans, nil
}

func (c *viewQueryClientImpl) searchStream(ctx context.Context, req *internalpb.SearchRequest, chunkBytes int, retryErrors []error) ([]searchreducestream.ReduceStream, streamPlans, error) {
	c.shardClient.selection.maybeCleanup(time.Now())
	vchannels, err := c.deps.ShardResolver.ResolveVChannels(ctx, req.GetCollectionID())
	if err != nil {
		return nil, nil, ToMilvusError(err)
	}

	requests := []*internalpb.SearchRequest{req}
	if req.GetIsAdvanced() {
		requests, err = viewquery.BuildSubSearchRequests(req)
		if err != nil {
			return nil, nil, ToMilvusError(err)
		}
	}
	vchannelStreams, plans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) ([]searchreducestream.ReduceStream, *ShardPlan, error) {
			return c.shardClient.SearchStreams(ctx, &ShardSearchRequest{
				TotalChannelNum: int32(len(vchannels)),
				VChannel:        vchannels[i],
				Req:             req,
				BarrierMVCC:     req.GetMvccTimestamp(),
				retryErrors:     retryErrors,
				setupCtx:        setupCtx,
				registerCancel:  register,
			}, chunkBytes)
		}, func(streams []searchreducestream.ReduceStream) {
			for _, stream := range streams {
				if closeErr := stream.Close(); closeErr != nil {
					mlog.Warn(ctx, "failed to close Search vchannel stream after setup failure", mlog.Err(closeErr))
				}
			}
		})
	if err != nil {
		return nil, nil, ToMilvusError(err)
	}

	finalStreams := make([]searchreducestream.ReduceStream, len(requests))
	for index, request := range requests {
		children := make([]searchreducestream.ReduceStream, len(vchannels))
		for i := range vchannels {
			children[i] = vchannelStreams[i][index]
		}
		if req.GetIsAdvanced() && (req.GetGroupByFieldId() > 0 || len(req.GetGroupByFieldIds()) > 0 || request.GetGroupByFieldId() > 0 || len(request.GetGroupByFieldIds()) > 0) {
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
			return nil, nil, ToMilvusError(err)
		}
	}
	return finalStreams, plans, nil
}

func (c *viewQueryClientImpl) queryStream(ctx context.Context, req *internalpb.RetrieveRequest, schema *schemapb.CollectionSchema, chunkBytes int, retryErrors []error) (queryreducestream.ReduceStream, streamPlans, error) {
	c.shardClient.selection.maybeCleanup(time.Now())
	vchannels, err := c.deps.ShardResolver.ResolveVChannels(ctx, req.GetCollectionID())
	if err != nil {
		return nil, nil, ToMilvusError(err)
	}

	vchannelStreams, plans, err := openVchannelStreams(ctx, len(vchannels),
		func(setupCtx context.Context, register func(context.CancelFunc), i int) (queryreducestream.ReduceStream, *ShardPlan, error) {
			return c.shardClient.QueryStream(ctx, &ShardQueryRequest{
				VChannel:       vchannels[i],
				Req:            req,
				Schema:         schema,
				BarrierMVCC:    req.GetMvccTimestamp(),
				retryErrors:    retryErrors,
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
		return nil, nil, ToMilvusError(err)
	}

	finalStream, err := queryreducestream.NewReduceStream(req, schema, vchannelStreams, chunkBytes)
	if err != nil {
		for _, stream := range vchannelStreams {
			if closeErr := stream.Close(); closeErr != nil {
				mlog.Warn(ctx, "failed to close Query vchannel stream after reducer setup failure", mlog.Err(closeErr))
			}
		}
		return nil, nil, ToMilvusError(err)
	}
	return finalStream, plans, nil
}
