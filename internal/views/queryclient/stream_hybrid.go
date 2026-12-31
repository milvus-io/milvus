package queryclient

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A round belongs to a single Hybrid result. A final reducer can surface
// only one error, so capture independent failures below that reducer.
type hybridReceiveRound struct {
	mu       sync.Mutex
	failures []shardReceiveFailure
}

type shardReceiveFailure struct {
	key               logicalShard
	err               error
	replicaID         int64
	hasAlternative    bool
	hedgeSent         bool
	wasOverloadSwitch bool
}

func (round *hybridReceiveRound) record(f shardReceiveFailure) {
	round.mu.Lock()
	defer round.mu.Unlock()
	round.failures = append(round.failures, f)
}

// Hybrid sub-searches share the winning plan. Only failures after setup
// participate in whole-round arbitration, and no sub-search restarts alone.
func (o openedStream[T]) publishHybrid(plan *ShardPlan, round *hybridReceiveRound, retry *shardRetryState) []reduce.ReduceStream[T] {
	streams := make([]reduce.ReduceStream[T], len(o.groups))
	var onClose func()
	if o.first != nil {
		// Each primed stream invokes onClose once. Keep siblings alive until
		// the last one releases the shared hedge parent.
		var remaining atomic.Int32
		remaining.Store(int32(len(o.groups)))
		cancel := o.streamCancel
		onClose = func() {
			if remaining.Add(-1) == 0 {
				cancel()
			}
		}
	}
	var onFailure func(error)
	if round != nil {
		observation := shardReceiveFailure{
			key: retry.key, replicaID: plan.ShardID.ReplicaID,
			hedgeSent: o.hedgeSent, hasAlternative: o.hasAlternative,
			wasOverloadSwitch: retry.overload != nil,
		}
		onFailure = func(err error) {
			failure := observation
			failure.err = err
			round.record(failure)
		}
	}
	for i, group := range o.groups {
		group.onFailure = onFailure
		var stream reduce.ReduceStream[T] = group
		if o.first != nil {
			stream = ha.NewPrimedReduceStream[T](group, o.first[i].value, o.first[i].err, onClose)
		}
		streams[i] = &shardReduceStream[T]{stream: stream, ctx: group.ctx, cancel: group.cancel, plan: plan}
	}
	return streams
}

// SearchStreams opens one reducer for ordinary Search or one per hybrid sub-search.
func (s *shardExecutor) SearchStreams(ctx context.Context, req *ShardSearchRequest, chunkBytes int) ([]searchreducestream.ReduceStream, *ShardPlan, error) {
	if req == nil || req.Req == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("SearchStreams requires a Search request")
	}
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	request := *req
	request.setupCtx, request.registerCancel = nil, nil
	mode := execStream
	// A late opener can outlive the caller. Snapshot reducer inputs without
	// copying vector payloads. Hybrid expansion already owns its requests.
	hybrid, channels := request.Req.GetIsAdvanced(), request.TotalChannelNum
	var requests []*internalpb.SearchRequest
	if hybrid {
		var err error
		requests, err = viewquery.BuildSubSearchRequests(request.Req)
		if err != nil {
			return nil, nil, err
		}
		// All sub-searches commit to the same plan at successful setup.
		mode = execHybrid
	} else {
		reducerReq := shallowcopy.Message(request.Req)
		reducerReq.GroupByFieldIds = slices.Clone(reducerReq.GroupByFieldIds)
		requests = []*internalpb.SearchRequest{reducerReq}
	}
	params := request.params(s.selectionConfig(), mode)
	return streamShard(ctx, req.setupCtx, req.registerCancel, s, req.VChannel, params, req.round, func(planCtx, streamCtx context.Context, a *plannedShard, register func(context.CancelFunc)) (streams []*workerGroup[*internalpb.SearchResults], err error) {
		timer := clientFanout.Begin()
		defer timer.EndError(&err)
		plan := a.response
		planned := []*internalpb.SearchRequest{plan.GetLegacySearchRequest()}
		if hybrid {
			planned, err = viewquery.BuildSubSearchRequests(plan.GetLegacySearchRequest())
			if err != nil {
				return nil, err
			}
			if len(planned) != len(requests) {
				return nil, merr.WrapErrServiceInternalMsg("Hybrid QueryPlan changed the sub-search count")
			}
		}
		var stage searchOptimization
		if err := s.dispatch(a.opts).prepareSearchOptimization(planCtx, a.response, a.plan.ShardID, channels, &stage, planned); err != nil {
			return nil, err
		}
		return openWorkerStreams(streamCtx, s, a, len(requests), register, func(ctx context.Context, workers workerDispatcher, node qviews.WorkNode, i int) (searchreducestream.ReduceStream, error) {
			selection := qviews.WorkNodeSelection(plan.WorkNodes, node)
			segments := selection.GetSegmentSelection()
			if hybrid {
				if plan.GetLegacySearchRequest().GetSubReqs()[i].GetSkip() {
					return nil, nil
				}
				if subs := selection.GetSubSelections(); len(subs) > 0 {
					if len(subs) != len(requests) {
						return nil, merr.WrapErrServiceInternalMsg("Hybrid QueryPlan changed the sub-selection count")
					}
					segments = subs[i]
				}
			}
			subStage := &stage.stages[i]
			workerRequest := proto.Clone(planned[i]).(*internalpb.SearchRequest)
			workerRequest.MvccTimestamp = legacyMVCCForNode(plan.Mvcc, node)
			stream, err := workers.SearchOnViewStream(ctx, wal.WrapNode(node, plan.source), &viewpb.SearchOnViewRequest{
				LegacyReq: workerRequest, SegmentSelection: segments, ShardId: a.plan.ShardID.IntoProto(),
				Version: plan.Version, Mvcc: plan.Mvcc, StreamChunkBytes: int64(chunkBytes), ExecutionOptions: subStage.options,
			})
			if err != nil {
				return nil, err
			}
			if stream == nil {
				return nil, merr.WrapErrServiceInternalMsg("SearchOnViewStream returned a nil stream for work node %s", node.String())
			}
			child := &workerReduceStream[*internalpb.SearchResults]{ReduceStream: stream}
			if subStage.filters != nil || subStage.isTopkReduce || subStage.isRecallEvaluation {
				// Include tuning flags even when no filter round ran.
				child.onFirstChunk = func(chunk *internalpb.SearchResults) error {
					subStage.mergeFeatures(node, &viewpb.SearchOnViewResponse{LegacyResults: chunk})
					if planned[i].GetCollectSearchReadUsage() {
						return subStage.mergeReadUsage(node, chunk)
					}
					return nil
				}
			}
			return child, nil
		}, func(i int, children []searchreducestream.ReduceStream) (searchreducestream.ReduceStream, error) {
			return searchreducestream.NewShardReduceStream(requests[i], children, chunkBytes)
		})
	})
}
