//go:build test && dynamic

package viewquery

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type (
	Server          = Framework
	legacyExecution struct {
		provider  TaskProvider
		scheduler Scheduler
	}
)

func NewServer(provider TaskProvider, scheduler Scheduler) *Server {
	return &Framework{execution: &legacyExecution{provider, scheduler}}
}

func (s *legacyExecution) statistics(ctx context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
	return s.provider.Statistics(ctx, req)
}

func (s *legacyExecution) search(ctx context.Context, req *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
	if req.GetLegacyReq().GetIsAdvanced() {
		return s.executeAdvancedSearch(ctx, req)
	}
	return s.executeSearch(ctx, req, req.LegacyReq, req.SegmentSelection)
}

func (s *legacyExecution) executeAdvancedSearch(ctx context.Context, req *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
	legacyReq := req.GetLegacyReq()
	if len(req.GetSubSelections()) != 0 && len(req.GetSubSelections()) != len(legacyReq.GetSubReqs()) {
		return nil, merr.WrapErrServiceInternalMsg("hybrid segment selections do not match subrequests")
	}
	subRequests, err := BuildSubSearchRequests(legacyReq)
	if err != nil {
		return nil, err
	}

	results := make([]*internalpb.SearchResults, len(subRequests))
	for i, sub := range subRequests {
		if legacyReq.SubReqs[i].GetSkip() {
			results[i] = emptySearchResults(sub)
			continue
		}
		result, err := s.executeSearch(ctx, req, sub, subSelection(req, i))
		if err != nil {
			return nil, err
		}
		if result == nil {
			return nil, merr.WrapErrServiceInternalMsg("hybrid sub-search %d returned a nil result", i)
		}
		if !merr.Ok(result.GetStatus()) {
			return nil, merr.Error(result.GetStatus())
		}
		results[i] = result
	}
	return finishAdvancedSearch(legacyReq, results)
}

func (s *legacyExecution) executeSearch(ctx context.Context, req *viewpb.SearchOnViewRequest, searchReq *internalpb.SearchRequest, selection *viewpb.SegmentSelection) (retResp *internalpb.SearchResults, retErr error) {
	totalTimer := workerQueryTotal.Begin()
	defer totalTimer.EndError(&retErr)
	acquireTimer := workerQueryAcquire.Begin()
	tasks, err := s.provider.AcquireSearchSegmentTasks(
		ctx,
		qviews.FromProtoShardID(req.GetShardId()),
		qviews.FromProtoQueryViewVersion(req.GetVersion()),
		req.GetMvcc(),
		searchReq,
		selection,
	)
	acquireTimer.End(err)
	if err != nil {
		return nil, err
	}
	defer tasks.Release()
	if len(tasks.Tasks()) == 0 {
		return emptySearchResults(searchReq), nil
	}

	if req.GetExecutionOptions() != nil {
		tasks = &SearchTasksWithOptions{SearchSegmentTasks: tasks, Options: req.GetExecutionOptions()}
	}
	executeTimer := workerQueryExecute.Begin()
	result, err := s.scheduler.Search(ctx, tasks)
	executeTimer.End(err)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *legacyExecution) query(ctx context.Context, req *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
	tasks, err := s.provider.AcquireQuerySegmentTasks(
		ctx,
		qviews.FromProtoShardID(req.GetShardId()),
		qviews.FromProtoQueryViewVersion(req.GetVersion()),
		req.GetMvcc(),
		req.GetLegacyReq(),
		req.GetSegmentSelection(),
	)
	if err != nil {
		return nil, err
	}
	defer tasks.Release()
	if len(tasks.Tasks()) == 0 {
		return emptyQueryResults(req.GetLegacyReq()), nil
	}

	result, err := s.scheduler.Query(ctx, tasks)
	if err != nil {
		return nil, err
	}
	return result, nil
}
