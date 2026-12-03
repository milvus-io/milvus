package viewquery

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

var _ SegmentTaskExecutor = (*DirectSegmentTaskExecutor)(nil)

type DirectSegmentTaskExecutor struct {
	serverID     int64
	searchRunner SearchTaskRunner
	queryRunner  QueryTaskRunner
}

// ScheduleRead submits to the QueryNode read queue and waits for completion.
// The caller owns the selected segment handles throughout this call.
type ScheduleRead func(scheduler.Task) error

func NewDirectSegmentTaskExecutor(serverID int64, schedule ScheduleRead) *DirectSegmentTaskExecutor {
	return &DirectSegmentTaskExecutor{
		serverID:     serverID,
		searchRunner: searchTaskRunner{schedule: schedule},
		queryRunner:  queryTaskRunner{schedule: schedule},
	}
}

func (e *DirectSegmentTaskExecutor) Search(ctx context.Context, tasks []qnview.QNSearchSegmentTask) (*internalpb.SearchResults, error) {
	collection, selected, handles, err := searchExecutionScope(tasks)
	if err != nil {
		return nil, err
	}
	req := buildQNSearchRequest(tasks[0].Request, handles)
	if !tasks[0].Options.GetFilterOnly() {
		for _, task := range tasks {
			h := task.Hint
			if task.Binding == nil || h == nil || h.GetFieldId() != req.Req.GetFieldId() ||
				h.GetSnapshotVersion() != task.SnapshotVersion || h.GetNumRows() != task.Binding.GetNumRows() ||
				h.GetFieldId() != task.Binding.GetClusterFieldId() || h.GetClusterGroupId() != task.Binding.GetClusterGroupId() {
				continue
			}
			if req.ClusterHints == nil {
				if !clusterquery.SupportsRequest(req.Req) {
					break
				}

				req.ClusterHints = make(map[int64]*clusteringpb.SegmentSearchHints)
			}
			req.ClusterHints[task.Handle.ID()] = h
		}
	}
	req.FilterOnly = tasks[0].Options.GetFilterOnly()
	req.EnableExprCache = tasks[0].Options.GetEnableExprCache()
	return e.searchRunner.Search(ctx, collection, selected, req, e.serverID)
}

func (e *DirectSegmentTaskExecutor) Query(ctx context.Context, tasks []qnview.QNQuerySegmentTask) (*internalpb.RetrieveResults, error) {
	collection, selected, handles, err := queryExecutionScope(tasks)
	if err != nil {
		return nil, err
	}
	req := buildQNQueryRequest(tasks[0].Request, tasks[0].MVCC, handles)
	return e.queryRunner.Query(ctx, collection, selected, req, e.serverID)
}
