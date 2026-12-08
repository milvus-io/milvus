package viewquery

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type QueryTaskRunner interface {
	Query(ctx context.Context, collection *segments.Collection, selected []segments.Segment, req *querypb.QueryRequest, serverID int64) (*internalpb.RetrieveResults, error)
}

type queryTaskRunner struct{ schedule ScheduleRead }

func (r queryTaskRunner) Query(ctx context.Context, collection *segments.Collection, selected []segments.Segment, req *querypb.QueryRequest, serverID int64) (*internalpb.RetrieveResults, error) {
	task := tasks.NewQueryTaskOnSegments(ctx, collection, selected, req, serverID)
	if err := r.schedule(task); err != nil {
		return nil, err
	}
	return task.Result(), nil
}
