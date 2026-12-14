package tasks

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ scheduler.Task = &QueryTask{}

func NewQueryTask(ctx context.Context,
	collection *segments.Collection,
	manager *segments.Manager,
	req *querypb.QueryRequest,
) *QueryTask {
	return newQueryTask(ctx, collection, manager, req, false)
}

func newQueryTask(ctx context.Context, collection *segments.Collection, manager *segments.Manager, req *querypb.QueryRequest, materialize bool) *QueryTask {
	ctx, span := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "schedule")
	return &QueryTask{
		Query:          execution.NewQuery(ctx, collection, req, materialize),
		segmentManager: manager,
		notifier:       make(chan error, 1),
		scheduleSpan:   span,
	}
}

// NewMaterializeTask is NewQueryTask for MaterializeSegments: the retrieve
// takes the Arrow path and the task replies with one Arrow batch
// (MaterializeResult) instead of Result (design doc 20261019 §4).
func NewMaterializeTask(ctx context.Context,
	collection *segments.Collection,
	manager *segments.Manager,
	req *querypb.QueryRequest,
) *QueryTask {
	return newQueryTask(ctx, collection, manager, req, true)
}

type QueryTask struct {
	*execution.Query
	segmentManager *segments.Manager
	selected       []segments.Segment
	notifier       chan error
	scheduleSpan   trace.Span
}

func (t *QueryTask) SearchResult() *internalpb.SearchResults {
	return nil
}

// NewQueryTaskOnSegments binds execution to the caller's pinned view.
func NewQueryTaskOnSegments(ctx context.Context, collection *segments.Collection, selected []segments.Segment, req *querypb.QueryRequest) *QueryTask {
	t := NewQueryTask(ctx, collection, nil, req)
	t.selected = selected
	return t
}

// Execute the task, only call once.
func (t *QueryTask) Execute() error {
	return t.execute(t.selected)
}

func (t *QueryTask) ExecuteOnSegments(selected []segments.Segment) error {
	if selected == nil {
		selected = []segments.Segment{}
	}
	return t.execute(selected)
}

func (t *QueryTask) execute(selected []segments.Segment) error {
	if t.scheduleSpan != nil {
		t.scheduleSpan.End()
	}
	return t.Query.Execute(t.segmentManager, selected)
}

func (t *QueryTask) PreExecute() error { return t.Prepare() }
func (t *QueryTask) IsGpuIndex() bool  { return false }

func (t *QueryTask) Done(err error) {
	t.notifier <- err
}

func (t *QueryTask) Wait() error {
	return <-t.notifier
}

func (t *QueryTask) NQ() int64 {
	return 1
}
