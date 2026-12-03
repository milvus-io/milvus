package qnview

import (
	"context"

	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"

	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var _ viewquery.TaskProvider = (*QNQueryViewHandler)(nil)

func (h *QNQueryViewHandler) AcquireSearchSegmentTasks(
	ctx context.Context,
	shardID qviews.ShardID,
	version qviews.QueryViewVersion,
	mvcc *viewpb.QueryPlanMVCC,
	req *internalpb.SearchRequest,
	selection *viewpb.SegmentSelection,
) (viewquery.SearchSegmentTasks, error) {
	leaseTimer := queryLease.Begin()
	lease, err := h.AcquireReadyView(ctx, shardID, version)
	leaseTimer.End(err)
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	if req.GetSchemaVersion() != lease.Meta.GetSchemaVersion() {
		return nil, viewerror.NewViewInvalidated("request schema %d does not match QueryView schema %d", req.GetSchemaVersion(), lease.Meta.GetSchemaVersion())
	}

	view := qviews.FilterSelectedSegments(filterQueryNodeViewByPartitions(lease.View, req.GetPartitionIDs()), selection)
	var before clusterquery.ProbeShape
	route := false
	if clusterquery.HasFieldBinding(view, req.GetFieldId()) {
		before, route = clusterquery.RequestProbeShape(req)
	}
	queryOptimizeTimer := queryOptimize.Begin()
	queryOptimizeErr := h.localOptimizer.OptimizeSearch(ctx, req)
	queryOptimizeTimer.End(queryOptimizeErr)
	if err := queryOptimizeErr; err != nil {
		return nil, err
	}
	key := qviews.QueryViewKey{ShardID: shardID, QueryViewVersion: version}
	queryVisibleTimer := queryVisible.Begin()
	queryVisibleErr := h.segMgr.WaitTransformVisible(ctx, key, mvcc.GetTransformingTimetick())
	queryVisibleTimer.End(queryVisibleErr)
	if err := queryVisibleErr; err != nil {
		return nil, err
	}
	handlesTimer := queryHandles.Begin()
	handles, err := h.segMgr.AcquireSealedSegmentHandles(ctx, key, view, mvcc.GetTransformingTimetick())
	handlesTimer.End(err)
	if err != nil {
		return nil, err
	}
	tasks := make([]QNSearchSegmentTask, len(handles))
	for i, handle := range handles {
		tasks[i] = QNSearchSegmentTask{Handle: handle, Request: req, MVCC: mvcc}
	}
	if route {
		if after, ok := clusterquery.RequestProbeShape(req); ok && after == before {
			bindSearchTaskHints(tasks, view, lease.Meta)
		}
	}
	return NewQNSearchSegmentTasks(tasks), nil
}

func bindSearchTaskHints(tasks []QNSearchSegmentTask, view *viewpb.QueryViewOfQueryNode, meta *viewpb.QueryViewMeta) {
	if len(tasks) == 0 {
		return
	}
	field := tasks[0].Request.GetFieldId()
	byID := make(map[int64]*QNSearchSegmentTask, len(tasks))
	for i := range tasks {
		byID[tasks[i].Handle.ID()] = &tasks[i]
	}
	for _, part := range view.GetPartitions() {
		for _, ref := range clusterquery.SelectSnapshotRefs(part.GetClusterStats(), meta.GetCollectionId(), meta.GetVchannel()) {
			if ref.GetScope().GetFieldId() != field || ref.GetScope().GetPartitionId() != part.GetPartitionId() {
				continue
			}
			for id, binding := range part.GetClusterSegments() {
				if t := byID[id]; t != nil && binding.GetClusterFieldId() == field && binding.GetClusterGroupId() > 0 {
					t.Binding, t.SnapshotVersion = binding, ref.GetVersion()
				}
			}
		}
	}
}

func (h *QNQueryViewHandler) AcquireQuerySegmentTasks(
	ctx context.Context,
	shardID qviews.ShardID,
	version qviews.QueryViewVersion,
	mvcc *viewpb.QueryPlanMVCC,
	req *internalpb.RetrieveRequest,
	selection *viewpb.SegmentSelection,
) (viewquery.QuerySegmentTasks, error) {
	leaseTimer := queryLease.Begin()
	lease, err := h.AcquireReadyView(ctx, shardID, version)
	leaseTimer.End(err)
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	if req.GetSchemaVersion() != lease.Meta.GetSchemaVersion() {
		return nil, viewerror.NewViewInvalidated("request schema %d does not match QueryView schema %d", req.GetSchemaVersion(), lease.Meta.GetSchemaVersion())
	}

	view := qviews.FilterSelectedSegments(filterQueryNodeViewByPartitions(lease.View, req.GetPartitionIDs()), selection)
	queryOptimizeTimer := queryOptimize.Begin()
	queryOptimizeErr := h.localOptimizer.OptimizeRetrieve(ctx, req)
	queryOptimizeTimer.End(queryOptimizeErr)
	if err := queryOptimizeErr; err != nil {
		return nil, err
	}
	key := qviews.QueryViewKey{ShardID: shardID, QueryViewVersion: version}
	queryVisibleTimer := queryVisible.Begin()
	queryVisibleErr := h.segMgr.WaitTransformVisible(ctx, key, mvcc.GetTransformingTimetick())
	queryVisibleTimer.End(queryVisibleErr)
	if err := queryVisibleErr; err != nil {
		return nil, err
	}
	handlesTimer := queryHandles.Begin()
	handles, err := h.segMgr.AcquireSealedSegmentHandles(ctx, key, view, mvcc.GetTransformingTimetick())
	handlesTimer.End(err)
	if err != nil {
		return nil, err
	}
	tasks := make([]QNQuerySegmentTask, 0, len(handles))
	for _, handle := range handles {
		tasks = append(tasks, QNQuerySegmentTask{
			Handle:  handle,
			Request: req,
			MVCC:    mvcc,
		})
	}
	return NewQNQuerySegmentTasks(tasks), nil
}

var (
	queryLease    = stage.New("queryNode", "query_acquire", "lease")
	queryOptimize = stage.New("queryNode", "query_acquire", "local_optimize")
	queryVisible  = stage.New("queryNode", "query_acquire", "visibility_wait")
	queryHandles  = stage.New("queryNode", "query_acquire", "segment_handles")
)
