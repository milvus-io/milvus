package qvresource

import (
	"context"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/querynodev2/loadscheduler"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	qvtransformlogbuffer "github.com/milvus-io/milvus/internal/querynodev2/transformlogbuffer"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func NewQueryViewSegmentManager(ctx context.Context, manager *segments.Manager, loader segments.Loader, meta qnview.QueryViewLoadMetadataProvider, streams wal.TransformLogStreamManager, metadata qnview.SegmentLoadInfoProvider) *qnview.SegmentResourceManager {
	if manager == nil || loader == nil || meta == nil || streams == nil || metadata == nil {
		return nil
	}
	physicalLoader := realQVSegmentLoader{loader: loader, segmentManager: manager.Segment}
	nodeScheduler := nodescheduler.Get()
	collectionRuntime := newQueryViewCollectionRuntimeManager(meta, streaming.WAL().SchemaClient())
	physicalLoadScheduler := newPhysicalLoadScheduler()
	return qnview.NewSegmentResourceManager(ctx, nodeScheduler, physicalLoadScheduler, physicalLoader,
		metadata,
		qvtransformlogbuffer.NewConfigured(ctx, streams), collectionRuntime, packed.OpenLoadManifest)
}

func newPhysicalLoadScheduler() *loadscheduler.Scheduler {
	return loadscheduler.New(segments.GetLoadPool(), paramtable.Get().QueryNodeCfg.LoadMaxPendingPlans.GetAsInt)
}
