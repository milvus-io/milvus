package datacoord

import (
	"context"

	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/views/coord/balancer"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// DataViewProvider exposes committed, immutable entries and exact-version references.
func (s *Server) DataViewProvider() balancer.DataViewProvider {
	return s.dataViewManager
}

// RefreshDataView synchronously publishes committed SegmentMeta mutations and
// returns the exact version that a serving QueryView must cover.
func (s *Server) RefreshDataView(ctx context.Context, collectionID int64) (*viewpb.DataVersion, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return nil, err
	}
	version, err := s.dataViewManager.RecomputeNow(ctx, collectionID, s.meta.LoadableProjection)
	if err != nil {
		return nil, err
	}
	if version == nil {
		return nil, s.missingDataViewError(ctx, collectionID)
	}
	return version, nil
}

func (s *Server) refreshImportDataView(ctx context.Context, collectionID int64) (dataview.DataViewRef, error) {
	if err := merr.CheckHealthy(s.GetStateCode()); err != nil {
		return nil, err
	}
	ref, err := s.dataViewManager.RecomputeNowWithRef(ctx, collectionID, s.meta.LoadableProjection)
	if err != nil || ref != nil {
		return ref, err
	}
	return nil, s.missingDataViewError(ctx, collectionID)
}

func (s *Server) missingDataViewError(ctx context.Context, collectionID int64) error {
	// A dropped collection has no publication obligation. Consult RootCoord
	// so this also works when a durable callback is replayed after recovery.
	dropped, err := s.collectionDropped(ctx, collectionID)
	if err != nil {
		return err
	}
	if dropped {
		return merr.WrapErrCollectionNotFound(collectionID)
	}
	return merr.WrapErrServiceNotReadyMsg("collection %d DataView is not published", collectionID)
}

// BroadcastDataViews uses the same manager for synchronous pins and exact recovery.
func (s *Server) BroadcastDataViews() broadcaster.DataViewSource {
	source := broadcaster.DataViewSource{
		DataViewRefProvider: s.dataViewManager,
		Refresh:             s.refreshBroadcastDataView,
	}
	if s.garbageCollector != nil {
		source.StopVersionGC = s.garbageCollector.StopDataViewGC
	}
	return source
}

func (s *Server) refreshBroadcastDataView(ctx context.Context, collectionID int64) (dataview.DataViewRef, error) {
	// A replicated shard may arrive before collection creation is published.
	coll := s.meta.GetCollection(collectionID)
	if coll != nil && (coll.IsRestoreFailed() || coll.IsDropped()) {
		// Pin only the existing view. Recomputing from partial copies would
		// publish uncommitted data and could block the shard ACK queue.
		return s.dataViewManager.Latest(ctx, collectionID)
	}
	if !coll.IsCreated() {
		return nil, merr.WrapErrServiceNotReadyMsg("waiting for collection %d publication before pinning DataView", collectionID)
	}
	return s.refreshImportDataView(ctx, collectionID)
}
