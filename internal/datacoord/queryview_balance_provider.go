package datacoord

import (
	"context"

	"github.com/milvus-io/milvus/internal/dataview"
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

// PinLatest reconciles pending compactions under the collection DataView lock.
func (s *Server) PinLatest(ctx context.Context, collectionID int64) (*viewpb.DataVersion, func(), error) {
	// A restore can create a DataView before the restored data is published.
	if !s.meta.GetCollection(collectionID).IsCreated() {
		return nil, nil, merr.WrapErrServiceNotReadyMsg("collection %d is awaiting publication", collectionID)
	}
	ref, err := s.refreshImportDataView(ctx, collectionID)
	if err != nil {
		return nil, nil, err
	}
	return ref.Version(), ref.Deref, nil
}

// PinExact restores the reference before GC starts. A confirmed drop has no remaining data.
func (s *Server) PinExact(ctx context.Context, collectionID int64, version *viewpb.DataVersion) (func(), error) {
	ref, err := s.dataViewManager.Get(ctx, collectionID, version)
	if err != nil {
		return nil, err
	}
	if ref != nil {
		return ref.Deref, nil
	}
	dropped, err := s.collectionDropped(ctx, collectionID)
	if err != nil || dropped {
		return nil, err
	}
	return nil, merr.WrapErrDataIntegrityMsg("collection %d missing anchored DataView %v", collectionID, version)
}
