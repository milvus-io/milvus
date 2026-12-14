package datacoord

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/views/coord/balancer"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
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

// BroadcastDataViews binds ACK preparation and restart recovery to the same manager.
func (s *Server) BroadcastDataViews() broadcaster.DataViewSource {
	return broadcaster.DataViewSource{
		DataViewRefProvider: s.dataViewManager,
		Refresh:             s.refreshBroadcastDataView,
		CheckMissing:        s.checkMissingBroadcastDataView,
	}
}

func (s *Server) refreshBroadcastDataView(ctx context.Context, collectionID int64) (dataview.DataViewRef, error) {
	// A replica may still be installing historical segments during Restore.
	if !s.meta.GetCollection(collectionID).IsCreated() {
		return nil, merr.WrapErrServiceNotReadyMsg("waiting for collection %d publication before pinning DataView", collectionID)
	}
	return s.refreshImportDataView(ctx, collectionID)
}

func (s *Server) checkMissingBroadcastDataView(ctx context.Context, msg message.BroadcastMutableMessage, collectionID int64, version *viewpb.DataVersion) error {
	// AckAll can commit before its TOMBSTONE is durable. Only that same
	// snapshot generation can replay without reading the original shards.
	if msg.MessageTypeWithVersion() == message.MessageTypeCreateSnapshotV2 {
		h := message.MustAsBroadcastCreateSnapshotMessageV2(msg).Header()
		info, err := s.snapshotMeta.GetSnapshot(ctx, collectionID, h.Name)
		if err != nil && !errors.Is(err, merr.ErrSnapshotNotFound) {
			return err
		}
		if h.CollectionId == collectionID && h.SnapshotId != 0 && info.GetId() == h.SnapshotId && info.GetState() == datapb.SnapshotState_SnapshotStateCommitted {
			return nil
		}
		dropped, err := s.collectionDropped(ctx, collectionID)
		if err != nil || dropped {
			return err
		}
	}
	return merr.WrapErrDataIntegrityMsg("collection %d missing ACK DataView %v", collectionID, version)
}
