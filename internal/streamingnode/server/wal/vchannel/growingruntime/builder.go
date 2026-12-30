package growingruntime

import (
	"cmp"
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type SnapshotBuilder struct{}

func (p SnapshotBuilder) NewRuntime() (*Runtime, error) {
	return newRuntime(), nil
}

func (r *Runtime) Prepare(ctx context.Context, view walview.VChannelWALView) error {
	if r == nil {
		return nil
	}
	if err := validateWALViewSnapshot(view); err != nil {
		return err
	}
	collection, err := newCollection(view)
	if err != nil {
		return err
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		if collection != nil {
			collection.Release()
		}
		return context.Canceled
	}
	r.collection = collection
	// Retain only the recapture hooks, not the snapshot payload and WAL tail.
	r.view = walview.VChannelWALView{
		CaptureQueryView:            view.CaptureQueryView,
		CaptureQueryViewWithContext: view.CaptureQueryViewWithContext,
		RuntimeContext:              view.RuntimeContext,
	}
	if view.PartitionIDs != nil {
		r.loadedPartitions = make(map[int64]struct{}, len(view.PartitionIDs))
		for _, id := range view.PartitionIDs {
			r.loadedPartitions[id] = struct{}{}
		}
	}
	r.mu.Unlock()

	prepared := false
	defer func() {
		if !prepared {
			r.Close()
		}
	}()
	if err := r.prepareSegments(ctx, view); err != nil {
		return err
	}
	prepared = true
	return nil
}

func (r *Runtime) prepareSegments(ctx context.Context, view walview.VChannelWALView) error {
	bindings := make(snapshotTextResources)
	defer bindings.close()
	schema := cmp.Or(view.WriteSchema, view.Schema)
	resources, err := bindings.acquire(ctx, schema)
	if err != nil {
		return err
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		if resources != nil {
			resources.Close()
		}
		return context.Canceled
	}
	r.writeSchema, r.writeResources = schema, resources
	collection := r.collection
	r.mu.Unlock()
	for _, visible := range view.SegmentSnapshot.Segments {
		if !r.partitionLoaded(visible.PartitionID) {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		visible.Schema = cmp.Or(visible.Schema, schema)
		resources, err := bindings.acquire(ctx, visible.Schema)
		if err != nil {
			return err
		}
		segment, err := newGrowingSegmentFromVisible(ctx, collection, visible, resources)
		if err != nil {
			return err
		}
		if !r.addSegment(segment) {
			segment.release()
			return context.Canceled
		}
	}
	for _, flushed := range view.SegmentSnapshot.FlushedSegments {
		if !r.partitionLoaded(flushed.PartitionID) {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		segment := newGrowingSegmentFromFlushed(collection, flushed)
		if !r.addSegment(segment) {
			segment.release()
			return context.Canceled
		}
	}
	deleteEntries, err := drainDeleteReplay(ctx, view)
	if err != nil {
		return err
	}
	for _, entry := range deleteEntries {
		if err := r.applyTransformLogEntry(ctx, entry); err != nil {
			return err
		}
	}
	r.markTimeTicks(view.BaseGrowingTimeTick, view.BaseTransformTimeTick)
	return nil
}

func newCollection(view walview.VChannelWALView) (*segcore.CCollection, error) {
	schema := cmp.Or(view.WriteSchema, view.Schema)
	if schema == nil {
		return nil, nil
	}
	req := &segcore.CreateCCollectionRequest{
		CollectionID:  view.CollectionID,
		Schema:        schema,
		LoadFieldList: loadFieldIDs(view.RequiredFields),
	}
	if len(view.IndexInfos) > 0 {
		indexMeta := segcore.ComposeCollectionIndexMeta(context.TODO(), view.IndexInfos, schema)
		if len(indexMeta.GetIndexMetas()) > 0 && indexMeta.GetMaxIndexRowCount() > 0 {
			req.IndexMeta = indexMeta
		}
	}
	return segcore.CreateCCollection(req)
}

func validateWALViewSnapshot(view walview.VChannelWALView) error {
	snapshot := view.SegmentSnapshot
	if snapshot.CollectionID != 0 && snapshot.CollectionID != view.CollectionID {
		return merr.WrapErrServiceInternalMsg(
			"wal view snapshot mismatch: view collection %d, snapshot collection %d",
			view.CollectionID,
			snapshot.CollectionID,
		)
	}
	if snapshot.VChannel != "" && snapshot.VChannel != view.VChannel {
		return merr.WrapErrServiceInternalMsg(
			"wal view snapshot mismatch: view vchannel %s, snapshot vchannel %s",
			view.VChannel,
			snapshot.VChannel,
		)
	}
	return nil
}
