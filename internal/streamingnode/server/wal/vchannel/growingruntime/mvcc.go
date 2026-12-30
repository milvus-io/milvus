package growingruntime

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (r *Runtime) WaitMVCCVisible(ctx context.Context, growingTimetick uint64, transformTimetick uint64) error {
	if r == nil {
		return merr.WrapErrServiceInternalMsg("growing runtime is nil")
	}
	err := ctx.Err()
	if err == nil {
		_, err = r.growingWatermark.Wait(ctx, growingTimetick)
	}
	if err == nil {
		_, err = r.transformWatermark.Wait(ctx, transformTimetick)
	}
	if err == nil {
		err = ctx.Err()
	}
	// A zero budget or a deadline racing either notification still permits
	// an immediately visible RO read. Caller cancellation and runtime close win.
	if errors.Is(err, context.DeadlineExceeded) && snview.ROWaitExpired(ctx) && r.growingWatermark.Current() >= growingTimetick && r.transformWatermark.Current() >= transformTimetick {
		return nil
	}
	return err
}

func (r *Runtime) MayHaveVisibleGrowingSegments(dataVersion qviews.DataVersion, growingTimetick uint64, transformTimetick uint64, partitionIDs []int64) bool {
	if r == nil {
		return true
	}
	selectedPartitions := selectedPartitionSet(partitionIDs)

	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.growingWatermark.Current() < growingTimetick || r.transformWatermark.Current() < transformTimetick {
		return true
	}
	// Do not optimize an invalid partition request into a successful empty
	// result; handle acquisition must report the unloaded partition.
	for _, id := range partitionIDs {
		if !r.partitionLoaded(id) {
			return true
		}
	}
	for _, segmentID := range r.segmentIDs {
		segment := r.segments[segmentID]
		if segment == nil || !r.partitionLoaded(segment.partitionID) || !partitionSelected(selectedPartitions, segment.partitionID) {
			continue
		}
		segment.mu.Lock()
		candidate := segment.queryableAtLocked(dataVersion)
		segment.mu.Unlock()
		if candidate {
			return true
		}
	}
	return false
}

func (r *Runtime) markTimeTicks(growing, transform uint64) {
	r.transformWatermark.Advance(transform)
	if !r.growingWatermark.Advance(growing) || !r.hasPendingRelease.Load() {
		return
	}
	r.mu.Lock()
	segments := r.collectSegmentsToReleaseLocked()
	r.mu.Unlock()
	for _, segment := range segments {
		segment.release()
	}
}
