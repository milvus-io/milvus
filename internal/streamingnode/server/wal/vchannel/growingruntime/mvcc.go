package growingruntime

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (r *Runtime) WaitMVCCVisible(ctx context.Context, growingTimetick uint64, transformTimetick uint64) error {
	return r.WaitMVCCVisibleUntil(ctx, ctx, growingTimetick, transformTimetick)
}

// WaitMVCCVisibleUntil limits blocking to waitCtx while ctx owns the read.
func (r *Runtime) WaitMVCCVisibleUntil(ctx, waitCtx context.Context, growingTimetick, transformTimetick uint64) error {
	if r == nil {
		return merr.WrapErrServiceInternalMsg("growing runtime is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := r.growingWatermark.Wait(waitCtx, growingTimetick)
	if err == nil {
		_, err = r.transformWatermark.Wait(waitCtx, transformTimetick)
	}
	if callerErr := ctx.Err(); callerErr != nil {
		return callerErr
	}
	// A satisfied watermark can outlive its notifier. Never serve a closed runtime.
	if closed := r.growingWatermark.Err(); closed != nil {
		return closed
	}
	if closed := r.transformWatermark.Err(); closed != nil {
		return closed
	}
	if err != nil && (!errors.Is(err, context.DeadlineExceeded) || r.growingWatermark.Current() < growingTimetick || r.transformWatermark.Current() < transformTimetick) {
		return err
	}
	return ctx.Err()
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
