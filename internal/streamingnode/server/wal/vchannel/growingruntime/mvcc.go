package growingruntime

import (
	"context"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (r *Runtime) WaitMVCCVisible(ctx context.Context, growingTimetick uint64, transformTimetick uint64) error {
	if r == nil {
		return merr.WrapErrServiceInternalMsg("growing runtime is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := r.growingWatermark.Wait(ctx, growingTimetick); err != nil {
		return err
	}
	if _, err := r.transformWatermark.Wait(ctx, transformTimetick); err != nil {
		return err
	}
	return ctx.Err()
}

func (r *Runtime) WaitSplitSourceVisible(ctx context.Context, growingTimetick uint64) error {
	if r == nil {
		return merr.WrapErrServiceInternalMsg("growing runtime is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := r.splitSourceGrowingWatermark.Wait(ctx, growingTimetick); err != nil {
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

func (r *Runtime) markSplitSourceTimeTicks(growing, transform uint64) {
	advanceAtomicMax(&r.splitSourceTransformTimeTick, transform)
	advanced := advanceAtomicMax(&r.splitSourceGrowingTimeTick, growing)
	r.splitSourceGrowingWatermark.Advance(growing)
	if !advanced || !r.hasPendingRelease.Load() {
		return
	}
	r.mu.Lock()
	segments := r.collectSegmentsToReleaseLocked()
	r.mu.Unlock()
	for _, segment := range segments {
		segment.release()
	}
}

func advanceAtomicMax(dst *atomic.Uint64, next uint64) bool {
	for {
		cur := dst.Load()
		if next <= cur {
			return false
		}
		if dst.CompareAndSwap(cur, next) {
			return true
		}
	}
}
