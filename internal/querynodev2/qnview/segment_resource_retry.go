package qnview

import (
	"cmp"
	"slices"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const resourceRetryMaxDelay = 5 * time.Second

// A quiet admission window tolerates brief pressure. Competing loads extend it
// only up to a bounded admission retry window, never indefinitely. Neither
// window is a deadline on metadata, I/O or physical loading.
const (
	resourceCapacityRetryWindow   = 5 * time.Second
	resourceContentionRetryWindow = 30 * time.Second
)

func (b *segmentBinding) reservationNeedsReplanLocked(now time.Time, competing bool, err error) bool {
	reason := reservationFailureReason(err)
	if reason == viewpb.SegmentPerparingFailure_Unknown {
		b.capacityRejectedSince, b.capacityFirstRejected = time.Time{}, time.Time{}
		b.lastCapacityReason = viewpb.SegmentPerparingFailure_Unknown
		return false
	}
	b.lastCapacityReason = reason
	if b.capacityFirstRejected.IsZero() {
		b.capacityFirstRejected = now
	}
	if now.Sub(b.capacityFirstRejected) >= resourceContentionRetryWindow {
		return true
	}
	if competing {
		b.capacityRejectedSince = time.Time{}
		return false
	}

	if b.capacityRejectedSince.IsZero() {
		b.capacityRejectedSince = now
		return false
	}
	return now.Sub(b.capacityRejectedSince) >= resourceCapacityRetryWindow
}

// One binding can exhaust its window while other rejected bindings are still retrying.
func (v *viewResources) capacityFailuresLocked() []*viewpb.SegmentPerparingFailure {
	var failures []*viewpb.SegmentPerparingFailure
	for id, b := range v.bindings {
		if b.capacityFirstRejected.IsZero() || b.lastCapacityReason == viewpb.SegmentPerparingFailure_Unknown || b.prepared != nil {
			continue
		}
		failures = append(failures, &viewpb.SegmentPerparingFailure{SegmentId: id, Reason: b.lastCapacityReason})
	}
	slices.SortFunc(failures, func(a, b *viewpb.SegmentPerparingFailure) int {
		return cmp.Compare(a.SegmentId, b.SegmentId)
	})
	return failures
}

func reservationFailureReason(err error) viewpb.SegmentPerparingFailure_Reason {
	var admission interface {
		ResourceFailureReason() viewpb.SegmentPerparingFailure_Reason
	}
	if errors.As(err, &admission) && admission.ResourceFailureReason() != viewpb.SegmentPerparingFailure_Unknown {
		return admission.ResourceFailureReason()
	}
	switch {
	case errors.Is(err, merr.ErrServiceMemoryLimitExceeded):
		return viewpb.SegmentPerparingFailure_MemoryLimitExceeded
	case errors.Is(err, merr.ErrServiceDiskLimitExceeded):
		return viewpb.SegmentPerparingFailure_DiskLimitExceeded
	case errors.Is(err, merr.ErrSegmentRequestResourceFailed):
		return viewpb.SegmentPerparingFailure_ResourceReservationFailed
	default:
		return viewpb.SegmentPerparingFailure_Unknown
	}
}

func reservationHasCompeting(err error) bool {
	var admission interface {
		CompetingReservation() bool
	}
	if errors.As(err, &admission) {
		return admission.CompetingReservation()
	}
	// Admission checks without a competing-reservation snapshot (for example
	// eager Bloom-filter memory) use the bounded contention window rather than
	// assuming the node is quiet.
	return true
}

func newResourceRetryBackoff(initial time.Duration) *backoff.ExponentialBackOff {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = initial
	b.Multiplier = 2
	b.RandomizationFactor = 0.2
	b.MaxInterval = resourceRetryMaxDelay
	// Live requirements keep retrying until fulfilled or released.
	b.MaxElapsedTime = 0
	b.Reset()
	return b
}

func nextResourceRetryDelay(b *backoff.ExponentialBackOff) time.Duration {
	// MaxInterval limits the base interval, not the randomized delay.
	return min(b.NextBackOff(), resourceRetryMaxDelay)
}

func (b *segmentBinding) backoffLocked() {
	if b.retryBackoff == nil {
		b.retryBackoff = newResourceRetryBackoff(200 * time.Millisecond)
	}
	b.retryAfter = time.Now().Add(nextResourceRetryDelay(b.retryBackoff))
}

// Keep consumers of the same failed operation together so their next metadata fetch is shared.
func backoffBindingsLocked(consumers []*segmentBinding) {
	var retryAt time.Time
	for _, b := range consumers {
		if b.view.released || b.view.failed {
			continue
		}
		b.backoffLocked()
		if b.retryAfter.After(retryAt) {
			retryAt = b.retryAfter
		}
	}
	for _, b := range consumers {
		if !b.view.released && !b.view.failed {
			b.retryAfter = retryAt
		}
	}
}

func (b *segmentBinding) resetRetryLocked() {
	b.retryBackoff = nil
	b.retryAfter = time.Time{}
	b.capacityRejectedSince = time.Time{}
	b.capacityFirstRejected = time.Time{}
	b.lastCapacityReason = viewpb.SegmentPerparingFailure_Unknown
}
