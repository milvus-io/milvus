package syncutil

import (
	"container/heap"
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
)

var (
	ErrWatermarkClosed      = errors.New("watermark notifier closed")
	ErrWatermarkStalled     = errors.New("watermark stalled")
	watermarkMonotonicEpoch = time.Now()
)

// WatermarkNotifier wakes readers when a monotonic watermark reaches their
// target. Its zero value is ready for use. It must not be copied after use.
type WatermarkNotifier struct {
	noCopy noCopy

	value           atomic.Uint64
	minTarget       atomic.Uint64
	lastAdvanceNano atomic.Int64
	stallWaiters    atomic.Int64
	waiterCount     atomic.Int64
	closeErr        atomic.Pointer[error]

	closing    atomic.Bool
	publishers atomic.Int64

	mu      sync.Mutex
	buckets map[uint64]*watermarkBucket
	heap    watermarkHeap
}

type watermarkBucket struct {
	target uint64
	ch     chan struct{}
	refs   int64
	index  int
}

type watermarkHeap []*watermarkBucket

func (h watermarkHeap) Len() int           { return len(h) }
func (h watermarkHeap) Less(i, j int) bool { return h[i].target < h[j].target }
func (h watermarkHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *watermarkHeap) Push(x any) {
	b := x.(*watermarkBucket)
	b.index = len(*h)
	*h = append(*h, b)
}

func (h *watermarkHeap) Pop() any {
	last := len(*h) - 1
	b := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	b.index = -1
	return b
}

func NewWatermarkNotifier(initial uint64) *WatermarkNotifier {
	n := &WatermarkNotifier{}
	n.Advance(initial)
	return n
}

func (n *WatermarkNotifier) Current() uint64    { return n.value.Load() }
func (n *WatermarkNotifier) WaiterCount() int64 { return n.waiterCount.Load() }
func (n *WatermarkNotifier) Err() error {
	if p := n.closeErr.Load(); p != nil {
		return *p
	}
	return nil
}

// publish excludes late CAS operations from the terminal watermark. Close
// waits only for this atomic section, never for heap maintenance or wakeups.
func (n *WatermarkNotifier) publish(ts uint64) bool {
	if ts <= n.value.Load() || n.closing.Load() {
		return false
	}
	n.publishers.Add(1)
	published := false
	for old := n.value.Load(); ts > old && !n.closing.Load(); old = n.value.Load() {
		if n.value.CompareAndSwap(old, ts) {
			published = true
			break
		}
	}
	n.publishers.Add(-1)
	return published
}

// Advance publishes ts before checking the smallest registered target.
func (n *WatermarkNotifier) Advance(ts uint64) bool {
	if !n.publish(ts) {
		return false
	}
	if n.stallWaiters.Load() > 0 {
		now := time.Since(watermarkMonotonicEpoch).Nanoseconds()
		for prev := n.lastAdvanceNano.Load(); prev < now; prev = n.lastAdvanceNano.Load() {
			if n.lastAdvanceNano.CompareAndSwap(prev, now) {
				break
			}
		}
	}
	if minT := n.minTarget.Load(); minT == 0 || ts < minT {
		return true
	}

	var stackBuf [16]chan struct{}
	toWake := stackBuf[:0]
	n.mu.Lock()
	cur := n.value.Load()
	for len(n.heap) > 0 && n.heap[0].target <= cur {
		b := heap.Pop(&n.heap).(*watermarkBucket)
		delete(n.buckets, b.target)
		n.waiterCount.Add(-b.refs)
		toWake = append(toWake, b.ch)
	}
	n.updateMinLocked()
	n.mu.Unlock()
	for _, ch := range toWake {
		close(ch)
	}
	return true
}

func (n *WatermarkNotifier) updateMinLocked() {
	if len(n.heap) > 0 {
		n.minTarget.Store(n.heap[0].target)
		return
	}
	n.minTarget.Store(0)
	if cap(n.heap) > 64 {
		n.heap = nil
		n.buckets = nil
	}
}

func (n *WatermarkNotifier) Wait(ctx context.Context, target uint64) (uint64, error) {
	return n.WaitWithStallTimeout(ctx, target, 0)
}

// WaitWithStallTimeout allows sub-target advances to extend the deadline
// without waking the waiter. A nonpositive duration disables stall detection.
func (n *WatermarkNotifier) WaitWithStallTimeout(ctx context.Context, target uint64, stallTimeout time.Duration) (uint64, error) {
	if cur := n.value.Load(); cur >= target {
		return cur, nil
	}
	if n.Err() != nil {
		return n.result(target)
	}
	if err := ctx.Err(); err != nil {
		return n.value.Load(), err
	}
	n.mu.Lock()
	if err := n.Err(); err != nil {
		n.mu.Unlock()
		return n.result(target)
	}
	b := n.buckets[target]
	if b == nil {
		if n.buckets == nil {
			n.buckets = make(map[uint64]*watermarkBucket)
		}
		b = &watermarkBucket{target: target, ch: make(chan struct{})}
		heap.Push(&n.heap, b)
		n.buckets[target] = b
		n.minTarget.Store(n.heap[0].target)
	}
	b.refs++
	n.waiterCount.Add(1)
	// Publish both the target and interest in stall timing before sampling
	// value. An advance that missed either has already published its value.
	if stallTimeout > 0 {
		n.stallWaiters.Add(1)
	}
	lastObserved := n.value.Load()
	if lastObserved >= target {
		if stallTimeout > 0 {
			n.stallWaiters.Add(-1)
		}
		n.removeLocked(b)
		n.mu.Unlock()
		return lastObserved, nil
	}
	lastAdvSeen := n.lastAdvanceNano.Load()
	n.mu.Unlock()

	var timer *time.Timer
	var timeout <-chan time.Time
	if stallTimeout > 0 {
		defer n.stallWaiters.Add(-1)
		timer = time.NewTimer(stallTimeout)
		defer timer.Stop()
		timeout = timer.C
	}
	for {
		select {
		case <-b.ch:
			return n.result(target)
		case <-ctx.Done():
			n.cancel(b)
			return n.value.Load(), ctx.Err()
		case <-timeout:
			nowVal := n.value.Load()
			adv := n.lastAdvanceNano.Load()
			if nowVal >= target {
				n.cancel(b)
				return nowVal, nil
			}
			remaining := stallTimeout
			if nowVal > lastObserved && adv > lastAdvSeen {
				remaining -= time.Since(watermarkMonotonicEpoch) - time.Duration(adv)
			}
			if nowVal == lastObserved || remaining <= 0 {
				n.cancel(b)
				if err := ctx.Err(); err != nil {
					return nowVal, err
				}
				if n.Err() != nil {
					return n.result(target)
				}
				return nowVal, ErrWatermarkStalled
			}
			lastObserved, lastAdvSeen = nowVal, adv
			timer.Reset(remaining)
		}
	}
}

func (n *WatermarkNotifier) result(target uint64) (uint64, error) {
	cur := n.value.Load()
	if cur >= target {
		return cur, nil
	}
	return cur, n.Err()
}

func (n *WatermarkNotifier) cancel(b *watermarkBucket) {
	select {
	case <-b.ch:
		return
	default:
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if b.index >= 0 {
		n.removeLocked(b)
	}
}

func (n *WatermarkNotifier) removeLocked(b *watermarkBucket) {
	n.waiterCount.Add(-1)
	b.refs--
	if b.refs == 0 {
		heap.Remove(&n.heap, b.index)
		delete(n.buckets, b.target)
		n.updateMinLocked()
	}
}

// Close releases all outstanding waits. Targets already reached remain visible.
func (n *WatermarkNotifier) Close(err error) {
	n.mu.Lock()
	if n.closeErr.Load() != nil {
		n.mu.Unlock()
		return
	}
	if err == nil {
		err = ErrWatermarkClosed
	}
	n.closing.Store(true)
	for n.publishers.Load() != 0 {
		runtime.Gosched()
	}
	n.closeErr.Store(&err)
	buckets := n.heap
	for _, b := range buckets {
		b.index = -1
	}
	n.heap, n.buckets = nil, nil
	n.minTarget.Store(0)
	n.waiterCount.Store(0)
	n.mu.Unlock()
	for _, b := range buckets {
		close(b.ch)
	}
}
