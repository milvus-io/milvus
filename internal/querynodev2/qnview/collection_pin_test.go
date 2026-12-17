package qnview

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type pinTestRead struct {
	resourceTestRead
	acquire func(context.Context) error
	release func()
}

func (r *pinTestRead) PinCache(ctx context.Context) error { return r.acquire(ctx) }
func (r *pinTestRead) ReleaseReadState()                  { r.release() }

func (r *pinTestRead) CachePinRelease() func() { return r.release }

func TestCollectionPinRevocation(t *testing.T) {
	original, successor := newViewCachePin(), newViewCachePin()
	var released atomic.Int32
	read := &pinTestRead{release: sync.OnceFunc(func() { released.Add(1) })}
	original.track(read)
	successor.track(read)
	successor.revoke()
	require.Eventually(t, func() bool { return released.Load() == 1 }, time.Second, time.Millisecond)
	original.revoke()
	read.ReleaseReadState()
	// A native pin can complete just after cancellation.
	late := &pinTestRead{release: sync.OnceFunc(func() { released.Add(1) })}
	successor.track(late)
	require.Eventually(t, func() bool { return released.Load() == 2 }, time.Second, time.Millisecond)
	successor.revoke()
}

func TestCollectionPinSharedPreparation(t *testing.T) {
	for _, finalDrop := range []bool{false, true} {
		name := "successor"
		if finalDrop {
			name = "last owner exits"
		}
		t.Run(name, func(t *testing.T) {
			mockey.PatchConvey("cache acquisition belongs to the segment resource", t, func() {
				f := setupResourceTest(t, nil)
				entered, resume, canceled := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var acquisitions, released atomic.Int32
				f.prepareMock.To(func(_ *resourceTestLoader, _ context.Context, _ TransformSegment, _ segments.ReadState, _ CollectionRuntime, _ SegmentLoadInfoSnapshot) (segments.ReadState, error) {
					return &pinTestRead{
						acquire: func(ctx context.Context) error {
							if acquisitions.Add(1) == 1 {
								close(entered)
								select {
								case <-ctx.Done():
									close(canceled)
									return ctx.Err()
								case <-resume:
								}
							}
							return nil
						},
						release: sync.OnceFunc(func() { released.Add(1) }),
					}, nil
				})
				acquire := func(version int64) AcquireSegments {
					req := f.request(version, 1, 1)
					req.Meta.Pin, req.pin = true, newViewCachePin()
					f.manager.Acquire(req)
					return req
				}
				first := acquire(1)
				awaitShutdown(t, entered)
				next := acquire(2)
				dropped := f.beginDrop(first)
				requireDropPending(t, dropped)
				require.Empty(t, canceled)
				if finalDrop {
					last := f.beginDrop(next)
					awaitShutdown(t, canceled)
					awaitShutdown(t, last)
					require.Empty(t, f.ready)
				} else {
					close(resume)
					f.await(t, 1)
					require.Zero(t, released.Load())
					f.drop(t, next)
				}
				awaitShutdown(t, dropped)
				require.EqualValues(t, 1, acquisitions.Load())
				require.EqualValues(t, 1, f.loads.Load())
				require.EqualValues(t, 1, released.Load())
				require.EqualValues(t, 1, f.releases.Load())
			})
		})
	}
}

func TestCollectionPinRejectsCapacityThenRewarms(t *testing.T) {
	mockey.PatchConvey("a failed cache reservation cannot publish a ready segment", t, func() {
		f := setupResourceTest(t, nil)
		var attempts, released atomic.Int32
		capacity := make(chan struct{})
		failed := make(chan error, 1)
		f.prepareMock.To(func(_ *resourceTestLoader, _ context.Context, _ TransformSegment, _ segments.ReadState, _ CollectionRuntime, _ SegmentLoadInfoSnapshot) (segments.ReadState, error) {
			return &pinTestRead{
				acquire: func(ctx context.Context) error {
					if attempts.Add(1) == 1 {
						return merr.ErrServiceDiskLimitExceeded
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-capacity:
						return nil
					}
				}, release: func() { released.Add(1) },
			}, nil
		})
		req := f.request(1, 1, 1)
		req.Meta.Pin = true
		req.OnPinError = func(err error) { failed <- err }
		f.manager.Acquire(req)
		select {
		case err := <-failed:
			require.ErrorIs(t, err, merr.ErrServiceDiskLimitExceeded)
		case <-time.After(3 * time.Second):
			t.Fatal("no capacity error")
		}
		require.Empty(t, f.ready)
		require.EqualValues(t, 1, released.Load())
		close(capacity)
		f.await(t, 1)
		successor := f.request(2, 2, 2)
		successor.Meta.Pin = true
		f.manager.Acquire(successor)
		f.await(t, 2)
		require.GreaterOrEqual(t, attempts.Load(), int32(3))
		f.drop(t, req)
		f.drop(t, successor)
		require.Eventually(t, func() bool { return released.Load() == attempts.Load() }, 3*time.Second, time.Millisecond)
	})
}
