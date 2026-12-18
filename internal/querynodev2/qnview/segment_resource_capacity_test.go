package qnview

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReservationCapacityWindow(t *testing.T) {
	for _, err := range []error{merr.ErrServiceMemoryLimitExceeded, merr.ErrServiceDiskLimitExceeded, merr.ErrSegmentRequestResourceFailed} {
		t.Run(err.Error(), func(t *testing.T) {
			b := &segmentBinding{}
			now := time.Now()
			err = merr.Wrap(err, "admission")
			require.False(t, b.reservationNeedsReplanLocked(now, false, err))
			require.False(t, b.reservationNeedsReplanLocked(now.Add(resourceCapacityRetryWindow-time.Nanosecond), false, err))
			require.True(t, b.reservationNeedsReplanLocked(now.Add(resourceCapacityRetryWindow), false, err))
			// Competing reservations extend, but cannot permanently reset, retries.
			b.resetRetryLocked()
			require.False(t, b.reservationNeedsReplanLocked(now, true, err))
			require.True(t, b.reservationNeedsReplanLocked(now.Add(resourceContentionRetryWindow), true, err))
			require.Equal(t, reservationFailureReason(err), b.lastCapacityReason)
			b.resetRetryLocked()
			require.True(t, b.capacityRejectedSince.IsZero())
			require.True(t, b.capacityFirstRejected.IsZero())
			require.Equal(t, viewpb.SegmentPerparingFailure_Unknown, b.lastCapacityReason)
			require.False(t, b.reservationNeedsReplanLocked(now.Add(2*time.Hour), false, err))
			// Success and unrelated failures start a fresh admission window.
			for _, next := range []error{nil, merr.ErrServiceNotReady, context.Canceled} {
				require.False(t, b.reservationNeedsReplanLocked(now, false, next))
				require.True(t, b.capacityRejectedSince.IsZero())
				require.True(t, b.capacityFirstRejected.IsZero())
				require.Equal(t, viewpb.SegmentPerparingFailure_Unknown, b.lastCapacityReason)
				require.False(t, b.reservationNeedsReplanLocked(now, false, err))
			}
			b.resetRetryLocked()
			require.True(t, b.capacityRejectedSince.IsZero())
		})
	}
}

type competingCapacityError struct {
	error
	competing bool
}

func (e competingCapacityError) Unwrap() error              { return e.error }
func (e competingCapacityError) CompetingReservation() bool { return e.competing }

func TestCapacityFailureReportsAllRejectedBindings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mockey.PatchConvey("one quiet-window failure also reports a competing rejection", t, func() {
			f := setupResourceTest(t, nil)
			defer f.manager.Close()
			f.registerMock.UnPatch()
			mockey.Mock((*fakeTransformLogBuffer).RegisterSegment).Return(newFakeTransformRegistration(), nil).Build()
			f.loadMock.To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
				switch info.SegmentID {
				case 1000:
					return nil, competingCapacityError{error: merr.ErrServiceMemoryLimitExceeded, competing: true}
				case 1002:
					return nil, competingCapacityError{error: merr.ErrServiceDiskLimitExceeded}
				default:
					return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
				}
			})
			req := f.request(1, 1, 1)
			req.View.Partitions[0].SegmentIds = []int64{1002, 1001, 1000}
			req.View.Partitions[0].SegmentManifestVersions = []int64{1, 1, 1}
			sm := NewQNQueryViewStateMachine(req.Meta, req.View)
			reports := make(chan *viewpb.QueryViewOfShard, 3)
			req.OnUnrecoverable = func(failures ...*viewpb.SegmentPerparingFailure) {
				sm.OnUnrecoverable(failures...)
				reports <- sm.ConsumeReport()
			}
			f.manager.Acquire(req)
			synctest.Wait()
			require.EqualValues(t, 1, f.prepares.Load(), "1001 loaded and is waiting for catch-up")
			require.Empty(t, f.ready)
			require.Empty(t, reports)

			// Only 1002 can exhaust its window in this interval.
			time.Sleep(resourceCapacityRetryWindow + resourceRetryMaxDelay)
			synctest.Wait()
			require.Len(t, reports, 1)
			report := <-reports
			require.Equal(t, viewpb.QueryViewState_QueryViewStateUnrecoverable, report.Meta.State)
			require.Empty(t, f.ready)
			failures := report.QueryNode[0].FailedSegments
			require.Len(t, failures, 2)
			require.EqualValues(t, 1000, failures[0].SegmentId)
			require.Equal(t, viewpb.SegmentPerparingFailure_MemoryLimitExceeded, failures[0].Reason)
			require.EqualValues(t, 1002, failures[1].SegmentId)
			require.Equal(t, viewpb.SegmentPerparingFailure_DiskLimitExceeded, failures[1].Reason)
		})
	})
}

func TestSegmentResourceCapacityRecoversLocally(t *testing.T) {
	mockey.PatchConvey("brief contention recovers without another Acquire or failure report", t, func() {
		f := setupResourceTest(t, nil)
		var attempts atomic.Int32
		f.loadMock.To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
			if attempts.Add(1) <= 2 {
				return nil, competingCapacityError{error: merr.ErrServiceMemoryLimitExceeded, competing: true}
			}
			return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
		})
		var failures atomic.Int32
		req := f.request(1, 1, 1)
		req.OnUnrecoverable = func(...*viewpb.SegmentPerparingFailure) { failures.Add(1) }
		f.manager.Acquire(req)
		f.await(t, 1)
		require.EqualValues(t, 3, attempts.Load())
		require.Zero(t, failures.Load())
		f.drop(t, req)
	})
}

func TestSegmentResourcePersistentCapacityPreservesServingView(t *testing.T) {
	for _, tc := range []struct {
		err    error
		reason viewpb.SegmentPerparingFailure_Reason
	}{
		{merr.ErrServiceMemoryLimitExceeded, viewpb.SegmentPerparingFailure_MemoryLimitExceeded},
		{merr.ErrServiceDiskLimitExceeded, viewpb.SegmentPerparingFailure_DiskLimitExceeded},
		{merr.ErrSegmentRequestResourceFailed, viewpb.SegmentPerparingFailure_ResourceReservationFailed},
	} {
		capacityErr := tc.err
		t.Run(capacityErr.Error(), func(t *testing.T) {
			mockey.PatchConvey("only unmet preparation fails; the existing view remains queryable", t, func() {
				f := setupResourceTest(t, nil)
				old := f.acquire(1, 1, 1)
				f.await(t, 1)
				var attempts atomic.Int32
				f.prepareMock.To(func(_ *resourceTestLoader, _ context.Context, _ TransformSegment, _ segments.ReadState, _ CollectionRuntime, _ SegmentLoadInfoSnapshot) (segments.ReadState, error) {
					attempts.Add(1)
					return nil, competingCapacityError{error: capacityErr, competing: false}
				})
				type failureFact struct {
					segment int64
					reason  viewpb.SegmentPerparingFailure_Reason
				}
				failed := make(chan failureFact, 2)
				next := f.request(2, 1, 2)
				next.OnUnrecoverable = func(failures ...*viewpb.SegmentPerparingFailure) {
					for _, failure := range failures {
						failed <- failureFact{segment: failure.GetSegmentId(), reason: failure.GetReason()}
					}
				}
				f.manager.Acquire(next)
				select {
				case failure := <-failed:
					require.Equal(t, failureFact{segment: 1000, reason: tc.reason}, failure)
				case <-time.After(15 * time.Second):
					t.Fatal("persistent capacity rejection never reached the coordinator callback")
				}
				require.Greater(t, attempts.Load(), int32(1))
				require.Empty(t, failed)
				require.Empty(t, f.ready)
				handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), old.Key, old.View, 100)
				require.NoError(t, err)
				handles[0].Release()
				f.drop(t, next)
				f.drop(t, old)
			})
		})
	}
}

type dimensionedCapacityError struct{ error }

func (dimensionedCapacityError) ResourceFailureReason() viewpb.SegmentPerparingFailure_Reason {
	return viewpb.SegmentPerparingFailure_DiskLimitExceeded
}
func (e dimensionedCapacityError) Unwrap() error { return e.error }

func TestReservationCapacityDimensionSurvivesWrapping(t *testing.T) {
	err := merr.Wrap(dimensionedCapacityError{merr.ErrSegmentRequestResourceFailed}, "loader admission")
	require.Equal(t, viewpb.SegmentPerparingFailure_DiskLimitExceeded, reservationFailureReason(err))
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
}

// A successful outer reservation must not hide admission failures inside Load
// (eager Bloom filters) or PrepareReadState (native resource preparation).
func TestInnerAdmissionAfterSuccessfulReservation(t *testing.T) {
	for _, prepareRead := range []bool{false, true} {
		for _, persistent := range []bool{false, true} {
			name := "load"
			if prepareRead {
				name = "read-state"
			}
			if persistent {
				name += "/persistent"
			} else {
				name += "/transient"
			}
			t.Run(name, func(t *testing.T) {
				mockey.PatchConvey("inner admission shares the bounded window and preserves serving reads", t, func() {
					f := setupResourceTest(t, nil)
					old := f.acquire(1, 1, 1)
					f.await(t, 1)
					defer f.drop(t, old)
					var attempts atomic.Int32
					// Advance only the window's clock, keeping the real scheduler/backoff.
					var original func(*segmentBinding, time.Time, bool, error) bool
					mockey.Mock((*segmentBinding).reservationNeedsReplanLocked).Origin(&original).To(func(b *segmentBinding, now time.Time, competing bool, err error) bool {
						if err != nil {
							require.True(t, competing)
						}
						if persistent && attempts.Load() >= 3 {
							now = now.Add(resourceContentionRetryWindow)
						}
						return original(b, now, competing, err)
					}).Build()
					reject := func() error {
						attempt := attempts.Add(1)
						if persistent || attempt <= 2 {
							return merr.Wrap(merr.ErrSegmentRequestResourceFailed, "inner BF reservation")
						}
						return nil
					}
					if prepareRead {
						f.prepareMock.To(func(_ *resourceTestLoader, _ context.Context, _ TransformSegment, _ segments.ReadState, _ CollectionRuntime, snapshot SegmentLoadInfoSnapshot) (segments.ReadState, error) {
							if snapshot.LoadInfo.SegmentID == 1001 {
								if err := reject(); err != nil {
									return nil, err
								}
							}
							return &resourceTestRead{}, nil
						})
					} else {
						f.loadMock.To(func(_ *resourceTestLoader, _ context.Context, info *querypb.SegmentLoadInfo, _ CollectionRuntime) (TransformSegment, error) {
							if info.SegmentID == 1001 {
								if err := reject(); err != nil {
									return nil, err
								}
							}
							return &fakeTransformSegment{id: info.SegmentID, partitionID: info.PartitionID}, nil
						})
					}
					type failureFact struct {
						id     int64
						reason viewpb.SegmentPerparingFailure_Reason
					}
					failed := make(chan failureFact, 1)
					next := f.request(2, 1, 1)
					next.View.Partitions[0].SegmentIds = []int64{1000, 1001}
					next.View.Partitions[0].SegmentManifestVersions = []int64{1, 1}
					next.OnReady = func(ready map[int64][]int64) {
						for _, id := range ready[10] {
							if id == 1001 {
								f.ready <- 1
							}
						}
					}
					next.OnUnrecoverable = func(failures ...*viewpb.SegmentPerparingFailure) {
						for _, failure := range failures {
							failed <- failureFact{failure.GetSegmentId(), failure.GetReason()}
						}
					}
					f.manager.Acquire(next)
					defer f.drop(t, next)
					if persistent {
						select {
						case failure := <-failed:
							require.EqualValues(t, 1001, failure.id)
							require.Equal(t, viewpb.SegmentPerparingFailure_ResourceReservationFailed, failure.reason)
						case <-time.After(5 * time.Second):
							t.Fatal("inner admission never reached Unrecoverable")
						}
					} else {
						f.await(t, 1)
						require.Empty(t, failed)
					}
					require.EqualValues(t, 3, attempts.Load())
					handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), old.Key, old.View, 100)
					require.NoError(t, err)
					handles[0].Release()
				})
			})
		}
	}
}
