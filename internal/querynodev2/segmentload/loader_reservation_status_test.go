package segmentload

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestReservationStatusPreservesAdmissionSnapshot(t *testing.T) {
	loader := newResourceTestLoader(t, false)
	var admission interface {
		ResourceFailureReason() viewpb.SegmentPerparingFailure_Reason
		CompetingReservation() bool
	}

	// Quiet node rejection reports no competing reservation.
	_, _, err := loader.pacer.admit(t.Context(), loader.duf, 1, &loadEstimate{MemorySize: 10000})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &admission)
	require.Equal(t, viewpb.SegmentPerparingFailure_MemoryLimitExceeded, admission.ResourceFailureReason())
	require.False(t, admission.CompetingReservation())

	// Competing memory reservation marks dynamic memory rejection as contended, not disk.
	active, _, err := loader.pacer.admit(t.Context(), loader.duf, 2, &loadEstimate{MemorySize: 100})
	require.NoError(t, err)
	defer active.Release()

	// Standalone peak within threshold, rejected only due to live usage + competing reservation.
	_, retry, err := loader.pacer.admit(t.Context(), loader.duf, 3, &loadEstimate{MemorySize: 750})
	require.True(t, retry)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &admission)
	require.Equal(t, viewpb.SegmentPerparingFailure_MemoryLimitExceeded, admission.ResourceFailureReason())
	require.True(t, admission.CompetingReservation())

	// Standalone oversized memory request still reports no competing reservation.
	_, retry, err = loader.pacer.admit(t.Context(), loader.duf, 4, &loadEstimate{MemorySize: 10000})
	require.False(t, retry)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &admission)
	require.Equal(t, viewpb.SegmentPerparingFailure_MemoryLimitExceeded, admission.ResourceFailureReason())
	require.False(t, admission.CompetingReservation())

	// Disk rejection without competing disk reservation reports no competing reservation.
	diskCap := paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
	_, _, err = loader.pacer.admit(t.Context(), loader.duf, 5, &loadEstimate{DiskSize: diskCap})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &admission)
	require.Equal(t, viewpb.SegmentPerparingFailure_DiskLimitExceeded, admission.ResourceFailureReason())
	require.False(t, admission.CompetingReservation())
}
