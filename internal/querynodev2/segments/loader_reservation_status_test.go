package segments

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
	_, err := loader.pacer.Admit(t.Context(), loader.duf, 1, &ResourceUsage{MemorySize: 10000})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &admission)
	require.False(t, admission.CompetingReservation())

	// Competing memory reservation marks memory rejection as contended, not disk.
	active, err := loader.pacer.Admit(t.Context(), loader.duf, 2, &ResourceUsage{MemorySize: 100})
	require.NoError(t, err)
	defer active.Release()

	_, err = loader.pacer.Admit(t.Context(), loader.duf, 3, &ResourceUsage{MemorySize: 10000})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &admission)
	require.True(t, admission.CompetingReservation())

	_, err = loader.pacer.Admit(t.Context(), loader.duf, 4, &ResourceUsage{DiskSize: paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()})
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.ErrorAs(t, err, &admission)
	require.False(t, admission.CompetingReservation())
}
