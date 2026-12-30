package segcore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestUpdateGCConcurrentApplyAndRelease(t *testing.T) {
	// Simulate a worker already inside C.GCUpdates. A nil pointer makes the
	// Apply guard observable without issuing an unsafe call into C.
	s := &cSegmentImpl{id: 42}
	s.gcMu.Lock()
	locked := true
	defer func() {
		if locked {
			s.gcMu.Unlock()
		}
	}()
	update := &messagespb.UpdateMessageBody{
		PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
		Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{
			Value: &schemapb.UpdateLiteral_SetNull{SetNull: true},
		}}},
	}
	applied := make(chan error, 1)
	go func() { applied <- s.ApplyUpdates(t.Context(), 100, update) }()
	select {
	case err := <-applied:
		require.ErrorIs(t, err, merr.ErrSegmentNotLoaded)
	case <-time.After(5 * time.Second):
		t.Fatal("GC blocked Apply")
	}
	released := make(chan struct{})
	go func() {
		s.Release()
		close(released)
	}()
	// Release has taken the writer guard and must still wait for GC.
	require.Eventually(t, func() bool {
		if !s.applyMu.TryLock() {
			return true
		}
		s.applyMu.Unlock()
		return false
	}, 5*time.Second, time.Millisecond)
	select {
	case <-released:
		t.Fatal("released while GC was still active")
	default:
	}
	s.gcMu.Unlock()
	locked = false
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("Release did not finish")
	}
}
