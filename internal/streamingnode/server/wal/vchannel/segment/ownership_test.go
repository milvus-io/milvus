package segment

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func TestL1PublicationClassifiesWALOwnership(t *testing.T) {
	for _, tc := range []struct {
		name              string
		err               error
		ignored, terminal bool
	}{
		{name: "channel retired", err: merr.WrapErrChannelNotFound("v1"), ignored: true},
		{name: "owner changed", err: merr.WrapErrChannelMisrouted("v1")},
		{name: "assignment unavailable", err: merr.WrapErrChannelNotAvailable("v1")},
		{name: "invalid request", err: merr.WrapErrParameterInvalid("v2", "v3"), terminal: true},
		{name: "lookup timed out", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coord := &coordStub{}
			patch := mockey.Mock((*coordStub).SaveBinlogPaths).Return(merr.Status(tc.err), nil).Build()
			defer patch.UnPatch()
			writer := NewSegmentLifecycleWriter(coord, 1)
			meta := newCommitL1SegmentTestMeta()
			_, commitErr := writer.CommitL1Segment(context.Background(), meta, 0, nil)
			persistErr := writer.PersistGrowingSegment(context.Background(), meta, nil, nil)
			for _, err := range []error{commitErr, persistErr} {
				if tc.ignored {
					require.NoError(t, err)
					continue
				}
				require.Error(t, err)
				require.Equal(t, merr.Code(tc.err), merr.Code(err))
				require.Equal(t, !tc.terminal, retry.IsRecoverable(err))
			}
		})
	}
}

func TestRecoveredFinalCommitRetriesUntilWriterConfirmed(t *testing.T) {
	confirmed := false
	calls := 0
	coord := &coordStub{saveBinlogPaths: func(_ context.Context, req *datapb.SaveBinlogPathsRequest) (*commonpb.Status, error) {
		calls++
		require.EqualValues(t, 2, req.GetBase().GetSourceID())
		require.EqualValues(t, 1, req.GetSegmentID())
		if !confirmed {
			return merr.Status(merr.WrapErrChannelMisrouted(req.GetChannel())), nil
		}
		return dataview.FlushResultStatus(&viewpb.DataVersion{StreamingVersion: 7}), nil
	}}
	meta := newCommitL1SegmentTestMeta()
	meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED
	view := newSegmentView(meta, 10, false, writeOnlyInsertBuffer{}, nil, runtimeConfig{
		lifecycle: NewSegmentLifecycleWriter(coord, 2), owner: testSegmentOwner{},
		runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}},
	})
	task := view.newRecoveredCommitL1SegmentTaskLocked(10)
	err := task.Execute(t.Context())
	require.True(t, errors.Is(err, nodescheduler.ErrDelay))
	require.NoError(t, view.unrecoverableErr())
	require.False(t, task.Done())
	confirmed = true
	require.NoError(t, task.Execute(t.Context()))
	require.True(t, task.Done())
	require.EqualValues(t, 7, view.AssignmentMeta().GetSealedAtDataVersion().GetStreamingVersion())
	require.Equal(t, 2, calls)
}
