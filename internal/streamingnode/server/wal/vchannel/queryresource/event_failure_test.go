package queryresource

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type eventApplyingModule struct {
	recordingModule
	apply func(context.Context, walview.VChannelResourceEvent) error
}

func (m *eventApplyingModule) ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	return m.apply(ctx, event)
}

func TestQueryRuntimeEventFailureByPublicationState(t *testing.T) {
	for name, cause := range map[string]error{
		"application": merr.ErrServiceInternal,
		"canceled":    context.Canceled,
		"deadline":    context.DeadlineExceeded,
	} {
		for _, ready := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "/initializing", true: "/ready"}[ready], func(t *testing.T) {
				before, after := &recordingModule{}, &recordingModule{}
				applied := 0
				failed := &eventApplyingModule{apply: func(context.Context, walview.VChannelResourceEvent) error {
					applied++
					return cause
				}}
				r := NewQueryRuntime(before, failed, after)
				defer r.Close()
				barrierReached := false
				batch := []walview.VChannelResourceEvent{
					{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1}},
					{Barrier: func() { barrierReached = true }},
					{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 2}},
				}
				if ready {
					require.NoError(t, r.Initialize(t.Context(), walview.VChannelWALView{}))
					// Feed one batch directly so the real drain's panic is observed
					// on the test goroutine, rather than crashing a dispatcher worker.
					r.pending = batch
					var panicValue any
					func() {
						defer func() { panicValue = recover() }()
						r.drainReady()
					}()
					panicErr, ok := panicValue.(error)
					require.True(t, ok, "live drain must panic with an error: %v", panicValue)
					require.ErrorIs(t, panicErr, cause)
				} else {
					r.Advance(qviews.DataVersion{StreamingVersion: 10})
					for _, event := range batch {
						require.True(t, r.ObserveEvent(t.Context(), event))
					}
					require.ErrorIs(t, r.Initialize(t.Context(), walview.VChannelWALView{}), cause)
					require.Equal(t, queryRuntimePreparing, r.state)
					require.Empty(t, before.advancedVersions())
					require.Empty(t, failed.advancedVersions())
					require.Empty(t, after.advancedVersions())
				}
				require.Equal(t, 1, applied)
				require.Equal(t, []int64{1}, before.segmentIDs(), "earlier modules may have partially applied the failed event")
				require.Empty(t, after.segmentIDs())
				require.False(t, barrierReached)
			})
		}
	}
}

func TestQueryRuntimeLiveDrainIgnoresPreparationCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var applicationContext context.Context
	module := &eventApplyingModule{apply: func(ctx context.Context, _ walview.VChannelResourceEvent) error {
		applicationContext = ctx
		return ctx.Err()
	}}
	r := NewQueryRuntime(module)
	defer r.Close()
	require.NoError(t, r.Initialize(ctx, walview.VChannelWALView{}))
	cancel()
	require.True(t, r.ObserveEvent(t.Context(), walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 1},
	}))
	require.NotNil(t, applicationContext)
	require.Nil(t, applicationContext.Done())
	require.NoError(t, applicationContext.Err())
}
