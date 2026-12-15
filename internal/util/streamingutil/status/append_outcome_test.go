package status

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestAppendOutcomeUnknownPreservesCause(t *testing.T) {
	for _, cause := range []error{context.Canceled, NewChannelFenced("p1"), NewUnknownError("response lost")} {
		err := errors.Wrap(MarkAppendOutcomeUnknown(cause), "produce")
		require.True(t, IsAppendOutcomeUnknown(err))
		require.ErrorIs(t, err, cause)
		require.False(t, IsAppendOutcomeUnknown(cause))
	}
	require.Nil(t, MarkAppendOutcomeUnknown(nil))
	require.False(t, IsAppendOutcomeUnknown(nil))
}

func TestAppendNotSubmittedPreservesCause(t *testing.T) {
	for _, cause := range []error{
		context.Canceled,
		context.DeadlineExceeded,
		NewChannelFenced("p1"),
		NewOnShutdownError("shutting down"),
		NewInner("producer recv arm is closed"),
	} {
		err := errors.Wrap(MarkAppendNotSubmitted(cause), "produce")
		require.True(t, IsAppendNotSubmitted(err))
		require.False(t, IsAppendOutcomeUnknown(err))
		require.ErrorIs(t, err, cause)
		require.Equal(t, cause.Error(), MarkAppendNotSubmitted(cause).Error())
		require.False(t, IsAppendNotSubmitted(cause))
	}
	require.True(t, IsCanceled(MarkAppendNotSubmitted(context.Canceled)))
	require.True(t, AsStreamingError(MarkAppendNotSubmitted(NewChannelFenced("p1"))).IsFenced())
	require.Nil(t, MarkAppendNotSubmitted(nil))
	require.False(t, IsAppendNotSubmitted(nil))
}
