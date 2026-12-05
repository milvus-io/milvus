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
