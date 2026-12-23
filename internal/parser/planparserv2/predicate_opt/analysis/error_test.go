package analysis

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Local categories must retain original typed causes while assigning system blame to internal failures.
func TestErrorCauses(t *testing.T) {
	for _, category := range []ErrorCategory{InvalidInput, IncompatibleTypes, Unsupported} {
		err := NewError(category, "analysis test", nil)
		require.Equal(t, category, err.Category())
		want := merr.ErrServiceInternal
		if category == Unsupported {
			want = merr.ErrServiceUnimplemented
		}
		require.ErrorIs(t, err, want)
	}
	cause := merr.WrapErrServiceInternalMsg("original")
	err := NewError(Unsupported, "context", cause)
	require.ErrorIs(t, err, cause)
	require.Contains(t, err.Error(), "original")
}
