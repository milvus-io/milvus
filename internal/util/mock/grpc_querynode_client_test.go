package mock

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEmptyQueryStreams(t *testing.T) {
	client := &GrpcQueryNodeClient{}
	query, err := client.QueryStream(t.Context(), nil)
	require.NoError(t, err)
	_, err = query.Recv()
	require.ErrorIs(t, err, io.EOF)

	segments, err := client.QueryStreamSegments(t.Context(), nil)
	require.NoError(t, err)
	_, err = segments.Recv()
	require.ErrorIs(t, err, io.EOF)
}
