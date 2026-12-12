package grpcproxy

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestInitViewQueryClientWithoutClusterHandles(t *testing.T) {
	host := &fakeViewQueryClientProxy{}
	server := &Server{proxy: host}
	require.ErrorIs(t, server.initViewQueryClient(host), merr.ErrServiceInternal)
	require.Nil(t, host.client)
	require.Nil(t, server.viewQueryClientClose)
	server.closeViewQueryClient()
}
