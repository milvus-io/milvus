package testcases

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestNewGoSDKRunningRequestAPIsOnOldServer(t *testing.T) {
	uri := os.Getenv("MILVUS_RUNNING_REQUEST_OLD_SERVER_URI")
	if uri == "" {
		t.Skip("requires MILVUS_RUNNING_REQUEST_OLD_SERVER_URI pointing to a pre-feature server")
	}
	expected := os.Getenv("MILVUS_RUNNING_REQUEST_OLD_SERVER_VERSION")
	if expected == "" {
		expected = "3.0.6"
	}
	ctx := hp.CreateContext(t, time.Minute)
	config := hp.GetDefaultClientConfig()
	config.Address = uri
	mc := hp.CreateMilvusClient(ctx, t, config).Client
	version, err := mc.GetServerVersion(ctx, client.NewGetServerVersionOption())
	require.NoError(t, err)
	version, _, _ = strings.Cut(strings.TrimPrefix(version, "v"), "-")
	require.Equal(t, strings.TrimPrefix(expected, "v"), version)

	t.Run("list", func(t *testing.T) {
		_, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption())
		require.Equal(t, codes.Unimplemented, status.Code(err), err)
	})
	t.Run("cancel", func(t *testing.T) {
		_, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption("999-compat-unknown"))
		require.Equal(t, codes.Unimplemented, status.Code(err), err)
	})
	_, err = mc.ListCollections(ctx, client.NewListCollectionOption())
	require.NoError(t, err)
}
