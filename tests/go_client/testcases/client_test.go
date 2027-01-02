package testcases

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/base"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

// test connect and close, connect again
func TestConnectClose(t *testing.T) {
	t.Parallel()

	// connect
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc, errConnect := base.NewMilvusClient(ctx, hp.GetDefaultClientConfig())
	common.CheckErr(t, errConnect, true)

	// verify that connect success
	listOpt := client.NewListCollectionOption()
	_, errList := mc.ListCollections(ctx, listOpt)
	common.CheckErr(t, errList, true)

	// close connect and verify
	err := mc.Close(ctx)
	common.CheckErr(t, err, true)
	_, errList2 := mc.ListCollections(ctx, listOpt)
	common.CheckErr(t, errList2, false, "service not ready[SDK=0]: not connected")

	// connect again
	mc, errConnect2 := base.NewMilvusClient(ctx, hp.GetDefaultClientConfig())
	common.CheckErr(t, errConnect2, true)
	_, errList3 := mc.ListCollections(ctx, listOpt)
	common.CheckErr(t, errList3, true)
}

func TestConnectInvalidAddr(t *testing.T) {
	t.Parallel()

	// TestClientWithDb covers an unknown database using valid credentials.
	for _, tc := range []struct{ name, address string }{
		{"unknown_host", "unreachable.invalid:19530"},
		{"host_only", "localhost"},
		{"port_only", "19530"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := hp.CreateContext(t, 5*time.Second)
			mc, err := client.New(ctx, &client.ClientConfig{Address: tc.address})
			if mc != nil {
				defer mc.Close(ctx)
			}
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}

func TestConnectInvalidCredentials(t *testing.T) {
	// Use the SDK directly so the test logger never records the CreateUser request.
	ctx := hp.CreateContext(t, 30*time.Second)
	admin, err := client.New(ctx, hp.GetDefaultClientConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })

	username := common.GenRandomString("connect", 12)
	password := rand.Text()
	require.NoError(t, admin.CreateUser(ctx, client.NewCreateUserOption(username, password)))
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, admin.DropUser(cleanupCtx, client.NewDropUserOption(username)))
	})

	missingUser := username + "_missing"
	users, err := admin.ListUsers(ctx, client.NewListUserOption())
	require.NoError(t, err)
	require.NotContains(t, users, missingUser)

	t.Run("valid_credentials", func(t *testing.T) {
		ctx := hp.CreateContext(t, 30*time.Second)
		mc, err := client.New(ctx, &client.ClientConfig{
			Address: hp.GetAddr(), DBName: common.DefaultDb, Username: username, Password: password,
		})
		require.NoError(t, err)
		defer mc.Close(ctx)
		user, err := mc.DescribeUser(ctx, client.NewDescribeUserOption(username))
		require.NoError(t, err)
		require.Equal(t, username, user.UserName)
	})

	// Start from empty credentials. The test helper would fill them with admin
	// credentials, and the SDK gives APIKey precedence over username/password.
	for _, tc := range []struct {
		name   string
		cfg    client.ClientConfig
		reason string
	}{
		{"unknown_user", client.ClientConfig{Username: missingUser, Password: password}, "username and password"},
		{"wrong_password", client.ClientConfig{Username: username, Password: password + "!"}, "username and password"},
		{"invalid_token", client.ClientConfig{APIKey: rand.Text()}, "api key"},
		{"missing_credentials", client.ClientConfig{}, "missing authorization in header"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := hp.CreateContext(t, 30*time.Second)
			tc.cfg.Address = hp.GetAddr()
			tc.cfg.DBName = common.DefaultDb
			mc, err := client.New(ctx, &tc.cfg)
			if mc != nil {
				defer mc.Close(ctx)
			}
			require.Equal(t, codes.Unauthenticated, status.Code(err))
			require.Contains(t, status.Convert(err).Message(), tc.reason)
		})
	}
}

// test connect repeatedly
func TestConnectRepeat(t *testing.T) {
	t.Parallel()

	// connect
	ctx := hp.CreateContext(t, time.Second*10)

	_, errConnect := base.NewMilvusClient(ctx, hp.GetDefaultClientConfig())
	common.CheckErr(t, errConnect, true)

	// connect again
	mc, errConnect2 := base.NewMilvusClient(ctx, hp.GetDefaultClientConfig())
	common.CheckErr(t, errConnect2, true)

	_, err := mc.ListCollections(ctx, client.NewListCollectionOption())
	common.CheckErr(t, err, true)
}

// test close repeatedly
func TestCloseRepeat(t *testing.T) {
	t.Parallel()

	// connect
	ctx := hp.CreateContext(t, time.Second*10)
	mc, errConnect2 := base.NewMilvusClient(ctx, hp.GetDefaultClientConfig())
	common.CheckErr(t, errConnect2, true)

	// close and again
	err := mc.Close(ctx)
	common.CheckErr(t, err, true)
	err = mc.Close(ctx)
	common.CheckErr(t, err, true)
}
