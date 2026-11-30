//go:build running_requests_l3

package testcases

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestRunningRequestCancelRevocationPreservesGoList(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	admin := hp.CreateDefaultMilvusClient(ctx, t)
	account := hp.GetDefaultClientConfig()
	owner := account.Username
	if owner == "" {
		owner = hp.GetUser()
	}
	require.NotEmpty(t, owner, "configure the authenticated administrator username")

	suffix := common.GenRandomString("rr", 12)
	user, role, password := "user_"+suffix, "role_"+suffix, "Qa_"+suffix+"!"
	require.NoError(t, admin.CreateRole(ctx, client.NewCreateRoleOption(role)))
	t.Cleanup(func() { require.NoError(t, admin.DropRole(ctx, client.NewDropRoleOption(role))) })
	require.NoError(t, admin.CreateUser(ctx, client.NewCreateUserOption(user, password)))
	t.Cleanup(func() { require.NoError(t, admin.DropUser(ctx, client.NewDropUserOption(user))) })
	require.NoError(t, admin.GrantRole(ctx, client.NewGrantRoleOption(user, role)))
	t.Cleanup(func() { require.NoError(t, admin.RevokeRole(ctx, client.NewRevokeRoleOption(user, role))) })

	account.Username, account.Password, account.APIKey = user, password, user+":"+password
	operator := hp.CreateMilvusClient(ctx, t, account)
	missing := "unknown_" + suffix
	probeCancel := func() (*client.CancelRequestsResult, error) {
		return operator.CancelRequests(ctx, client.NewCancelRequestsOption(missing).WithUser(owner))
	}
	code := func(err error) int32 {
		var coded interface{ Code() int32 }
		if errors.As(err, &coded) {
			return coded.Code()
		}
		return 0
	}

	_, err := probeCancel()
	require.EqualValues(t, 1401, code(err), "expected cross-user denial with authorization enabled: %v", err)
	for _, privilege := range []string{"ListRunningRequests", "CancelRequests"} {
		require.NoError(t, admin.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(role, privilege, "*").WithDbName("*")))
	}
	t.Cleanup(func() {
		require.NoError(t, admin.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(role, "ListRunningRequests", "*").WithDbName("*")))
	})
	require.Eventually(t, func() bool {
		result, err := probeCancel()
		return err == nil && len(result.NotFound) == 1 && result.NotFound[0] == missing
	}, 30*time.Second, 250*time.Millisecond, "Cancel privilege did not propagate")
	require.NoError(t, admin.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(role, "CancelRequests", "*").WithDbName("*")))
	require.Eventually(t, func() bool {
		_, err := probeCancel()
		return code(err) == 1401
	}, 30*time.Second, 250*time.Millisecond, "Cancel privilege revocation did not propagate")

	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, admin, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	prepare.InsertData(ctx, t, admin, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
	prepare.FlushData(ctx, t, admin, schema.CollectionName)
	prepare.CreateIndex(ctx, t, admin, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, admin, hp.NewLoadParams(schema.CollectionName))

	searchCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	vectors := hp.GenSearchVectors(16384, common.DefaultDim, entity.FieldTypeFloatVector)
	go func() {
		_, err := admin.Search(searchCtx, client.NewSearchOption(schema.CollectionName, 10, vectors).
			WithFilter(fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)))
		done <- err
	}()

	var requestID string
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		list, err := operator.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
			WithCollectionName(schema.CollectionName).WithUser(owner))
		require.NoError(t, err)
		require.NotEmpty(t, list.NodeResults)
		for _, node := range list.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		if len(list.Requests) > 0 {
			require.Len(t, list.Requests, 1)
			require.Equal(t, owner, list.Requests[0].User)
			requestID = list.Requests[0].ID
			break
		}
		select {
		case ended := <-done:
			t.Fatalf("Search finished before Go List captured it: %v", ended)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.NotEmpty(t, requestID)

	_, err = operator.CancelRequests(ctx, client.NewCancelRequestsOption(requestID).WithUser(owner))
	require.EqualValues(t, 1401, code(err), err)
	result, err := admin.CancelRequests(ctx, client.NewCancelRequestsOption(requestID))
	require.NoError(t, err)
	require.Len(t, result.Canceled, 1)
	require.Equal(t, requestID, result.Canceled[0].ID)
	require.Empty(t, result.NotFound)
	require.Empty(t, result.Undetermined)
	select {
	case ended := <-done:
		require.EqualValues(t, 3002, code(ended), ended)
	case <-ctx.Done():
		t.Fatal("Search did not return after administrator cancellation")
	}
}
