//go:build running_requests_l3

package testcases

import (
	"context"
	"fmt"
	"os"
	"strings"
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

func TestGoRunningRequestSelfScopedCancellation(t *testing.T) {
	addresses := strings.Fields(os.Getenv("MILVUS_RUNNING_REQUEST_PROXY_URIS"))
	if len(addresses) == 0 {
		t.Skip("requires two direct authenticated Proxy endpoints")
	}
	require.Len(t, addresses, 2)
	require.NotEqual(t, addresses[0], addresses[1])

	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	cfg := hp.GetDefaultClientConfig()
	cfg.Address = addresses[0]
	admin := hp.CreateMilvusClient(ctx, t, cfg)
	suffix := common.GenRandomString("rr", 12)
	user, role, password := "user_"+suffix, "role_"+suffix, "Qa_"+suffix+"!"
	require.NoError(t, admin.CreateRole(ctx, client.NewCreateRoleOption(role)))
	t.Cleanup(func() { require.NoError(t, admin.DropRole(ctx, client.NewDropRoleOption(role))) })
	require.NoError(t, admin.CreateUser(ctx, client.NewCreateUserOption(user, password)))
	t.Cleanup(func() { require.NoError(t, admin.DropUser(ctx, client.NewDropUserOption(user))) })
	require.NoError(t, admin.GrantRole(ctx, client.NewGrantRoleOption(user, role)))
	t.Cleanup(func() { require.NoError(t, admin.RevokeRole(ctx, client.NewRevokeRoleOption(user, role))) })

	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, admin, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	name := schema.CollectionName
	prepare.InsertData(ctx, t, admin, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
	prepare.FlushData(ctx, t, admin, name)
	prepare.CreateIndex(ctx, t, admin, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, admin, hp.NewLoadParams(name))
	for _, privilege := range []string{"Search", "DescribeCollection"} {
		require.NoError(t, admin.GrantPrivilegeV2(ctx, client.NewGrantPrivilegeV2Option(role, privilege, name).WithDbName("default")))
		t.Cleanup(func() {
			require.NoError(t, admin.RevokePrivilegeV2(ctx, client.NewRevokePrivilegeV2Option(role, privilege, name).WithDbName("default")))
		})
	}
	cfg.Username, cfg.Password, cfg.APIKey = user, password, user+":"+password
	app := hp.CreateMilvusClient(ctx, t, cfg).Client
	managerConfig := cfg
	managerConfig.Address = addresses[1]
	manager := hp.CreateMilvusClient(ctx, t, managerConfig).Client

	vectors := hp.GenSearchVectors(16384, common.DefaultDim, entity.FieldTypeFloatVector)
	ownExpr := fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)
	otherExpr := fmt.Sprintf("%s >= -1", common.DefaultInt64FieldName)
	searchOption := func(expr string, data []entity.Vector) client.SearchOption {
		return client.NewSearchOption(name, 10, data).WithFilter(expr).WithConsistencyLevel(entity.ClStrong)
	}
	require.Eventually(t, func() bool {
		_, err := app.Search(ctx, searchOption(ownExpr, vectors[:1]))
		return err == nil
	}, 30*time.Second, 250*time.Millisecond, "Search or DescribeCollection privilege did not propagate")

	for _, mixed := range []bool{false, true} {
		caseName := "owner-only"
		if mixed {
			caseName = "mixed-owner-default-fields"
		}
		t.Run(caseName, func(t *testing.T) {
			queryCtx, stop := context.WithCancel(ctx)
			defer stop()
			type outcome struct {
				results []client.ResultSet
				err     error
			}
			start := func(app *client.Client, expr string) <-chan outcome {
				done := make(chan outcome, 1)
				go func() {
					results, err := app.Search(queryCtx, searchOption(expr, vectors))
					done <- outcome{results, err}
				}()
				return done
			}
			var other <-chan outcome
			var baseline []client.ResultSet
			if mixed {
				var err error
				baseline, err = admin.Search(ctx, searchOption(otherExpr, vectors))
				require.NoError(t, err)
				other = start(admin.Client, otherExpr)
			}
			own := start(app, ownExpr)
			option := client.NewListRunningRequestsOption().WithCollectionName(name)
			var ownID, otherID string
			for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
				ownID, otherID = "", ""
				visible, err := manager.ListRunningRequests(ctx, option)
				require.NoError(t, err)
				require.Len(t, visible.NodeResults, 2)
				for _, node := range visible.NodeResults {
					require.NoError(t, node.Err)
					require.False(t, node.Unimplemented)
				}
				for _, row := range visible.Requests {
					require.Equal(t, user, row.User)
					require.Equal(t, ownExpr, row.Expr)
					ownID = row.ID
				}
				if mixed {
					all, err := admin.ListRunningRequests(ctx, option)
					require.NoError(t, err)
					for _, row := range all.Requests {
						if row.Expr == otherExpr {
							otherID = row.ID
						}
					}
				}
				if ownID != "" && (!mixed || otherID != "") {
					break
				}
				select {
				case result := <-own:
					t.Fatalf("owner Search finished before List: %v", result.err)
				default:
				}
				select {
				case result := <-other:
					t.Fatalf("control Search finished before List: %v", result.err)
				default:
				}
				time.Sleep(20 * time.Millisecond)
			}
			require.NotEmpty(t, ownID)
			cancel := client.NewCancelRequestsOption(ownID).WithReason("self")
			if mixed {
				require.NotEmpty(t, otherID)
				cancel = client.NewCancelRequestsOption(ownID, otherID)
			}
			result, err := manager.CancelRequests(ctx, cancel)
			require.NoError(t, err)
			require.Len(t, result.Canceled, 1)
			require.Equal(t, ownID, result.Canceled[0].ID)
			require.Empty(t, result.Undetermined)
			if mixed {
				require.Equal(t, []string{otherID}, result.NotFound)
			} else {
				require.Empty(t, result.NotFound)
			}
			select {
			case response := <-own:
				var coded interface{ Code() int32 }
				require.True(t, errors.As(response.err, &coded))
				require.EqualValues(t, 3002, coded.Code())
				require.ErrorContains(t, response.err, "request canceled")
				if !mixed {
					require.ErrorContains(t, response.err, "self")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if mixed {
				select {
				case response := <-other:
					require.NoError(t, response.err)
					require.Len(t, response.results, len(baseline))
					for i, rows := range response.results {
						require.Equal(t, baseline[i].IDs, rows.IDs)
						require.Equal(t, baseline[i].Scores, rows.Scores)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			listed, err := admin.ListRunningRequests(ctx, option)
			require.NoError(t, err)
			require.Empty(t, listed.Requests)
		})
	}
}
