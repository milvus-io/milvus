//go:build running_requests_l3 && running_requests_4am

package testcases

import (
	"context"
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

func TestGoFourAMPartialListAndCancel(t *testing.T) {
	marker := os.Getenv("MILVUS_TEST_MANAGEMENT_RPC_FAULT_FILE")
	if marker == "" {
		t.Skip("requires the 4am management-RPC fault image and its marker")
	}
	require.True(t, strings.HasPrefix(marker, "/tmp/fouram-management-rpc-"))
	require.NotContains(t, marker[5:], "/")
	pod := runningRequestCheckpointPod{
		namespace: os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_NAMESPACE"),
		name:      os.Getenv("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_POD"),
	}
	require.NotEmpty(t, pod.namespace)
	require.NotEmpty(t, pod.name)
	addresses := strings.Fields(os.Getenv("MILVUS_RUNNING_REQUEST_PROXY_URIS"))
	require.Len(t, addresses, 2)
	require.NotEqual(t, addresses[0], addresses[1])

	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	proxies := make([]*client.Client, 2)
	for i, address := range addresses {
		cfg := hp.GetDefaultClientConfig()
		cfg.Address = address
		proxies[i] = hp.CreateMilvusClient(ctx, t, cfg).Client
	}
	setup := hp.CreateDefaultMilvusClient(ctx, t)
	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, setup, hp.NewCreateCollectionParams(hp.Int64Vec),
		hp.TNewFieldsOption(), hp.TNewSchemaOption())
	name := schema.CollectionName
	prepare.InsertData(ctx, t, setup, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(100000))
	prepare.FlushData(ctx, t, setup, name)
	prepare.CreateIndex(ctx, t, setup, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, setup, hp.NewLoadParams(name))

	exprs := []string{common.DefaultInt64FieldName + " >= -1", common.DefaultInt64FieldName + " >= -2"}
	const nq, topK = 16384, 10
	vectors := make([]entity.Vector, nq)
	first := hp.GenSearchVectors(1, common.DefaultDim, entity.FieldTypeFloatVector)[0]
	for i := range vectors {
		vectors[i] = first
	}
	call := func(ctx context.Context, proxy int, data []entity.Vector) ([]client.ResultSet, error) {
		return proxies[proxy].Search(ctx, client.NewSearchOption(name, topK, data).
			WithFilter(exprs[proxy]).WithConsistencyLevel(entity.ClStrong))
	}
	baseline, err := call(ctx, 1, vectors[:1])
	require.NoError(t, err)
	require.Len(t, baseline, 1)
	require.Equal(t, topK, baseline[0].ResultCount)

	type outcome struct {
		rows []client.ResultSet
		err  error
	}
	callCtx, stop := context.WithCancel(ctx)
	defer stop()
	sent := [2]chan outcome{make(chan outcome, 1), make(chan outcome, 1)}
	for i := range sent {
		go func() {
			rows, err := call(callCtx, i, vectors)
			sent[i] <- outcome{rows, err}
		}()
	}
	a := proxies[0]
	list := func() *client.ListRunningRequestsResult {
		result, err := a.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(name))
		require.NoError(t, err)
		require.Len(t, result.NodeResults, 2)
		return result
	}
	var active []*entity.RunningRequest
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		result := list()
		for _, node := range result.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		active = result.Requests
		if len(active) == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Len(t, active, 2)
	byExpr := make(map[string]*entity.RunningRequest, 2)
	for _, row := range active {
		require.True(t, row.Cancellable)
		require.Equal(t, "Search", row.Type)
		byExpr[row.Expr] = row
	}
	require.Contains(t, byExpr, exprs[0])
	require.Contains(t, byExpr, exprs[1])
	target, control := byExpr[exprs[0]], byExpr[exprs[1]]
	require.NotEqual(t, target.ProxyID, control.ProxyID)

	verifyFault := func(nodes []entity.RequestNodeResult, method string) {
		require.Len(t, nodes, 2)
		seen := make(map[int64]bool, 2)
		for _, node := range nodes {
			require.False(t, node.Unimplemented)
			seen[node.NodeID] = true
			if node.NodeID == control.ProxyID {
				require.ErrorContains(t, node.Err, "fouram test: "+method+" fault")
			} else {
				require.Equal(t, target.ProxyID, node.NodeID)
				require.NoError(t, node.Err)
			}
		}
		require.Len(t, seen, 2)
	}

	output, err := pod.run(ctx, "sh", "-ec",
		`test "$MILVUS_TEST_MANAGEMENT_RPC_FAULT_FILE" = "$1"; umask 077; set -C; : > "$1"`, "fault", marker)
	require.NoError(t, err, output)
	t.Cleanup(func() {
		output, err := pod.run(context.Background(), "rm", "-f", "--", marker)
		require.NoError(t, err, output)
	})
	partial := list()
	verifyFault(partial.NodeResults, "ListLocalRunningRequests")
	require.Len(t, partial.Requests, 1)
	require.Equal(t, target.ID, partial.Requests[0].ID)
	reason := "go 4am partial cancel"
	canceled, err := a.CancelRequests(ctx, client.NewCancelRequestsOption(target.ID, control.ID).WithReason(reason))
	require.NoError(t, err)
	verifyFault(canceled.NodeResults, "CancelLocalRequests")
	require.Len(t, canceled.Canceled, 1)
	require.Equal(t, target.ID, canceled.Canceled[0].ID)
	require.Equal(t, []string{control.ID}, canceled.Undetermined)
	require.Empty(t, canceled.NotFound)
	output, err = pod.run(ctx, "rm", "-f", "--", marker)
	require.NoError(t, err, output)

	for _, node := range list().NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
	missing := "unknown_" + common.GenRandomString("rr", 12)
	recovered, err := a.CancelRequests(ctx, client.NewCancelRequestsOption(missing))
	require.NoError(t, err)
	require.Equal(t, []string{missing}, recovered.NotFound)
	require.Empty(t, recovered.Canceled)
	require.Empty(t, recovered.Undetermined)

	for i, result := range sent {
		select {
		case response := <-result:
			if i == 0 {
				var coded interface{ Code() int32 }
				require.ErrorContains(t, response.err, reason)
				require.True(t, errors.As(response.err, &coded))
				require.EqualValues(t, 3002, coded.Code())
			} else {
				require.NoError(t, response.err)
				require.Len(t, response.rows, nq)
				for _, hit := range response.rows {
					require.Equal(t, baseline[0].IDs, hit.IDs)
					require.InDeltaSlice(t, baseline[0].Scores, hit.Scores, 1e-5)
				}
			}
		case <-ctx.Done():
			t.Fatal("Search did not finish after partial cancellation")
		}
	}
	require.Empty(t, list().Requests)
}
