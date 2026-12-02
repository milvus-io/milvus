package testcases

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
)

func checkRunningExpressionBoundaries(t *testing.T, ctx context.Context, mc *client.Client, collection string, proxyID int64, vectors []entity.Vector) {
	t.Helper()
	prefix := common.DefaultInt64FieldName + " >= 0"
	for _, tc := range []struct {
		name     string
		expr     string
		expected string
	}{
		{"255", fmt.Sprintf("%-255s", prefix), fmt.Sprintf("%-255s", prefix)},
		{"256", fmt.Sprintf("%-256s", prefix), fmt.Sprintf("%-256s", prefix)},
		{"257", fmt.Sprintf("%-257s", prefix), fmt.Sprintf("%-256s", prefix)},
	} {
		t.Run("expression-"+tc.name, func(t *testing.T) {
			checkRunningExpression(t, ctx, mc, collection, proxyID, vectors, tc.expr, tc.expected)
		})
	}
	for _, offset := range []int{254, 255} {
		t.Run(fmt.Sprintf("expression-utf8-at-%d", offset), func(t *testing.T) {
			before := fmt.Sprintf("%-*s", offset-1, prefix+" and ") + `"`
			expr := before + `你" == "你"`
			checkRunningExpression(t, ctx, mc, collection, proxyID, vectors, expr, before)
		})
	}
}

func checkRunningExpression(t *testing.T, ctx context.Context, mc *client.Client, collection string, proxyID int64, vectors []entity.Vector, expr, expected string) {
	t.Helper()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := mc.Search(ctx, client.NewSearchOption(collection, 10, vectors).WithFilter(expr))
		done <- err
	}()
	option := client.NewListRunningRequestsOption().WithCollectionName(collection)
	var id string
	for deadline := time.Now().Add(30 * time.Second); id == "" && time.Now().Before(deadline); {
		select {
		case err := <-done:
			t.Fatalf("search ended before expression was observed: %v", err)
		default:
		}
		result, err := mc.ListRunningRequests(ctx, option)
		require.NoError(t, err)
		for _, row := range result.Requests {
			if row.Type == "Search" && strings.HasPrefix(row.Expr, common.DefaultInt64FieldName) {
				require.Equal(t, expected, row.Expr)
				require.Equal(t, proxyID, row.ProxyID)
				id = row.ID
				break
			}
		}
		if id == "" {
			time.Sleep(10 * time.Millisecond)
		}
	}
	require.NotEmpty(t, id)
	reason := "expression boundary " + t.Name()
	canceled, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(id).WithReason(reason))
	require.NoError(t, err)
	require.Len(t, canceled.Canceled, 1)
	require.Equal(t, id, canceled.Canceled[0].ID)
	select {
	case err := <-done:
		var coded interface{ Code() int32 }
		require.True(t, errors.As(err, &coded))
		require.EqualValues(t, 3002, coded.Code())
		require.ErrorContains(t, err, reason)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	result, err := mc.ListRunningRequests(ctx, option)
	require.NoError(t, err)
	requireRunningRequestOwnerAnswer(t, result, proxyID)
	for _, row := range result.Requests {
		require.NotEqual(t, id, row.ID)
	}
}

func requireRunningRequestOwnerAnswer(t *testing.T, result *client.ListRunningRequestsResult, proxyID int64) {
	t.Helper()
	for _, node := range result.NodeResults {
		if node.NodeID == proxyID {
			require.NoError(t, node.Err, "owning Proxy %d", proxyID)
			require.False(t, node.Unimplemented, "owning Proxy %d", proxyID)
			return
		}
	}
	t.Fatalf("List did not include an outcome for owning Proxy %d", proxyID)
}
