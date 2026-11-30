package testcases

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
)

func assertMixedRunningSearchBatch(t *testing.T, ctx context.Context, mc *client.Client, collection, retiredID string, vectors []entity.Vector) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	const reason = "go sdk mixed batch cancellation"
	const unknownID = "999999-to03zu-3a2"
	start := make(chan struct{})
	calls := make(map[string]<-chan error)
	for _, offset := range []int{1, 2} {
		expr := fmt.Sprintf("%s >= -%d", common.DefaultInt64FieldName, offset)
		finished := make(chan error, 1)
		calls[expr] = finished
		go func() {
			<-start
			_, err := mc.Search(ctx, client.NewSearchOption(collection, 10, vectors).
				WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
			finished <- err
		}()
	}
	close(start)

	var ids []string
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
		require.NoError(t, err)
		for _, node := range listed.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		ids = ids[:0]
		for _, row := range listed.Requests {
			if _, ok := calls[row.Expr]; ok {
				ids = append(ids, row.ID)
			}
		}
		if len(ids) == len(calls) {
			break
		}
		for expr, finished := range calls {
			select {
			case err := <-finished:
				t.Fatalf("Search %s finished before List captured both targets: %v", expr, err)
			default:
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Len(t, ids, len(calls))
	require.NotEqual(t, ids[0], ids[1])
	require.NotContains(t, ids, retiredID)

	result, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(ids[0], retiredID, unknownID, ids[1]).WithReason(reason))
	require.NoError(t, err)
	canceled := make([]string, 0, len(result.Canceled))
	for _, row := range result.Canceled {
		canceled = append(canceled, row.ID)
	}
	require.ElementsMatch(t, ids, canceled)
	require.ElementsMatch(t, []string{retiredID, unknownID}, result.NotFound)
	require.Empty(t, result.Undetermined)

	for expr, finished := range calls {
		select {
		case err := <-finished:
			var coded interface{ Code() int32 }
			require.Error(t, err, expr)
			require.True(t, errors.As(err, &coded), "Search error has no server code: %v", err)
			require.EqualValues(t, 3002, coded.Code())
			require.ErrorContains(t, err, reason)
		case <-ctx.Done():
			t.Fatalf("Canceled Search %s did not exit: %v", expr, ctx.Err())
		}
	}
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
	require.NoError(t, err)
	for _, row := range listed.Requests {
		require.NotContains(t, ids, row.ID)
	}
}
