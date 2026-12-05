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
	owners := make(map[int64]bool)
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
		require.NoError(t, err)
		for _, node := range listed.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		ids = ids[:0]
		clear(owners)
		for _, row := range listed.Requests {
			if _, ok := calls[row.Expr]; ok {
				ids = append(ids, row.ID)
				owners[row.ProxyID] = true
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
	for owner := range owners {
		requireRunningRequestOwnerAnswer(t, listed, owner)
	}
	for _, row := range listed.Requests {
		require.NotContains(t, ids, row.ID)
	}
}

// assertRunningSearchCancelIsolation checks two public requests with distinct
// filters. QueryNode merged-member isolation is covered by
// TestPruneCanceledDropsCanceledMember and TestPruneCanceledRegroupsWhenOwnerIsCanceled.
func assertRunningSearchCancelIsolation(t *testing.T, ctx context.Context, mc *client.Client, collection string, vectors []entity.Vector) {
	t.Helper()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	targetExpr := fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)
	controlExpr := fmt.Sprintf("%s >= -1", common.DefaultInt64FieldName)
	search := func(expr string) ([]client.ResultSet, error) {
		return mc.Search(ctx, client.NewSearchOption(collection, 10, vectors).
			WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
	}
	baseline, err := search(controlExpr)
	require.NoError(t, err)
	require.Len(t, baseline, len(vectors))
	type outcome struct {
		result []client.ResultSet
		err    error
	}
	start := make(chan struct{})
	calls := make(map[string]chan outcome, 2)
	for _, expr := range []string{targetExpr, controlExpr} {
		done := make(chan outcome, 1)
		calls[expr] = done
		go func() {
			<-start
			result, err := search(expr)
			done <- outcome{result, err}
		}()
	}
	close(start)

	option := client.NewListRunningRequestsOption().WithCollectionName(collection)
	list := func() []*entity.RunningRequest {
		result, err := mc.ListRunningRequests(ctx, option)
		require.NoError(t, err)
		require.NotEmpty(t, result.NodeResults)
		for _, node := range result.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		return result.Requests
	}
	ids := make(map[string]string, 2)
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		clear(ids)
		for _, row := range list() {
			if _, ok := calls[row.Expr]; ok {
				require.NotContains(t, ids, row.Expr)
				require.Equal(t, "Search", row.Type)
				ids[row.Expr] = row.ID
			}
		}
		for expr, done := range calls {
			select {
			case result := <-done:
				t.Fatalf("Search %s finished before cancellation: %v", expr, result.err)
			default:
			}
		}
		if len(ids) == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Len(t, ids, 2)
	require.NotEqual(t, ids[targetExpr], ids[controlExpr])
	const reason = "isolation"
	canceled, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(ids[targetExpr]).WithReason(reason))
	require.NoError(t, err)
	require.Len(t, canceled.Canceled, 1)
	require.Equal(t, ids[targetExpr], canceled.Canceled[0].ID)
	require.Empty(t, canceled.NotFound)
	require.Empty(t, canceled.Undetermined)

	select {
	case target := <-calls[targetExpr]:
		var coded interface{ Code() int32 }
		require.True(t, errors.As(target.err, &coded))
		require.EqualValues(t, 3002, coded.Code())
		require.ErrorContains(t, target.err, reason)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case control := <-calls[controlExpr]:
		require.NoError(t, control.err)
		require.Len(t, control.result, len(baseline))
		for i, hits := range control.result {
			require.Equal(t, baseline[i].IDs, hits.IDs)
			require.InDeltaSlice(t, baseline[i].Scores, hits.Scores, 1e-5)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, row := range list() {
		require.NotEqual(t, ids[targetExpr], row.ID)
		require.NotEqual(t, ids[controlExpr], row.ID)
	}
}
