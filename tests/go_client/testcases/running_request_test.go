package testcases

import (
	"context"
	"fmt"
	"math"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	miniogo "github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"

	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

// TestCancelRequestsNotFound checks the answers that do not depend on timing:
// an id nobody holds is reported as not found,
// and a filter that matches nothing lists nothing while every proxy answers.
func TestCancelRequestsNotFound(t *testing.T) {
	t.Parallel()

	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	// an id of the right shape that no proxy issued
	const unknownID = "999999-to03zu-3a2"
	res, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(unknownID).WithReason("go sdk test"))
	common.CheckErr(t, err, true)
	require.Empty(t, res.Canceled)
	require.Equal(t, []string{unknownID}, res.NotFound)
	require.Empty(t, res.Undetermined)
	require.NotEmpty(t, res.NodeResults)
	for _, nr := range res.NodeResults {
		require.NoError(t, nr.Err, "proxy %d", nr.NodeID)
		require.False(t, nr.Unimplemented, "proxy %d", nr.NodeID)
	}

	list, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName("no_such_collection_"+common.GenRandomString("c", 6)))
	common.CheckErr(t, err, true)
	require.Empty(t, list.Requests)
	require.NotEmpty(t, list.NodeResults)
	for _, nr := range list.NodeResults {
		require.NoError(t, nr.Err, "proxy %d", nr.NodeID)
		require.False(t, nr.Unimplemented, "proxy %d", nr.NodeID)
	}
}

// TestListAndCancelRunningSearch runs a wide search in the background, finds
// it with ListRunningRequests, cancels it by id and checks that the search
// fails with the cancel reason.
func TestListAndCancelRunningSearch(t *testing.T) {
	t.Parallel()

	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	counter := &runningRequestSearchWireCounter{}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(counter))
	mc := hp.CreateMilvusClient(ctx, t, cfg)

	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, mc, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	prepare.InsertData(ctx, t, mc, hp.NewInsertParams(schema), hp.TNewDataOption().TWithNb(30_000))
	prepare.FlushData(ctx, t, mc, schema.CollectionName)
	prepare.CreateIndex(ctx, t, mc, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2)}))
	prepare.Load(ctx, t, mc, hp.NewLoadParams(schema.CollectionName))

	// A FLAT search over 30,000 rows with the maximum query count gives
	// List and Cancel time to observe the request.
	const nq = 16384
	const limit = 10
	reason := "go sdk cancel test-" + strings.Repeat("cancel", 2048) + "-end"
	vectors := hp.GenSearchVectors(nq, common.DefaultDim, entity.FieldTypeFloatVector)
	controlSearch := func() ([]client.ResultSet, error) {
		return mc.Search(ctx, client.NewSearchOption(schema.CollectionName, limit, vectors[:1]).
			WithFilter(fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)).
			WithConsistencyLevel(entity.ClStrong))
	}
	baseline, err := controlSearch()
	require.NoError(t, err)
	require.Len(t, baseline, 1)
	require.NoError(t, baseline[0].Err)
	require.Equal(t, limit, baseline[0].ResultCount)
	require.NotNil(t, baseline[0].IDs)
	require.Equal(t, limit, baseline[0].IDs.Len())
	require.Len(t, baseline[0].Scores, limit)
	before := counter.sent.Load()
	searchCtx, cancelSearch := context.WithCancel(ctx)
	defer cancelSearch()
	searchErr := make(chan error, 1)
	submitted := time.Now()
	traceID := client.NewClientRequestID()
	var firstListStart, firstListEnd time.Time
	go func() {
		_, err := mc.Search(client.WithClientRequestID(searchCtx, traceID), client.NewSearchOption(schema.CollectionName, limit, vectors).
			WithFilter(fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)).
			WithConsistencyLevel(entity.ClStrong))
		searchErr <- err
	}()

	var running *entity.RunningRequest
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for running == nil && time.Now().Before(deadline) {
		select {
		case err := <-searchErr:
			t.Fatalf("Search finished before List captured it: %v", err)
		default:
		}
		firstListStart = time.Now()
		list, err := mc.ListRunningRequests(listCtx, client.NewListRunningRequestsOption().WithCollectionName(schema.CollectionName))
		firstListEnd = time.Now()
		require.NoError(t, err)
		require.NotEmpty(t, list.NodeResults)
		for _, node := range list.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		for _, row := range list.Requests {
			if row.TraceID == traceID && row.State == "Running" {
				running = row
				break
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
	require.NotNil(t, running, "the search never showed up in ListRunningRequests")
	require.Equal(t, "Search", running.Type)
	require.Equal(t, schema.CollectionName, running.CollectionName)
	require.EqualValues(t, nq, running.NQ)
	require.EqualValues(t, limit, running.TopK)
	require.Contains(t, []string{"Queued", "Running"}, running.State)
	require.True(t, running.Cancellable)
	require.Regexp(t, `^\d+-[0-9a-z]+-[0-9a-z]+$`, running.ID)

	assertRunningSearchSnapshot(t, ctx, mc.Client, running, submitted, firstListStart, firstListEnd)
	assertRunningSearchFilters(t, ctx, mc.Client, running)

	const mismatchReason = "go sdk nonmatching owner cancellation"
	if operatorToken := os.Getenv("MILVUS_RUNNING_REQUEST_REST_OPERATOR_TOKEN"); operatorToken != "" {
		operatorCfg := hp.GetDefaultClientConfig()
		username, password, isPassword := strings.Cut(operatorToken, ":")
		operatorCfg.Username, operatorCfg.Password, operatorCfg.APIKey = "", "", ""
		if isPassword {
			operatorCfg.Username, operatorCfg.Password = username, password
		} else {
			operatorCfg.APIKey = operatorToken
		}
		privileged := hp.CreateMilvusClient(ctx, t, operatorCfg)
		assertRunningSearchWrongUserFilter(t, ctx, privileged.Client, running)
		mismatch, err := privileged.CancelRequests(ctx, client.NewCancelRequestsOption(running.ID).
			WithUser(running.User+"_nonmatching").WithReason(mismatchReason))
		require.NoError(t, err)
		requireRunningRequestOwnerAnswer(t, mismatch.NodeResults, running.ProxyID)
		require.Empty(t, mismatch.Canceled)
		require.Equal(t, []string{running.ID}, mismatch.NotFound)
		require.Empty(t, mismatch.Undetermined)
		stillRunning, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
			WithCollectionName(schema.CollectionName))
		require.NoError(t, err)
		requireRunningRequestOwnerAnswer(t, stillRunning.NodeResults, running.ProxyID)
		require.True(t, slices.ContainsFunc(stillRunning.Requests, func(row *entity.RunningRequest) bool {
			return row.ID == running.ID && row.User == running.User && row.State == "Running"
		}), "Search must remain running after Cancel with a nonmatching owner")
	}

	select {
	case err := <-searchErr:
		t.Fatalf("Search finished before the matching Cancel: %v", err)
	default:
	}
	res, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(running.ID).
		WithUser(running.User).WithReason(reason))
	common.CheckErr(t, err, true)
	if slices.Contains(res.NotFound, running.ID) {
		// Distinguish a missed cancellation window from a live request that
		// was incorrectly reported as missing. Both fail this lifecycle test.
		select {
		case err := <-searchErr:
			t.Fatalf("Search finished before Cancel: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("CancelRequests reported the id as not found, but the search is still running")
		}
	}
	requireRunningRequestOwnerAnswer(t, res.NodeResults, running.ProxyID)
	require.Len(t, res.Canceled, 1)
	snapshot := res.Canceled[0]
	require.Equal(t, running.ID, snapshot.ID)
	require.Equal(t, running.ProxyID, snapshot.ProxyID)
	require.Equal(t, traceID, snapshot.TraceID)
	require.Equal(t, "Running", snapshot.State)
	require.Empty(t, res.NotFound)
	require.Empty(t, res.Undetermined)

	select {
	case err := <-searchErr:
		require.Error(t, err, "the canceled search returned a result")
		var coded interface{ Code() int32 }
		require.True(t, errors.As(err, &coded), "Search error has no server code: %v", err)
		require.EqualValues(t, 3002, coded.Code())
		require.ErrorContains(t, err, reason)
		require.NotContains(t, err.Error(), mismatchReason, "the rejected Cancel must not affect the original Search")
	case <-time.After(60 * time.Second):
		t.Fatal("the search did not return within 60s of being canceled")
	}

	require.EqualValues(t, 1, counter.sent.Load()-before, "operator-canceled Search must not be retransmitted")

	// Match the Python lifecycle: check List once immediately after error 3002.
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(schema.CollectionName))
	require.NoError(t, err)
	requireRunningRequestOwnerAnswer(t, listed.NodeResults, running.ProxyID)
	for _, node := range listed.NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
	for _, request := range listed.Requests {
		require.NotEqual(t, running.ID, request.ID, "Canceled Search remains registered")
	}
	control, err := controlSearch()
	require.NoError(t, err)
	require.Len(t, control, 1)
	require.NoError(t, control[0].Err)
	require.Equal(t, limit, control[0].ResultCount)
	require.Equal(t, baseline[0].IDs, control[0].IDs)
	require.InDeltaSlice(t, baseline[0].Scores, control[0].Scores, 1e-5)

	// Canceling the same id again: it is gone, so it is reported as not found.
	again, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(running.ID))
	common.CheckErr(t, err, true)
	requireRunningRequestOwnerAnswer(t, again.NodeResults, running.ProxyID)
	require.Empty(t, again.Canceled)
	require.Equal(t, []string{running.ID}, again.NotFound)
	require.Empty(t, again.Undetermined)

	t.Run("mixed-batch", func(t *testing.T) {
		assertMixedRunningSearchBatch(t, ctx, mc.Client, schema.CollectionName, running.ID, vectors)
	})
	checkRunningExpressionBoundaries(t, ctx, mc.Client, schema.CollectionName, vectors)
	t.Run("cancel-isolates-control", func(t *testing.T) {
		assertRunningSearchCancelIsolation(t, ctx, mc.Client, schema.CollectionName, vectors, counter)
	})
}

// TestCancelRequestsEmptyIDs rejects empty/nil IDs before any management RPC.
func TestCancelRequestsEmptyIDs(t *testing.T) {
	t.Parallel()
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	var calls atomic.Int32
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if strings.HasSuffix(method, "/CancelRequests") {
				calls.Add(1)
			}
			return invoke(ctx, method, req, reply, cc, opts...)
		}))
	mc := hp.CreateMilvusClient(ctx, t, cfg)
	for _, ids := range [][]string{{}, nil} {
		_, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(ids...))
		require.Error(t, err)
		var coded interface{ Code() int32 }
		require.True(t, errors.As(err, &coded))
		require.EqualValues(t, 1101, coded.Code())
	}
	require.Zero(t, calls.Load(), "Invalid IDs issued a CancelRequests RPC")
}

func TestCancelRequestsUnknownIDBoundaries(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	for _, size := range []int{1, 1024} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			ids := make([]string, size)
			if size > 1 {
				prefix := common.GenRandomString("unknown_", 12)
				for i := range ids {
					ids[i] = fmt.Sprintf("%s_%d", prefix, i)
				}
			}
			result, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(ids...))
			require.NoError(t, err)
			require.NotEmpty(t, result.NodeResults)
			for _, node := range result.NodeResults {
				require.NoError(t, node.Err)
				require.False(t, node.Unimplemented)
			}
			require.ElementsMatch(t, ids, result.NotFound)
			require.Empty(t, result.Canceled)
			require.Empty(t, result.Undetermined)
		})
	}
}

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
	matched := make(map[string]bool, len(calls))
	targets := make(map[string]*entity.RunningRequest, len(calls))
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for time.Now().Before(deadline) {
		listed, err := mc.ListRunningRequests(listCtx, client.NewListRunningRequestsOption().WithCollectionName(collection))
		require.NoError(t, err)
		for _, node := range listed.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		ids = ids[:0]
		clear(targets)
		clear(matched)
		for _, row := range listed.Requests {
			if _, ok := calls[row.Expr]; ok {
				require.False(t, matched[row.Expr], "duplicate List row for %s", row.Expr)
				matched[row.Expr] = true
				ids = append(ids, row.ID)
				targets[row.ID] = row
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
	for expr, finished := range calls {
		select {
		case err := <-finished:
			t.Fatalf("Search %s finished before mixed batch Cancel: %v", expr, err)
		default:
		}
	}

	result, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(ids[0], retiredID, unknownID, ids[1]).WithReason(reason))
	require.NoError(t, err)
	canceled := make([]string, 0, len(result.Canceled))
	for _, row := range result.Canceled {
		original, ok := targets[row.ID]
		require.True(t, ok, "unexpected canceled request ID %q", row.ID)
		requireRunningRequestOwnerAnswer(t, result.NodeResults, original.ProxyID)
		require.Contains(t, []string{"Queued", "Running"}, row.State, "first cancellation of request %q", row.ID)
		require.Equal(t, original.ProxyID, row.ProxyID, "canceled request %q owner", row.ID)
		require.Equal(t, original.Expr, row.Expr, "canceled request %q filter", row.ID)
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
	for _, target := range targets {
		requireRunningRequestOwnerAnswer(t, listed.NodeResults, target.ProxyID)
	}
	require.Empty(t, listed.Requests, "test collection still has registered requests after batch Cancel")
}

// assertRunningSearchCancelIsolation checks two public requests with distinct
// filters. QueryNode merged-member isolation is covered by
// TestPruneCanceledDropsCanceledMember and TestPruneCanceledRegroupsWhenOwnerIsCanceled.
func assertRunningSearchCancelIsolation(t *testing.T, ctx context.Context, mc *client.Client, collection string, vectors []entity.Vector, counter *runningRequestSearchWireCounter) {
	t.Helper()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	const topK = 10
	targetExpr := fmt.Sprintf("%s %% 2 == 0", common.DefaultInt64FieldName)
	controlExpr := fmt.Sprintf("%s %% 2 == 1", common.DefaultInt64FieldName)
	search := func(expr string) ([]client.ResultSet, error) {
		return mc.Search(ctx, client.NewSearchOption(collection, topK, vectors).
			WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
	}
	baseline, err := search(controlExpr)
	require.NoError(t, err)
	require.Len(t, baseline, len(vectors))
	for _, hits := range baseline {
		require.NoError(t, hits.Err)
		require.NotNil(t, hits.IDs)
		require.Equal(t, topK, hits.IDs.Len())
		require.Len(t, hits.Scores, topK)
		for _, score := range hits.Scores {
			require.False(t, math.IsNaN(float64(score)) || math.IsInf(float64(score), 0),
				"control Search baseline returned a non-finite L2 score: %v", score)
		}
		for i := 0; i < topK; i++ {
			id, err := hits.IDs.GetAsInt64(i)
			require.NoError(t, err)
			require.EqualValues(t, 1, id%2, "control Search returned a non-odd primary key")
		}
	}
	before := counter.sent.Load()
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
	list := func(ctx context.Context) *client.ListRunningRequestsResult {
		result, err := mc.ListRunningRequests(ctx, option)
		require.NoError(t, err)
		require.NotEmpty(t, result.NodeResults)
		for _, node := range result.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		return result
	}
	ids := make(map[string]string, 2)
	owners := make(map[string]int64, 2)
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for time.Now().Before(deadline) {
		clear(ids)
		clear(owners)
		for _, row := range list(listCtx).Requests {
			if _, ok := calls[row.Expr]; ok {
				require.NotContains(t, ids, row.Expr)
				require.Equal(t, "Search", row.Type)
				ids[row.Expr] = row.ID
				owners[row.Expr] = row.ProxyID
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
	for _, expr := range []string{targetExpr, controlExpr} {
		select {
		case result := <-calls[expr]:
			t.Fatalf("Search %q completed before Cancel: %v", expr, result.err)
		default:
		}
	}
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
			require.NoError(t, hits.Err)
			require.Equal(t, baseline[i].IDs, hits.IDs)
			require.InDeltaSlice(t, baseline[i].Scores, hits.Scores, 1e-5)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.EqualValues(t, 2, counter.sent.Load()-before, "isolation must send exactly the target and control Search RPCs")
	listed := list(ctx)
	for _, owner := range owners {
		requireRunningRequestOwnerAnswer(t, listed.NodeResults, owner)
	}
	require.Empty(t, listed.Requests, "test collection still has registered requests after both searches ended")
}

func insertRunningRequestVectors(t *testing.T, ctx context.Context, app *client.Client, schema *entity.Schema, rowCount int) []entity.FloatVector {
	t.Helper()
	field := common.DefaultFloatVecFieldName
	options := hp.TNewColumnOptions()
	for _, name := range hp.GetAllFieldsName(*schema) {
		options = options.WithColumnOption(name, hp.TNewDataOption().TWithNb(rowCount).TWithStart(0))
	}
	columns, dynamic := hp.GenColumnsBasedSchema(schema, options)
	var expectedVectors []entity.FloatVector
	for _, data := range columns {
		if data.Name() == field {
			vectors, ok := data.(*column.ColumnFloatVector)
			require.True(t, ok)
			require.Len(t, vectors.Data(), rowCount)
			expectedVectors = vectors.Data()
		}
	}
	require.Len(t, expectedVectors, rowCount)
	inserted, err := app.Insert(ctx, client.NewColumnBasedInsertOption(schema.CollectionName).
		WithColumns(columns...).WithColumns(dynamic...))
	require.NoError(t, err)
	require.Equal(t, rowCount, inserted.IDs.Len())
	return expectedVectors
}

func TestCancelGoQueryAndHybridSearch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	queryCalls := &runningRequestSearchWireCounter{methods: []string{"/Query"}}
	hybridCalls := &runningRequestSearchWireCounter{methods: []string{"/HybridSearch"}}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(queryCalls), grpc.WithStatsHandler(hybridCalls))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	field := common.DefaultFloatVecFieldName
	expectedVectors := insertRunningRequestVectors(t, ctx, app.Client, schema, 30_000)
	prepare.FlushData(ctx, t, app, schema.CollectionName)
	prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		field: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))

	expr := fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)
	t.Run("Query", func(t *testing.T) {
		const queryLimit = 16384
		query := func(ctx context.Context, limit int) (client.ResultSet, error) {
			return app.Query(ctx, client.NewQueryOption(schema.CollectionName).WithFilter(expr).
				WithOutputFields(common.DefaultInt64FieldName, field).WithLimit(limit).
				WithConsistencyLevel(entity.ClStrong))
		}
		checkControl := func() {
			t.Helper()
			control, err := app.Query(ctx, client.NewQueryOption(schema.CollectionName).
				WithFilter(fmt.Sprintf("%s in [0, 1]", common.DefaultInt64FieldName)).
				WithOutputFields(common.DefaultInt64FieldName, field).WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			require.Equal(t, 2, control.ResultCount)
			primary := control.GetColumn(common.DefaultInt64FieldName)
			vectors, ok := control.GetColumn(field).(*column.ColumnFloatVector)
			require.True(t, ok)
			require.Len(t, vectors.Data(), control.ResultCount)
			ids := make([]int64, control.ResultCount)
			for i, vector := range vectors.Data() {
				ids[i], err = primary.GetAsInt64(i)
				require.NoError(t, err)
				require.Contains(t, []int64{0, 1}, ids[i])
				require.Equal(t, expectedVectors[ids[i]], vector, "wrong control vector for ID %d", ids[i])
			}
			require.ElementsMatch(t, []int64{0, 1}, ids)
		}
		checkControl()
		before := queryCalls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, schema.CollectionName, "Query", expr, 0, queryLimit, func(ctx context.Context) error {
			_, err := query(ctx, queryLimit)
			return err
		})
		require.EqualValues(t, 1, queryCalls.sent.Load()-before, "canceled Query was retransmitted")
		before = queryCalls.sent.Load()
		checkControl()
		require.EqualValues(t, 1, queryCalls.sent.Load()-before, "control Query must use its original RPC")
	})

	t.Run("HybridSearch", func(t *testing.T) {
		const nq, topK, rrfK = 4096, 10, 60
		vectors := hp.GenSearchVectors(nq, common.DefaultDim, entity.FieldTypeFloatVector)
		hybrid := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
			ann := client.NewAnnRequest(field, topK, inputs...).WithFilter(expr)
			return app.HybridSearch(ctx, client.NewHybridSearchOption(schema.CollectionName, topK, ann, ann).
				WithReranker(client.NewRRFReranker().WithK(rrfK)).WithConsistencyLevel(entity.ClStrong))
		}
		expected, err := app.Search(ctx, client.NewSearchOption(schema.CollectionName, topK, vectors[:1]).
			WithANNSField(field).WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Len(t, expected, 1)
		require.NoError(t, expected[0].Err)
		require.NotNil(t, expected[0].IDs)
		require.Equal(t, topK, expected[0].IDs.Len())
		checkFusion := func(results []client.ResultSet) {
			t.Helper()
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)
			require.Equal(t, topK, results[0].ResultCount)
			require.Len(t, results[0].Scores, topK)
			ids := results[0].IDs
			require.NotNil(t, ids)
			require.Equal(t, topK, ids.Len())
			seen := make(map[int64]struct{}, topK)
			for rank, score := range results[0].Scores {
				id, err := ids.GetAsInt64(rank)
				require.NoError(t, err)
				require.GreaterOrEqual(t, id, int64(0))
				require.Less(t, id, int64(len(expectedVectors)))
				expectedID, err := expected[0].IDs.GetAsInt64(rank)
				require.NoError(t, err)
				require.Equal(t, expectedID, id, "wrong HybridSearch primary key at rank %d", rank)
				require.NotContains(t, seen, id, "duplicate HybridSearch primary key at rank %d", rank)
				seen[id] = struct{}{}
				require.InDelta(t, 2.0/float64(rrfK+rank+1), score, 1e-6, "two-branch RRF score at rank %d", rank+1)
			}
		}
		baseline, err := hybrid(ctx, vectors[:1])
		require.NoError(t, err)
		checkFusion(baseline)
		before := hybridCalls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, schema.CollectionName, "HybridSearch", expr, 2*nq, topK, func(ctx context.Context) error {
			_, err := hybrid(ctx, vectors)
			return err
		})
		require.EqualValues(t, 1, hybridCalls.sent.Load()-before, "canceled HybridSearch was retransmitted")
		before = hybridCalls.sent.Load()
		control, err := hybrid(ctx, vectors[:1])
		require.NoError(t, err)
		require.EqualValues(t, 1, hybridCalls.sent.Load()-before, "control HybridSearch must use its original RPC")
		checkFusion(control)
		require.Equal(t, baseline[0].IDs, control[0].IDs)
		require.InDeltaSlice(t, baseline[0].Scores, control[0].Scores, 1e-5)
	})
}

func runningRequestsDatabase(t *testing.T) string {
	t.Helper()
	cfg := hp.GetDefaultClientConfig()
	if cfg.DBName != "" {
		return cfg.DBName
	}
	address := cfg.Address
	if !strings.HasPrefix(address, "http://") && !strings.HasPrefix(address, "https://") {
		address = "tcp://" + address
	}
	uri, err := url.Parse(address)
	require.NoError(t, err)
	if db := strings.TrimLeft(uri.Path, "/"); db != "" {
		return db
	}
	return "default"
}

func cancelGoDQL(t *testing.T, ctx context.Context, operator *client.Client, collection, kind, expr string, nq, topK int, call func(context.Context) error) {
	t.Helper()
	traceID := client.NewClientRequestID()
	callCtx, stop := context.WithCancel(client.WithClientRequestID(ctx, traceID))
	defer stop()
	finished := make(chan error, 1)
	go func() { finished <- call(callCtx) }()
	list := func(ctx context.Context) *client.ListRunningRequestsResult {
		result, err := operator.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
		require.NoError(t, err)
		require.NotEmpty(t, result.NodeResults)
		for _, node := range result.NodeResults {
			require.NoError(t, node.Err)
			require.False(t, node.Unimplemented)
		}
		return result
	}
	var row *entity.RunningRequest
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for time.Now().Before(deadline) {
		select {
		case err := <-finished:
			t.Fatalf("%s completed before List captured it: %v", kind, err)
		default:
		}
		listed := list(listCtx)
		records := listed.Requests
		if len(records) > 0 {
			require.Len(t, records, 1)
			row = records[0]
			requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.NotNil(t, row, "List did not capture %s", kind)
	require.Equal(t, traceID, row.TraceID)
	require.Equal(t, kind, row.Type)
	require.Equal(t, collection, row.CollectionName)
	require.Equal(t, expr, row.Expr)
	require.Positive(t, row.ProxyID)
	require.Equal(t, runningRequestsDatabase(t), row.DBName)
	require.NotEmpty(t, row.ClientAddr)
	require.False(t, row.StartTime.IsZero())
	require.GreaterOrEqual(t, row.Elapsed, time.Duration(0))
	require.GreaterOrEqual(t, row.Queued, time.Duration(0))
	require.LessOrEqual(t, row.Queued, row.Elapsed)
	require.Contains(t, []string{"Queued", "Running"}, row.State)
	for _, task := range row.TaskIDs {
		require.Positive(t, task)
	}
	require.True(t, row.Cancellable)
	if nq > 0 || kind == "Query" {
		require.EqualValues(t, nq, row.NQ)
	}
	if topK > 0 {
		require.EqualValues(t, topK, row.TopK)
	}

	select {
	case err := <-finished:
		t.Fatalf("%s completed before Cancel: %v", kind, err)
	default:
	}

	reason := "go dql cancellation " + common.GenRandomString("rr", 8) + "\n第二行取消原因"
	result, err := operator.CancelRequests(ctx, client.NewCancelRequestsOption(row.ID).WithReason(reason))
	require.NoError(t, err)
	requireRunningRequestOwnerAnswer(t, result.NodeResults, row.ProxyID)
	require.Len(t, result.Canceled, 1)
	require.Equal(t, row.ID, result.Canceled[0].ID)
	snapshot := result.Canceled[0]
	require.Contains(t, []string{"Queued", "Running"}, snapshot.State)
	require.Equal(t, row.ProxyID, snapshot.ProxyID)
	require.Equal(t, row.Type, snapshot.Type)
	require.Equal(t, row.DBName, snapshot.DBName)
	require.Equal(t, row.CollectionName, snapshot.CollectionName)
	require.Equal(t, row.User, snapshot.User)
	require.Equal(t, row.Expr, snapshot.Expr)
	require.Equal(t, row.NQ, snapshot.NQ)
	require.Equal(t, row.TopK, snapshot.TopK)
	require.Equal(t, row.StartTime, snapshot.StartTime)
	require.Equal(t, traceID, snapshot.TraceID)
	require.Subset(t, snapshot.TaskIDs, row.TaskIDs)
	require.Empty(t, result.NotFound)
	require.Empty(t, result.Undetermined)
	select {
	case err := <-finished:
		var coded interface{ Code() int32 }
		require.ErrorContains(t, err, reason)
		require.True(t, errors.As(err, &coded), "DQL error has no server code: %v", err)
		require.EqualValues(t, 3002, coded.Code())
	case <-time.After(60 * time.Second):
		t.Fatalf("%s did not exit after cancellation", kind)
	}
	listed := list(ctx)
	requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
	require.Empty(t, listed.Requests)
}

func TestCancelGoExternalSearchAndQuery(t *testing.T) {
	const dim, nq, rowsPerFile, files = 512, 16384, 4000, 10
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	calls := &runningRequestSearchWireCounter{methods: []string{"/Search", "/Query"}}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(calls))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	storeConfig := getMinIOConfig()
	store, err := newMinIOClient(storeConfig)
	require.NoError(t, err)
	exists, err := store.BucketExists(ctx, storeConfig.bucket)
	_, _, configured := inferGoSDKMinIOConfig()
	for _, name := range []string{"MINIO_ADDRESS", "MINIO_BUCKET", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_ROOT_PATH"} {
		configured = configured || os.Getenv(name) != ""
	}
	if !configured && (err != nil || !exists) {
		t.Skipf("Optional local MinIO bucket %q is unavailable", storeConfig.bucket)
	}
	require.NoError(t, err, "Cannot access MinIO bucket %q", storeConfig.bucket)
	require.True(t, exists, "MinIO bucket %q does not exist", storeConfig.bucket)

	name := common.GenRandomString("rr_external", 10)
	prefix := "external-e2e-test/" + name
	objects := make([]string, 0, files)
	collectionAttempted := false
	t.Cleanup(func() {
		if collectionAttempted {
			cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			require.NoError(t, app.DropCollection(cleanup, client.NewDropCollectionOption(name)),
				"retain Parquet objects if the external collection cannot be dropped")
			exists, err := app.HasCollection(cleanup, client.NewHasCollectionOption(name))
			require.NoError(t, err)
			require.False(t, exists, "retain Parquet objects while the external collection still exists")
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, key := range objects {
			if err := store.RemoveObject(cleanup, storeConfig.bucket, key, miniogo.RemoveObjectOptions{}); err != nil {
				t.Errorf("remove external test object %q: %v", key, err)
			}
		}
	})
	for i := 0; i < files; i++ {
		data, err := generateParquetBytes(externalDataSchemaBasic, rowsPerFile, int64(i*rowsPerFile), dim)
		require.NoError(t, err)
		key := fmt.Sprintf("%s/chunk-%d.parquet", prefix, i)
		objects = append(objects, key)
		uploadParquetToMinIO(ctx, t, store, storeConfig.bucket, key, data)
	}
	schema := entity.NewSchema().WithName(name).
		WithExternalSource(extTestURI(storeConfig, prefix)).WithExternalSpec(extTestSpec(storeConfig, "parquet")).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithExternalField("id")).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).
			WithDim(dim).WithExternalField("embedding"))
	collectionAttempted = true
	require.NoError(t, app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema)))
	refreshAndWait(ctx, t, app, name)
	idx, err := app.CreateIndex(ctx, client.NewCreateIndexOption(name, "embedding", index.NewFlatIndex(entity.L2)))
	require.NoError(t, err)
	require.NoError(t, idx.Await(ctx))
	load, err := app.LoadCollection(ctx, client.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))

	const expr = "id >= 0"
	vector := make(entity.FloatVector, dim)
	for i := range vector {
		vector[i] = float32(i) // The existing Parquet generator's vector for id=0.
	}
	t.Run("Search", func(t *testing.T) {
		input := make([]entity.Vector, nq)
		for i := range input {
			input[i] = vector
		}
		search := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
			return app.Search(ctx, client.NewSearchOption(name, 1, inputs).WithANNSField("embedding").
				WithFilter(expr).WithOutputFields("id"))
		}
		verify := func() int64 {
			results, err := search(ctx, input[:1])
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)
			require.Equal(t, 1, results[0].ResultCount)
			require.NotNil(t, results[0].IDs)
			require.Equal(t, 1, results[0].IDs.Len())
			virtualID, err := results[0].IDs.GetAsInt64(0)
			require.NoError(t, err)
			id, err := results[0].GetColumn("id").GetAsInt64(0)
			require.NoError(t, err)
			require.Zero(t, id)
			require.InDelta(t, 0.0, results[0].Scores[0], 1e-5)
			return virtualID
		}
		baselineID := verify()
		targetBefore := calls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, 1, func(ctx context.Context) error {
			_, err := search(ctx, input)
			return err
		})
		require.EqualValues(t, 1, calls.sent.Load()-targetBefore, "canceled external Search must use its original RPC")
		before := calls.sent.Load()
		require.Equal(t, baselineID, verify(), "virtual primary key changed after cancellation")
		require.EqualValues(t, 1, calls.sent.Load()-before, "external recovery Search must use its original RPC")
	})

	t.Run("Query", func(t *testing.T) {
		query := func(ctx context.Context, filter string, limit int) (client.ResultSet, error) {
			return app.Query(ctx, client.NewQueryOption(name).WithFilter(filter).WithLimit(limit).
				WithOutputFields("id", "embedding"))
		}
		const queryLimit, controlStart = 16000, 12000
		controlFilter := fmt.Sprintf("id >= %d and id < %d", controlStart, controlStart+queryLimit)
		verify := func() {
			result, err := query(ctx, controlFilter, queryLimit)
			require.NoError(t, err)
			require.Equal(t, queryLimit, result.ResultCount)
			ids, ok := result.GetColumn("id").(*column.ColumnInt64)
			require.True(t, ok)
			embeddings, ok := result.GetColumn("embedding").(*column.ColumnFloatVector)
			require.True(t, ok)
			require.Len(t, ids.Data(), queryLimit)
			require.Len(t, embeddings.Data(), queryLimit)
			seen := make([]bool, queryLimit)
			for i, id := range ids.Data() {
				require.True(t, id >= controlStart && id < controlStart+queryLimit, "unexpected external ID %d", id)
				require.False(t, seen[id-controlStart], "duplicate external ID %d", id)
				seen[id-controlStart] = true
				actual := embeddings.Data()[i]
				require.Len(t, actual, dim, "external ID %d", id)
				for d, value := range actual {
					// Match the Parquet generator's float64 arithmetic before storage as float32.
					if expected := float32(float64(id)*0.1 + float64(d)); value != expected {
						t.Fatalf("external ID %d dimension %d: got %g, want %g", id, d, value, expected)
					}
				}
			}
		}
		verify()
		targetBefore := calls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Query", expr, 0, queryLimit, func(ctx context.Context) error {
			_, err := query(ctx, expr, queryLimit)
			return err
		})
		require.EqualValues(t, 1, calls.sent.Load()-targetBefore, "canceled external Query must use its original RPC")
		before := calls.sent.Load()
		verify()
		require.EqualValues(t, 1, calls.sent.Load()-before, "external recovery Query must use its original RPC")
	})
}

func TestCancelGoSearchOnSpecializedIndexes(t *testing.T) {
	const nq, topK, rows = 16384, 10, 100000
	tests := []struct {
		name       string
		fields     hp.CollectionFieldsType
		field      string
		vectorType entity.FieldType
		index      index.Index
		params     index.AnnParam
	}{
		{
			"ivf-flat", hp.Int64Vec, common.DefaultFloatVecFieldName, entity.FieldTypeFloatVector,
			index.NewIvfFlatIndex(entity.L2, 128), index.NewIvfAnnParam(128),
		},
		{
			"binary", hp.VarcharBinary, common.DefaultBinaryVecFieldName, entity.FieldTypeBinaryVector,
			index.NewBinFlatIndex(entity.HAMMING), nil,
		},
		{
			"sparse", hp.Int64VarcharSparseVec, common.DefaultSparseVecFieldName, entity.FieldTypeSparseVector,
			index.NewSparseInvertedIndex(entity.IP, 0), nil,
		},
		{
			"bm25", hp.FullTextSearch, common.DefaultTextSparseVecFieldName, entity.FieldTypeNone,
			index.NewSparseInvertedIndex(entity.BM25, 0), nil,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			counter := &runningRequestSearchWireCounter{}
			cfg := hp.GetDefaultClientConfig()
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(counter))
			app := hp.CreateMilvusClient(ctx, t, cfg)
			operator := hp.CreateDefaultMilvusClient(ctx, t)
			fields := hp.TNewFieldsOption()
			schemaOptions := hp.TNewSchemaOption()
			insert := hp.TNewDataOption().TWithNb(rows)
			if test.name == "bm25" {
				fields.TWithAnalyzerParams(map[string]any{"tokenizer": "standard"})
				schemaOptions.TWithFunction(hp.TNewBM25Function(common.DefaultTextFieldName, test.field))
				texts := make([]string, rows)
				for i := range texts {
					if i%2 == 0 {
						texts[i] = "running request cancellation"
					} else {
						texts[i] = "running request cancellation search"
					}
				}
				insert.TWithTextData(texts)
			}
			prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app,
				hp.NewCreateCollectionParams(test.fields), fields, schemaOptions)
			prepare.InsertData(ctx, t, app, hp.NewInsertParams(schema), insert)
			prepare.FlushData(ctx, t, app, schema.CollectionName)
			prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).
				TWithFieldIndex(map[string]index.Index{test.field: test.index}))
			prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))

			var query entity.Vector
			if test.name == "bm25" {
				query = entity.Text("running request cancellation")
			} else {
				query = hp.GenSearchVectors(1, common.DefaultDim, test.vectorType)[0]
			}
			vectors := make([]entity.Vector, nq)
			for i := range vectors {
				vectors[i] = query
			}

			search := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
				opt := client.NewSearchOption(schema.CollectionName, topK, inputs).
					WithANNSField(test.field).WithConsistencyLevel(entity.ClStrong)
				if test.params != nil {
					opt.WithAnnParam(test.params)
				}
				return app.Search(ctx, opt)
			}
			checkScores := func(scores []float32) {
				t.Helper()
				require.Len(t, scores, topK)
				for _, score := range scores {
					require.False(t, math.IsNaN(float64(score)) || math.IsInf(float64(score), 0),
						"indexed Search returned non-finite score: %v", score)
				}
			}
			baseline, err := search(ctx, vectors[:1])
			require.NoError(t, err)
			require.Len(t, baseline, 1)
			require.NoError(t, baseline[0].Err)
			require.Equal(t, topK, baseline[0].ResultCount)
			checkScores(baseline[0].Scores)
			require.NotNil(t, baseline[0].IDs)
			require.Equal(t, topK, baseline[0].IDs.Len())
			baselineIDs := make(map[any]float32, topK)
			for i := 0; i < topK; i++ {
				id, err := baseline[0].IDs.Get(i)
				require.NoError(t, err)
				baselineIDs[id] = baseline[0].Scores[i]
			}
			require.Len(t, baselineIDs, topK, "baseline must contain distinct primary keys")

			before := counter.sent.Load()
			cancelGoDQL(t, ctx, operator.Client, schema.CollectionName, "Search", "", nq, topK, func(ctx context.Context) error {
				_, err := search(ctx, vectors)
				return err
			})

			require.EqualValues(t, 1, counter.sent.Load()-before, "canceled indexed Search must use its original RPC")
			before = counter.sent.Load()
			actual, err := search(ctx, vectors[:1])
			require.NoError(t, err)
			require.EqualValues(t, 1, counter.sent.Load()-before, "control indexed Search must use its original RPC")
			require.Len(t, actual, 1)
			require.NoError(t, actual[0].Err)
			require.Equal(t, topK, actual[0].ResultCount)
			checkScores(actual[0].Scores)
			require.NotNil(t, actual[0].IDs)
			require.Equal(t, topK, actual[0].IDs.Len())
			require.InDeltaSlice(t, baseline[0].Scores, actual[0].Scores, 1e-5)
			// Binary and text scores can tie. Verify unique IDs and keep
			// every baseline hit whose score is better than the cutoff.
			actualIDs := make(map[any]float32, topK)
			for i := 0; i < topK; i++ {
				id, err := actual[0].IDs.Get(i)
				require.NoError(t, err)
				actualIDs[id] = actual[0].Scores[i]
			}
			require.Len(t, actualIDs, topK)
			descending := test.name == "sparse" || test.name == "bm25"
			for i := 1; i < len(actual[0].Scores); i++ {
				if descending {
					require.GreaterOrEqual(t, actual[0].Scores[i-1], actual[0].Scores[i])
				} else {
					require.LessOrEqual(t, actual[0].Scores[i-1], actual[0].Scores[i])
				}
			}
			for id, score := range actualIDs {
				if expected, ok := baselineIDs[id]; ok {
					require.InDelta(t, expected, score, 1e-5, "score for ID %v", id)
					continue
				}
				require.InDelta(t, baseline[0].Scores[topK-1], score, 1e-5, "cutoff score for ID %v", id)
				literal := fmt.Sprint(id)
				if value, ok := id.(string); ok {
					literal = strconv.Quote(value)
				}
				opt := client.NewSearchOption(schema.CollectionName, 1, vectors[:1]).
					WithANNSField(test.field).WithFilter(fmt.Sprintf("%s in [%s]", schema.PKField().Name, literal)).
					WithConsistencyLevel(entity.ClStrong)
				if test.params != nil {
					opt.WithAnnParam(test.params)
				}
				candidates, err := app.Search(ctx, opt)
				require.NoError(t, err)
				require.Len(t, candidates, 1)
				require.NoError(t, candidates[0].Err)
				require.Equal(t, 1, candidates[0].ResultCount)
				got, err := candidates[0].IDs.Get(0)
				require.NoError(t, err)
				require.Equal(t, id, got)
				require.InDelta(t, baseline[0].Scores[topK-1], candidates[0].Scores[0], 1e-5)
			}
			for i, distance := range baseline[0].Scores {
				if distance != baseline[0].Scores[topK-1] {
					id, err := baseline[0].IDs.Get(i)
					require.NoError(t, err)
					require.Contains(t, actualIDs, id)
				}
			}
		})
	}
}

func TestCancelGoIteratorBatch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	rpcCalls := &runningRequestSearchWireCounter{methods: []string{"/Search", "/Query"}}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(rpcCalls))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	controlRPCs := &runningRequestSearchWireCounter{methods: []string{"/Search", "/Query"}}
	operatorCfg := hp.GetDefaultClientConfig()
	operatorCfg.DialOptions = append(operatorCfg.DialOptions, grpc.WithStatsHandler(controlRPCs))
	operator := hp.CreateMilvusClient(ctx, t, operatorCfg)
	prepare, schema := hp.CollPrepare.CreateCollection(ctx, t, app, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	expectedVectors := insertRunningRequestVectors(t, ctx, app.Client, schema, 50_000)
	prepare.FlushData(ctx, t, app, schema.CollectionName)
	pk, field := common.DefaultInt64FieldName, common.DefaultFloatVecFieldName
	prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		field: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))
	name := schema.CollectionName
	expr := fmt.Sprintf("%s >= 0", pk)

	t.Run("search", func(t *testing.T) {
		vector := hp.GenSearchVectors(1, common.DefaultDim, entity.FieldTypeFloatVector)[0]
		newIterator := func(mc *client.Client) client.SearchIterator {
			opt := client.NewSearchIteratorOption(name, vector).
				WithANNSField(field).WithFilter(expr).WithBatchSize(8192).WithIteratorLimit(24576)
			it, err := mc.SearchIterator(ctx, opt)
			require.NoError(t, err)
			return it
		}
		baseline := newIterator(operator.Client)
		expectedFirst, err := baseline.Next(ctx)
		require.NoError(t, err)
		expectedNext, err := baseline.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, 8192, expectedFirst.ResultCount)
		require.Equal(t, 8192, expectedNext.ResultCount)
		checkPage := func(actual, expected client.ResultSet) {
			t.Helper()
			require.Equal(t, 8192, actual.ResultCount)
			require.Equal(t, expected.IDs, actual.IDs)
			require.InDeltaSlice(t, expected.Scores, actual.Scores, 1e-5)
			for i := 0; i < actual.ResultCount; i++ {
				id, err := actual.IDs.GetAsInt64(i)
				require.NoError(t, err)
				require.GreaterOrEqual(t, id, int64(0))
			}
		}
		target := newIterator(app.Client)
		control := newIterator(operator.Client)
		first, err := control.Next(ctx)
		require.NoError(t, err)
		checkPage(first, expectedFirst)

		before := rpcCalls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, 0, 0, func(ctx context.Context) error {
			_, err := target.Next(ctx)
			return err
		})

		require.EqualValues(t, 1, rpcCalls.sent.Load()-before, "canceled iterator batch was retransmitted")
		controlBefore := controlRPCs.sent.Load()
		next, err := control.Next(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, controlRPCs.sent.Load()-controlBefore, "control iterator must continue via one RPC")
		checkPage(next, expectedNext)
		assertIteratorBatchesDisjoint(t, first.IDs, next.IDs)
	})

	t.Run("query", func(t *testing.T) {
		const pageSize = 16384
		assertPageIDs := func(ids column.Column, start int) {
			t.Helper()
			require.NotNil(t, ids)
			require.Equal(t, pageSize, ids.Len())
			for i := 0; i < pageSize; i++ {
				id, err := ids.GetAsInt64(i)
				require.NoError(t, err)
				if id != int64(start+i) {
					t.Fatalf("QueryIterator page starting at %d: row %d has ID %d, want %d", start, i, id, start+i)
				}
			}
		}
		newIterator := func(mc *client.Client) client.QueryIterator {
			opt := client.NewQueryIteratorOption(name).WithFilter(expr).
				WithBatchSize(16384).WithIteratorLimit(49152).WithOutputFields(pk, field)
			it, err := mc.QueryIterator(ctx, opt)
			require.NoError(t, err)
			return it
		}
		target := newIterator(app.Client)
		control := newIterator(operator.Client)

		// Go QueryIterator caches its initial server response. Consume it
		// before observing and canceling the next actual Query RPC.
		initial, err := target.Next(ctx)
		require.NoError(t, err)
		initialIDs := initial.GetColumn(pk)
		assertPageIDs(initialIDs, 0)
		last, err := initialIDs.GetAsInt64(initialIDs.Len() - 1)
		require.NoError(t, err)
		secondExpr := fmt.Sprintf("(%s) and %s > %d", expr, pk, last)
		first, err := control.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, pageSize, first.ResultCount)
		assertPageIDs(first.GetColumn(pk), 0)

		before := rpcCalls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Query", secondExpr, 0, 0, func(ctx context.Context) error {
			_, err := target.Next(ctx)
			return err
		})

		require.EqualValues(t, 1, rpcCalls.sent.Load()-before, "canceled iterator batch was retransmitted")
		controlBefore := controlRPCs.sent.Load()
		next, err := control.Next(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, controlRPCs.sent.Load()-controlBefore, "control iterator must continue via one RPC")
		require.Equal(t, pageSize, next.ResultCount)
		nextIDs := next.GetColumn(pk)
		assertPageIDs(nextIDs, pageSize)
		assertIteratorBatchesDisjoint(t, first.GetColumn(pk), nextIDs)
		nextVectors, ok := next.GetColumn(field).(*column.ColumnFloatVector)
		require.True(t, ok, "control second page is missing float vectors")
		require.Equal(t, nextIDs.Len(), nextVectors.Len())
		for i, vector := range nextVectors.Data() {
			id, err := nextIDs.GetAsInt64(i)
			require.NoError(t, err)
			require.Equal(t, expectedVectors[id], vector, "second-page vector for primary key %d", id)
		}
	})
}

func assertIteratorBatchesDisjoint(t *testing.T, first, second column.Column) {
	t.Helper()
	require.NotNil(t, first)
	require.NotNil(t, second)
	require.Positive(t, first.Len())
	require.Positive(t, second.Len())
	seen := make(map[int64]struct{}, first.Len()+second.Len())
	for _, batch := range []column.Column{first, second} {
		for i := 0; i < batch.Len(); i++ {
			id, err := batch.GetAsInt64(i)
			require.NoError(t, err)
			_, duplicate := seen[id]
			require.False(t, duplicate, "duplicate primary key %v across iterator batches", id)
			seen[id] = struct{}{}
		}
	}
}

func TestCancelGoSearchOnSchemaVariants(t *testing.T) {
	const dim, rows, batch, nq = 128, 40000, 1000, 16384
	for _, variant := range []string{"mmap", "nullable", "add-field"} {
		t.Run(variant, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			searchCalls := &runningRequestSearchWireCounter{}
			queryCalls := &runningRequestSearchWireCounter{methods: []string{"/Query"}}
			cfg := hp.GetDefaultClientConfig()
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(searchCalls), grpc.WithStatsHandler(queryCalls))
			app := hp.CreateMilvusClient(ctx, t, cfg)
			operator := hp.CreateDefaultMilvusClient(ctx, t)
			name := common.GenRandomString("rr_schema", 10)
			schema := entity.NewSchema().WithName(name).
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(dim))
			if variant == "nullable" {
				schema.WithField(entity.NewField().WithName("extra").WithDataType(entity.FieldTypeInt64).WithNullable(true))
			}
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancel()
				require.NoError(t, app.DropCollection(cleanupCtx, client.NewDropCollectionOption(name)))
			})
			require.NoError(t, app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).
				WithConsistencyLevel(entity.ClStrong)))

			var probe entity.FloatVector
			var expectedID int64
			expectedDistance := 0.0
			if variant == "nullable" {
				expectedDistance = math.Inf(1)
			}
			for start := 0; start < rows; start += batch {
				ids := make([]int64, batch)
				vectors := make([][]float32, batch)
				for i := range ids {
					ids[i] = int64(start + i)
					vectors[i] = common.GenFloatVector(dim)
				}
				if start == 0 {
					probe = entity.FloatVector(vectors[0])
					if variant == "nullable" {
						probe = entity.FloatVector(vectors[1])
					}
				}
				insert := client.NewColumnBasedInsertOption(name).WithInt64Column("id", ids).
					WithFloatVectorColumn("vector", dim, vectors)
				if variant == "nullable" {
					valid := make([]bool, batch)
					values := make([]int64, 0, batch/2)
					for i, id := range ids {
						if id%2 != 0 {
							valid[i] = true
							values = append(values, id)
							continue
						}
						var distance float64
						for d, value := range vectors[i] {
							delta := float64(value) - float64(probe[d])
							distance += delta * delta
						}
						if distance < expectedDistance {
							expectedID, expectedDistance = id, distance
						}
					}
					extra, err := column.NewNullableColumnInt64("extra", values, valid)
					require.NoError(t, err)
					insert.WithColumns(extra)
				}
				result, err := app.Insert(ctx, insert)
				require.NoError(t, err)
				require.EqualValues(t, batch, result.InsertCount)
			}
			flush, err := app.Flush(ctx, client.NewFlushOption(name))
			require.NoError(t, err)
			require.NoError(t, flush.Await(ctx))
			switch variant {
			case "mmap":
				require.NoError(t, app.AlterCollectionProperties(ctx,
					client.NewAlterCollectionPropertiesOption(name).WithProperty("mmap.enabled", true)))
				current, err := app.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
				require.NoError(t, err)
				require.Equal(t, "true", current.Properties["mmap.enabled"])
			case "add-field":
				extra := entity.NewField().WithName("extra").WithDataType(entity.FieldTypeInt64).
					WithNullable(true).WithDefaultValueLong(7)
				require.NoError(t, app.AddCollectionField(ctx, client.NewAddCollectionFieldOption(name, extra)))
				// Keep this row far from the existing exact-match Search probe.
				vector := make([]float32, dim)
				for i := range vector {
					vector[i] = probe[i] + 8
				}
				values, err := column.NewNullableColumnInt64("extra", []int64{9}, []bool{true})
				require.NoError(t, err)
				result, err := app.Insert(ctx, client.NewColumnBasedInsertOption(name).
					WithInt64Column("id", []int64{rows}).WithFloatVectorColumn("vector", dim, [][]float32{vector}).
					WithColumns(values))
				require.NoError(t, err)
				require.EqualValues(t, 1, result.InsertCount)
				flush, err := app.Flush(ctx, client.NewFlushOption(name))
				require.NoError(t, err)
				require.NoError(t, flush.Await(ctx))
			}
			idx, err := app.CreateIndex(ctx, client.NewCreateIndexOption(name, "vector", index.NewFlatIndex(entity.L2)))
			require.NoError(t, err)
			require.NoError(t, idx.Await(ctx))
			load, err := app.LoadCollection(ctx, client.NewLoadCollectionOption(name))
			require.NoError(t, err)
			require.NoError(t, load.Await(ctx))

			expr := "id >= 0"
			if variant == "nullable" {
				expr += " and extra is null"
			}
			search := func(ctx context.Context, vectors []entity.Vector, filter string) ([]client.ResultSet, error) {
				opt := client.NewSearchOption(name, 1, vectors).WithANNSField("vector").
					WithFilter(filter).WithConsistencyLevel(entity.ClStrong)
				if variant != "mmap" {
					opt.WithOutputFields("extra")
				}
				return app.Search(ctx, opt)
			}
			verify := func() {
				before := searchCalls.sent.Load()
				result, err := search(ctx, []entity.Vector{probe}, expr)
				require.NoError(t, err)
				require.EqualValues(t, 1, searchCalls.sent.Load()-before, "control schema Search must use its original RPC")
				require.Len(t, result, 1)
				require.NoError(t, result[0].Err)
				require.Equal(t, 1, result[0].ResultCount)
				require.Len(t, result[0].Scores, 1)
				tolerance := 1e-5
				if variant == "nullable" {
					// The server accumulates squared L2 using float32 arithmetic.
					tolerance = 1e-3
				}
				require.InDelta(t, expectedDistance, result[0].Scores[0], tolerance)
				id, err := result[0].IDs.GetAsInt64(0)
				require.NoError(t, err)
				require.Equal(t, expectedID, id)
				if variant == "nullable" {
					null, err := result[0].GetColumn("extra").IsNull(0)
					require.NoError(t, err)
					require.True(t, null)
				}
				if variant == "add-field" {
					value, err := result[0].GetColumn("extra").GetAsInt64(0)
					require.NoError(t, err)
					require.EqualValues(t, 7, value)
					before = queryCalls.sent.Load()
					projected, err := app.Query(ctx, client.NewQueryOption(name).
						WithFilter(fmt.Sprintf("id in [0, %d]", rows)).WithOutputFields("id", "extra").
						WithConsistencyLevel(entity.ClStrong))
					require.NoError(t, err)
					require.EqualValues(t, 1, queryCalls.sent.Load()-before, "control add-field Query must use its original RPC")
					pk, extra := projected.GetColumn("id"), projected.GetColumn("extra")
					require.NotNil(t, pk)
					require.NotNil(t, extra)
					require.Equal(t, 2, projected.ResultCount)
					require.Equal(t, 2, pk.Len())
					require.Equal(t, 2, extra.Len())
					byID := make(map[int64]int64, 2)
					for i := 0; i < 2; i++ {
						id, err := pk.GetAsInt64(i)
						require.NoError(t, err)
						value, err := extra.GetAsInt64(i)
						require.NoError(t, err)
						byID[id] = value
					}
					require.Equal(t, map[int64]int64{0: 7, rows: 9}, byID)
				}
			}

			if variant == "nullable" {
				// Without the filter, the probe matches its own non-NULL row.
				unfiltered, err := search(ctx, []entity.Vector{probe}, "")
				require.NoError(t, err)
				require.Len(t, unfiltered, 1)
				require.NoError(t, unfiltered[0].Err)
				require.Equal(t, 1, unfiltered[0].ResultCount)
				id, err := unfiltered[0].IDs.GetAsInt64(0)
				require.NoError(t, err)
				require.EqualValues(t, 1, id)
				require.NotEqual(t, expectedID, id)
				require.InDelta(t, 0, unfiltered[0].Scores[0], 1e-5)
			}

			verify()
			vectors := hp.GenSearchVectors(nq, dim, entity.FieldTypeFloatVector)
			before := searchCalls.sent.Load()
			cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, 1, func(ctx context.Context) error {
				_, err := search(ctx, vectors, expr)
				return err
			})
			require.EqualValues(t, 1, searchCalls.sent.Load()-before, "canceled schema Search must use its original RPC")
			verify()
		})
	}
}

func TestCancelGoStructArraySearchAndQuery(t *testing.T) {
	const rows, dim, topK = 20000, 32, 10
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	calls := &runningRequestSearchWireCounter{methods: []string{"/Search", "/Query"}}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(calls))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	name := common.GenRandomString("rr_struct", 10)
	structSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("value").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(dim))
	schema := entity.NewSchema().WithName(name).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("chunks").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(2).WithStructSchema(structSchema))
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		require.NoError(t, app.DropCollection(cleanupCtx, client.NewDropCollectionOption(name)))
	})
	require.NoError(t, app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).
		WithConsistencyLevel(entity.ClStrong)))

	expected := make(map[int64][][]float32, 2)
	for start := 0; start < rows; start += 1000 {
		ids := make([]int64, 1000)
		chunks := make([]map[string]any, len(ids))
		for i := range ids {
			id := int64(start + i)
			ids[i] = id
			embedding := [][]float32{common.GenFloatVector(dim), common.GenFloatVector(dim)}
			chunks[i] = map[string]any{
				"value":     []int64{id % 2, id % 2},
				"embedding": embedding,
			}
			if id == 0 || id == 2 {
				expected[id] = embedding
			}
		}
		result, err := app.Insert(ctx, client.NewColumnBasedInsertOption(name).
			WithInt64Column("id", ids).WithStructArrayColumn("chunks", structSchema, chunks))
		require.NoError(t, err)
		require.EqualValues(t, len(ids), result.InsertCount)
	}
	flush, err := app.Flush(ctx, client.NewFlushOption(name))
	require.NoError(t, err)
	require.NoError(t, flush.Await(ctx))
	indexTask, err := app.CreateIndex(ctx, client.NewCreateIndexOption(name, "chunks[embedding]",
		index.NewHNSWIndex(entity.MaxSimCosine, 8, 64)))
	require.NoError(t, err)
	require.NoError(t, indexTask.Await(ctx))
	load, err := app.LoadCollection(ctx, client.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))

	const expr = "MATCH_ANY(chunks, $[value] == 0)"
	t.Run("Search", func(t *testing.T) {
		const nq = 2048
		embedding := entity.FloatVectorArray{entity.FloatVector(common.GenFloatVector(dim))}
		vectors := make([]entity.Vector, nq)
		for i := range vectors {
			vectors[i] = embedding
		}
		search := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
			return app.Search(ctx, client.NewSearchOption(name, topK, inputs).
				WithANNSField("chunks[embedding]").WithFilter(expr).
				WithSearchParam("ef", "64").WithConsistencyLevel(entity.ClStrong))
		}
		baseline, err := search(ctx, vectors[:1])
		require.NoError(t, err)
		require.Len(t, baseline, 1)
		require.NoError(t, baseline[0].Err)
		require.Equal(t, topK, baseline[0].ResultCount)
		for i := 0; i < topK; i++ {
			id, err := baseline[0].IDs.GetAsInt64(i)
			require.NoError(t, err)
			require.Zero(t, id%2)
		}
		before := calls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, topK, func(ctx context.Context) error {
			_, err := search(ctx, vectors)
			return err
		})
		require.EqualValues(t, 1, calls.sent.Load()-before, "canceled StructArray Search must use its original RPC")
		before = calls.sent.Load()
		actual, err := search(ctx, vectors[:1])
		require.EqualValues(t, 1, calls.sent.Load()-before, "control StructArray Search must use its original RPC")
		require.NoError(t, err)
		require.Len(t, actual, 1)
		require.NoError(t, actual[0].Err)
		require.Equal(t, baseline[0].IDs, actual[0].IDs)
		require.InDeltaSlice(t, baseline[0].Scores, actual[0].Scores, 1e-5)
	})

	t.Run("Query", func(t *testing.T) {
		query := func(ctx context.Context, filter string, limit int) (client.ResultSet, error) {
			return app.Query(ctx, client.NewQueryOption(name).WithFilter(filter).WithLimit(limit).
				WithOutputFields("id", "chunks").WithConsistencyLevel(entity.ClStrong))
		}
		verify := func() {
			result, err := query(ctx, "id in [0, 1, 2] and "+expr, 3)
			require.NoError(t, err)
			require.Equal(t, len(expected), result.ResultCount)
			ids, values := result.GetColumn("id"), result.GetColumn("chunks")
			require.NotNil(t, ids)
			require.NotNil(t, values)
			require.Equal(t, len(expected), ids.Len())
			require.Equal(t, len(expected), values.Len())
			seen := make(map[int64]bool, len(expected))
			for i := 0; i < ids.Len(); i++ {
				id, err := ids.GetAsInt64(i)
				require.NoError(t, err)
				want, ok := expected[id]
				require.True(t, ok, "unexpected StructArray ID %d", id)
				require.False(t, seen[id], "duplicate StructArray ID %d", id)
				seen[id] = true
				nested, err := values.Get(i)
				require.NoError(t, err)
				chunks, ok := nested.(map[string]any)
				require.True(t, ok, "unexpected StructArray result: %T", nested)
				require.Equal(t, []int64{0, 0}, chunks["value"])
				embeddings, ok := chunks["embedding"].([]entity.FloatVector)
				require.True(t, ok, "unexpected embedding array: %T", chunks["embedding"])
				require.Len(t, embeddings, len(want))
				for j, vector := range embeddings {
					require.Equal(t, want[j], []float32(vector), "ID %d chunk %d", id, j)
				}
			}
		}
		verify()
		const queryLimit = rows / 2
		before := calls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Query", expr, 0, queryLimit, func(ctx context.Context) error {
			_, err := query(ctx, expr, queryLimit)
			return err
		})
		require.EqualValues(t, 1, calls.sent.Load()-before, "canceled StructArray Query must use its original RPC")
		before = calls.sent.Load()
		verify()
		require.EqualValues(t, 1, calls.sent.Load()-before, "control StructArray Query must use its original RPC")
	})
}

func assertRunningSearchSnapshot(t *testing.T, ctx context.Context, mc *client.Client, first *entity.RunningRequest, submitted, firstBegin, firstEnd time.Time) {
	t.Helper()
	skew := 5 * time.Second
	if configured := os.Getenv("MILVUS_CLOCK_SKEW_MAX_MS"); configured != "" {
		ms, err := strconv.Atoi(configured)
		require.NoError(t, err)
		require.GreaterOrEqual(t, ms, 0)
		require.LessOrEqual(t, ms, 60000)
		skew = time.Duration(ms) * time.Millisecond
	}
	require.Equal(t, runningRequestsDatabase(t), first.DBName)
	require.NotEmpty(t, first.ClientAddr)
	require.Regexp(t, "^[0-9a-f]{32}$", first.TraceID)
	require.NotEmpty(t, first.TaskIDs)
	for _, id := range first.TaskIDs {
		require.Positive(t, id)
	}
	require.False(t, first.StartTime.Before(submitted.Add(-skew)))
	require.False(t, first.StartTime.After(firstEnd.Add(skew)))
	// Both local timestamps carry monotonic time; server clock skew cannot extend this duration.
	require.LessOrEqual(t, first.Elapsed, firstEnd.Sub(submitted)+time.Millisecond,
		"first snapshot lifetime exceeds the local submission-to-List window")
	require.InDelta(t, firstEnd.Sub(first.StartTime).Milliseconds(), first.Elapsed.Milliseconds(),
		float64((skew + firstEnd.Sub(firstBegin) + 100*time.Millisecond).Milliseconds()))

	time.Sleep(200 * time.Millisecond)
	nextBegin := time.Now()
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(first.CollectionName).WithUser(first.User))
	nextEnd := time.Now()
	require.NoError(t, err)
	require.Len(t, listed.Requests, 1)
	next := listed.Requests[0]
	require.Equal(t, first.ID, next.ID)
	require.Equal(t, first.StartTime, next.StartTime)
	require.Equal(t, first.ProxyID, next.ProxyID)
	require.Equal(t, first.ClientAddr, next.ClientAddr)
	require.Equal(t, first.Expr, next.Expr)
	require.Equal(t, first.TraceID, next.TraceID)
	require.Equal(t, first.Queued, next.Queued)
	require.LessOrEqual(t, next.Elapsed, nextEnd.Sub(submitted)+time.Millisecond,
		"second snapshot lifetime exceeds the local submission-to-List window")
	require.Subset(t, next.TaskIDs, first.TaskIDs)
	delta := next.Elapsed - first.Elapsed
	require.Positive(t, delta)
	require.GreaterOrEqual(t, delta, nextBegin.Sub(firstEnd)-10*time.Millisecond)
	require.LessOrEqual(t, delta, nextEnd.Sub(firstBegin)+10*time.Millisecond)
}

// assertRunningSearchFilters checks the live record using the same endpoint as
// Search, so Go CI can exercise the contract on either deployment shape.
func assertRunningSearchFilters(t *testing.T, ctx context.Context, mc *client.Client, running *entity.RunningRequest) {
	t.Helper()
	require.NotEmpty(t, running.DBName)
	require.Positive(t, running.ProxyID)
	require.False(t, running.StartTime.IsZero())
	require.GreaterOrEqual(t, running.Elapsed, time.Duration(0))
	require.GreaterOrEqual(t, running.Queued, time.Duration(0))
	require.LessOrEqual(t, running.Queued, running.Elapsed)
	threshold := running.Elapsed.Truncate(time.Millisecond)
	if threshold < time.Millisecond {
		threshold = time.Millisecond
	}
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(running.CollectionName).WithDBName(running.DBName).
		WithUser(running.User).WithMinElapsed(threshold))
	require.NoError(t, err)
	require.Len(t, listed.Requests, 1)
	current := listed.Requests[0]
	require.Equal(t, running.ID, current.ID)
	require.Equal(t, running.StartTime, current.StartTime)
	require.GreaterOrEqual(t, current.Elapsed, threshold)

	missing := "missing_" + common.GenRandomString("rr", 8)
	for _, test := range []struct {
		name   string
		option client.ListRunningRequestsOption
	}{
		{"database", client.NewListRunningRequestsOption().WithDBName(missing).WithCollectionName(running.CollectionName)},
		{"collection", client.NewListRunningRequestsOption().WithDBName(running.DBName).WithCollectionName(missing)},
		{"elapsed", client.NewListRunningRequestsOption().WithCollectionName(running.CollectionName).WithMinElapsed(2 * time.Minute)},
		{"elapsed-large", client.NewListRunningRequestsOption().WithCollectionName(running.CollectionName).WithMinElapsed(1_000_000_000 * time.Millisecond)},
		{"elapsed-sdk-max", client.NewListRunningRequestsOption().WithCollectionName(running.CollectionName).WithMinElapsed(1<<63 - 1)},
	} {
		excluded, err := mc.ListRunningRequests(ctx, test.option)
		require.NoError(t, err, test.name)
		requireRunningRequestOwnerAnswer(t, excluded.NodeResults, running.ProxyID)
		for _, node := range excluded.NodeResults {
			require.NoError(t, node.Err, test.name)
			require.False(t, node.Unimplemented, test.name)
		}
		require.Empty(t, excluded.Requests, test.name)
	}
	for _, duration := range []time.Duration{-time.Millisecond, 0} {
		current, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
			WithCollectionName(running.CollectionName).WithMinElapsed(duration))
		require.NoError(t, err)
		require.Len(t, current.Requests, 1, "live target must survive both excluded elapsed checks")
		require.Equal(t, running.ID, current.Requests[0].ID)
	}
}

func assertRunningSearchWrongUserFilter(t *testing.T, ctx context.Context, operator *client.Client, target *entity.RunningRequest) {
	t.Helper()
	result, err := operator.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(target.CollectionName).WithUser("missing_"+common.GenRandomString("rr", 8)))
	require.NoError(t, err)
	requireRunningRequestOwnerAnswer(t, result.NodeResults, target.ProxyID)
	require.Empty(t, result.Requests)
}

type runningRequestSearchWireCounter struct {
	sent    atomic.Int32
	methods []string
}

type runningRequestSearchWireKey struct {
	counter *runningRequestSearchWireCounter
}

func (c *runningRequestSearchWireCounter) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	methods := c.methods
	if len(methods) == 0 {
		methods = []string{"/Search"}
	}
	matched := false
	for _, method := range methods {
		matched = matched || strings.HasSuffix(info.FullMethodName, method)
	}
	return context.WithValue(ctx, runningRequestSearchWireKey{counter: c}, matched)
}

func (c *runningRequestSearchWireCounter) HandleRPC(ctx context.Context, event stats.RPCStats) {
	search, _ := ctx.Value(runningRequestSearchWireKey{counter: c}).(bool)
	if _, sent := event.(*stats.OutHeader); search && sent {
		c.sent.Add(1)
	}
}

func (*runningRequestSearchWireCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (*runningRequestSearchWireCounter) HandleConn(context.Context, stats.ConnStats) {}

func checkRunningExpressionBoundaries(t *testing.T, ctx context.Context, mc *client.Client, collection string, vectors []entity.Vector) {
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
			checkRunningExpression(t, ctx, mc, collection, vectors, tc.expr, tc.expected)
		})
	}
	for _, offset := range []int{254, 255} {
		t.Run(fmt.Sprintf("expression-utf8-at-%d", offset), func(t *testing.T) {
			before := fmt.Sprintf("%-*s", offset-1, prefix+" and ") + `"`
			expr := before + `你" == "你"`
			checkRunningExpression(t, ctx, mc, collection, vectors, expr, before)
		})
	}
}

func checkRunningExpression(t *testing.T, ctx context.Context, mc *client.Client, collection string, vectors []entity.Vector, expr, expected string) {
	t.Helper()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	traceID := client.NewClientRequestID()
	done := make(chan error, 1)
	go func() {
		_, err := mc.Search(client.WithClientRequestID(ctx, traceID), client.NewSearchOption(collection, 10, vectors).WithFilter(expr))
		done <- err
	}()
	option := client.NewListRunningRequestsOption().WithCollectionName(collection)
	var id string
	var proxyID int64
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for id == "" && time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("search ended before expression was observed: %v", err)
		default:
		}
		result, err := mc.ListRunningRequests(listCtx, option)
		require.NoError(t, err)
		for _, row := range result.Requests {
			if row.TraceID == traceID {
				require.Equal(t, "Search", row.Type)
				require.Equal(t, expected, row.Expr)
				require.Positive(t, row.ProxyID)
				proxyID = row.ProxyID
				requireRunningRequestOwnerAnswer(t, result.NodeResults, proxyID)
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
	requireRunningRequestOwnerAnswer(t, canceled.NodeResults, proxyID)
	require.Len(t, canceled.Canceled, 1)
	require.Empty(t, canceled.NotFound)
	require.Empty(t, canceled.Undetermined)
	require.Equal(t, proxyID, canceled.Canceled[0].ProxyID)
	require.Equal(t, id, canceled.Canceled[0].ID)
	require.Equal(t, traceID, canceled.Canceled[0].TraceID)
	require.Equal(t, expected, canceled.Canceled[0].Expr)
	require.LessOrEqual(t, len(canceled.Canceled[0].Expr), 256)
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
	requireRunningRequestOwnerAnswer(t, result.NodeResults, proxyID)
	for _, row := range result.Requests {
		require.NotEqual(t, id, row.ID)
	}
}

func requireRunningRequestOwnerAnswer(t *testing.T, nodes []entity.RequestNodeResult, proxyID int64) {
	t.Helper()
	answers := 0
	for _, node := range nodes {
		if node.NodeID == proxyID {
			answers++
			require.NoError(t, node.Err, "owning Proxy %d", proxyID)
			require.False(t, node.Unimplemented, "owning Proxy %d", proxyID)
		}
	}
	require.Equal(t, 1, answers, "expected exactly one outcome for owning Proxy %d", proxyID)
}
