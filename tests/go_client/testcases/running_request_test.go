package testcases

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"math/bits"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/cockroachdb/errors"
	miniogo "github.com/minio/minio-go/v7"
	miniocreds "github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/require"
	"github.com/x448/float16"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/base"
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
	requireCompleteRunningRequestNodes(t, res.NodeResults)

	list, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName("no_such_collection_"+common.GenRandomString("c", 6)))
	common.CheckErr(t, err, true)
	require.Empty(t, list.Requests)
	requireCompleteRunningRequestNodes(t, list.NodeResults)
}

type runningCreateState int

const (
	runningCreateUnknown runningCreateState = iota
	runningCreateResolved
	runningCreateRejected
)

// The Proxy authentication gate rejects requests before dispatch until its cache is published.
func runningProxyCacheNotReady(err error) bool {
	var rpc interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &rpc) {
		return false
	}
	st := rpc.GRPCStatus()
	return st != nil && st.Code() == codes.Unknown && st.Message() == "service unavailable: internal: Milvus Proxy is not ready yet. please wait"
}

func runningCollectionCreateOutcome(err error, schema *entity.Schema) runningCreateState {
	if err == nil {
		return runningCreateResolved
	}
	var coded interface{ Code() int32 }
	if status.Code(err) == codes.PermissionDenied || status.Code(err) == codes.Unauthenticated || runningProxyCacheNotReady(err) {
		return runningCreateRejected
	}
	if !errors.As(err, &coded) {
		return runningCreateUnknown
	}
	if coded.Code() == 102 || coded.Code() == 250 {
		// Capacity checks precede the name check on coordinator replay. Check
		// ownership during cleanup, but no Create is still pending.
		return runningCreateResolved
	}
	if coded.Code() == 1401 || runningLimiterRejection(err) || runningForceDenyRejection(err) ||
		runningDDLAdmissionRejected(err) || runningSchemaLimitRejected(err, schema) {
		return runningCreateRejected
	}
	return runningCreateUnknown
}

// Only match pre-execution limits exceeded by this Create schema.
func runningSchemaLimitRejected(err error, schema *entity.Schema) bool {
	var rpc *client.RPCError
	if schema == nil || !errors.As(err, &rpc) || rpc.Code() != 1100 || rpc.LegacyCode() != commonpb.ErrorCode_IllegalArgument ||
		!rpc.IsInputError() || rpc.Retriable() {
		return false
	}
	descriptionLimit := regexp.MustCompile(`^the length of a collection description must not exceed ([-+]?[0-9]{1,18}) bytes: invalid parameter$`)
	if match := descriptionLimit.FindStringSubmatch(rpc.Error()); match != nil {
		limit, err := strconv.Atoi(match[1])
		return err == nil && len(schema.Description) > limit
	}
	fields := slices.Clone(schema.Fields)
	for _, field := range schema.Fields {
		if field.StructSchema != nil {
			fields = append(fields, field.StructSchema.Fields...)
		}
	}
	fieldLimit := regexp.MustCompile(`^maximum (vector )?field's number should be limited to (0|[1-9][0-9]{0,9}): invalid parameter$`)
	if match := fieldLimit.FindStringSubmatch(rpc.Error()); match != nil {
		count := len(fields)
		if match[1] != "" {
			count = 0
			for _, field := range fields {
				if field.DataType.IsVectorType() {
					count++
				}
			}
		}
		limit, err := strconv.Atoi(match[2])
		return err == nil && count > limit && (match[1] == "" || limit > 0)
	}
	pattern := regexp.MustCompile(`^invalid dimension: ([0-9]{1,10}) of field (\w+)\. (float|binary) vector dimension should be in range 2 ~ ([0-9]{1,10}): invalid parameter$`)
	match := pattern.FindStringSubmatch(rpc.Error())
	if match == nil {
		return false
	}
	limit, err := strconv.ParseInt(match[4], 10, 64)
	if err != nil {
		return false
	}
	kind := entity.FieldTypeFloatVector
	if match[3] == "binary" {
		kind = entity.FieldTypeBinaryVector
	}
	for _, field := range fields {
		if field.Name == match[2] && field.DataType == kind {
			dim, err := field.GetDim()
			return err == nil && dim > limit && strconv.FormatInt(dim, 10) == match[1]
		}
	}
	return false
}

// Generic not-ready and overload errors can also originate downstream.
func runningDDLAdmissionRejected(err error) bool {
	var rpc *client.RPCError
	if errors.As(err, &rpc) && rpc.Retriable() && !rpc.IsInputError() {
		switch rpc.Code() {
		case 1:
			return rpc.LegacyCode() == commonpb.ErrorCode_NotReadyServe &&
				rpc.Error() == "quota baseline has not been installed: service not ready"
		case 4:
			matched, _ := regexp.MatchString(`^too many concurrent requests, queue is full\[limit=[0-9]+\]$`, rpc.Error())
			return rpc.LegacyCode() == commonpb.ErrorCode_UnexpectedError && matched
		}
	}
	return false
}

func runningLimiterRejection(err error) bool {
	var rpc *client.RPCError
	return errors.As(err, &rpc) && rpc.Code() == 8 && rpc.LegacyCode() == commonpb.ErrorCode_RateLimit &&
		rpc.Retriable() && !rpc.IsInputError()
}

func runningForceDenyRejection(err error) bool {
	var rpc *client.RPCError
	return errors.As(err, &rpc) && rpc.Code() == 9 && rpc.LegacyCode() == commonpb.ErrorCode_ForceDeny &&
		!rpc.Retriable() && !rpc.IsInputError()
}

// Use the shared schema generators without registering the helper's unconditional Drop.
func createRunningRequestCollection(t *testing.T, ctx context.Context, mc *base.MilvusClient,
	params *hp.CreateCollectionParams, fields *hp.GenFieldsOption, options *hp.GenSchemaOption,
) (*hp.CollectionPrepare, *entity.Schema) {
	t.Helper()
	marker := common.GenRandomString("running_requests", 24)
	options.TWithDescription(marker)
	options.CollectionName = common.GenRandomString("running_requests", 24)
	fieldOptions := hp.TNewFieldOptions()
	for _, field := range hp.FieldsFact.GenFieldsForCollection(params.CollectionFieldsType, fieldOptions) {
		fieldOptions = fieldOptions.WithFieldOption(field.Name, fields)
	}
	options.Fields = hp.FieldsFact.GenFieldsForCollection(params.CollectionFieldsType, fieldOptions)
	schema := hp.GenSchema(options)
	var creation runningCreateState
	t.Cleanup(func() {
		if creation == runningCreateRejected {
			return
		}
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer stop()
		dropRunningRequestCollection(t, cleanup, mc, schema.CollectionName, marker, creation == runningCreateResolved)
	})
	err := mc.CreateCollection(ctx, client.NewCreateCollectionOption(schema.CollectionName, schema), client.WithRetryDisabled())
	creation = runningCollectionCreateOutcome(err, schema)
	require.NoError(t, err)
	return &hp.CollPrepare, schema
}

func transientRunningCleanup(err error) bool {
	var coded interface{ Code() int32 }
	if errors.As(err, &coded) {
		if coded.Code() == 4 {
			return runningDDLAdmissionRejected(err)
		}
		if coded.Code() == 8 {
			return runningLimiterRejection(err)
		}
		if coded.Code() == client.ErrServiceNotReady.Code() {
			rpc, ok := coded.(*client.RPCError)
			if !ok || !rpc.Retriable() || rpc.IsInputError() {
				return false
			}
			return rpc.LegacyCode() == commonpb.ErrorCode_NotReadyServe
		}
		return coded.Code() == 2 || coded.Code() == 10001 // Milvus service unavailable or timeout
	}
	code := status.Code(err)
	return code == codes.DeadlineExceeded || code == codes.Unavailable || errors.Is(err, context.DeadlineExceeded) || runningProxyCacheNotReady(err)
}

func runningLookupDenied(err error) bool {
	var coded interface{ Code() int32 }
	return status.Code(err) == codes.PermissionDenied || status.Code(err) == codes.Unauthenticated ||
		(errors.As(err, &coded) && coded.Code() == 1401) || runningForceDenyRejection(err)
}

// A Drop can be in flight even when a later ownership check is denied.
func dropRunningRequestCollection(t *testing.T, ctx context.Context, app *base.MilvusClient, name, marker string, createResolved bool) (attempted, lookupDenied bool) {
	t.Helper()
	attempted, err := tryDropRunningRequestCollection(t, ctx, app, name, marker, createResolved)
	if err == nil {
		return attempted, false
	}
	t.Errorf("Clean up collection %q: %v", name, runningStorageError(err))
	if !transientRunningCleanup(err) {
		return attempted, !attempted && runningLookupDenied(err)
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	// A failed lookup must not consume a Drop retry. Each Drop needs a fresh
	// ownership check, with both stages sharing the same cleanup deadline.
	failedDrop := attempted
	for lookupFailures, dropFailures := 0, 0; check.Err() == nil; {
		if failedDrop {
			lookupFailures = 0
			dropFailures++
		} else {
			lookupFailures++
		}
		if lookupFailures > 2 || dropFailures > 2 {
			break
		}
		// An ambiguous Drop can still commit. Give it time and recheck the marker before resending.
		if attempted {
			select {
			case <-check.Done():
				return attempted, false
			case <-time.After(500 * time.Millisecond):
			}
		}
		failedDrop, err = tryDropRunningRequestCollection(t, check, app, name, marker, createResolved || attempted)
		attempted = attempted || failedDrop
		if err == nil {
			break
		}
		t.Errorf("Recheck cleanup of %q: %v", name, runningStorageError(err))
		if !transientRunningCleanup(err) {
			return attempted, !failedDrop && runningLookupDenied(err)
		}
	}
	return attempted, false
}

// An unacknowledged Create can become visible after teardown starts.
func tryDropRunningRequestCollection(t *testing.T, ctx context.Context, app *base.MilvusClient, name, marker string, createResolved bool) (bool, error) {
	t.Helper()
	lookupCtx := ctx
	retry := !createResolved
	if retry {
		if deadline, ok := ctx.Deadline(); ok {
			if remaining := time.Until(deadline); remaining > 5*time.Second {
				var cancel context.CancelFunc
				// Reserve the last five seconds of the cleanup budget for verification and Drop.
				lookupCtx, cancel = context.WithTimeout(ctx, remaining-5*time.Second)
				defer cancel()
			} else {
				retry = false
			}
		}
	}
	var coll *entity.Collection
	for {
		var err error
		coll, err = app.DescribeCollection(lookupCtx, client.NewDescribeCollectionOption(name))
		if err == nil {
			break
		}
		var coded interface{ Code() int32 }
		missing := errors.As(err, &coded) && coded.Code() == 100
		if !retry || (!missing && !transientRunningCleanup(err)) {
			if missing && !createResolved {
				return false, fmt.Errorf("Create outcome unresolved for collection %q", name)
			}
			if missing {
				return false, nil
			}
			return false, fmt.Errorf("cannot verify ownership of %q: %w", name, err)
		}
		select {
		case <-lookupCtx.Done():
			// The last wait can hide a late Create. Check once more with the cleanup context.
			var stop context.CancelFunc
			lookupCtx, stop = context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			retry = false
		case <-time.After(250 * time.Millisecond):
		}
	}
	if coll == nil || coll.Schema == nil {
		return false, fmt.Errorf("missing schema while verifying ownership of %q", name)
	}
	if coll.Schema.Description != marker {
		return false, fmt.Errorf("refusing to drop an unrelated collection %q", name)
	}
	return true, app.DropCollection(ctx, client.NewDropCollectionOption(name), client.WithRetryDisabled())
}

func runningRequestSquaredL2(probe, stored entity.FloatVector) float64 {
	var distance float64
	for i, value := range probe {
		delta := float64(value) - float64(stored[i])
		distance += delta * delta
	}
	return distance
}

// Allow near ties across float32 accumulation orders independently of wire score tolerance.
func runningL2RankSlack(cutoff float64) float64 {
	value := float32(cutoff)
	return 64 * float64(math.Nextafter32(value, float32(math.Inf(1)))-value)
}

// Check rank using reconstructed distances even when two responses repeat the same ID swap.
func checkRunningL2Rank(t *testing.T, largest, current float64) float64 {
	t.Helper()
	if largest > current+runningL2RankSlack(current) {
		t.Fatalf("L2 rank inversion: %g before %g", largest, current)
	}
	return math.Max(largest, current)
}

// A correct distance for each returned ID does not rule out a missing nearer row.
func checkRunningFlatCoverage(probe entity.FloatVector, inserted []entity.FloatVector, seen map[int64]bool, oddOnly bool) error {
	var cutoff float64
	for id := range seen {
		cutoff = math.Max(cutoff, runningRequestSquaredL2(probe, inserted[id]))
	}
	threshold := cutoff - runningL2RankSlack(cutoff)
	first, step := 0, 1
	if oddOnly {
		first, step = 1, 2
	}
	for id := first; id < len(inserted); id += step {
		vector := inserted[id]
		var distance float64
		// Squared L2 can only increase as we add dimensions.
		for i, v := range probe {
			delta := float64(v) - float64(vector[i])
			distance += delta * delta
			if distance >= threshold {
				break
			}
		}
		if distance < threshold && !seen[int64(id)] {
			return fmt.Errorf("FLAT Search omitted ID %d with L2 %g below cutoff %g", id, distance, cutoff)
		}
	}
	return nil
}

func requireRunningFlatCoverage(t *testing.T, vectors []entity.Vector, inserted []entity.FloatVector, returned []map[int64]bool, oddOnly bool) {
	t.Helper()
	// Bound CPU use and report failures on the test goroutine.
	const workers = 4
	var wg sync.WaitGroup
	var failures [workers]error
	for worker := range workers {
		wg.Go(func() {
			for query := worker; query < len(returned); query += workers {
				probe := vectors[query].(entity.FloatVector)
				if err := checkRunningFlatCoverage(probe, inserted, returned[query], oddOnly); err != nil {
					failures[worker] = fmt.Errorf("FLAT query %d: %w", query, err)
					return
				}
			}
		})
	}
	wg.Wait()
	for _, err := range failures {
		require.NoError(t, err)
	}
}

func requireRunningL2Page(t *testing.T, hits client.ResultSet, limit int, probe entity.FloatVector, inserted []entity.FloatVector) map[int64]bool {
	t.Helper()
	require.NoError(t, hits.Err)
	require.Equal(t, limit, hits.ResultCount)
	require.NotNil(t, hits.IDs)
	require.Equal(t, limit, hits.IDs.Len())
	require.Len(t, hits.Scores, limit)
	seen := make(map[int64]bool, limit)
	var largest float64
	for rank, score := range hits.Scores {
		id, err := hits.IDs.GetAsInt64(rank)
		require.NoError(t, err)
		require.GreaterOrEqual(t, id, int64(0))
		require.Less(t, id, int64(len(inserted)))
		require.NotContains(t, seen, id, "duplicate Search primary key at rank %d", rank)
		seen[id] = true
		require.True(t, score >= 0 && !math.IsInf(float64(score), 0), "invalid L2 score at rank %d: %v", rank, score)
		want := runningRequestSquaredL2(probe, inserted[id])
		largest = checkRunningL2Rank(t, largest, want)
		require.InDelta(t, want, score, 1e-5*math.Max(1, want), "Search ID %d", id)
		if rank > 0 {
			require.GreaterOrEqual(t, score, hits.Scores[rank-1], "L2 scores out of order at rank %d", rank)
		}
	}
	return seen
}

// TestListAndCancelRunningSearch runs a wide search in the background, finds
// it with ListRunningRequests, cancels it by id and checks that the search
// fails with the cancel reason.
func TestListAndCancelRunningSearch(t *testing.T) {
	t.Parallel()

	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	counter := &runningRequestSearchWireCounter{}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(counter),
		grpc.WithChainUnaryInterceptor(checkRunningSearchTarget(common.DefaultFloatVecFieldName, "L2"), checkRunningDQLResponse))
	mc := hp.CreateMilvusClient(ctx, t, cfg)

	const rowCount = 30_000
	prepare, schema := createRunningRequestCollection(t, ctx, mc, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	inserted := insertRunningRequestVectors(t, ctx, mc.Client, schema, rowCount)
	prepare.FlushData(ctx, t, mc, schema.CollectionName)
	prepare.CreateIndex(ctx, t, mc, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{common.DefaultFloatVecFieldName: index.NewFlatIndex(entity.L2)}))
	prepare.Load(ctx, t, mc, hp.NewLoadParams(schema.CollectionName))

	// A FLAT search over 30,000 rows with 4,096 queries gives
	// List and Cancel time to observe the request.
	const nq = 4096
	const limit = 10
	reason := "go sdk cancel test-" + strings.Repeat("cancel", 2048) + "-end"
	vectors := hp.GenSearchVectors(nq, common.DefaultDim, entity.FieldTypeFloatVector)
	expr := fmt.Sprintf("%s >= 0", common.DefaultInt64FieldName)
	controlSearch := func() ([]client.ResultSet, error) {
		return mc.Search(ctx, client.NewSearchOption(schema.CollectionName, limit, vectors[:1]).
			WithFilter(expr).
			WithConsistencyLevel(entity.ClStrong))
	}
	checkControl := func(results []client.ResultSet) {
		t.Helper()
		require.Len(t, results, 1)
		hits := results[0]
		seen := requireRunningL2Page(t, hits, limit, vectors[0].(entity.FloatVector), inserted)
		require.NoError(t, checkRunningFlatCoverage(vectors[0].(entity.FloatVector), inserted, seen, false))
	}
	baseline, err := controlSearch()
	require.NoError(t, err)
	checkControl(baseline)
	// Keep the immediate cancellation independent of the snapshot and filter RPCs.
	seenIDs := make(runningCancelHistory)
	taskOwners := make(runningTaskOwners)
	run := func(filters bool, reason string) *entity.RunningRequest {
		t.Helper()
		batch := vectors
		for attempt := 0; attempt < 2; attempt++ {
			if attempt == 1 {
				t.Log("Search completed normally before cancellation; doubling NQ once")
				batch = append(slices.Clone(vectors), vectors...)
			}
			snapshot := cancelRunningSearch(t, ctx, mc.Client, counter, schema.CollectionName, expr, reason, batch, inserted, filters, seenIDs, taskOwners)
			if snapshot != nil {
				return snapshot
			}
		}
		t.Fatal("Search completed normally before cancellation on both attempts")
		return nil
	}
	snapshot := run(false, reason)
	controlBefore := counter.sent.Load()
	control, err := controlSearch()
	require.NoError(t, err)
	require.EqualValues(t, 1, counter.sent.Load()-controlBefore, "post-cancel control Search must use one RPC")
	checkControl(control)
	require.Equal(t, baseline[0].IDs, control[0].IDs)
	require.InDeltaSlice(t, baseline[0].Scores, control[0].Scores, 1e-5)

	// Canceling the same id again: it is gone, so it is reported as not found.
	again, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(snapshot.ID))
	common.CheckErr(t, err, true)
	requireCompleteRunningRequestNodes(t, again.NodeResults)
	requireRunningRequestOwnerAnswer(t, again.NodeResults, snapshot.ProxyID)
	require.Empty(t, again.Canceled)
	require.Equal(t, []string{snapshot.ID}, again.NotFound)
	require.Empty(t, again.Undetermined)

	run(true, "go filter cancel-"+client.NewClientRequestID())
	t.Run("mixed-batch", func(t *testing.T) {
		beforeBatch := counter.sent.Load()
		assertMixedRunningSearchBatch(t, ctx, mc.Client, schema.CollectionName, snapshot, vectors, seenIDs, taskOwners)
		require.EqualValues(t, 2, counter.sent.Load()-beforeBatch, "mixed batch must send exactly the two original Search RPCs")
	})
	checkRunningExpressionBoundaries(t, ctx, mc.Client, schema.CollectionName, vectors, counter)
	t.Run("cancel-isolates-control", func(t *testing.T) {
		assertRunningSearchCancelIsolation(t, ctx, mc.Client, schema.CollectionName, vectors, inserted, counter)
	})
}

type runningCancelAttempt struct {
	user   string
	reason string
}

// Reserve each observed request ID even when the request finishes before Cancel.
type runningCancelHistory map[string]runningCancelAttempt

func (history runningCancelHistory) observe(t *testing.T, row *entity.RunningRequest, reason string) {
	t.Helper()
	if history != nil {
		_, reused := history[row.ID]
		require.False(t, reused, "reused request ID %s", row.ID)
		for _, previous := range history {
			require.Equal(t, previous.user, row.User, "same client must report the same user across attempts")
		}
		history[row.ID] = runningCancelAttempt{user: row.User, reason: reason}
	}
}

func (history runningCancelHistory) checkReason(t *testing.T, err error, reason string) {
	t.Helper()
	require.ErrorContains(t, err, reason)
	for _, previous := range history {
		if previous.reason != reason {
			require.NotContains(t, err.Error(), previous.reason)
		}
	}
}

// Short DQL requests can register and finish during the first fixed sleep.
const immediateListPolls = 3

// A nil snapshot signals a missed window, never an accepted cancellation.
func cancelRunningSearch(t *testing.T, ctx context.Context, mc *client.Client, counter *runningRequestSearchWireCounter, collection, expr, reason string, vectors []entity.Vector, inserted []entity.FloatVector, filters bool, seenIDs runningCancelHistory, taskOwners runningTaskOwners) *entity.RunningRequest {
	t.Helper()
	const limit = 10
	before := counter.sent.Load()
	searchCtx, cancelSearch := context.WithCancel(ctx)
	searchErr := make(chan error, 1)
	defer finishRunningDQL(t, cancelSearch, mc, collection, searchErr)
	window := runningSearchWindow{submitted: time.Now()}
	traceID := client.NewClientRequestID()
	reason = traceID + ": " + reason
	var results []client.ResultSet
	go func() {
		defer close(searchErr)
		var err error
		results, err = mc.Search(client.WithClientRequestID(searchCtx, traceID), client.NewSearchOption(collection, limit, vectors).
			WithFilter(expr).
			WithConsistencyLevel(entity.ClStrong))
		searchErr <- err
	}()

	var previous []*entity.RunningRequest
	requireRemoved := func(checkCtx context.Context) {
		t.Helper()
		listed, err := mc.ListRunningRequests(checkCtx, client.NewListRunningRequestsOption().WithCollectionName(collection))
		require.NoError(t, err)
		requireCompleteRunningRequestNodes(t, listed.NodeResults)
		if len(previous) != 0 {
			requireRunningRequestOwnerAnswer(t, listed.NodeResults, previous[0].ProxyID)
		}
		require.Empty(t, listed.Requests, "completed Search still registered")
	}
	finishedNormally := func(missing bool) bool {
		t.Helper()
		if missing {
			// Check a miss immediately, before waiting for the response in transit.
			checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			requireRemoved(checkCtx)
			select {
			case err := <-searchErr:
				require.NoError(t, err)
			case <-searchCtx.Done():
				t.Fatal(searchCtx.Err())
			}
		} else {
			select {
			case err := <-searchErr:
				require.NoError(t, err)
			default:
				return false
			}
			// Completion during List also requires proof of removal before a fresh submission.
			requireRemoved(ctx)
		}
		require.EqualValues(t, 1, counter.sent.Load()-before)
		require.Len(t, results, len(vectors))
		returned := make([]map[int64]bool, len(results))
		for i, page := range results {
			returned[i] = requireRunningL2Page(t, page, limit, vectors[i].(entity.FloatVector), inserted)
		}
		requireRunningFlatCoverage(t, vectors, inserted, returned, false)
		return true
	}
	var running *entity.RunningRequest
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for poll := 0; running == nil && time.Now().Before(deadline); poll++ {
		if (len(previous) == 0 || previous[0].Elapsed >= 0) && finishedNormally(false) {
			return nil
		}
		list, listStart, listEnd := readRunningTargets(t, listCtx, mc, collection, taskOwners)
		require.LessOrEqual(t, len(list.Requests), 1)
		for _, row := range list.Requests {
			require.EqualValues(t, len(vectors), row.NQ)
			require.EqualValues(t, limit, row.TopK)
			requireLiveMetadataSince(t, row, listStart.Sub(listEnd))
			require.Equal(t, traceID, row.TraceID)
			require.Equal(t, "Search", row.Type)
			require.Equal(t, runningRequestsDatabase(t), row.DBName)
			require.Equal(t, expr, row.Expr)
			require.Equal(t, collection, row.CollectionName)
			requireRunningRequestOwnerAnswer(t, list.NodeResults, row.ProxyID)
			if filters {
				window.check(t, row, listStart, listEnd)
			}
			if len(previous) == 0 {
				seenIDs.observe(t, row, reason)
			}
			if row.Elapsed >= 0 && row.State == "Running" {
				running = row
			}
		}
		if len(list.Requests) == 0 && len(previous) != 0 {
			requireRunningRequestOwnerAnswer(t, list.NodeResults, previous[0].ProxyID)
			finishedNormally(true)
			return nil
		}
		requireSearchPollProgress(t, previous, list.Requests)
		previous = list.Requests

		// Confirm a raced registration immediately, even if it already says Running.
		if len(previous) != 0 && previous[0].Elapsed < 0 {
			continue
		}
		if running == nil && (len(previous) != 0 || poll >= immediateListPolls) {
			time.Sleep(10 * time.Millisecond)
		}
	}
	require.NotNil(t, running, "the search never showed up in ListRunningRequests")

	latest := running
	if filters {
		latest = assertRunningSearchSnapshot(t, ctx, mc, running, &window, taskOwners)
		if latest != nil {
			latest = assertRunningSearchFilters(t, ctx, mc, latest, &window, taskOwners)
		}
	}
	if latest == nil {
		finishedNormally(true)
		return nil
	}
	if finishedNormally(false) {
		return nil
	}
	cancelStart := time.Now()
	res, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(running.ID).
		WithUser(running.User).WithReason(reason))
	cancelEnd := time.Now()
	common.CheckErr(t, err, true)
	requireRunningSnapshots(t, cancelStart, res.Canceled, taskOwners)
	requireRunningRequestOwnerAnswer(t, res.NodeResults, running.ProxyID)
	if len(res.NotFound) != 0 {
		requireCompleteRunningRequestNodes(t, res.NodeResults)
		require.Equal(t, []string{running.ID}, res.NotFound)
		require.Empty(t, res.Canceled)
		require.Empty(t, res.Undetermined)
		finishedNormally(true)
		return nil
	}
	require.Len(t, res.Canceled, 1)
	snapshot := res.Canceled[0]
	requireLiveRequestProgress(t, latest, snapshot)
	if filters {
		window.check(t, snapshot, cancelStart, cancelEnd)
	}
	require.Empty(t, res.NotFound)
	require.Empty(t, res.Undetermined)

	select {
	case err := <-searchErr:
		require.Error(t, err, "the canceled search returned a result")
		var coded interface{ Code() int32 }
		require.True(t, errors.As(err, &coded), "Search error has no server code: %v", err)
		require.EqualValues(t, 3002, coded.Code(), "RPC returned: %v", err)
		seenIDs.checkReason(t, err, reason)
		require.NotContains(t, err.Error(), wrongUserCancelReason)
	case <-time.After(60 * time.Second):
		t.Fatal("the search did not return within 60s of being canceled")
	}

	require.EqualValues(t, 1, counter.sent.Load()-before, "operator-canceled Search must not be retransmitted")

	// Match the Python lifecycle: check List once immediately after error 3002.
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
	require.NoError(t, err)
	requireRunningRequestOwnerAnswer(t, listed.NodeResults, running.ProxyID)
	for _, node := range listed.NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
	require.Empty(t, listed.Requests, "private collection still has a registered request")
	return snapshot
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
		require.True(t, errors.As(err, &coded), "RPC error has no server code: %v", err)
		require.EqualValues(t, 1101, coded.Code(), "RPC returned: %v", err)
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
			requireCompleteRunningRequestNodes(t, result.NodeResults)
			require.ElementsMatch(t, ids, result.NotFound)
			require.Empty(t, result.Canceled)
			require.Empty(t, result.Undetermined)
		})
	}
}

func assertMixedRunningSearchBatch(t *testing.T, ctx context.Context, mc *client.Client, collection string, retired *entity.RunningRequest, vectors []entity.Vector, seenIDs runningCancelHistory, taskOwners runningTaskOwners) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)

	const reason = "go sdk mixed batch cancellation"
	const unknownID = "999999-to03zu-3a2"
	start := make(chan struct{})
	calls := make(map[string]<-chan runningSearchOutcome)
	traces := make(map[string]string)
	var pending [2]<-chan runningSearchOutcome
	for i := range pending {
		expr := fmt.Sprintf("%s >= -%d", common.DefaultInt64FieldName, i+1)
		finished := make(chan runningSearchOutcome, 1)
		calls[expr] = finished
		pending[i] = finished
		traceID := client.NewClientRequestID()
		traces[expr] = traceID
		go func() {
			defer close(finished)
			<-start
			_, err := mc.Search(client.WithClientRequestID(ctx, traceID), client.NewSearchOption(collection, 10, vectors).
				WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
			finished <- runningSearchOutcome{err: err}
		}()
	}
	defer finishRunningDQL(t, cancel, mc, collection, pending[:]...)
	close(start)

	var previous []*entity.RunningRequest
	var ids []string
	matched := make(map[string]bool, len(calls))
	targets := make(map[string]*entity.RunningRequest, len(calls))
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for poll := 0; time.Now().Before(deadline); poll++ {
		listed := pollRunningTargets(t, listCtx, mc, collection, taskOwners, previous, len(calls))
		ids = ids[:0]
		clear(targets)
		clear(matched)
		for _, row := range listed.Requests {
			require.Contains(t, calls, row.Expr, "unexpected Search on the private collection")
			require.Equal(t, runningRequestsDatabase(t), row.DBName)
			require.False(t, matched[row.Expr], "duplicate List row for %s", row.Expr)
			// Reject IDs from all previous attempts, including early completions and the filter check.
			_, reused := seenIDs[row.ID]
			require.False(t, reused, "reused request ID %s", row.ID)
			require.Equal(t, retired.User, row.User, "same client must report the same user for %s", row.Expr)
			require.Equal(t, collection, row.CollectionName)
			require.Equal(t, "Search", row.Type)
			require.Equal(t, traces[row.Expr], row.TraceID)
			require.EqualValues(t, len(vectors), row.NQ)
			require.EqualValues(t, 10, row.TopK)
			requireLiveRequestMetadata(t, row)
			requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
			matched[row.Expr] = true
			ids = append(ids, row.ID)
			targets[row.ID] = row
		}
		requirePendingSearches(t, calls)
		requireSearchPollProgress(t, previous, listed.Requests)
		previous = listed.Requests
		if len(ids) == len(calls) {
			break
		}
		if poll >= immediateListPolls {
			time.Sleep(10 * time.Millisecond)
		}
	}
	require.Len(t, ids, len(calls))
	require.NotEqual(t, ids[0], ids[1])
	requirePendingSearches(t, calls)

	cancelStart := time.Now()
	result, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(ids[0], retired.ID, unknownID, ids[1]).WithReason(reason))
	require.NoError(t, err)
	requireRunningSnapshots(t, cancelStart, result.Canceled, taskOwners)
	requireCompleteRunningRequestNodes(t, result.NodeResults)
	requireRunningRequestOwnerAnswer(t, result.NodeResults, retired.ProxyID)
	canceled := make([]string, 0, len(result.Canceled))
	for _, row := range result.Canceled {
		original, ok := targets[row.ID]
		require.True(t, ok, "unexpected canceled request ID %q", row.ID)
		requireRunningRequestOwnerAnswer(t, result.NodeResults, original.ProxyID)
		requireLiveRequestProgress(t, original, row)
		canceled = append(canceled, row.ID)
	}
	for _, id := range result.NotFound {
		if target := targets[id]; target != nil {
			reportMissedSearch(t, ctx, id, calls[target.Expr])
		}
	}
	require.ElementsMatch(t, ids, canceled)
	require.ElementsMatch(t, []string{retired.ID, unknownID}, result.NotFound)
	require.Empty(t, result.Undetermined)

	for expr, finished := range calls {
		select {
		case outcome := <-finished:
			err := outcome.err
			var coded interface{ Code() int32 }
			require.Error(t, err, expr)
			require.True(t, errors.As(err, &coded), "Search error has no server code: %v", err)
			require.EqualValues(t, 3002, coded.Code(), "RPC returned: %v", err)
			seenIDs.checkReason(t, err, reason)
		case <-ctx.Done():
			t.Fatalf("Canceled Search %s did not exit: %v", expr, ctx.Err())
		}
	}
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(collection))
	require.NoError(t, err)
	requireCompleteRunningRequestNodes(t, listed.NodeResults)
	for _, target := range targets {
		requireRunningRequestOwnerAnswer(t, listed.NodeResults, target.ProxyID)
	}
	require.Empty(t, listed.Requests, "test collection still has registered requests after batch Cancel")
}

type runningSearchOutcome struct {
	result []client.ResultSet
	err    error
}

func requirePendingSearches(t *testing.T, calls map[string]<-chan runningSearchOutcome) {
	t.Helper()
	// Check every caller before failing so an early success cannot hide a sibling's RPC error.
	for expr, done := range calls {
		select {
		case result := <-done:
			t.Errorf("Search %q completed before Cancel: %v", expr, result.err)
		default:
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func reportMissedSearch(t *testing.T, ctx context.Context, id string, done <-chan runningSearchOutcome) {
	t.Helper()
	select {
	case result := <-done:
		t.Errorf("Cancel missed Search %s, original error: %v", id, result.err)
	case <-ctx.Done():
		t.Errorf("Cancel missed Search %s while the response was still pending: %v", id, ctx.Err())
	}
}

// assertRunningSearchCancelIsolation checks two public requests with distinct
// filters.
func assertRunningSearchCancelIsolation(t *testing.T, ctx context.Context, mc *client.Client, collection string, vectors []entity.Vector, inserted []entity.FloatVector, counter *runningRequestSearchWireCounter) {
	t.Helper()
	taskOwners := make(runningTaskOwners)
	const topK = 10
	targetExpr := fmt.Sprintf("%s %% 2 == 0", common.DefaultInt64FieldName)
	controlExpr := fmt.Sprintf("%s %% 2 == 1", common.DefaultInt64FieldName)
	search := func(ctx context.Context, expr string) ([]client.ResultSet, error) {
		return mc.Search(ctx, client.NewSearchOption(collection, topK, vectors).
			WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
	}
	baseline, err := search(ctx, controlExpr)
	require.NoError(t, err)
	require.Len(t, baseline, len(vectors))
	rowCount := len(inserted)
	returned := make([]map[int64]bool, len(baseline))
	for query, hits := range baseline {
		probe := vectors[query].(entity.FloatVector)
		require.NoError(t, hits.Err)
		require.NotNil(t, hits.IDs)
		require.Equal(t, topK, hits.ResultCount)
		require.Equal(t, topK, hits.IDs.Len())
		require.Len(t, hits.Scores, topK)
		seen := make(map[int64]bool, topK)
		var largest float64
		for rank, score := range hits.Scores {
			id, err := hits.IDs.GetAsInt64(rank)
			require.NoError(t, err)
			if id < 0 || id >= int64(rowCount) || id%2 != 1 || seen[id] {
				t.Fatalf("control Search baseline query %d rank %d: expected a distinct odd primary key in [0, %d), got %d", query, rank, rowCount, id)
			}
			seen[id] = true
			if math.IsNaN(float64(score)) || math.IsInf(float64(score), 0) || score < 0 ||
				(rank > 0 && score < hits.Scores[rank-1]) {
				t.Fatalf("control Search baseline query %d rank %d: invalid or unordered L2 scores %v", query, rank, hits.Scores)
			}
			// Both multi-query responses could repeat the same slot.
			want := runningRequestSquaredL2(probe, inserted[id])
			largest = checkRunningL2Rank(t, largest, want)
			if math.Abs(float64(score)-want) > 1e-5*math.Max(1, want) {
				t.Fatalf("control Search query %d ID %d: got L2 %g, want %g", query, id, score, want)
			}
		}
		returned[query] = seen
	}
	requireRunningFlatCoverage(t, vectors, inserted, returned, true)
	before := counter.sent.Load()
	traces := map[string]string{
		targetExpr:  client.NewClientRequestID(),
		controlExpr: client.NewClientRequestID(),
	}
	require.NotEmpty(t, traces[targetExpr])
	require.NotEmpty(t, traces[controlExpr])
	require.NotEqual(t, traces[targetExpr], traces[controlExpr])
	ctx, stop := context.WithCancel(ctx)
	start := make(chan struct{})
	calls := make(map[string]<-chan runningSearchOutcome, 2)
	for _, expr := range []string{targetExpr, controlExpr} {
		done := make(chan runningSearchOutcome, 1)
		calls[expr] = done
		go func() {
			defer close(done)
			<-start
			result, err := search(client.WithClientRequestID(ctx, traces[expr]), expr)
			done <- runningSearchOutcome{result, err}
		}()
	}
	defer finishRunningDQL(t, stop, mc, collection, calls[targetExpr], calls[controlExpr])
	close(start)

	var previous []*entity.RunningRequest
	rows := make(map[string]*entity.RunningRequest, len(calls))
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for poll := 0; time.Now().Before(deadline); poll++ {
		clear(rows)
		listed := pollRunningTargets(t, listCtx, mc, collection, taskOwners, previous, len(calls))
		for _, row := range listed.Requests {
			require.Contains(t, calls, row.Expr, "unexpected Search on the private collection")
			require.Equal(t, runningRequestsDatabase(t), row.DBName)
			require.NotContains(t, rows, row.Expr)
			requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
			require.Equal(t, "Search", row.Type)
			require.Equal(t, collection, row.CollectionName)
			require.Equal(t, traces[row.Expr], row.TraceID, "List trace for %s", row.Expr)
			require.EqualValues(t, len(vectors), row.NQ)
			require.EqualValues(t, topK, row.TopK)
			requireLiveRequestMetadata(t, row)
			rows[row.Expr] = row
		}
		requirePendingSearches(t, calls)
		requireSearchPollProgress(t, previous, listed.Requests)
		previous = listed.Requests
		if len(rows) == len(calls) {
			break
		}
		if poll >= immediateListPolls {
			time.Sleep(10 * time.Millisecond)
		}
	}
	require.Len(t, rows, len(calls))
	listedTarget := rows[targetExpr]
	require.NotEqual(t, listedTarget.ID, rows[controlExpr].ID)
	require.Equal(t, listedTarget.User, rows[controlExpr].User, "target and control use the same client")
	requirePendingSearches(t, calls)
	const reason = "isolation"
	cancelStart := time.Now()
	canceled, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(listedTarget.ID).WithReason(reason))
	require.NoError(t, err)
	requireRunningSnapshots(t, cancelStart, canceled.Canceled, taskOwners)
	if slices.Contains(canceled.NotFound, listedTarget.ID) {
		reportMissedSearch(t, ctx, listedTarget.ID, calls[targetExpr])
	}
	require.Len(t, canceled.Canceled, 1)
	requireRunningRequestOwnerAnswer(t, canceled.NodeResults, listedTarget.ProxyID)
	requireLiveRequestProgress(t, listedTarget, canceled.Canceled[0])
	require.Empty(t, canceled.NotFound)
	require.Empty(t, canceled.Undetermined)

	select {
	case target := <-calls[targetExpr]:
		var coded interface{ Code() int32 }
		require.True(t, errors.As(target.err, &coded), "RPC error has no server code: %v", target.err)
		require.EqualValues(t, 3002, coded.Code(), "RPC returned: %v", target.err)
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
			require.Equal(t, topK, hits.ResultCount)
			require.Equal(t, baseline[i].IDs, hits.IDs)
			require.Len(t, hits.Scores, topK)
			require.True(t, hits.Scores[0] >= 0 && slices.IsSorted(hits.Scores), "invalid L2 order for query %d", i)
			require.InDeltaSlice(t, baseline[i].Scores, hits.Scores, 1e-5)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.EqualValues(t, 2, counter.sent.Load()-before, "isolation must send exactly the target and control Search RPCs")
	listed := pollRunningTargets(t, ctx, mc, collection, taskOwners, nil, 0)
	for _, row := range rows {
		requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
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
	// A lost reply can hide a committed batch. Only retry explicit rejections.
	inserted, err := app.Insert(ctx, client.NewColumnBasedInsertOption(schema.CollectionName).
		WithColumns(columns...).WithColumns(dynamic...), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	requireRunningInsert(t, inserted, 0, rowCount, entity.FieldTypeInt64)
	return expectedVectors
}

// These fixtures submit consecutive keys. Check the entire batch without assuming reply order.
func requireRunningInsert(t *testing.T, result client.InsertResult, start, size int, pkType entity.FieldType) {
	t.Helper()
	require.EqualValues(t, size, result.InsertCount)
	require.NotNil(t, result.IDs)
	require.Equal(t, pkType, result.IDs.Type())
	require.Equal(t, size, result.IDs.Len())
	seen := make([]bool, size)
	for i := 0; i < size; i++ {
		key, err := result.IDs.Get(i)
		if err != nil {
			t.Fatalf("insert key %d: %v", i, err)
		}
		id, ok := key.(int64)
		if text, isString := key.(string); isString {
			id, err = strconv.ParseInt(text, 10, 64)
			ok = err == nil && strconv.FormatInt(id, 10) == text
		}
		if !ok || id < int64(start) || id >= int64(start+size) || seen[int(id)-start] {
			t.Fatalf("unexpected or duplicate insert key %v for batch [%d, %d)", key, start, start+size)
		}
		seen[int(id)-start] = true
	}
}

func requireRunningInt64PKs(t *testing.T, ids column.Column, size int) *column.ColumnInt64 {
	t.Helper()
	primary, ok := ids.(*column.ColumnInt64)
	require.True(t, ok, "expected Int64 primary keys, got %T", ids)
	require.Equal(t, size, primary.Len())
	if primary.Nullable() {
		for i := 0; i < size; i++ {
			isNull, err := primary.IsNull(i)
			require.NoError(t, err)
			require.False(t, isNull, "NULL primary key at row %d", i)
		}
	}
	return primary
}

func TestCancelGoQueryAndHybridSearch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	queryCalls := &runningRequestSearchWireCounter{methods: []string{"/Query"}}
	hybridCalls := &runningRequestSearchWireCounter{methods: []string{"/HybridSearch"}}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(queryCalls), grpc.WithStatsHandler(hybridCalls),
		grpc.WithChainUnaryInterceptor(checkRunningSearchTarget(common.DefaultFloatVecFieldName, "L2"), checkRunningDQLResponse))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	prepare, schema := createRunningRequestCollection(t, ctx, app, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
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
			primary := requireRunningInt64PKs(t, control.GetColumn(common.DefaultInt64FieldName), control.ResultCount)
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
		require.ElementsMatch(t, []string{common.DefaultInt64FieldName, field}, queryCalls.lastFields.Load())
		before = queryCalls.sent.Load()
		checkControl()
		require.EqualValues(t, 1, queryCalls.sent.Load()-before, "control Query must use its original RPC")
	})

	t.Run("HybridSearch", func(t *testing.T) {
		const nq, topK, rrfK = 4096, 10, 60
		// Offset the two ANN inputs so copying one branch cannot reproduce the expected fusion.
		vectors := hp.GenSearchVectors(nq+1, common.DefaultDim, entity.FieldTypeFloatVector)
		vectors[0], vectors[1] = expectedVectors[0], expectedVectors[1]
		hybrid := func(ctx context.Context, count int) ([]client.ResultSet, error) {
			left := client.NewAnnRequest(field, topK, vectors[:count]...).WithFilter(expr)
			right := client.NewAnnRequest(field, topK, vectors[1:count+1]...).WithFilter(expr)
			ctx = context.WithValue(ctx, runningHybridProbesKey{}, vectors[:count+1])
			return app.HybridSearch(ctx, client.NewHybridSearchOption(schema.CollectionName, topK, left, right).
				WithReranker(client.NewRRFReranker().WithK(rrfK)).WithConsistencyLevel(entity.ClStrong))
		}
		branches, err := app.Search(ctx, client.NewSearchOption(schema.CollectionName, topK, vectors[:2]).
			WithANNSField(field).WithFilter(expr).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Len(t, branches, 2)
		fused := make(map[int64]float32, 2*topK)
		for probe, branch := range branches {
			input := vectors[probe].(entity.FloatVector)
			seen := requireRunningL2Page(t, branch, topK, input, expectedVectors)
			for rank := 0; rank < topK; rank++ {
				id, err := branch.IDs.GetAsInt64(rank)
				require.NoError(t, err)
				if rank == 0 {
					require.Equal(t, int64(probe), id)
				}
				fused[id] += 1.0 / float32(rrfK+rank+1)
			}
			require.NoError(t, checkRunningFlatCoverage(input, expectedVectors, seen, false))
		}
		// Milvus breaks equal RRF scores by ascending primary key.
		ranked := slices.SortedFunc(maps.Keys(fused), func(a, b int64) int {
			if fused[a] == fused[b] {
				return cmp.Compare(a, b)
			}
			return cmp.Compare(fused[b], fused[a])
		})
		checkFusion := func(results []client.ResultSet) {
			t.Helper()
			require.Len(t, results, 1)
			require.NoError(t, results[0].Err)
			require.Equal(t, topK, results[0].ResultCount)
			require.Len(t, results[0].Scores, topK)
			ids := results[0].IDs
			require.NotNil(t, ids)
			require.Equal(t, topK, ids.Len())
			for rank, score := range results[0].Scores {
				id, err := ids.GetAsInt64(rank)
				require.NoError(t, err)
				require.Equal(t, ranked[rank], id, "wrong HybridSearch primary key at rank %d", rank)
				require.InDelta(t, fused[id], score, 1e-6, "two-branch RRF score for ID %d", id)
				if rank > 0 {
					require.GreaterOrEqual(t, results[0].Scores[rank-1], score)
				}
			}
		}
		baseline, err := hybrid(ctx, 1)
		require.NoError(t, err)
		checkFusion(baseline)
		before := hybridCalls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, schema.CollectionName, "HybridSearch", expr, 2*nq, topK, func(ctx context.Context) error {
			_, err := hybrid(ctx, nq)
			return err
		})
		require.EqualValues(t, 1, hybridCalls.sent.Load()-before, "canceled HybridSearch was retransmitted")
		before = hybridCalls.sent.Load()
		control, err := hybrid(ctx, 1)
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

// Each sender closes its buffered result channel, so an early assertion can
// wait for the call even if it already consumed the result.
func finishRunningDQL[T any](t *testing.T, stop context.CancelFunc, operator *client.Client, collection string, results ...<-chan T) {
	stop()
	if !t.Failed() {
		return
	}
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, result := range results {
		var value T
		for open := true; open; {
			select {
			case value, open = <-result:
				if open {
					var err error
					switch v := any(value).(type) {
					case error:
						err = v
					case runningSearchOutcome:
						err = v.err
					}
					// A remote cancellation can arrive before stop. Its code alone cannot identify the source.
					if err != nil {
						t.Logf("Concurrent DQL on %q returned: %v", collection, err)
					}
				}
			case <-ctx.Done():
				t.Errorf("Timed out waiting for DQL to exit on %q", collection)
				return
			}
		}
	}

	// Client cancellation can return before the Proxy unregisters the call.
	// The next subtest reuses this private collection and expects an empty List.
	option := client.NewListRunningRequestsOption().WithCollectionName(collection)
	var lastNodeErr error
	for {
		listed, err := operator.ListRunningRequests(ctx, option)
		if err == nil {
			if len(listed.NodeResults) == 0 {
				t.Errorf("Empty node results while verifying DQL cleanup on %q", collection)
				return
			}
			seenNodes := make(map[int64]struct{}, len(listed.NodeResults))
			transientNodeErr := false
			for _, node := range listed.NodeResults {
				if node.NodeID <= 0 {
					t.Errorf("Invalid node ID %d while verifying DQL cleanup on %q", node.NodeID, collection)
					return
				}
				if _, dup := seenNodes[node.NodeID]; dup {
					t.Errorf("Duplicate node ID %d while verifying DQL cleanup on %q", node.NodeID, collection)
					return
				}
				seenNodes[node.NodeID] = struct{}{}
				if node.Unimplemented {
					t.Errorf("Node %d reported unimplemented while verifying DQL cleanup on %q", node.NodeID, collection)
					return
				}
				if node.Err != nil {
					if !transientRunningCleanup(node.Err) {
						t.Errorf("Node %d failed while verifying DQL cleanup on %q: %v", node.NodeID, collection, node.Err)
						return
					}
					lastNodeErr = node.Err
					transientNodeErr = true
				}
			}
			if !transientNodeErr {
				lastNodeErr = nil
				if len(listed.Requests) == 0 {
					return
				}
			}
		} else if !transientRunningCleanup(err) {
			t.Errorf("Cannot verify DQL cleanup on %q: %v", collection, err)
			return
		}
		select {
		case <-ctx.Done():
			if lastNodeErr != nil {
				t.Errorf("Timed out waiting for clean empty List on %q (last node error: %v): %v", collection, lastNodeErr, ctx.Err())
			} else {
				t.Errorf("Timed out waiting for an empty List on %q: %v", collection, ctx.Err())
			}
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func cancelGoDQL(t *testing.T, ctx context.Context, operator *client.Client, collection, kind, expr string, nq, topK int, call func(context.Context) error) {
	t.Helper()
	require.True(t, tryCancelGoDQL(t, ctx, operator, collection, kind, expr, nq, topK, nil, make(runningTaskOwners), call), "%s completed before cancellation", kind)
}

// A false result requires a normal response and an empty List, with no accepted cancellation.
func tryCancelGoDQL(t *testing.T, ctx context.Context, operator *client.Client, collection, kind, expr string, nq, topK int, seenIDs runningCancelHistory, taskOwners runningTaskOwners, call func(context.Context) error) bool {
	t.Helper()
	traceID := client.NewClientRequestID()
	reason := "go dql cancellation " + common.GenRandomString("rr", 8) + "\nsecond line of cancellation reason"
	callCtx, stop := context.WithCancel(client.WithClientRequestID(ctx, traceID))
	finished := make(chan error, 1)
	defer finishRunningDQL(t, stop, operator, collection, finished)
	go func() {
		defer close(finished)
		finished <- call(callCtx)
	}()
	var row *entity.RunningRequest
	completed := func(err error) bool {
		t.Helper()
		require.NoError(t, err)
		listed := pollRunningTargets(t, ctx, operator, collection, taskOwners, nil, 0)
		if row != nil {
			requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
		}
		require.Empty(t, listed.Requests, "completed %s is still registered", kind)
		return false
	}
	finishMissing := func() bool {
		t.Helper()
		// Verify removal before waiting for the in-transit result, never after it.
		listed := pollRunningTargets(t, ctx, operator, collection, taskOwners, nil, 0)
		requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
		require.Empty(t, listed.Requests, "missed a live request")
		select {
		case err := <-finished:
			require.NoError(t, err)
		case <-callCtx.Done():
			t.Fatal(callCtx.Err())
		}
		return false
	}
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for poll := 0; time.Now().Before(deadline); poll++ {
		select {
		case err := <-finished:
			return completed(err)
		default:
		}
		listed, start, end := readRunningTargets(t, listCtx, operator, collection, taskOwners)
		records := listed.Requests
		if len(records) > 0 {
			require.Len(t, records, 1)
			row = records[0]
			requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
			requireLiveMetadataSince(t, row, start.Sub(end))
			seenIDs.observe(t, row, reason)
			break
		}
		if poll >= immediateListPolls {
			time.Sleep(5 * time.Millisecond)
		}
	}
	require.NotNil(t, row, "List did not capture %s", kind)
	require.Equal(t, traceID, row.TraceID)
	require.Equal(t, kind, row.Type)
	require.Equal(t, collection, row.CollectionName)
	require.Equal(t, expr, row.Expr)
	require.Equal(t, runningRequestsDatabase(t), row.DBName)
	require.EqualValues(t, nq, row.NQ)
	require.EqualValues(t, topK, row.TopK)

	if row.Elapsed < 0 {
		confirmed, _, _ := readRunningTargets(t, listCtx, operator, collection, taskOwners)
		requireRunningRequestOwnerAnswer(t, confirmed.NodeResults, row.ProxyID)
		if len(confirmed.Requests) == 0 {
			return finishMissing()
		}
		require.Len(t, confirmed.Requests, 1)
		requireLiveRequestProgress(t, row, confirmed.Requests[0])
		row = confirmed.Requests[0]
	}
	select {
	case err := <-finished:
		return completed(err)
	default:
	}

	cancelStart := time.Now()
	result, err := operator.CancelRequests(ctx, client.NewCancelRequestsOption(row.ID).WithReason(reason))
	require.NoError(t, err)
	requireRunningSnapshots(t, cancelStart, result.Canceled, taskOwners)
	requireRunningRequestOwnerAnswer(t, result.NodeResults, row.ProxyID)
	if len(result.Canceled) == 0 {
		requireCompleteRunningRequestNodes(t, result.NodeResults)
		require.Equal(t, []string{row.ID}, result.NotFound)
		require.Empty(t, result.Undetermined)
		return finishMissing()
	}
	require.Len(t, result.Canceled, 1)
	requireLiveRequestProgress(t, row, result.Canceled[0])
	require.Empty(t, result.NotFound)
	require.Empty(t, result.Undetermined)
	select {
	case err := <-finished:
		var coded interface{ Code() int32 }
		seenIDs.checkReason(t, err, reason)
		require.True(t, errors.As(err, &coded), "DQL error has no server code: %v", err)
		require.EqualValues(t, 3002, coded.Code(), "RPC returned: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatalf("%s did not exit after cancellation", kind)
	}
	listed := pollRunningTargets(t, ctx, operator, collection, taskOwners, nil, 0)
	requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
	require.Empty(t, listed.Requests)
	return true
}

// MinIO v7.0.73 wraps even non-seekable readers in a seekable hook.
// Remember the first failed PUT so a refused rewind cannot hide its cause.
type runningParquetTransport struct {
	http.RoundTripper
	putErr    error
	putStatus int
}

type runningParquetDeleteKey struct{}

var errRunningParquetReplay = errors.New("blocked automatic Parquet DELETE replay")

type runningParquetDelete struct {
	cancel  context.CancelCauseFunc
	mutable bool
	first   error
	status  int
}

func interruptedRunningParquetDelete(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET)
}

func runningParquetMissing(info miniogo.ObjectInfo, err error) bool {
	// A current delete marker can hide the original null version.
	response := miniogo.ToErrorResponse(err)
	return !info.IsDeleteMarker && response.StatusCode == http.StatusNotFound &&
		(response.Code == "NoSuchKey" || response.Code == "NoSuchVersion")
}

func removeRunningParquet(ctx context.Context, store *miniogo.Client, bucket, key, version string) error {
	// Scope the replay guard to this verified deletion, not the other concurrent keys.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	del := &runningParquetDelete{cancel: cancel, mutable: version == "" || version == "null"}
	ctx = context.WithValue(ctx, runningParquetDeleteKey{}, del)
	err := store.RemoveObject(ctx, bucket, key, miniogo.RemoveObjectOptions{VersionID: version})
	if err == nil {
		return del.first
	}
	// A broken response body must not obscure a permanent HTTP rejection.
	if del.status != 0 && interruptedRunningParquetDelete(err) {
		switch del.status {
		case http.StatusRequestTimeout, http.StatusTooManyRequests, 499, 500, 502, 503, 504, 520:
			return fmt.Errorf("%v: %w", del.first, err)
		default:
			return del.first
		}
	}
	if errors.Is(err, context.Canceled) && context.Cause(ctx) != nil {
		return context.Cause(ctx)
	}
	return err
}

func (tr *runningParquetTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if del, ok := req.Context().Value(runningParquetDeleteKey{}).(*runningParquetDelete); ok && req.Method == http.MethodDelete {
		// MinIO retries a 503 internally without checking whether the key changed owners.
		if del.mutable && del.first != nil {
			del.cancel(fmt.Errorf("%w: %w", errRunningParquetReplay, del.first))
			return nil, del.first
		}
		resp, err := tr.RoundTripper.RoundTrip(req)
		del.first = err
		del.status = 0
		if err == nil && resp.StatusCode == http.StatusNoContent {
			// A delete marker can hide the uploaded version without removing its bytes.
			version := req.URL.Query().Get("versionId")
			deleted := resp.Header.Get("X-Amz-Version-Id")
			if strings.EqualFold(resp.Header.Get("X-Amz-Delete-Marker"), "true") ||
				(version != "" && deleted != "" && version != deleted) {
				del.first = errors.New("Parquet DELETE did not confirm removal of the uploaded version")
			}
		} else if err == nil {
			del.status = resp.StatusCode
			del.first = fmt.Errorf("Parquet DELETE returned HTTP %d", resp.StatusCode)
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				// A deadline while reading the error body must not trigger another DELETE.
				del.cancel(del.first)
				resp.Body.Close()
				return nil, del.first
			}
		}
		return resp, err
	}
	resp, err := tr.RoundTripper.RoundTrip(req)
	// This client uploads files serially. Concurrent cleanup only uses HEAD and DELETE.
	if req.Method == http.MethodPut {
		tr.putErr = err
		tr.putStatus = 0
		if err == nil {
			tr.putStatus = resp.StatusCode
			if resp.StatusCode != http.StatusOK {
				tr.putErr = fmt.Errorf("Parquet PUT returned HTTP %d", resp.StatusCode)
			}
		}
	}
	return resp, err
}

type runningParquetUpload struct {
	io.Reader
	transport *runningParquetTransport
	seeked    bool
	started   atomic.Bool
}

func (r *runningParquetUpload) Seek(offset int64, whence int) (int64, error) {
	if r.seeked || offset != 0 || whence != io.SeekStart {
		if r.transport != nil && r.transport.putErr != nil {
			return 0, r.transport.putErr
		}
		return 0, fmt.Errorf("refusing to replay a Parquet upload")
	}
	r.seeked = true
	return 0, nil
}

func (r *runningParquetUpload) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 {
		r.started.Store(true)
	}
	return n, err
}

func requireRunningCount(t *testing.T, result client.ResultSet, expected int64) {
	t.Helper()
	counts, ok := result.GetColumn(common.QueryCountFieldName).(*column.ColumnInt64)
	require.True(t, ok, "expected an Int64 count column")
	// Data alone can hide a NULL row or a second logical row in a compact column.
	require.Equal(t, 1, counts.Len())
	isNull, err := counts.IsNull(0)
	require.NoError(t, err)
	require.False(t, isNull, "count(*) returned NULL")
	require.Equal(t, []int64{expected}, counts.Data())
}

const runningExternalRows = 40_000

// Redact only at the reporting boundary. Cleanup decisions need the original error.
func runningStorageError(err error) error {
	if err == nil {
		return nil
	}
	// Service messages can contain partial or escaped credentials.
	var coded interface{ Code() int32 }
	if errors.As(err, &coded) {
		return fmt.Errorf("Milvus code %d", coded.Code())
	}
	if resp := miniogo.ToErrorResponse(err); resp.StatusCode != 0 {
		return fmt.Errorf("external storage: HTTP %d", resp.StatusCode)
	}
	if st, ok := status.FromError(err); ok {
		return fmt.Errorf("gRPC %s", st.Code())
	}
	return fmt.Errorf("external storage error (%T)", err)
}

func TestCancelGoExternalSearchAndQuery(t *testing.T) {
	const dim, nq, files = 512, 16384, 10
	const rowsPerFile = runningExternalRows / files
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	calls := &runningRequestSearchWireCounter{methods: []string{"/Search", "/Query"}}
	cfg := hp.GetDefaultClientConfig()
	creates := &runningRequestSearchWireCounter{methods: []string{"/CreateCollection"}}
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(calls), grpc.WithStatsHandler(creates),
		grpc.WithChainUnaryInterceptor(checkRunningSearchTarget("embedding", "L2"), checkRunningDQLResponse))
	// External collection responses may contain storage credentials. Avoid the
	// shared request/response logger while preserving the wire checks above.
	sdk, err := client.New(ctx, cfg)
	require.NoError(t, err)
	app := &base.MilvusClient{Client: sdk}
	t.Cleanup(func() { app.Close(ctx) })
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	storeConfig := getMinIOConfig()
	// MinIO can upload even if URL delimiters invalidate the external source used by Proxy.
	require.False(t, strings.ContainsAny(storeConfig.address, "@?#"), "Expected a MinIO endpoint without userinfo, query or fragment")
	// Go string quoting can produce invalid JSON. Preserve the exact credentials before uploading.
	require.True(t, utf8.ValidString(storeConfig.accessKey) && utf8.ValidString(storeConfig.secretKey), "MinIO credentials must be valid UTF-8")
	spec, err := json.Marshal(map[string]any{
		"format": "parquet",
		"extfs": map[string]string{
			"cloud_provider":   "minio",
			"access_key_id":    storeConfig.accessKey,
			"access_key_value": storeConfig.secretKey,
		},
	})
	require.NoError(t, err)
	baseTransport, err := miniogo.DefaultTransport(false)
	require.NoError(t, err)
	t.Cleanup(baseTransport.CloseIdleConnections)
	transport := &runningParquetTransport{RoundTripper: baseTransport}
	store, err := miniogo.New(storeConfig.address, &miniogo.Options{
		Creds:     miniocreds.NewStaticV4(storeConfig.accessKey, storeConfig.secretKey, ""),
		Transport: transport,
	})
	require.NoError(t, err)
	exists, err := store.BucketExists(ctx, storeConfig.bucket)
	_, _, configured := inferGoSDKMinIOConfig()
	for _, name := range []string{"MINIO_ADDRESS", "MINIO_BUCKET", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_ROOT_PATH"} {
		configured = configured || os.Getenv(name) != ""
	}
	if !configured && (err != nil || !exists) {
		t.Skipf("Optional local MinIO bucket %q is unavailable", storeConfig.bucket)
	}
	require.NoError(t, runningStorageError(err), "Cannot access MinIO bucket %q", storeConfig.bucket)
	require.True(t, exists, "MinIO bucket %q does not exist", storeConfig.bucket)

	name := common.GenRandomString("rr_external", 10)
	marker := common.GenRandomString("running_requests", 24)
	prefix := "external-e2e-test/" + marker
	objects := make([]string, 0, files)
	versions := make(map[string]string, files)
	uploadPending := false
	collectionAttempted := false
	var creation runningCreateState
	t.Cleanup(func() {
		if collectionAttempted && creation != runningCreateRejected {
			cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			attempted, lookupDenied := dropRunningRequestCollection(t, cleanup, app, name, marker, creation == runningCreateResolved)
			// HasCollection also calls DescribeCollection. Do not repeat a denied lookup.
			if lookupDenied {
				t.Errorf("Retained Parquet objects after denied ownership check for %q: %v", name, objects)
				return
			}
			if creation == runningCreateUnknown && !attempted {
				t.Errorf("Retained Parquet objects for unresolved collection %q: %v", name, objects)
				return
			}
		}
		if collectionAttempted {
			// Verify absence independently, including after an explicit rejection.
			hasCollection := func() (bool, error) {
				verify, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				return app.HasCollection(verify, client.NewHasCollectionOption(name), client.WithRetryDisabled())
			}
			exists, err := hasCollection()
			if err != nil && transientRunningCleanup(err) {
				firstErr := err
				exists, err = hasCollection()
				if err != nil {
					t.Errorf("Verify absence of %q (first attempt): %v", name, runningStorageError(firstErr))
				}
			}
			if err != nil {
				t.Errorf("Verify absence of %q: %v; retained Parquet objects: %v", name, runningStorageError(err), objects)
				return
			}
			if exists {
				t.Errorf("Retained Parquet objects while external collection %q still exists: %v", name, objects)
				return
			}
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// One stalled DELETE must not consume the deadline before the other keys are attempted.
		var deletes sync.WaitGroup
		for _, key := range objects {
			deletes.Go(func() {
				version := versions[key]
				// Unversioned keys and null versions are mutable even after a successful PUT.
				if version == "" || version == "null" {
					pending := uploadPending && key == objects[len(objects)-1]
					opts := miniogo.StatObjectOptions{VersionID: version}
					check, stop := context.WithTimeout(cleanup, 25*time.Second)
					defer stop()
					for {
						info, err := store.StatObject(check, storeConfig.bucket, key, opts)
						if !pending {
							if runningParquetMissing(info, err) {
								return
							}
						} else if resp := miniogo.ToErrorResponse(err); resp.StatusCode == http.StatusNotFound && resp.Code == "NoSuchKey" {
							select {
							case <-time.After(500 * time.Millisecond):
								continue
							case <-check.Done():
								// The PUT may have committed during the last polling interval.
								err = check.Err()
							}
						}
						if pending && errors.Is(err, context.DeadlineExceeded) && cleanup.Err() == nil {
							// Recheck ownership once within the remaining cleanup budget.
							info, err = store.StatObject(cleanup, storeConfig.bucket, key, opts)
							if err != nil {
								t.Errorf("recheck pending Parquet upload %q: %v", key, runningStorageError(err))
								return
							}
						}
						if err == nil {
							if info.UserMetadata["Test-Owner"] != marker || (version != "" && info.VersionID != version) {
								t.Errorf("refusing to delete unowned Parquet object %q", key)
								return
							}
							version = info.VersionID
							break
						}
						t.Errorf("verify Parquet upload %q (delete marker: %t): %v", key, info.IsDeleteMarker, runningStorageError(err))
						return
					}
				}
				err := removeRunningParquet(cleanup, store, storeConfig.bucket, key, version)
				if err == nil {
					return
				}
				if errors.Is(err, errRunningParquetReplay) {
					t.Logf("rechecking external test object %q: %v", key, runningStorageError(err))
				} else {
					t.Errorf("remove external test object %q: %v", key, runningStorageError(err))
					if !interruptedRunningParquetDelete(err) {
						return
					}
				}
				// A failed DELETE can already have committed. Only retry this run's object.
				check, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				info, err := store.StatObject(check, storeConfig.bucket, key, miniogo.StatObjectOptions{VersionID: version})
				if err != nil {
					if !runningParquetMissing(info, err) {
						t.Errorf("verify failed deletion of %q (delete marker: %t): %v", key, info.IsDeleteMarker, runningStorageError(err))
					}
					return
				}
				if info.UserMetadata["Test-Owner"] != marker || (version != "" && info.VersionID != version) {
					t.Errorf("refusing to delete a replacement object %q", key)
					return
				}
				if err := removeRunningParquet(check, store, storeConfig.bucket, key, info.VersionID); err != nil {
					t.Errorf("retry removal of %q: %v", key, runningStorageError(err))
				}
			})
		}
		deletes.Wait()
	})
	for i := 0; i < files; i++ {
		data, err := generateParquetBytes(externalDataSchemaBasic, rowsPerFile, int64(i*rowsPerFile), dim)
		require.NoError(t, err)
		key := fmt.Sprintf("%s/chunk-%d.parquet", prefix, i)
		objects = append(objects, key)
		uploadPending = true
		upload := &runningParquetUpload{Reader: bytes.NewReader(data), transport: transport}
		info, err := store.PutObject(ctx, storeConfig.bucket, key, upload, int64(len(data)),
			miniogo.PutObjectOptions{
				ContentType:      "application/octet-stream",
				DisableMultipart: true,
				UserMetadata:     map[string]string{"Test-Owner": marker},
			})
		// An authorization rejection cannot leave a late PUT, even after reading the body.
		statusCode := transport.putStatus
		denied := statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden
		if err != nil && (!upload.started.Load() || denied) {
			objects = objects[:len(objects)-1]
			uploadPending = false
		}
		// A truncated error body may leave only a read error in the SDK result.
		if err != nil && statusCode != 0 && transport.putErr != nil && !errors.Is(err, transport.putErr) {
			err = fmt.Errorf("%v: %w", transport.putErr, err)
		}
		require.NoError(t, runningStorageError(err), "upload Parquet file to MinIO: %s", key)
		versions[key] = info.VersionID
		uploadPending = false
	}
	source := extTestURI(storeConfig, prefix)
	schema := entity.NewSchema().WithName(name).WithDescription(marker).
		WithExternalSource(source).WithExternalSpec(string(spec)).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithExternalField("id")).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).
			WithDim(dim).WithExternalField("embedding"))
	collectionAttempted = true
	err = app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema), client.WithRetryDisabled())
	if err == nil || creates.sent.Load() == 1 {
		creation = runningCollectionCreateOutcome(err, schema)
	} else if creates.sent.Load() == 0 {
		creation = runningCreateRejected
	}
	require.NoError(t, runningStorageError(err))
	// A retry after the first job completes would allocate a new job ID.
	refresh, err := app.RefreshExternalCollection(ctx, client.NewRefreshExternalCollectionOption(name), client.WithRetryTransportDisabled())
	require.NoError(t, runningStorageError(err))
	jobID := refresh.JobID
	require.Positive(t, jobID)
	// Validate each observation, including the first completion and its confirmation.
	checkRefresh := func(pollCtx context.Context) entity.RefreshExternalCollectionState {
		t.Helper()
		progress, err := app.GetRefreshExternalCollectionProgress(pollCtx, client.NewGetRefreshExternalCollectionProgressOption(jobID))
		require.NoError(t, runningStorageError(err))
		require.NotNil(t, progress)
		require.Equal(t, jobID, progress.JobID)
		require.Equal(t, name, progress.CollectionName)
		require.Equal(t, source, progress.ExternalSource)
		require.True(t, progress.Progress >= 0 && progress.Progress <= 100, "invalid refresh progress %d", progress.Progress)
		switch progress.State {
		case entity.RefreshStateCompleted:
			require.EqualValues(t, 100, progress.Progress)
		case entity.RefreshStateFailed:
			t.Fatalf("Refresh job %d failed", jobID)
		case entity.RefreshStatePending, entity.RefreshStateInProgress:
		default:
			t.Fatalf("Unexpected refresh state %d for job %d", progress.State, jobID)
		}
		return progress.State
	}
	func() {
		pollCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
		defer cancel()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-pollCtx.Done():
				t.Fatalf("Refresh job %d did not finish: %v", jobID, pollCtx.Err())
			case <-ticker.C:
				if checkRefresh(pollCtx) == entity.RefreshStateCompleted {
					return
				}
			}
		}
	}()
	require.Equal(t, entity.RefreshStateCompleted, checkRefresh(ctx))
	idx, err := app.CreateIndex(ctx, client.NewCreateIndexOption(name, "embedding", index.NewFlatIndex(entity.L2)))
	require.NoError(t, err)
	require.NoError(t, idx.Await(ctx))
	load, err := app.LoadCollection(ctx, client.NewLoadCollectionOption(name))
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))
	countResult, err := app.Query(ctx, client.NewQueryOption(name).
		WithConsistencyLevel(entity.ClStrong).WithOutputFields(common.QueryCountFieldName))
	require.NoError(t, err)
	requireRunningCount(t, countResult, runningExternalRows)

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
			virtualID, err := requireRunningInt64PKs(t, results[0].IDs, 1).GetAsInt64(0)
			require.NoError(t, err)
			ids := requireRunningInt64PKs(t, results[0].GetColumn("id"), 1)
			id, err := ids.GetAsInt64(0)
			require.NoError(t, err)
			require.Zero(t, id)
			require.Len(t, results[0].Scores, 1)
			require.GreaterOrEqual(t, results[0].Scores[0], float32(0))
			require.InDelta(t, 0.0, results[0].Scores[0], 1e-5)
			return virtualID
		}
		mapping, err := app.Query(ctx, client.NewQueryOption(name).WithFilter("id == 0").WithLimit(1).
			WithOutputFields("id", "__virtual_pk__"))
		require.NoError(t, err)
		require.Equal(t, 1, mapping.ResultCount)
		mappedID := requireRunningInt64PKs(t, mapping.GetColumn("id"), 1)
		sourceID, err := mappedID.GetAsInt64(0)
		require.NoError(t, err)
		require.Zero(t, sourceID)
		virtualPK := requireRunningInt64PKs(t, mapping.GetColumn("__virtual_pk__"), 1)
		expectedID, err := virtualPK.GetAsInt64(0)
		require.NoError(t, err)
		require.Less(t, uint32(expectedID), uint32(runningExternalRows))
		// Query and Search can project the same incorrect virtual PK. Resolve it
		// back to the original Parquet row without assuming a file load order.
		resolved, err := app.Query(ctx, client.NewQueryOption(name).
			WithIDs(column.NewColumnInt64("__virtual_pk__", []int64{expectedID})).
			WithOutputFields("id", "embedding"))
		require.NoError(t, err)
		require.Equal(t, 1, resolved.ResultCount)
		require.Equal(t, []int64{0}, requireRunningInt64PKs(t, resolved.GetColumn("id"), 1).Data())
		if key := resolved.GetColumn("__virtual_pk__"); key != nil {
			require.Equal(t, []int64{expectedID}, requireRunningInt64PKs(t, key, 1).Data())
		}
		embeddings, ok := resolved.GetColumn("embedding").(*column.ColumnFloatVector)
		require.True(t, ok)
		require.Equal(t, []entity.FloatVector{vector}, embeddings.Data())
		require.Equal(t, expectedID, verify())
		targetBefore := calls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, 1, func(ctx context.Context) error {
			_, err := search(ctx, input)
			return err
		})
		require.EqualValues(t, 1, calls.sent.Load()-targetBefore, "canceled external Search must use its original RPC")
		require.ElementsMatch(t, []string{"id"}, calls.lastFields.Load())
		before := calls.sent.Load()
		require.Equal(t, expectedID, verify(), "virtual primary key must match the Query mapping")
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
			require.Equal(t, queryLimit, ids.Len())
			require.Len(t, ids.Data(), queryLimit)
			require.Len(t, embeddings.Data(), queryLimit)
			seen := make([]bool, queryLimit)
			for i, id := range ids.Data() {
				if ids.Nullable() {
					isNull, err := ids.IsNull(i)
					require.NoError(t, err)
					require.False(t, isNull, "external Query returned a NULL id at row %d", i)
				}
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
		require.ElementsMatch(t, []string{"id", "embedding"}, calls.lastFields.Load())
		before := calls.sent.Load()
		verify()
		require.EqualValues(t, 1, calls.sent.Load()-before, "external recovery Query must use its original RPC")
	})
}

// Compute one score per sequential primary key before releasing the inserted vectors.
func runningIndexScores(t *testing.T, stored column.Column, query entity.Vector) []float64 {
	t.Helper()
	scores := make([]float64, stored.Len())
	switch data := stored.(type) {
	case *column.ColumnFloatVector:
		probe := query.(entity.FloatVector)
		for id, vector := range data.Data() {
			scores[id] = runningRequestSquaredL2(probe, vector)
		}
	case *column.ColumnBinaryVector:
		probe := query.(entity.BinaryVector)
		for id, vector := range data.Data() {
			for i, v := range probe {
				scores[id] += float64(bits.OnesCount8(v ^ vector[i]))
			}
		}
	case *column.ColumnSparseFloatVector:
		probe := query.(entity.SparseEmbedding)
		weights := make(map[uint32]float32, probe.Len())
		for i := 0; i < probe.Len(); i++ {
			pos, v, _ := probe.Get(i)
			weights[pos] = v
		}
		for id, vector := range data.Data() {
			for i := 0; i < vector.Len(); i++ {
				pos, v, _ := vector.Get(i)
				// Sparse IP postings store FP16 weights while query weights remain FP32.
				storedWeight := float16.Fromfloat32(v).Float32()
				scores[id] += float64(weights[pos]) * float64(storedWeight)
			}
		}
	default:
		t.Fatalf("unsupported indexed column %T", stored)
	}
	return scores
}

func TestCancelGoSearchOnSpecializedIndexes(t *testing.T) {
	const nq, topK, rows = 16384, 10, 100000
	const nlist = 128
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
			index.NewIvfFlatIndex(entity.L2, nlist), index.NewIvfAnnParam(nlist),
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
			if test.name == "ivf-flat" {
				cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(checkRunningFullProbe(nlist)))
			}
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(counter),
				grpc.WithChainUnaryInterceptor(checkRunningSearchTarget(test.field, test.index.Params()[index.MetricTypeKey]), checkRunningDQLResponse))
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
			prepare, schema := createRunningRequestCollection(t, ctx, app,
				hp.NewCreateCollectionParams(test.fields), fields, schemaOptions)
			var query entity.Vector
			var expected []float64
			var bm25Score float64
			options := hp.TNewColumnOptions()
			for _, name := range hp.GetAllFieldsName(*schema) {
				options = options.WithColumnOption(name, insert)
			}
			columns, dynamic := hp.GenColumnsBasedSchema(schema, options)
			inserted, err := app.Insert(ctx, client.NewColumnBasedInsertOption(schema.CollectionName).
				WithColumns(columns...).WithColumns(dynamic...), client.WithRetryTransportDisabled())
			require.NoError(t, err)
			requireRunningInsert(t, inserted, 0, rows, schema.PKField().DataType)
			if test.name == "bm25" {
				query = entity.Text("running request cancellation")
				// Each query term appears once in every document. The shorter
				// even-ID documents all tie at the top with the default BM25 parameters.
				const k1, b, avgLength = 1.2, 0.75, 3.5
				idf := math.Log1p(0.5 / (rows + 0.5))
				bm25Score = 3 * idf * (k1 + 1) / (1 + k1*(1-b+b*3/avgLength))
			} else {
				query = hp.GenSearchVectors(1, common.DefaultDim, test.vectorType)[0]
				for _, data := range columns {
					if data.Name() == test.field {
						expected = runningIndexScores(t, data, query)
						break
					}
				}
				require.Len(t, expected, rows)
			}
			prepare.FlushData(ctx, t, app, schema.CollectionName)
			prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).
				TWithFieldIndex(map[string]index.Index{test.field: test.index}))
			prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))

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
			checkHits := func(hits client.ResultSet) map[any]float32 {
				t.Helper()
				require.NoError(t, hits.Err)
				require.Equal(t, topK, hits.ResultCount)
				require.NotNil(t, hits.IDs)
				require.Equal(t, topK, hits.IDs.Len())
				require.Len(t, hits.Scores, topK)
				var sparseRelErr float64
				if test.name == "sparse" {
					// Nonnegative dot products have at most one FP32 rounding per
					// term along each accumulation path, plus a margin for higher orders.
					sparseRelErr = float64(query.(entity.SparseEmbedding).Len()+1) * 0x1p-24
				}
				byID := make(map[any]float32, topK)
				seen := make(map[int]bool, topK)
				var largest float64
				for rank, score := range hits.Scores {
					id, err := hits.IDs.Get(rank)
					require.NoError(t, err)
					require.False(t, math.IsNaN(float64(score)) || math.IsInf(float64(score), 0),
						"indexed Search returned non-finite score: %v", score)
					if rank > 0 {
						if test.name == "sparse" || test.name == "bm25" {
							require.GreaterOrEqual(t, hits.Scores[rank-1], score)
						} else {
							require.LessOrEqual(t, hits.Scores[rank-1], score)
						}
					}
					// The fixture inserts sequential keys. Only the binary collection uses VarChar.
					var row int
					if test.name == "binary" {
						key, ok := id.(string)
						require.True(t, ok, "unexpected binary primary key %T", id)
						row, err = strconv.Atoi(key)
						require.NoError(t, err)
						require.Equal(t, strconv.Itoa(row), key)
					} else {
						key, ok := id.(int64)
						require.True(t, ok, "unexpected %s primary key %T", test.name, id)
						row = int(key)
					}
					require.True(t, row >= 0 && row < rows, "unexpected %s hit %v", test.name, id)
					seen[row] = true
					if test.name == "ivf-flat" {
						largest = checkRunningL2Rank(t, largest, expected[row])
					}
					if test.name == "bm25" {
						require.Zero(t, row%2)
						require.InDelta(t, bm25Score, score, 1e-5*bm25Score, "BM25 score for ID %v", id)
					} else {
						require.GreaterOrEqual(t, score, float32(0))
						if test.name == "binary" {
							require.Equal(t, float32(expected[row]), score, "Hamming distance for ID %v", id)
						} else if test.name == "sparse" {
							require.InDelta(t, expected[row], score, sparseRelErr*expected[row], "sparse IP for ID %v", id)
						} else {
							require.InDelta(t, expected[row], score, 1e-5*math.Max(1, expected[row]), "score for ID %v", id)
						}
					}
					byID[id] = score
				}
				require.Len(t, byID, topK, "indexed Search must contain distinct primary keys")
				// BIN_FLAT, full-probe IVF_FLAT and sparse IP without pruning
				// must include all strictly better scores. Cutoff ties can vary.
				cutoff := float64(hits.Scores[topK-1])
				if test.name == "ivf-flat" {
					cutoff = largest - runningL2RankSlack(largest)
				}
				for row, want := range expected {
					better := want < cutoff
					if test.name == "sparse" {
						better = want*(1-sparseRelErr) > cutoff
					}
					if better && !seen[row] {
						t.Fatalf("%s omitted ID %d with score %g better than cutoff %g", test.name, row, want, cutoff)
					}
				}
				return byID
			}
			baseline, err := search(ctx, vectors[:1])
			require.NoError(t, err)
			require.Len(t, baseline, 1)
			baselineIDs := checkHits(baseline[0])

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
			actualIDs := checkHits(actual[0])
			if test.name == "bm25" || test.name == "binary" {
				// Both sets of tied hits were checked against the corpus. No re-query is needed.
				return
			}
			const scoreTolerance = 1e-5
			require.InDeltaSlice(t, baseline[0].Scores, actual[0].Scores, scoreTolerance)
			for id, score := range actualIDs {
				if expected, ok := baselineIDs[id]; ok {
					require.InDelta(t, expected, score, scoreTolerance, "score for ID %v", id)
					continue
				}
				// checkHits already verified this replacement against the inserted vectors.
				require.InDelta(t, baseline[0].Scores[topK-1], score, scoreTolerance, "cutoff score for ID %v", id)
			}
			// Keep every baseline hit whose score is better than the cutoff.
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

type runningIteratorPosition struct {
	session              uint64
	token, cursor, bound string
	collectionID         string
	probeID              int64
	probeScore           float32
}

type runningIteratorRPC struct {
	kind, collection, db, expr string
	params                     map[string]string
	conflictingParam           string
	guarantee                  uint64
	nq                         int64
	pageRows                   []int
	lastScore                  string
	next                       runningIteratorPosition
}

// Each client runs one iterator RPC at a time. Keep only its paging metadata,
// never the vectors, result pages or the protobuf messages.
type runningIteratorWire struct {
	runningRequestSearchWireCounter
	mu  sync.Mutex
	rpc runningIteratorRPC
}

func (w *runningIteratorWire) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if method, _ := ctx.Value(runningRequestSearchWireKey{counter: &w.runningRequestSearchWireCounter}).(string); method == "" {
		return
	}
	w.runningRequestSearchWireCounter.HandleRPC(ctx, event)
	w.mu.Lock()
	defer w.mu.Unlock()
	switch e := event.(type) {
	case *stats.OutPayload:
		var pairs []*commonpb.KeyValuePair
		switch req := e.Payload.(type) {
		case *milvuspb.SearchRequest:
			pairs = req.GetSearchParams()
			w.rpc = runningIteratorRPC{
				kind: "Search", collection: req.GetCollectionName(), db: req.GetDbName(), nq: req.GetNq(),
				expr: req.GetDsl(), guarantee: req.GetGuaranteeTimestamp(),
			}
		case *milvuspb.QueryRequest:
			pairs = req.GetQueryParams()
			w.rpc = runningIteratorRPC{
				kind: "Query", collection: req.GetCollectionName(), db: req.GetDbName(),
				expr: req.GetExpr(), guarantee: req.GetGuaranteeTimestamp(),
			}
		}
		// Proxy lookup takes the first value, whereas KvPairsMap keeps the last.
		w.rpc.params = entity.KvPairsMap(pairs)
		for _, pair := range pairs {
			if w.rpc.params[pair.Key] != pair.Value {
				w.rpc.conflictingParam = pair.Key
				break
			}
		}
	case *stats.InPayload:
		switch res := e.Payload.(type) {
		case *milvuspb.SearchResults:
			if res.GetStatus().GetCode() != 0 || res.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
				return
			}
			// The SDK exposes only the first result group of a SearchIterator page.
			page := res.GetResults()
			w.rpc.pageRows = []int{len(page.GetIds().GetIntId().GetData()), len(page.GetScores())}
			if page.GetNumQueries() == 1 && len(page.GetTopks()) == 1 {
				w.rpc.pageRows = append(w.rpc.pageRows, int(page.GetTopks()[0]))
			}
			info := page.GetSearchIteratorV2Results()
			if scores := page.GetScores(); len(scores) > 0 {
				w.rpc.lastScore = fmt.Sprint(scores[len(scores)-1])
			}
			w.rpc.next = runningIteratorPosition{
				session: res.GetSessionTs(), token: info.GetToken(),
				cursor: info.GetCursor(), bound: fmt.Sprint(info.GetLastBound()),
			}
			if ids := page.GetIds().GetIntId().GetData(); len(ids) == 1 && len(page.GetScores()) == 1 {
				w.rpc.next.probeID, w.rpc.next.probeScore = ids[0], page.GetScores()[0]
			}
		case *milvuspb.QueryResults:
			if res.GetStatus().GetCode() != 0 || res.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
				return
			}
			// QueryIterator can cache extra rows beyond the requested page.
			w.rpc.pageRows = []int{}
			for _, field := range res.GetFieldsData() {
				// A trailing NULL consumes a logical row but no compact payload.
				if rows := cmp.Or(len(field.GetValidData()), len(field.GetScalars().GetValidData()), len(field.GetVectors().GetValidData())); rows > 0 {
					w.rpc.pageRows = append(w.rpc.pageRows, rows)
					continue
				}
				if vec := field.GetVectors(); vec != nil {
					dim := int(vec.GetDim())
					n := len(vec.GetFloatVector().GetData())
					if dim > 0 && n%dim == 0 {
						w.rpc.pageRows = append(w.rpc.pageRows, n/dim)
					}
				} else {
					w.rpc.pageRows = append(w.rpc.pageRows, len(field.GetScalars().GetLongData().GetData()))
				}
			}
			w.rpc.next.session = res.GetSessionTs()
		}
	}
}

func (w *runningIteratorWire) check(t *testing.T, kind, collection, expr string, size int, previous runningIteratorPosition, outputFields ...string) runningIteratorPosition {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	require.EqualValues(t, 1, w.sent.Swap(0), "expected exactly one iterator %s RPC", kind)
	rpc := w.rpc
	w.rpc = runningIteratorRPC{}
	require.Equal(t, kind, rpc.kind)
	require.Equal(t, collection, rpc.collection)
	require.Equal(t, runningRequestsDatabase(t), cmp.Or(rpc.db, "default"))
	require.Equal(t, expr, rpc.expr)
	// Canceled pages have no result columns to verify.
	require.ElementsMatch(t, outputFields, w.lastFields.Load())
	require.Empty(t, rpc.conflictingParam, "conflicting iterator parameters")
	require.Equal(t, "true", rpc.params[client.IteratorKey])
	if offset, ok := rpc.params["offset"]; ok {
		require.Equal(t, "0", offset)
	}
	// A zero initial session must not silently disable all snapshot checks.
	require.Equal(t, previous.session, rpc.guarantee)
	if previous.session == 0 {
		require.Positive(t, rpc.next.session, "%s iterator did not establish a snapshot", kind)
	} else if rpc.next.session != 0 {
		require.Equal(t, previous.session, rpc.next.session, "%s iterator changed snapshot", kind)
	}
	if kind == "Search" {
		require.EqualValues(t, 1, rpc.nq)
		rpc.next.collectionID = rpc.params[client.CollectionIDKey]
		if previous.session == 0 {
			id, err := strconv.ParseInt(rpc.next.collectionID, 10, 64)
			require.NoError(t, err)
			require.Positive(t, id)
			// The Proxy uses base zero, so a leading zero can select a different collection.
			require.Equal(t, strconv.FormatInt(id, 10), rpc.next.collectionID)
		} else {
			require.Equal(t, previous.collectionID, rpc.next.collectionID)
		}
		if rpc.pageRows != nil {
			require.Equal(t, []int{size, size, size}, rpc.pageRows, "expected one Search group with matching IDs, scores and topks")
		}
		require.Equal(t, "true", rpc.params[client.IteratorSearchV2Key])
		require.Equal(t, strconv.Itoa(size), rpc.params[client.IteratorSearchBatchSizeKey])
		require.Equal(t, strconv.Itoa(size), rpc.params["topk"])
		require.Equal(t, previous.token, rpc.params[client.IteratorSearchIDKey])
		require.Equal(t, previous.cursor, rpc.params[client.IteratorSearchCursorKey])
		require.Equal(t, previous.bound, rpc.params[client.IteratorSearchLastBoundKey])
		if rpc.lastScore != "" {
			// A valid cursor can mask an incorrect last bound on the next request.
			require.Equal(t, rpc.lastScore, rpc.next.bound)
			require.NotEmpty(t, rpc.next.token)
			require.NotEmpty(t, rpc.next.cursor)
			if previous.token != "" {
				require.Equal(t, previous.token, rpc.next.token)
				require.NotEqual(t, previous.cursor, rpc.next.cursor)
			}
		}
	} else {
		require.Equal(t, strconv.Itoa(size), rpc.params["limit"])
		if rpc.pageRows != nil {
			require.Equal(t, []int{size, size}, rpc.pageRows, "expected matching Query PK and vector counts")
		}
	}
	if rpc.next.session == 0 {
		rpc.next.session = previous.session
	}
	return rpc.next
}

func TestCancelGoIteratorBatch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	newWire := func(method string) *runningIteratorWire {
		wire := &runningIteratorWire{}
		wire.methods = []string{method}
		return wire
	}
	search, query := newWire("/Search"), newWire("/Query")
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(search), grpc.WithStatsHandler(query),
		grpc.WithChainUnaryInterceptor(checkRunningSearchTarget(common.DefaultFloatVecFieldName, "L2"), checkRunningWireResponse))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	controlSearch, controlQuery := newWire("/Search"), newWire("/Query")
	operatorCfg := hp.GetDefaultClientConfig()
	operatorCfg.DialOptions = append(operatorCfg.DialOptions, grpc.WithStatsHandler(controlSearch), grpc.WithStatsHandler(controlQuery),
		grpc.WithChainUnaryInterceptor(checkRunningSearchTarget(common.DefaultFloatVecFieldName, "L2"), checkRunningWireResponse))
	operator := hp.CreateMilvusClient(ctx, t, operatorCfg)
	prepare, schema := createRunningRequestCollection(t, ctx, app, hp.NewCreateCollectionParams(hp.Int64Vec), hp.TNewFieldsOption(), hp.TNewSchemaOption())
	const rowCount = 50_000
	expectedVectors := insertRunningRequestVectors(t, ctx, app.Client, schema, rowCount)
	prepare.FlushData(ctx, t, app, schema.CollectionName)
	pk, field := common.DefaultInt64FieldName, common.DefaultFloatVecFieldName
	prepare.CreateIndex(ctx, t, app, hp.TNewIndexParams(schema).TWithFieldIndex(map[string]index.Index{
		field: index.NewFlatIndex(entity.L2),
	}))
	prepare.Load(ctx, t, app, hp.NewLoadParams(schema.CollectionName))
	name := schema.CollectionName
	expr := fmt.Sprintf("%s >= 0", pk)

	t.Run("search", func(t *testing.T) {
		rpcCalls, controlRPCs := search, controlSearch
		const pageSize = 8192
		vector := entity.FloatVector(common.GenFloatVector(common.DefaultDim))
		// Check both the discarded one-hit probe and the pages against the same FLAT fixture.
		distances := make([]float64, len(expectedVectors))
		for i, stored := range expectedVectors {
			distances[i] = runningRequestSquaredL2(vector, stored)
		}
		closest := slices.Min(distances)
		var collectionID string
		newIterator := func(mc *client.Client, wire *runningIteratorWire) (client.SearchIterator, runningIteratorPosition) {
			opt := client.NewSearchIteratorOption(name, vector).
				WithANNSField(field).WithFilter(expr).WithBatchSize(pageSize).WithIteratorLimit(24576)
			it, err := mc.SearchIterator(ctx, opt)
			require.NoError(t, err)
			// The SDK probe pins a snapshot but does not consume the first page.
			probe := wire.check(t, "Search", name, expr, 1, runningIteratorPosition{})
			collectionID = cmp.Or(collectionID, probe.collectionID)
			require.Equal(t, collectionID, probe.collectionID)
			require.GreaterOrEqual(t, probe.probeID, int64(0))
			require.Less(t, probe.probeID, int64(len(distances)))
			want := distances[probe.probeID]
			require.LessOrEqual(t, want, closest+runningL2RankSlack(closest))
			require.InDelta(t, want, probe.probeScore, 1e-5*math.Max(1, want))
			return it, runningIteratorPosition{session: probe.session, collectionID: probe.collectionID}
		}
		baseline, baselineProbe := newIterator(operator.Client, controlRPCs)
		expectedFirst, err := baseline.Next(ctx)
		require.NoError(t, err)
		baselinePage := controlRPCs.check(t, "Search", name, expr, pageSize, baselineProbe)
		expectedNext, err := baseline.Next(ctx)
		require.NoError(t, err)
		controlRPCs.check(t, "Search", name, expr, pageSize, baselinePage)
		require.Equal(t, pageSize, expectedFirst.ResultCount)
		require.Equal(t, pageSize, expectedNext.ResultCount)
		checkPage := func(actual, expected client.ResultSet, previous []bool) []bool {
			t.Helper()
			require.NoError(t, actual.Err)
			require.NoError(t, expected.Err)
			require.Equal(t, pageSize, actual.ResultCount)
			ids := requireRunningInt64PKs(t, actual.IDs, pageSize)
			require.Len(t, actual.Scores, actual.ResultCount)
			require.Len(t, expected.Scores, pageSize)
			require.Equal(t, expected.IDs, actual.IDs)
			require.True(t, slices.IsSorted(expected.Scores), "baseline L2 scores out of order")
			require.InDeltaSlice(t, expected.Scores, actual.Scores, 1e-5)
			require.GreaterOrEqual(t, actual.Scores[0], float32(0), "negative L2 distance")
			seen := make([]bool, rowCount)
			var largest float64
			for i := 0; i < actual.ResultCount; i++ {
				id, err := ids.GetAsInt64(i)
				require.NoError(t, err)
				require.GreaterOrEqual(t, id, int64(0))
				require.Less(t, id, int64(rowCount))
				score := float64(actual.Scores[i])
				require.False(t, math.IsNaN(score) || math.IsInf(score, 0), "invalid L2 score at %d", i)
				seen[id] = true
				squaredL2 := distances[id]
				largest = checkRunningL2Rank(t, largest, squaredL2)
				if math.Abs(score-squaredL2) > 1e-5*math.Max(1, squaredL2) {
					t.Fatalf("SearchIterator ID %d: got L2 %g, want %g", id, score, squaredL2)
				}
				if i > 0 {
					require.LessOrEqual(t, actual.Scores[i-1], actual.Scores[i], "L2 scores out of order at %d", i)
				}
			}
			// Check the entire prefix. A tie at the first cutoff can spill into
			// page two, but cannot disappear strictly before the second cutoff.
			threshold := largest - runningL2RankSlack(largest)
			for id, d := range distances {
				if !seen[id] && (previous == nil || !previous[id]) && d < threshold {
					t.Fatalf("SearchIterator skipped ID %d with L2 %g below cutoff %g", id, d, largest)
				}
			}
			return seen
		}
		control, controlProbe := newIterator(operator.Client, controlRPCs)
		first, err := control.Next(ctx)
		require.NoError(t, err)
		controlPage := controlRPCs.check(t, "Search", name, expr, pageSize, controlProbe)
		firstSeen := checkPage(first, expectedFirst, nil)

		seenIDs := make(runningCancelHistory)
		taskOwners := make(runningTaskOwners)
		for attempt := 0; attempt < 2; attempt++ {
			target, targetProbe := newIterator(app.Client, rpcCalls)
			var page client.ResultSet
			canceled := tryCancelGoDQL(t, ctx, operator.Client, name, "Search", expr, 1, pageSize, seenIDs, taskOwners, func(ctx context.Context) error {
				var err error
				page, err = target.Next(ctx)
				return err
			})
			rpcCalls.check(t, "Search", name, expr, pageSize, targetProbe)
			if canceled {
				break
			}
			checkPage(page, expectedFirst, nil)
			require.Zero(t, attempt, "SearchIterator completed normally on both attempts")
		}
		next, err := control.Next(ctx)
		require.NoError(t, err)
		controlRPCs.check(t, "Search", name, expr, pageSize, controlPage)
		checkPage(next, expectedNext, firstSeen)
		require.LessOrEqual(t, expectedFirst.Scores[pageSize-1], expectedNext.Scores[0], "baseline page boundary")
		require.LessOrEqual(t, first.Scores[pageSize-1], next.Scores[0], "L2 scores out of order across iterator pages")
		assertIteratorBatchesDisjoint(t, first.IDs, next.IDs)
	})

	t.Run("query", func(t *testing.T) {
		rpcCalls, controlRPCs := query, controlQuery
		const pageSize = 16384
		assertPage := func(page client.ResultSet, start int) *column.ColumnInt64 {
			t.Helper()
			require.NoError(t, page.Err)
			require.Equal(t, pageSize, page.ResultCount)
			require.Len(t, page.Fields, 2, "QueryIterator must return the requested PK and vector exactly once")
			ids := requireRunningInt64PKs(t, page.GetColumn(pk), pageSize)
			vectors, ok := page.GetColumn(field).(*column.ColumnFloatVector)
			require.True(t, ok, "QueryIterator page starting at %d is missing float vectors", start)
			require.Len(t, vectors.Data(), pageSize)
			for i, id := range ids.Data() {
				if id != int64(start+i) {
					t.Fatalf("QueryIterator page starting at %d: row %d has ID %d, want %d", start, i, id, start+i)
				}
				if !slices.Equal(expectedVectors[id], vectors.Data()[i]) {
					t.Fatalf("QueryIterator vector mismatch for primary key %d", id)
				}
			}
			return ids
		}
		newIterator := func(mc *client.Client) client.QueryIterator {
			opt := client.NewQueryIteratorOption(name).WithFilter(expr).
				WithBatchSize(pageSize).WithIteratorLimit(49152).WithOutputFields(pk, field)
			it, err := mc.QueryIterator(ctx, opt)
			require.NoError(t, err)
			return it
		}
		control := newIterator(operator.Client)
		first, err := control.Next(ctx)
		require.NoError(t, err)
		controlPage := controlRPCs.check(t, "Query", name, expr, pageSize, runningIteratorPosition{}, pk, field)
		firstIDs := assertPage(first, 0)
		controlExpr := fmt.Sprintf("(%s) and %s > %d", expr, pk, firstIDs.Data()[pageSize-1])

		seenIDs := make(runningCancelHistory)
		taskOwners := make(runningTaskOwners)
		for attempt := 0; attempt < 2; attempt++ {
			// Consume the cached first page on every fresh iterator before targeting page two.
			target := newIterator(app.Client)
			initial, err := target.Next(ctx)
			require.NoError(t, err)
			targetPage := rpcCalls.check(t, "Query", name, expr, pageSize, runningIteratorPosition{}, pk, field)
			initialIDs := assertPage(initial, 0)
			last, err := initialIDs.GetAsInt64(initialIDs.Len() - 1)
			require.NoError(t, err)
			secondExpr := fmt.Sprintf("(%s) and %s > %d", expr, pk, last)
			var page client.ResultSet
			canceled := tryCancelGoDQL(t, ctx, operator.Client, name, "Query", secondExpr, 0, pageSize, seenIDs, taskOwners, func(ctx context.Context) error {
				var err error
				page, err = target.Next(ctx)
				return err
			})
			rpcCalls.check(t, "Query", name, secondExpr, pageSize, targetPage, pk, field)
			if canceled {
				break
			}
			assertPage(page, pageSize)
			require.Zero(t, attempt, "QueryIterator completed normally on both attempts")
		}
		next, err := control.Next(ctx)
		require.NoError(t, err)
		controlRPCs.check(t, "Query", name, controlExpr, pageSize, controlPage, pk, field)
		nextIDs := assertPage(next, pageSize)
		assertIteratorBatchesDisjoint(t, firstIDs, nextIDs)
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

func requireRunningExtra(t *testing.T, result client.ResultSet, size int) *column.ColumnInt64 {
	t.Helper()
	var extra *column.ColumnInt64
	for _, field := range result.Fields {
		if field.Name() != "extra" {
			continue
		}
		require.Nil(t, extra, "duplicate extra column")
		var ok bool
		extra, ok = field.(*column.ColumnInt64)
		require.True(t, ok, "expected Int64 extra, got %T", field)
	}
	require.NotNil(t, extra, "missing extra column")
	require.Equal(t, size, extra.Len())
	return extra
}

func TestCancelGoSearchOnSchemaVariants(t *testing.T) {
	const dim, rows, batch, nq = 128, 40000, 1000, 16384
	for _, variant := range []string{"mmap", "nullable", "add-field"} {
		t.Run(variant, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			searchCalls := &runningRequestSearchWireCounter{}
			queryCalls := &runningRequestSearchWireCounter{methods: []string{"/Query"}}
			cfg := hp.GetDefaultClientConfig()
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(searchCalls), grpc.WithStatsHandler(queryCalls),
				grpc.WithChainUnaryInterceptor(checkRunningSearchTarget("vector", "L2"), checkRunningDQLResponse))
			app := hp.CreateMilvusClient(ctx, t, cfg)
			operator := hp.CreateDefaultMilvusClient(ctx, t)
			name := common.GenRandomString("rr_schema", 10)
			marker := common.GenRandomString("running_requests", 24)
			schema := entity.NewSchema().WithName(name).WithDescription(marker).
				WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(dim))
			if variant == "nullable" {
				schema.WithField(entity.NewField().WithName("extra").WithDataType(entity.FieldTypeInt64).WithNullable(true))
			}
			var creation runningCreateState
			t.Cleanup(func() {
				if creation == runningCreateRejected {
					return
				}
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancel()
				dropRunningRequestCollection(t, cleanupCtx, app, name, marker, creation == runningCreateResolved)
			})
			err := app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).
				WithConsistencyLevel(entity.ClStrong), client.WithRetryDisabled())
			creation = runningCollectionCreateOutcome(err, schema)
			require.NoError(t, err)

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
				result, err := app.Insert(ctx, insert, client.WithRetryTransportDisabled())
				require.NoError(t, err)
				requireRunningInsert(t, result, start, batch, entity.FieldTypeInt64)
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
				require.NoError(t, app.AddCollectionField(ctx, client.NewAddCollectionFieldOption(name, extra), client.WithRetryTransportDisabled()))
				// Keep this row far from the existing exact-match Search probe.
				vector := make([]float32, dim)
				for i := range vector {
					vector[i] = probe[i] + 8
				}
				values, err := column.NewNullableColumnInt64("extra", []int64{9}, []bool{true})
				require.NoError(t, err)
				result, err := app.Insert(ctx, client.NewColumnBasedInsertOption(name).
					WithInt64Column("id", []int64{rows}).WithFloatVectorColumn("vector", dim, [][]float32{vector}).
					WithColumns(values), client.WithRetryTransportDisabled())
				require.NoError(t, err)
				requireRunningInsert(t, result, rows, 1, entity.FieldTypeInt64)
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
			if variant == "add-field" {
				result, err := app.Query(ctx, client.NewQueryOption(name).
					WithConsistencyLevel(entity.ClStrong).WithOutputFields(common.QueryCountFieldName))
				require.NoError(t, err)
				requireRunningCount(t, result, rows+1)
			}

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
				require.GreaterOrEqual(t, result[0].Scores[0], float32(0))
				require.InDelta(t, expectedDistance, result[0].Scores[0], tolerance)
				id, err := requireRunningInt64PKs(t, result[0].IDs, 1).GetAsInt64(0)
				require.NoError(t, err)
				require.Equal(t, expectedID, id)
				if variant == "nullable" {
					null, err := requireRunningExtra(t, result[0], 1).IsNull(0)
					require.NoError(t, err)
					require.True(t, null)
				}
				if variant == "add-field" {
					projectedExtra := requireRunningExtra(t, result[0], 1)
					isNull, err := projectedExtra.IsNull(0)
					require.NoError(t, err)
					require.False(t, isNull, "Search returned NULL for the added field")
					value, err := projectedExtra.GetAsInt64(0)
					require.NoError(t, err)
					require.EqualValues(t, 7, value)
					before = queryCalls.sent.Load()
					projected, err := app.Query(ctx, client.NewQueryOption(name).
						WithFilter(fmt.Sprintf("id in [0, %d]", rows)).WithOutputFields("id", "extra").
						WithConsistencyLevel(entity.ClStrong))
					require.NoError(t, err)
					require.EqualValues(t, 1, queryCalls.sent.Load()-before, "control add-field Query must use its original RPC")
					pk := requireRunningInt64PKs(t, projected.GetColumn("id"), 2)
					extra := requireRunningExtra(t, projected, 2)
					require.Equal(t, 2, projected.ResultCount)
					byID := make(map[int64]int64, 2)
					for i := 0; i < 2; i++ {
						id, err := pk.GetAsInt64(i)
						require.NoError(t, err)
						isNull, err := extra.IsNull(i)
						require.NoError(t, err)
						require.False(t, isNull, "Query returned NULL for the added field on ID %d", id)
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
				id, err := requireRunningInt64PKs(t, unfiltered[0].IDs, 1).GetAsInt64(0)
				require.NoError(t, err)
				require.EqualValues(t, 1, id)
				require.NotEqual(t, expectedID, id)
				extra := requireRunningExtra(t, unfiltered[0], 1)
				isNull, err := extra.IsNull(0)
				require.NoError(t, err)
				require.False(t, isNull)
				value, err := extra.GetAsInt64(0)
				require.NoError(t, err)
				require.Equal(t, id, value)
				require.Len(t, unfiltered[0].Scores, 1)
				require.GreaterOrEqual(t, unfiltered[0].Scores[0], float32(0))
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
			if variant != "mmap" {
				require.ElementsMatch(t, []string{"extra"}, searchCalls.lastFields.Load())
			}
			verify()
		})
	}
}

const runningStructDim = 32

func TestCancelGoStructArraySearchAndQuery(t *testing.T) {
	const rows, dim, topK = 20000, runningStructDim, 10
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	calls := &runningRequestSearchWireCounter{methods: []string{"/Search", "/Query"}}
	cfg := hp.GetDefaultClientConfig()
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithStatsHandler(calls),
		grpc.WithChainUnaryInterceptor(checkRunningSearchTarget("chunks[embedding]", "MAX_SIM_COSINE"), checkRunningDQLResponse))
	app := hp.CreateMilvusClient(ctx, t, cfg)
	operator := hp.CreateDefaultMilvusClient(ctx, t)
	name := common.GenRandomString("rr_struct", 10)
	marker := common.GenRandomString("running_requests", 24)
	structSchema := entity.NewStructSchema().
		WithField(entity.NewField().WithName("value").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(dim))
	schema := entity.NewSchema().WithName(name).WithDescription(marker).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("chunks").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(2).WithStructSchema(structSchema))
	var creation runningCreateState
	t.Cleanup(func() {
		if creation == runningCreateRejected {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		dropRunningRequestCollection(t, cleanupCtx, app, name, marker, creation == runningCreateResolved)
	})
	err := app.CreateCollection(ctx, client.NewCreateCollectionOption(name, schema).
		WithConsistencyLevel(entity.ClStrong), client.WithRetryDisabled())
	creation = runningCollectionCreateOutcome(err, schema)
	require.NoError(t, err)

	probe := common.GenFloatVector(dim)
	expectedScores := make([]float32, rows)
	expected := make(map[int64][][]float32, 2)
	for start := 0; start < rows; start += 1000 {
		ids := make([]int64, 1000)
		chunks := make([]map[string]any, len(ids))
		for i := range ids {
			id := int64(start + i)
			ids[i] = id
			embedding := [][]float32{common.GenFloatVector(dim), common.GenFloatVector(dim)}
			// A single probe scores each row by its best chunk, independent of HNSW recall.
			expectedScores[id] = max(hp.CosineSimilarity(probe, embedding[0]), hp.CosineSimilarity(probe, embedding[1]))
			values := []int64{id % 2, id % 2}
			// The control Query must match opposite chunks for IDs 0 and 2.
			switch id {
			case 0:
				values[1] = 1
			case 2:
				values[0] = 1
			}
			chunks[i] = map[string]any{
				"value":     values,
				"embedding": embedding,
			}
			if id == 0 || id == 2 {
				expected[id] = embedding
			}
		}
		result, err := app.Insert(ctx, client.NewColumnBasedInsertOption(name).
			WithInt64Column("id", ids).WithStructArrayColumn("chunks", structSchema, chunks), client.WithRetryTransportDisabled())
		require.NoError(t, err)
		requireRunningInsert(t, result, start, len(ids), entity.FieldTypeInt64)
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
		embedding := entity.FloatVectorArray{entity.FloatVector(probe)}
		vectors := make([]entity.Vector, nq)
		for i := range vectors {
			vectors[i] = embedding
		}
		search := func(ctx context.Context, inputs []entity.Vector) ([]client.ResultSet, error) {
			return app.Search(ctx, client.NewSearchOption(name, topK, inputs).
				WithANNSField("chunks[embedding]").WithFilter(expr).
				WithSearchParam("ef", "64").WithConsistencyLevel(entity.ClStrong))
		}
		verifySearch := func(result []client.ResultSet) {
			require.Len(t, result, 1)
			hits := result[0]
			require.NoError(t, hits.Err)
			require.Equal(t, topK, hits.ResultCount)
			require.NotNil(t, hits.IDs)
			require.Equal(t, topK, hits.IDs.Len())
			require.Len(t, hits.Scores, topK)
			seen := make(map[int64]bool, topK)
			for i, score := range hits.Scores {
				id, err := hits.IDs.GetAsInt64(i)
				require.NoError(t, err)
				require.True(t, id >= 0 && id < rows && id%2 == 0, "unexpected StructArray ID %d", id)
				require.False(t, seen[id], "duplicate StructArray ID %d", id)
				seen[id] = true
				require.InDelta(t, expectedScores[id], score, 1e-5, "StructArray ID %d", id)
				if i > 0 {
					require.GreaterOrEqual(t, hits.Scores[i-1], score)
				}
			}
		}
		baseline, err := search(ctx, vectors[:1])
		require.NoError(t, err)
		verifySearch(baseline)
		before := calls.sent.Load()
		cancelGoDQL(t, ctx, operator.Client, name, "Search", expr, nq, topK, func(ctx context.Context) error {
			_, err := search(ctx, vectors)
			return err
		})
		require.EqualValues(t, 1, calls.sent.Load()-before, "canceled StructArray Search must use its original RPC")
		before = calls.sent.Load()
		actual, err := search(ctx, vectors[:1])
		require.NoError(t, err)
		require.EqualValues(t, 1, calls.sent.Load()-before, "control StructArray Search must use its original RPC")
		verifySearch(actual)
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
			ids := requireRunningInt64PKs(t, result.GetColumn("id"), len(expected))
			values := result.GetColumn("chunks")
			require.NotNil(t, values)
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
				if id == 0 {
					require.Equal(t, []int64{0, 1}, chunks["value"])
				} else {
					require.Equal(t, []int64{1, 0}, chunks["value"])
				}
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
		require.ElementsMatch(t, []string{"id", "chunks"}, calls.lastFields.Load())
		before = calls.sent.Load()
		verify()
		require.EqualValues(t, 1, calls.sent.Load()-before, "control StructArray Query must use its original RPC")
	})
}

// A task stays with its original request even after that request exits.
type runningTaskOwners map[struct{ proxy, task int64 }]string

func (owners runningTaskOwners) check(t *testing.T, row *entity.RunningRequest) {
	t.Helper()
	for _, task := range row.TaskIDs {
		key := struct{ proxy, task int64 }{row.ProxyID, task}
		if owner, ok := owners[key]; ok {
			require.Equal(t, owner, row.ID, "task %d on proxy %d changed request", task, row.ProxyID)
		} else {
			owners[key] = row.ID
		}
	}
}

// Keep each RPC window separate, including the sample that raced registration.
func readRunningTargets(t *testing.T, ctx context.Context, mc *client.Client, collection string, owners runningTaskOwners) (*client.ListRunningRequestsResult, time.Time, time.Time) {
	t.Helper()
	option := client.NewListRunningRequestsOption().WithCollectionName(collection)
	start := time.Now()
	listed, err := mc.ListRunningRequests(ctx, option)
	end := time.Now()
	require.NoError(t, err)
	requireCompleteRunningRequestNodes(t, listed.NodeResults)
	requireRunningSnapshots(t, start, listed.Requests, owners)
	return listed, start, end
}

// Proxy samples time before walking its registry. A request registered during
// List can have a negative first elapsed time. Re-read it immediately, retaining
// every observed identity. Previously seen rows must progress on every read.
func pollRunningTargets(t *testing.T, ctx context.Context, mc *client.Client, collection string, owners runningTaskOwners, previous []*entity.RunningRequest, maxRows int) *client.ListRunningRequestsResult {
	t.Helper()
	for confirming := false; ; confirming = true {
		listed, start, end := readRunningTargets(t, ctx, mc, collection, owners)
		duration := end.Sub(start)
		rows := listed.Requests
		if maxRows == 0 {
			// A completion check must see an empty List immediately.
			return listed
		}
		require.LessOrEqual(t, len(rows), maxRows)
		race := slices.ContainsFunc(rows, func(row *entity.RunningRequest) bool { return row.Elapsed < 0 })
		if confirming || race {
			requireSearchPollProgress(t, previous, rows)
		}
		if !race {
			return listed
		}
		for i, row := range rows {
			requireRunningRequestOwnerAnswer(t, listed.NodeResults, row.ProxyID)
			requireLiveMetadataSince(t, row, -duration)
			for _, other := range rows[:i] {
				require.NotEqual(t, other.TraceID, row.TraceID)
				require.NotEqual(t, other.ID, row.ID)
			}
		}
		previous = rows
	}
}

func requireRunningSnapshots(t *testing.T, started time.Time, rows []*entity.RunningRequest, owners runningTaskOwners) {
	t.Helper()
	proxyStarts := make(map[int64]int64)
	for _, row := range rows {
		require.Positive(t, row.ProxyID)
		// A single response includes at most one local registry per Proxy.
		parts := strings.SplitN(row.ID, "-", 3)
		require.Len(t, parts, 3)
		require.Equal(t, strconv.FormatInt(row.ProxyID, 10), parts[0])
		start, err := strconv.ParseInt(parts[1], 36, 64)
		require.NoError(t, err)
		require.Positive(t, start)
		// Proxy start uses Unix seconds, so the 13-digit millisecond ceiling becomes 10 digits.
		require.Less(t, start, int64(10_000_000_000))
		require.Equal(t, strconv.FormatInt(start, 36), parts[1])
		if previous, ok := proxyStarts[row.ProxyID]; ok {
			require.Equal(t, previous, start, "mixed Proxy start times in one snapshot for %s", row.ID)
		}
		proxyStarts[row.ProxyID] = start
		seq, err := strconv.ParseUint(parts[2], 36, 64)
		require.NoError(t, err)
		require.Positive(t, seq)
		require.Equal(t, strconv.FormatUint(seq, 36), parts[2])

		// Elapsed is sampled before the entry lock. A task may start during this RPC.
		if row.Queued > row.Elapsed {
			require.LessOrEqual(t, row.Queued-row.Elapsed, time.Since(started)+time.Millisecond, "queue time exceeds observed lifetime for %s", row.ID)
		}
		if owners != nil {
			owners.check(t, row)
		}
	}
}

// A newly submitted Search may appear late. Once observed, it must stay
// visible for the test to exercise cancellation of the same live requests.
func requireSearchPollProgress(t *testing.T, previous, current []*entity.RunningRequest) {
	t.Helper()
	for _, before := range previous {
		i := slices.IndexFunc(current, func(row *entity.RunningRequest) bool {
			return row.TraceID == before.TraceID
		})
		require.NotEqual(t, -1, i, "lost the cancellation window for Search %s (trace %s)", before.ID, before.TraceID)
		requireLiveRequestProgress(t, before, current[i])
	}
}

func requireLiveRequestMetadata(t *testing.T, row *entity.RunningRequest) {
	t.Helper()
	requireLiveMetadataSince(t, row, 0)
}

func requireLiveMetadataSince(t *testing.T, row *entity.RunningRequest, minimumElapsed time.Duration) {
	t.Helper()
	// The request owner is the DQL caller, even when a privileged operator lists it.
	cfg := hp.GetDefaultClientConfig()
	require.NotEmpty(t, strings.TrimSpace(row.ClientAddr))
	if cfg.APIKey == "" {
		// Anonymous gRPC calls are registered with an empty owner.
		require.Equal(t, cfg.Username, row.User)
	} else if user, _, ok := strings.Cut(cfg.APIKey, ":"); ok && user != "" {
		// A token overrides Username. Opaque keys do not reveal the caller.
		require.Equal(t, user, row.User)
	}
	// Live Unix milliseconds have 13 digits. Both snapshots can agree on the wrong unit.
	startMS := row.StartTime.UnixMilli()
	require.GreaterOrEqual(t, startMS, int64(1_000_000_000_000))
	require.Less(t, startMS, int64(10_000_000_000_000))
	require.GreaterOrEqual(t, row.Elapsed, minimumElapsed)
	require.GreaterOrEqual(t, row.Queued, time.Duration(0))
	require.True(t, row.Cancellable)
	require.Contains(t, []string{"Queued", "Running"}, row.State)
	if row.State == "Running" {
		require.NotEmpty(t, row.TaskIDs)
	} else {
		require.Zero(t, row.Queued)
	}
	seen := make(map[int64]bool, len(row.TaskIDs))
	for _, id := range row.TaskIDs {
		require.Positive(t, id)
		require.False(t, seen[id], "duplicate task %d on request %s", id, row.ID)
		seen[id] = true
	}
}

// A live request can gain tasks and elapsed time until the first Cancel.
func requireLiveRequestProgress(t *testing.T, previous, current *entity.RunningRequest) {
	t.Helper()
	require.Equal(t, previous.ID, current.ID)
	require.Equal(t, previous.ProxyID, current.ProxyID)
	require.Equal(t, previous.TraceID, current.TraceID)
	require.Equal(t, previous.Type, current.Type)
	require.Equal(t, previous.DBName, current.DBName)
	require.Equal(t, previous.CollectionName, current.CollectionName)
	require.Equal(t, previous.User, current.User)
	require.Equal(t, previous.ClientAddr, current.ClientAddr)
	require.Equal(t, previous.NQ, current.NQ)
	require.Equal(t, previous.TopK, current.TopK)
	require.Equal(t, previous.Expr, current.Expr)
	require.Equal(t, previous.StartTime, current.StartTime)
	requireLiveRequestMetadata(t, current)
	if previous.State == "Running" {
		require.Equal(t, "Running", current.State)
		require.Equal(t, previous.Queued, current.Queued)
	}
	require.GreaterOrEqual(t, current.Elapsed, previous.Elapsed)
	require.Subset(t, current.TaskIDs, previous.TaskIDs)
}

// Registration starts the clock even if the only observed state is Queued.
type runningSearchWindow struct {
	submitted, begin, end time.Time
	elapsed, skew         time.Duration
}

func (w *runningSearchWindow) check(t *testing.T, row *entity.RunningRequest, begin, end time.Time) {
	t.Helper()
	require.LessOrEqual(t, row.Elapsed, end.Sub(w.submitted)+time.Millisecond,
		"snapshot lifetime exceeds the local submission-to-response window")
	if w.end.IsZero() {
		w.skew = 5 * time.Second
		if configured := os.Getenv("MILVUS_CLOCK_SKEW_MAX_MS"); configured != "" {
			ms, err := strconv.Atoi(configured)
			require.NoError(t, err)
			require.GreaterOrEqual(t, ms, 0)
			require.LessOrEqual(t, ms, 60000)
			w.skew = time.Duration(ms) * time.Millisecond
		}
		require.Regexp(t, "^[0-9a-f]{32}$", row.TraceID)
		// The Proxy truncates the registration timestamp to whole milliseconds.
		require.GreaterOrEqual(t, row.StartTime.UnixMilli(), w.submitted.Add(-w.skew).UnixMilli())
		require.LessOrEqual(t, row.StartTime.UnixMilli(), end.Add(w.skew).UnixMilli())
	} else {
		delta := row.Elapsed - w.elapsed
		require.GreaterOrEqual(t, delta, begin.Sub(w.end)-10*time.Millisecond)
		require.LessOrEqual(t, delta, end.Sub(w.begin)+10*time.Millisecond)
	}
	require.InDelta(t, end.Sub(row.StartTime).Milliseconds(), row.Elapsed.Milliseconds(),
		float64((w.skew + end.Sub(begin) + 100*time.Millisecond).Milliseconds()))
	w.begin, w.end, w.elapsed = begin, end, row.Elapsed
}

func assertRunningSearchSnapshot(t *testing.T, ctx context.Context, mc *client.Client, first *entity.RunningRequest, window *runningSearchWindow, owners runningTaskOwners) *entity.RunningRequest {
	t.Helper()
	// Allow millisecond-resolution elapsed time to advance beyond the 10 ms tolerance.
	time.Sleep(20 * time.Millisecond)
	nextBegin := time.Now()
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(first.CollectionName).WithUser(first.User))
	nextEnd := time.Now()
	require.NoError(t, err)
	requireRunningSnapshots(t, nextBegin, listed.Requests, owners)
	requireRunningRequestOwnerAnswer(t, listed.NodeResults, first.ProxyID)
	if len(listed.Requests) == 0 {
		return nil
	}
	require.Len(t, listed.Requests, 1)
	next := listed.Requests[0]
	requireLiveRequestProgress(t, first, next)
	window.check(t, next, nextBegin, nextEnd)
	require.Greater(t, next.Elapsed, first.Elapsed)
	return next
}

const wrongUserCancelReason = "go sdk wrong user cancel"

func checkOtherRunningRequestUser(t *testing.T, ctx context.Context, mc *client.Client, running *entity.RunningRequest) {
	t.Helper()
	cfg := hp.GetDefaultClientConfig()
	user := cfg.Username
	if cfg.APIKey != "" {
		var named bool
		user, _, named = strings.Cut(cfg.APIKey, ":")
		if !named || user == "" {
			// An opaque key overrides Username but does not identify the caller.
			return
		}
	}
	// Only the authenticated RBAC suite controls the grants of non-root users.
	if user != "" && user != "root" {
		return
	}
	missing := "missing_" + common.GenRandomString("rr", 8)
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(running.CollectionName).WithUser(missing))
	require.NoError(t, err)
	requireCompleteRunningRequestNodes(t, listed.NodeResults)
	requireRunningRequestOwnerAnswer(t, listed.NodeResults, running.ProxyID)
	require.Empty(t, listed.Requests)
	missed, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(running.ID).
		WithUser(missing).WithReason(wrongUserCancelReason))
	require.NoError(t, err)
	requireCompleteRunningRequestNodes(t, missed.NodeResults)
	requireRunningRequestOwnerAnswer(t, missed.NodeResults, running.ProxyID)
	require.Equal(t, []string{running.ID}, missed.NotFound)
	require.Empty(t, missed.Canceled)
	require.Empty(t, missed.Undetermined)
}

// assertRunningSearchFilters checks the live record using the same endpoint as
// Search, so Go CI can exercise the contract on either deployment shape.
func assertRunningSearchFilters(t *testing.T, ctx context.Context, mc *client.Client, running *entity.RunningRequest, window *runningSearchWindow, owners runningTaskOwners) *entity.RunningRequest {
	t.Helper()
	threshold := running.Elapsed.Truncate(time.Millisecond)
	if threshold < time.Millisecond {
		threshold = time.Millisecond
	}
	listStart := time.Now()
	listed, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
		WithCollectionName(running.CollectionName).WithDBName(running.DBName).
		WithUser(running.User).WithMinElapsed(threshold))
	listEnd := time.Now()
	require.NoError(t, err)
	requireRunningSnapshots(t, listStart, listed.Requests, owners)
	requireRunningRequestOwnerAnswer(t, listed.NodeResults, running.ProxyID)
	if len(listed.Requests) == 0 {
		return nil
	}
	require.Len(t, listed.Requests, 1)
	current := listed.Requests[0]
	requireLiveRequestProgress(t, running, current)
	window.check(t, current, listStart, listEnd)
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
	checkOtherRunningRequestUser(t, ctx, mc, running)

	for _, duration := range []time.Duration{-time.Millisecond, 0} {
		includedStart := time.Now()
		included, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().
			WithCollectionName(running.CollectionName).WithUser(running.User).WithMinElapsed(duration))
		includedEnd := time.Now()
		require.NoError(t, err)
		requireRunningSnapshots(t, includedStart, included.Requests, owners)
		requireRunningRequestOwnerAnswer(t, included.NodeResults, running.ProxyID)
		if len(included.Requests) == 0 {
			return nil
		}
		require.Len(t, included.Requests, 1, "live target must survive negative filters and wrong-user Cancel")
		requireLiveRequestProgress(t, current, included.Requests[0])
		window.check(t, included.Requests[0], includedStart, includedEnd)
		current = included.Requests[0]
	}
	return current
}

// GetColumn picks the first match and StructArray.Get builds a map by name.
func checkRunningProjections(fields []*schemapb.FieldData, requested []string) error {
	seen := make(map[string]bool, len(fields))
	for _, field := range fields {
		name := field.GetFieldName()
		if len(requested) > 0 && !slices.Contains(requested, "*") && !slices.Contains(requested, name) {
			return fmt.Errorf("unexpected DQL projection %q for %v", name, requested)
		}
		if seen[name] {
			return fmt.Errorf("duplicate DQL projection %q", name)
		}
		seen[name] = true
		if arr := field.GetVectors().GetVectorArray(); arr != nil {
			// The SDK infers missing dimensions but can silently ignore a conflicting one.
			for _, dim := range []int64{field.GetVectors().GetDim(), arr.GetDim()} {
				if dim != 0 && dim != runningStructDim {
					return fmt.Errorf("unexpected vector array dimension %d for %q", dim, name)
				}
			}
			for i, row := range arr.GetData() {
				if dim := row.GetDim(); dim != 0 && dim != runningStructDim {
					return fmt.Errorf("unexpected vector dimension %d for %q at row %d", dim, name, i)
				}
			}
		}
		if field.GetType() == schemapb.DataType_FloatVector {
			// The SDK truncates partial vectors and reads only valid rows when a mask is present.
			vec := field.GetVectors()
			dim, size := vec.GetDim(), int64(len(vec.GetFloatVector().GetData()))
			if size > 0 && (dim <= 0 || size%dim != 0) {
				return fmt.Errorf("incomplete vector projection %q: %d values, dim %d", name, size, dim)
			}
			valid := field.GetValidData()
			if len(valid) == 0 {
				valid = vec.GetValidData()
			}
			if len(valid) > 0 {
				var rows int64
				for _, present := range valid {
					if present {
						rows++
					}
				}
				if (rows > 0 || size > 0) && (dim <= 0 || size/dim != rows) {
					return fmt.Errorf("inconsistent vector projection %q: %d values, dim %d, %d valid rows", name, size, dim, rows)
				}
			}
		}
		if nested := field.GetStructArrays(); nested != nil {
			// The SDK ignores the parent mask. Both children of chunks are non-null.
			if len(nested.GetFields()) != 2 {
				return fmt.Errorf("unexpected StructArray child count %d", len(nested.GetFields()))
			}
			if valid := field.GetValidData(); len(valid) > 0 {
				if slices.Contains(valid, false) {
					return fmt.Errorf("unexpected null StructArray row in %q", name)
				}
				for _, child := range nested.GetFields() {
					rows := len(child.GetScalars().GetArrayData().GetData()) + len(child.GetVectors().GetVectorArray().GetData())
					if rows != len(valid) {
						return fmt.Errorf("unexpected row count for %q: %d rows, %d validity flags", child.GetFieldName(), rows, len(valid))
					}
				}
			}
			if err := checkRunningProjections(nested.GetFields(), nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkRunningExternalKeys(fields []*schemapb.FieldData) error {
	var primary *schemapb.FieldData
	var rows int
	for _, field := range fields {
		switch field.GetFieldName() {
		case "id":
			rows = len(field.GetScalars().GetLongData().GetData())
		case "__virtual_pk__":
			primary = field
		}
	}
	if primary == nil {
		return nil
	}
	keys := primary.GetScalars().GetLongData().GetData()
	valid := primary.GetValidData()
	if len(valid) == 0 {
		valid = primary.GetScalars().GetValidData()
	}
	if primary.GetType() != schemapb.DataType_Int64 || len(keys) != rows ||
		(len(valid) > 0 && (len(valid) != rows || slices.Contains(valid, false))) {
		return fmt.Errorf("invalid external primary key column for %d rows", rows)
	}
	seen := make(map[int64]bool, rows)
	for _, key := range keys {
		if uint32(key) >= runningExternalRows {
			return fmt.Errorf("invalid external row offset in primary key %d", key)
		}
		if seen[key] {
			return fmt.Errorf("duplicate external primary key %d", key)
		}
		seen[key] = true
	}
	return nil
}

type runningHybridProbesKey struct{}

func matchesRunningHybridProbe(raw []byte, probe entity.Vector) bool {
	// Compare with the input floats without allocating another serialized batch.
	values, ok := probe.(entity.FloatVector)
	if !ok || len(raw) != 4*len(values) {
		return false
	}
	for i, value := range values {
		if binary.LittleEndian.Uint32(raw[4*i:]) != math.Float32bits(value) {
			return false
		}
	}
	return true
}

func checkRunningHybridRequest(req *milvuspb.HybridSearchRequest, probes []entity.Vector) error {
	// List and Cancel expose only the first filter, summed NQ and final limit.
	// This fixture searches the same field with two offset batches of probes.
	branches := req.GetRequests()
	if len(branches) != 2 {
		return fmt.Errorf("expected two HybridSearch branches, got %d", len(branches))
	}
	left, right := branches[0], branches[1]
	if left.GetDsl() != right.GetDsl() || left.GetNq() <= 0 || left.GetNq() != right.GetNq() {
		return fmt.Errorf("HybridSearch branches must share a filter and NQ")
	}
	if len(left.GetPlaceholderGroup()) == 0 || len(right.GetPlaceholderGroup()) == 0 || bytes.Equal(left.GetPlaceholderGroup(), right.GetPlaceholderGroup()) {
		return fmt.Errorf("expected distinct HybridSearch probe batches")
	}
	if int64(len(probes)-1) != left.GetNq() {
		return fmt.Errorf("unexpected HybridSearch probe count %d", left.GetNq())
	}
	// RRF permits branch reordering, but the positions inside each batch must match the inputs.
	expected := [2][]entity.Vector{probes[:len(probes)-1], probes[1:]}
	parameters := func(pairs []*commonpb.KeyValuePair) map[string]string {
		values := entity.KvPairsMap(pairs)
		for _, pair := range pairs {
			if values[pair.GetKey()] != pair.GetValue() {
				return nil // Reject inconsistent duplicates regardless of which value the SDK reads.
			}
		}
		return values
	}
	for i, branch := range branches {
		var group commonpb.PlaceholderGroup
		if err := proto.Unmarshal(branch.GetPlaceholderGroup(), &group); err != nil {
			return err
		}
		if len(group.Placeholders) != 1 || group.Placeholders[0].GetTag() != "$0" ||
			group.Placeholders[0].GetType() != commonpb.PlaceholderType_FloatVector {
			return fmt.Errorf("expected one $0 float placeholder in HybridSearch branch %d", i)
		}
		values := group.Placeholders[0].GetValues()
		if !slices.EqualFunc(values, expected[i], matchesRunningHybridProbe) {
			if i != 0 || !slices.EqualFunc(values, expected[1], matchesRunningHybridProbe) {
				return fmt.Errorf("unexpected HybridSearch probes in branch %d", i)
			}
			expected[1] = expected[0]
		}
		if err := checkRunningNonIterator(branch.GetSearchParams()); err != nil {
			return err
		}
		params := parameters(branch.GetSearchParams())
		if err := checkRunningSearchParams(params["params"]); err != nil {
			return err
		}
		if params["anns_field"] != common.DefaultFloatVecFieldName || params["topk"] != "10" || cmp.Or(params["metric_type"], "L2") != "L2" {
			return fmt.Errorf("expected HybridSearch on the L2 vector field with topk=10")
		}
		if rounding, ok := params["round_decimal"]; ok && rounding != "-1" {
			return fmt.Errorf("unexpected HybridSearch branch rounding %q", rounding)
		}
	}
	if err := checkRunningPlainRows(req.GetRankParams(), true); err != nil {
		return err
	}
	rank := parameters(req.GetRankParams())
	if rank["limit"] != "10" || cmp.Or(rank["offset"], "0") != "0" || cmp.Or(rank["round_decimal"], "-1") != "-1" {
		return fmt.Errorf("expected the first 10 HybridSearch results without rounding")
	}
	var params map[string]float64
	if rank["strategy"] != "rrf" || json.Unmarshal([]byte(rank["params"]), &params) != nil || len(params) != 1 || params["k"] != 60 {
		return fmt.Errorf("expected HybridSearch RRF with k=60")
	}
	return nil
}

// Grouping by the primary key can preserve every hit and both management snapshots.
func checkRunningPlainRows(pairs []*commonpb.KeyValuePair, search bool) error {
	for _, pair := range pairs {
		switch pair.GetKey() {
		case "group_by_field":
			if search && strings.TrimSpace(pair.GetValue()) != "" {
				return fmt.Errorf("unexpected group_by_field=%q", pair.GetValue())
			}
		case "group_by_fields", "order_by_fields":
			for field := range strings.SplitSeq(pair.GetValue(), ",") {
				if strings.TrimSpace(field) != "" {
					return fmt.Errorf("unexpected %s=%q", pair.GetKey(), pair.GetValue())
				}
			}
		}
	}
	return nil
}

// A queued Search may be canceled before field and metric validation. Empty values
// use the single vector field and its index metric on these collections.
func checkRunningSearchTarget(field, metric string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if search, ok := req.(*milvuspb.SearchRequest); ok {
			for _, pair := range search.GetSearchParams() {
				value := pair.GetValue()
				switch pair.GetKey() {
				case "anns_field":
					if value != "" && value != field {
						return fmt.Errorf("expected Search field %q, got %q", field, value)
					}
				case "metric_type":
					if value != "" && !strings.EqualFold(value, metric) {
						return fmt.Errorf("expected Search metric %q, got %q", metric, value)
					}
				}
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}
}

// The canceled Search has no hits, and neither management snapshot includes nprobe.
func checkRunningFullProbe(nlist int) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if search, ok := req.(*milvuspb.SearchRequest); ok {
			found := false
			for _, pair := range search.GetSearchParams() {
				if pair.GetKey() != "params" {
					continue
				}
				var params map[string]json.RawMessage
				if err := json.Unmarshal([]byte(pair.GetValue()), &params); err != nil {
					return fmt.Errorf("invalid IVF Search params: %w", err)
				}
				if string(params["nprobe"]) != strconv.Itoa(nlist) {
					return fmt.Errorf("expected IVF nprobe=%d, got %s", nlist, params["nprobe"])
				}
				found = true
			}
			if !found {
				return fmt.Errorf("full-probe IVF Search requires explicit nprobe")
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}
}

// A wide radius preserves every top-k hit but changes the execution mode.
func checkRunningSearchParams(value string) error {
	if value == "" || value == "{}" {
		return nil
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal([]byte(value), &params); err != nil {
		return fmt.Errorf("invalid Search params: %w", err)
	}
	if params["radius"] != nil || params["range_filter"] != nil {
		return fmt.Errorf("expected top-k Search without range parameters")
	}
	return nil
}

func checkRunningDQLRequest(ctx context.Context, req any) error {
	var pairs []*commonpb.KeyValuePair
	var key string
	switch r := req.(type) {
	case *milvuspb.SearchRequest:
		pairs, key = r.GetSearchParams(), "topk"
	case *milvuspb.QueryRequest:
		pairs, key = r.GetQueryParams(), "limit"
	case *milvuspb.HybridSearchRequest:
		probes, _ := ctx.Value(runningHybridProbesKey{}).([]entity.Vector)
		return checkRunningHybridRequest(r, probes)
	default:
		return nil
	}
	if err := checkRunningPlainRows(pairs, key == "topk"); err != nil {
		return err
	}
	// The registry reads decimal sizes, execution uses base zero, and snapshots omit offset.
	var size string
	for _, pair := range pairs {
		value := pair.GetValue()
		switch pair.GetKey() {
		case key:
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n <= 0 || strconv.FormatInt(n, 10) != value || (size != "" && value != size) {
				return fmt.Errorf("invalid or conflicting %s %q", key, value)
			}
			size = value
		case "offset":
			if value != "0" {
				return fmt.Errorf("unexpected result offset %q", value)
			}
		case "round_decimal":
			if key == "topk" && value != "-1" {
				return fmt.Errorf("unexpected Search rounding %q", value)
			}
		case "params":
			if key == "topk" {
				if err := checkRunningSearchParams(value); err != nil {
					return err
				}
			}
		}
	}
	if key == "topk" && size == "" {
		return fmt.Errorf("Search requires topk even when the registry falls back to limit")
	}
	return nil
}

// List and Cancel omit the iterator flags. Inspect every occurrence before sending.
func checkRunningNonIterator(pairs []*commonpb.KeyValuePair) error {
	for _, pair := range pairs {
		switch pair.GetKey() {
		case client.IteratorKey, client.IteratorSearchV2Key:
			if enabled, err := strconv.ParseBool(pair.GetValue()); err != nil || enabled {
				return fmt.Errorf("unexpected %s=%q on ordinary DQL", pair.GetKey(), pair.GetValue())
			}
		}
	}
	return nil
}

func checkRunningDQLResponse(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	var pairs []*commonpb.KeyValuePair
	switch r := req.(type) {
	case *milvuspb.SearchRequest:
		pairs = r.GetSearchParams()
	case *milvuspb.QueryRequest:
		pairs = r.GetQueryParams()
	}
	if err := checkRunningNonIterator(pairs); err != nil {
		return err
	}
	return checkRunningWireResponse(ctx, method, req, reply, cc, invoke, opts...)
}

// Iterator clients check their mode and page state separately in runningIteratorWire.check.
func checkRunningWireResponse(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	if describe, ok := req.(*milvuspb.DescribeCollectionRequest); ok {
		// Both SDK retries and ownership polling can replace the first lookup error.
		// Observe each attempt without changing the retry or Drop decision.
		opts = append(opts, grpc.OnFinish(func(err error) {
			if err != nil {
				log.Printf("DescribeCollection %q returned gRPC %s", describe.GetCollectionName(), status.Code(err))
				return
			}
			resp := reply.(*milvuspb.DescribeCollectionResponse).GetStatus()
			if resp.GetCode() != 100 && (resp.GetCode() != 0 || resp.GetErrorCode() != commonpb.ErrorCode_Success) {
				log.Printf("DescribeCollection %q returned Milvus code %d, error_code %s", describe.GetCollectionName(), resp.GetCode(), resp.GetErrorCode())
			}
		}))
	}
	if err := checkRunningDQLRequest(ctx, req); err != nil {
		return err
	}
	err := invoke(ctx, method, req, reply, cc, opts...)
	if query, ok := reply.(*milvuspb.QueryResults); ok && err == nil && query.GetStatus().GetCode() == 0 && query.GetStatus().GetErrorCode() == commonpb.ErrorCode_Success {
		if len(query.GetElementIndices()) > 0 {
			return fmt.Errorf("unexpected element offsets in row-level Query")
		}
		request, _ := req.(*milvuspb.QueryRequest)
		fields := request.GetOutputFields()
		if len(fields) == 2 && slices.Contains(fields, "id") && slices.Contains(fields, "embedding") {
			// External Query can include the implicit primary key alongside the requested fields.
			fields = []string{"id", "embedding", "__virtual_pk__"}
			if err := checkRunningExternalKeys(query.GetFieldsData()); err != nil {
				return err
			}
		}
		return checkRunningProjections(query.GetFieldsData(), fields)
	}
	res, ok := reply.(*milvuspb.SearchResults)
	if err != nil || !ok || res.GetStatus().GetCode() != 0 || res.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
		return err
	}
	data := res.GetResults()
	if data.GetGroupByFieldValue() != nil || len(data.GetGroupByFieldValues()) != 0 {
		return fmt.Errorf("unexpected grouped Search hits")
	}
	if len(data.GetElementIndices().GetData()) > 0 {
		return fmt.Errorf("unexpected element offsets in row-level Search")
	}
	ids := len(data.GetIds().GetIntId().GetData()) + len(data.GetIds().GetStrId().GetData())
	var hits int64
	for i, k := range data.GetTopks() {
		if k < 0 || k > int64(ids)-hits {
			return fmt.Errorf("%s: inconsistent Search group %d: topk=%d remaining IDs=%d", method, i, k, int64(ids)-hits)
		}
		hits += k
	}
	if int64(len(data.GetTopks())) != data.GetNumQueries() || hits != int64(ids) || ids != len(data.GetScores()) {
		return fmt.Errorf("%s: inconsistent Search response: nq=%d groups=%d hits=%d IDs=%d scores=%d",
			method, data.GetNumQueries(), len(data.GetTopks()), hits, ids, len(data.GetScores()))
	}
	// The Proxy reports the last group size for reduction and the largest for ranking chains.
	if sizes := data.GetTopks(); hits > 0 && data.GetTopK() != sizes[len(sizes)-1] {
		if largest := slices.Max(sizes); data.GetTopK() != largest {
			return fmt.Errorf("%s: inconsistent Search top_k=%d last=%d largest=%d", method, data.GetTopK(), sizes[len(sizes)-1], largest)
		}
	}
	for _, field := range data.GetFieldsData() {
		// The external and schema searches project Int64 columns. For nullable
		// columns the validity mask counts rows even with a compact payload.
		if field.GetFieldName() != "id" && field.GetFieldName() != "extra" {
			continue
		}
		rows := cmp.Or(len(field.GetValidData()), len(field.GetScalars().GetValidData()), len(field.GetScalars().GetLongData().GetData()))
		if field.GetType() != schemapb.DataType_Int64 || rows != ids {
			return fmt.Errorf("%s: expected %d Int64 values for %q, got %d of type %s", method, ids, field.GetFieldName(), rows, field.GetType())
		}
	}
	request, _ := req.(interface{ GetOutputFields() []string })
	var fields []string
	if request != nil {
		fields = request.GetOutputFields()
		if len(fields) == 0 && len(data.GetFieldsData()) != 0 {
			return fmt.Errorf("Search returned unrequested fields")
		}
	}
	return checkRunningProjections(data.GetFieldsData(), fields)
}

type runningRequestSearchWireCounter struct {
	sent       atomic.Int32
	methods    []string
	lastDSL    atomic.Value
	lastFields atomic.Value
}

type runningRequestSearchWireKey struct {
	counter *runningRequestSearchWireCounter
}

func (c *runningRequestSearchWireCounter) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	methods := c.methods
	if len(methods) == 0 {
		methods = []string{"/Search"}
	}
	var matched string
	for _, method := range methods {
		if strings.HasSuffix(info.FullMethodName, method) {
			matched = method
			break
		}
	}
	return context.WithValue(ctx, runningRequestSearchWireKey{counter: c}, matched)
}

func runningRPCTrace(ctx context.Context) string {
	md, _ := metadata.FromOutgoingContext(ctx)
	ids := md.Get(client.ClientRequestIDKey)
	if len(ids) == 1 {
		if valid, _ := regexp.MatchString("^[0-9a-f]{32}$", ids[0]); valid {
			return " (trace " + ids[0] + ")"
		}
	}
	return ""
}

func (c *runningRequestSearchWireCounter) HandleRPC(ctx context.Context, event stats.RPCStats) {
	method, _ := ctx.Value(runningRequestSearchWireKey{counter: c}).(string)
	if method == "" {
		return
	}
	switch e := event.(type) {
	case *stats.OutHeader:
		// A missing payload must not inherit the preceding control's projection.
		c.lastFields.Store([]string(nil))
		c.sent.Add(1)
	case *stats.OutPayload:
		if req, ok := e.Payload.(interface{ GetOutputFields() []string }); ok {
			c.lastFields.Store(slices.Clone(req.GetOutputFields()))
		}
		if req, ok := e.Payload.(*milvuspb.SearchRequest); ok {
			c.lastDSL.Store(req.GetDsl())
		}
	case *stats.InPayload:
		// The SDK can replace a throttle response with the next attempt's reply.
		if reply, ok := e.Payload.(interface{ GetStatus() *commonpb.Status }); ok {
			s := reply.GetStatus()
			if s.GetCode() == 8 || s.GetErrorCode() == commonpb.ErrorCode_RateLimit {
				log.Printf("%s RPC returned Milvus code %d, error_code %s%s", method, s.GetCode(), s.GetErrorCode(), runningRPCTrace(ctx))
			}
		}
	case *stats.End:
		if e.Error != nil {
			log.Printf("%s RPC returned gRPC %s%s", method, status.Code(e.Error), runningRPCTrace(ctx))
		}
	}
}

func (*runningRequestSearchWireCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (*runningRequestSearchWireCounter) HandleConn(context.Context, stats.ConnStats) {}

func checkRunningExpressionBoundaries(t *testing.T, ctx context.Context, mc *client.Client, collection string, vectors []entity.Vector, counter *runningRequestSearchWireCounter) {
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
			checkRunningExpression(t, ctx, mc, collection, vectors, tc.expr, tc.expected, counter)
		})
	}
	for _, offset := range []int{254, 255} {
		t.Run(fmt.Sprintf("expression-utf8-at-%d", offset), func(t *testing.T) {
			before := fmt.Sprintf("%-*s", offset-1, prefix+" and ") + `"`
			expr := before + "\u2026\" == \"\u2026\""
			checkRunningExpression(t, ctx, mc, collection, vectors, expr, before, counter)
		})
	}
}

func checkRunningExpression(t *testing.T, ctx context.Context, mc *client.Client, collection string, vectors []entity.Vector, expr, expected string, counter *runningRequestSearchWireCounter) {
	t.Helper()
	before := counter.sent.Load()
	counter.lastDSL.Store("")
	ctx, stop := context.WithCancel(ctx)
	traceID := client.NewClientRequestID()
	done := make(chan runningSearchOutcome, 1)
	defer finishRunningDQL(t, stop, mc, collection, done)
	go func() {
		defer close(done)
		_, err := mc.Search(client.WithClientRequestID(ctx, traceID), client.NewSearchOption(collection, 10, vectors).WithFilter(expr))
		done <- runningSearchOutcome{err: err}
	}()
	option := client.NewListRunningRequestsOption().WithCollectionName(collection)
	var listed *entity.RunningRequest
	deadline := time.Now().Add(30 * time.Second)
	listCtx, stopList := context.WithDeadline(ctx, deadline)
	defer stopList()
	for poll := 0; listed == nil && time.Now().Before(deadline); poll++ {
		select {
		case outcome := <-done:
			err := outcome.err
			t.Fatalf("search ended before expression was observed: %v", err)
		default:
		}
		result := pollRunningTargets(t, listCtx, mc, collection, nil, nil, 1)
		for _, row := range result.Requests {
			require.Equal(t, traceID, row.TraceID)
			require.Equal(t, collection, row.CollectionName)
			require.Equal(t, runningRequestsDatabase(t), row.DBName)
			require.Equal(t, "Search", row.Type)
			require.Equal(t, expected, row.Expr)
			require.EqualValues(t, len(vectors), row.NQ)
			require.EqualValues(t, 10, row.TopK)
			requireLiveRequestMetadata(t, row)
			requireRunningRequestOwnerAnswer(t, result.NodeResults, row.ProxyID)
			listed = row
		}
		if listed == nil && poll >= immediateListPolls {
			time.Sleep(10 * time.Millisecond)
		}
	}
	require.NotNil(t, listed)
	id, proxyID := listed.ID, listed.ProxyID
	select {
	case outcome := <-done:
		err := outcome.err
		t.Fatalf("Search finished before expression boundary Cancel: %v", err)
	default:
	}
	reason := "expression boundary " + t.Name()
	cancelStart := time.Now()
	canceled, err := mc.CancelRequests(ctx, client.NewCancelRequestsOption(id).WithReason(reason))
	require.NoError(t, err)
	requireRunningSnapshots(t, cancelStart, canceled.Canceled, nil)
	requireRunningRequestOwnerAnswer(t, canceled.NodeResults, proxyID)
	if slices.Contains(canceled.NotFound, id) {
		reportMissedSearch(t, ctx, id, done)
	}
	require.Len(t, canceled.Canceled, 1)
	require.Empty(t, canceled.NotFound)
	require.Empty(t, canceled.Undetermined)
	requireLiveRequestProgress(t, listed, canceled.Canceled[0])
	require.LessOrEqual(t, len(canceled.Canceled[0].Expr), 256)
	select {
	case outcome := <-done:
		err := outcome.err
		var coded interface{ Code() int32 }
		require.True(t, errors.As(err, &coded), "RPC error has no server code: %v", err)
		require.EqualValues(t, 3002, coded.Code(), "RPC returned: %v", err)
		require.ErrorContains(t, err, reason)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.EqualValues(t, 1, counter.sent.Load()-before, "expression Search must use its original RPC")
	require.Equal(t, expr, counter.lastDSL.Load(), "Search must send the full expression before server truncation")
	result, err := mc.ListRunningRequests(ctx, option)
	require.NoError(t, err)
	requireCompleteRunningRequestNodes(t, result.NodeResults)
	requireRunningRequestOwnerAnswer(t, result.NodeResults, proxyID)
	require.Empty(t, result.Requests, "private collection still has a registered request after expression Cancel")
}

// NotFound and an empty List require a successful response from every reported Proxy in standard CI.
func requireCompleteRunningRequestNodes(t *testing.T, nodes []entity.RequestNodeResult) {
	t.Helper()
	requireDistinctRunningRequestNodes(t, nodes)
	for _, node := range nodes {
		require.NoError(t, node.Err, "proxy %d", node.NodeID)
		require.False(t, node.Unimplemented, "proxy %d", node.NodeID)
	}
}

// Even a partial response must contain at most one outcome per Proxy.
func requireDistinctRunningRequestNodes(t *testing.T, nodes []entity.RequestNodeResult) {
	t.Helper()
	require.NotEmpty(t, nodes)
	seen := make(map[int64]struct{}, len(nodes))
	for _, node := range nodes {
		require.Positive(t, node.NodeID)
		_, duplicate := seen[node.NodeID]
		require.False(t, duplicate, "duplicate response from Proxy %d", node.NodeID)
		seen[node.NodeID] = struct{}{}
	}
}

func requireRunningRequestOwnerAnswer(t *testing.T, nodes []entity.RequestNodeResult, proxyID int64) {
	t.Helper()
	requireDistinctRunningRequestNodes(t, nodes)
	for _, node := range nodes {
		if node.NodeID == proxyID {
			require.NoError(t, node.Err, "owning Proxy %d", proxyID)
			require.False(t, node.Unimplemented, "owning Proxy %d", proxyID)
			return
		}
	}
	t.Fatalf("missing outcome for owning Proxy %d", proxyID)
}
