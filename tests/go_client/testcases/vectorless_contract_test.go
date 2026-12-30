// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package testcases

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/tests/go_client/base"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func checkVectorlessEndpoint(address string) error {
	if strings.ContainsAny(address, "@?#") {
		return errors.New("Milvus endpoint must not include credentials, query or fragment")
	}
	return nil
}

func requireVectorlessCode(t *testing.T, err error, want int32) {
	t.Helper()
	var coded interface{ Code() int32 }
	require.True(t, errors.As(err, &coded), "expected an error with a server code")
	require.Equal(t, want, coded.Code())
}

func requireVectorlessColumn(t *testing.T, col column.Column, want entity.FieldType, rows int) column.Column {
	t.Helper()
	require.NotNil(t, col)
	require.Equal(t, want, col.Type(), "column %s", col.Name())
	require.Equal(t, rows, col.Len(), "column %s", col.Name())
	return col
}

func requireVectorlessInt(t *testing.T, col column.Column, row int) int64 {
	t.Helper()
	missing, err := col.IsNull(row)
	require.NoError(t, err)
	require.False(t, missing, "unexpected NULL in %s at row %d", col.Name(), row)
	value, err := col.GetAsInt64(row)
	require.NoError(t, err)
	return value
}

func requireVectorlessIDs(t *testing.T, actual column.Column, expected []int64) {
	t.Helper()
	requireVectorlessColumn(t, actual, entity.FieldTypeInt64, len(expected))
	for i, want := range expected {
		id := requireVectorlessInt(t, actual, i)
		require.Equal(t, want, id, "primary key at position %d", i)
	}
}

// The timer goroutine can publish ctx.Err() after the deadline has passed.
func vectorlessContextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

func requireVectorlessIndex(t *testing.T, ctx context.Context, mc *client.Client, name, field string, want index.Index, expectedID int64) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return requireVectorlessIndexRows(t, ctx, mc, name, field, want, expectedID, 0)
}

func requireVectorlessIndexRows(t *testing.T, ctx context.Context, mc *client.Client, name, field string, want index.Index, expectedID, rows int64) int64 {
	t.Helper()
	// Mix passes its own shared deadline, including time spent waiting for a sort.
	for {
		resp, err := mc.GetService().DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: name, IndexName: field})
		require.NoError(t, err)
		require.NoError(t, vectorlessContextErr(ctx), "index observation exceeded the deadline")
		require.NotNil(t, resp.GetStatus())
		require.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode(), resp.GetStatus())
		require.Zero(t, resp.GetStatus().GetCode(), resp.GetStatus())
		require.Len(t, resp.GetIndexDescriptions(), 1)
		desc := resp.GetIndexDescriptions()[0]
		require.Equal(t, field, desc.GetFieldName())
		require.Equal(t, field, desc.GetIndexName())
		require.Positive(t, desc.GetIndexID())
		if expectedID != 0 {
			require.Equal(t, expectedID, desc.GetIndexID())
		}
		expectedID = desc.GetIndexID()
		params := entity.KvPairsMap(desc.GetParams())
		require.Len(t, params, len(desc.GetParams()))
		require.Equal(t, string(want.IndexType()), params[index.IndexTypeKey])
		require.Subset(t, params, want.Params())
		if desc.GetState() != commonpb.IndexState_InProgress {
			require.Equal(t, commonpb.IndexState_Finished, desc.GetState(), desc.GetIndexStateFailReason())
			if rows == 0 || (desc.GetPendingIndexRows() == 0 && desc.GetTotalRows() == rows && desc.GetIndexedRows() == rows) {
				return desc.GetIndexID()
			}
		}
		// A segment written before index creation can seal between observations.
		select {
		case <-ctx.Done():
			t.Fatalf("index %s on %s still in progress: %v", field, name, vectorlessContextErr(ctx))
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func loadVectorlessCollection(t *testing.T, ctx context.Context, mc *base.MilvusClient, name string) {
	t.Helper()
	load, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(name), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.NoError(t, load.Await(ctx))
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateLoaded)
}

func releaseVectorlessCollection(t *testing.T, ctx context.Context, mc *base.MilvusClient, name string) {
	t.Helper()
	require.NoError(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(name), client.WithRetryTransportDisabled()))
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
}

func requireVectorlessLoadState(t *testing.T, ctx context.Context, mc *client.Client, name string, want entity.LoadStateCode) {
	t.Helper()
	state, err := mc.GetLoadState(ctx, client.NewGetLoadStateOption(name))
	require.NoError(t, err)
	require.Equal(t, want, state.State, name)
}

func checkVectorlessCount(t *testing.T, ctx context.Context, mc *client.Client, name string, expected int) {
	t.Helper()
	count, err := mc.Query(ctx, client.NewQueryOption(name).WithOutputFields("count(*)").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	require.NoError(t, count.Err)
	require.Equal(t, 1, count.ResultCount)
	values := requireVectorlessColumn(t, count.GetColumn("count(*)"), entity.FieldTypeInt64, 1)
	total := requireVectorlessInt(t, values, 0)
	require.EqualValues(t, expected, total, "collection %s", name)
}

func createVectorlessCollectionInScope(t, scope *testing.T, ctx context.Context, mc *client.Client, schema *entity.Schema, indexes ...client.CreateIndexOption) {
	t.Helper()
	name := schema.CollectionName
	owner := rand.Text()
	option := client.NewCreateCollectionOption(name, schema.WithDescription(owner)).WithShardNum(1).WithConsistencyLevel(entity.ClStrong).WithIndexOptions(indexes...)
	var id int64
	var createErr error
	owned := func(t *testing.T, parent context.Context) bool {
		budget, stop := context.WithTimeout(parent, 30*time.Second)
		defer stop()
		var retryAt time.Time
		describe := func() (*entity.Collection, error) {
			retryAt = time.Now().Add(250 * time.Millisecond)
			verifyCtx, cancel := context.WithTimeout(budget, 10*time.Second)
			defer cancel()
			// Let the ownership loop see the first transport error before any retry.
			coll, err := mc.DescribeCollection(verifyCtx, client.NewDescribeCollectionOption(name), client.WithRetryTransportDisabled())
			// A late response cannot establish ownership or absence. Preserve definitive errors.
			if deadlineErr := vectorlessContextErr(verifyCtx); deadlineErr != nil && (err == nil || client.ErrorCode(err) == 100) {
				return nil, deadlineErr
			}
			return coll, err
		}
		coll, err := describe()
		for (vectorlessReplyLost(err) || vectorlessServiceBusy(err)) && vectorlessContextErr(budget) == nil {
			select {
			case <-budget.Done():
				if vectorlessContextErr(parent) == context.DeadlineExceeded {
					return false
				}
				t.Fatalf("ownership unconfirmed for %s: %v", name, err)
			case <-time.After(time.Until(retryAt)):
				coll, err = describe()
			}
		}
		// The last Describe can return a gRPC status at the observation deadline.
		// Let the caller recheck under a fresh context before deciding on cleanup.
		expired := vectorlessContextErr(parent) == context.DeadlineExceeded &&
			(vectorlessReplyLost(err) || vectorlessServiceBusy(err))
		if err != nil && (client.ErrorCode(err) == 100 || expired) {
			return false
		}
		require.NoError(t, err, "check ownership of %s", name)
		require.Equal(t, name, coll.Name)
		require.Equal(t, owner, coll.Schema.Description, "foreign collection %s", name)
		require.Positive(t, coll.ID)
		if id != 0 {
			require.Equal(t, id, coll.ID, "replaced collection %s", name)
		}
		id = coll.ID
		return true
	}
	scope.Cleanup(func() {
		t := scope
		parent := context.WithoutCancel(ctx)
		// A failed Create can still publish later. Never drop a name without checking its owner.
		if id == 0 {
			if createErr != nil && isDefinitiveCreateRejection(createErr) {
				if !owned(t, parent) {
					return
				}
			} else {
				waitCtx, cancel := context.WithTimeout(parent, 30*time.Second)
				defer cancel()
			observe:
				for !owned(t, waitCtx) {
					select {
					case <-waitCtx.Done():
						// A publication can race the observation deadline. Recheck with a
						// fresh cleanup context before deciding whether to remove anything.
						require.True(t, owned(t, parent), "creation and cleanup unconfirmed for %s", name)
						break observe
					case <-time.After(250 * time.Millisecond):
					}
				}
			}
		}
		// The SDK's rate-limit retry would resend a name-only Drop without checking ownership.
		retryDeadline := time.Now().Add(30 * time.Second)
		busyRetry := false
		finalBusyRetry := false
		var lostReply error
		for {
			verifyCtx := parent
			if busyRetry {
				if !time.Now().Before(retryDeadline) {
					break
				}
				var cancel context.CancelFunc
				verifyCtx, cancel = context.WithDeadline(parent, retryDeadline)
				defer cancel()
			}
			present := owned(t, verifyCtx)
			if busyRetry && !time.Now().Before(retryDeadline) {
				// Expiry is not evidence of absence, even if owned returned false.
				break
			}
			if !present {
				return
			}
			dropDeadline := time.Now().Add(30 * time.Second)
			if busyRetry {
				dropDeadline = retryDeadline
			}
			dropCtx, cancel := context.WithDeadline(parent, dropDeadline)
			started := time.Now()
			err := mc.DropCollection(dropCtx, client.NewDropCollectionOption(name), client.WithRetryDisabled())
			deadlineErr := vectorlessContextErr(dropCtx)
			cancel()
			if err == nil {
				// Verify absence even after a late acknowledgement, without replaying the Drop.
				require.False(t, owned(t, parent), "collection %s still exists", name)
				require.NoError(t, deadlineErr, "late Drop acknowledgement for %s", name)
				return
			}
			if client.ErrorCode(err) == merr.Code(merr.ErrServiceRateLimit) || vectorlessServiceBusy(err) {
				// A subsequent lost reply must not reset the original throttling budget.
				busyRetry = true
				remaining := time.Until(retryDeadline)
				if remaining <= 0 || finalBusyRetry {
					break
				}
				// Allow one last ownership check without polling to exhaustion.
				finalBusyRetry = remaining <= time.Second
				time.Sleep(min(time.Second, remaining*2/3))
				continue
			}
			if !vectorlessReplyLost(err) {
				require.NoError(t, err, "drop %s", name)
			}
			if lostReply != nil {
				break
			}
			lostReply = err
			// Leave time for a transient Drop outage before rechecking ownership.
			delay := min(2*time.Second, dropDeadline.Sub(started)*2/3)
			time.Sleep(time.Until(started.Add(delay)))
		}
		// Only an ambiguous Drop can have committed. Recheck without another write.
		require.NotNil(t, lostReply, "Drop retry expired for %s", name)
		require.False(t, owned(t, parent), "cleanup unconfirmed for %s after %v", name, lostReply)
	})
	createErr = mc.CreateCollection(ctx, option, client.WithRetryTransportDisabled())
	require.NoError(t, createErr)
	require.True(t, owned(t, ctx), "missing created collection %s", name)
}

func vectorlessServiceBusy(err error) bool {
	var coded *client.RPCError
	return errors.As(err, &coded) && coded.Retriable() &&
		(coded.Code() == merr.Code(merr.ErrServiceNotReady) || coded.Code() == merr.Code(merr.ErrServiceTooManyRequests))
}

// A peer reset can interrupt ownership checks or hide a completed mutation.
// Match both status and reason so ordinary cancellations and denials stay terminal.
func vectorlessStreamReset(st *status.Status) bool {
	reason, ok := strings.CutPrefix(st.Message(), "stream terminated by RST_STREAM with error code: ")
	if !ok {
		return false
	}
	switch reason {
	case "CANCEL":
		return st.Code() == codes.Canceled
	case "FLOW_CONTROL_ERROR", "ENHANCE_YOUR_CALM":
		return st.Code() == codes.ResourceExhausted
	case "NO_ERROR", "PROTOCOL_ERROR", "INTERNAL_ERROR", "SETTINGS_TIMEOUT", "STREAM_CLOSED",
		"FRAME_SIZE_ERROR", "COMPRESSION_ERROR", "CONNECT_ERROR", "HTTP_1_1_REQUIRED":
		return st.Code() == codes.Internal
	default:
		return false
	}
}

func vectorlessReplyLost(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		// gRPC flattens the TLS error into Unavailable. A failed certificate
		// check precedes the RPC, unlike a disconnect with an unknown outcome.
		if st.Code() == codes.Unavailable && strings.Contains(st.Message(), "authentication handshake failed: tls: failed to verify certificate:") {
			return false
		}
		return st.Code() == codes.DeadlineExceeded || st.Code() == codes.Unavailable || vectorlessStreamReset(st)
	}
	var coded *client.RPCError
	if errors.As(err, &coded) {
		switch coded.Code() {
		case 2, 10000, 10001, 65535:
			return true
		}
	}
	return false
}

func isDefinitiveCreateRejection(err error) bool {
	if err == nil || vectorlessReplyLost(err) {
		return false
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.PermissionDenied, codes.Unauthenticated, codes.InvalidArgument:
			return true
		default:
			return false
		}
	}
	var coded *client.RPCError
	if !errors.As(err, &coded) {
		return false
	}
	// Only a pre-admission rejection can shorten the visibility window. The
	// cleanup still checks for a partially created collection before returning.
	if vectorlessServiceBusy(err) && (strings.HasPrefix(coded.Detail(), "state code: ") ||
		strings.HasPrefix(coded.Detail(), "quota baseline has not been installed: ") ||
		strings.Contains(coded.Detail(), "queue is full")) {
		return true
	}
	switch coded.Code() {
	case 8, 9, 102, 105, 107, 800, 1100, 1101, 1102, 1400, 1401, 1701, 1800, 1801, 1802, 1803, 1806, 1807:
		return true
	default:
		return false
	}
}

func TestVectorlessQueryAndSearchContract(t *testing.T) {
	t.Run("scalar", func(t *testing.T) { testVectorlessQueryAndSearchContract(t, false) })
	t.Run("vector_control", func(t *testing.T) { testVectorlessQueryAndSearchContract(t, true) })
}

func testVectorlessQueryAndSearchContract(t *testing.T, withVector bool) {
	t.Helper()
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	// These subtests issue RPCs synchronously, including the first QueryIterator prefetch.
	cfg := hp.GetDefaultClientConfig()
	require.NoError(t, checkVectorlessEndpoint(cfg.Address))
	var sent []any
	var indexReply *milvuspb.DescribeIndexResponse
	var query *milvuspb.QueryRequest
	var queryReply *milvuspb.QueryResults
	var searchRequest *milvuspb.SearchRequest
	var searchReply *milvuspb.SearchResults
	capture := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		switch req.(type) {
		case *milvuspb.DescribeIndexRequest:
			if !withVector {
				indexReply, _ = reply.(*milvuspb.DescribeIndexResponse)
			}
		case *milvuspb.SearchRequest, *milvuspb.HybridSearchRequest:
			sent = append(sent, req)
		}
		err := invoke(ctx, method, req, reply, cc, opts...)
		if fault, ok := ctx.Value(vectorlessCancelKey{}).(*vectorlessCancelFault); ok && err == nil {
			if response, ok := reply.(*milvuspb.CancelRequestsResponse); ok {
				fault.reply = response
				return status.Error(codes.DeadlineExceeded, "Cancel reply withheld")
			}
		}
		if q, ok := req.(*milvuspb.QueryRequest); ok && err == nil {
			query, queryReply = q, reply.(*milvuspb.QueryResults)
		}
		if r, ok := req.(*milvuspb.SearchRequest); ok && withVector {
			searchRequest, searchReply = r, reply.(*milvuspb.SearchResults)
		}
		return err
	}
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(capture), grpc.WithStatsHandler(vectorlessCancelStats{}))
	mc := hp.CreateMilvusClient(ctx, t, cfg)
	name := common.GenRandomString("vectorless_go", 8)
	schema := entity.NewSchema().WithName(name).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt32).WithNullable(true))
	rowCount := 3000
	if raw, ok := os.LookupEnv("MILVUS_INDEX_MIN_ROWS"); !withVector && ok {
		threshold, err := strconv.Atoi(raw)
		require.NoError(t, err)
		require.Positive(t, threshold)
		require.LessOrEqual(t, threshold, 16384-3, "reserve one extra row above threshold, one NULL and one query sentinel")
		rowCount = max(rowCount, threshold+1)
	}
	ids, scores := make([]int64, rowCount), make([]int32, rowCount)
	for i := range ids {
		ids[i], scores[i] = int64(i), int32(100+i)
	}
	columns := []column.Column{column.NewColumnInt64("id", slices.Clone(ids)), column.NewColumnInt32("score", scores)}
	if withVector {
		schema.WithField(entity.NewField().WithName("emb").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
		vectors := make([][]float32, rowCount)
		for i := range vectors {
			vectors[i] = []float32{float32(20 + i), 0}
		}
		columns = append(columns, column.NewColumnFloatVector("emb", 2, vectors))
	}
	createVectorlessCollectionInScope(t, t, ctx, mc.Client, schema)
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
	collectionID := func() int64 {
		t.Helper()
		coll, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
		require.NoError(t, err)
		require.Equal(t, name, coll.Name)
		require.Positive(t, coll.ID)
		return coll.ID
	}
	var scalarID, vectorIndexID int64
	if !withVector {
		scalarID = collectionID()
	} else {
		build, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "emb", index.NewFlatIndex(entity.L2)), client.WithRetryTransportDisabled())
		require.NoError(t, err)
		require.NoError(t, build.Await(ctx))
		vectorIndexID = requireVectorlessIndex(t, ctx, mc.Client, name, "emb", index.NewFlatIndex(entity.L2), 0)
	}
	checkCalls := func(t *testing.T, err error, entry, field string) {
		t.Helper()
		calls := sent
		sent = nil
		require.NotEmpty(t, calls, "%s: %v", entry, err)
		topk, x := "1", float32(7)
		if withVector {
			x = 27.25
			if entry == "projected" || entry == "hybrid" || entry == "ids" {
				topk = "3"
			}
		}
		for _, rpc := range calls {
			var req *milvuspb.SearchRequest
			if entry == "hybrid" {
				hybrid, ok := rpc.(*milvuspb.HybridSearchRequest)
				require.True(t, ok)
				require.Equal(t, name, hybrid.GetCollectionName())
				if withVector {
					require.Equal(t, query.GetDbName(), hybrid.GetDbName())
				}
				require.Empty(t, hybrid.GetPartitionNames())
				require.Empty(t, hybrid.GetOutputFields())
				require.False(t, hybrid.GetUseDefaultConsistency())
				require.Equal(t, commonpb.ConsistencyLevel_Strong, hybrid.GetConsistencyLevel())
				require.Zero(t, hybrid.GetGuaranteeTimestamp())
				rank := entity.KvPairsMap(hybrid.GetRankParams())
				require.Len(t, rank, len(hybrid.GetRankParams()))
				require.Equal(t, "rrf", rank["strategy"])
				require.Equal(t, topk, rank["limit"])
				if withVector {
					require.JSONEq(t, `{"k":10}`, rank["params"])
				} else {
					require.JSONEq(t, `{"k":60}`, rank["params"])
				}
				require.Len(t, hybrid.GetRequests(), 1)
				req = hybrid.GetRequests()[0]
			} else {
				search, ok := rpc.(*milvuspb.SearchRequest)
				require.True(t, ok)
				require.Equal(t, name, search.GetCollectionName())
				req = search
				if withVector {
					require.Equal(t, query.GetDbName(), search.GetDbName())
				}
			}
			require.Empty(t, req.GetPartitionNames())
			require.Empty(t, req.GetDsl())
			require.EqualValues(t, 1, req.GetNq())
			if entry == "projected" {
				require.Equal(t, []string{"score"}, req.GetOutputFields())
			} else {
				require.Empty(t, req.GetOutputFields())
			}
			if entry == "iterator" || entry == "projected" || (withVector && entry == "ids") {
				require.False(t, req.GetUseDefaultConsistency())
				require.Equal(t, commonpb.ConsistencyLevel_Strong, req.GetConsistencyLevel())
				// A positive timestamp selects legacy semantics. Only iterator pages pin a snapshot.
				if entry != "iterator" || !withVector {
					require.Zero(t, req.GetGuaranteeTimestamp())
				}
			} else if entry != "hybrid" {
				require.True(t, req.GetUseDefaultConsistency())
			}
			params := entity.KvPairsMap(req.GetSearchParams())
			require.Len(t, params, len(req.GetSearchParams()))
			require.Equal(t, topk, params["topk"])
			require.Equal(t, "0", params["offset"])
			require.Empty(t, params["metric_type"])
			require.Equal(t, "false", params["ignore_growing"])
			require.JSONEq(t, "{}", params["params"])
			require.Equal(t, field, params["anns_field"])
			if entry == "iterator" {
				require.Equal(t, "true", params[client.IteratorKey])
				require.Equal(t, "true", params[client.IteratorSearchV2Key])
				require.Equal(t, "1", params[client.IteratorSearchBatchSizeKey])
				if !withVector {
					require.Equal(t, strconv.FormatInt(scalarID, 10), params["collection_id"])
				}
			} else {
				require.NotContains(t, params, client.IteratorKey)
			}
			if entry == "ids" {
				require.Equal(t, []int64{7}, req.GetIds().GetIntId().GetData())
			} else {
				var group commonpb.PlaceholderGroup
				require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), &group))
				require.Len(t, group.Placeholders, 1)
				probe := group.Placeholders[0]
				require.Equal(t, "$0", probe.GetTag())
				require.Equal(t, commonpb.PlaceholderType_FloatVector, probe.GetType())
				expectedProbe := make([]byte, 8)
				binary.LittleEndian.PutUint32(expectedProbe, math.Float32bits(x))
				require.Equal(t, [][]byte{expectedProbe}, probe.GetValues())
			}
		}
	}
	checkRejected := func(t *testing.T, err error, entry, field string) {
		t.Helper()
		checkCalls(t, err, entry, field)
		require.Error(t, err)
		requireVectorlessCode(t, err, 1100)
		require.ErrorContains(t, err, "collection "+name+" has no vector field, search is not supported")
	}
	checkSearch := func(stage string) {
		t.Helper()
		for _, field := range []string{"", "emb"} {
			t.Run(stage+"/vector_"+field, func(t *testing.T) {
				option := client.NewSearchOption(name, 1, []entity.Vector{entity.FloatVector{7, 0}})
				if field != "" {
					option.WithANNSField(field)
				}
				_, err := mc.Search(ctx, option)
				checkRejected(t, err, "vector", field)
			})
			t.Run(stage+"/id_"+field, func(t *testing.T) {
				option := client.NewSearchByIDsOption(name, 1, column.NewColumnInt64("id", []int64{7}))
				if field != "" {
					option.WithANNSField(field)
				}
				_, err := mc.Search(ctx, option)
				checkRejected(t, err, "ids", field)
			})
			t.Run(stage+"/iterator_"+field, func(t *testing.T) {
				option := client.NewSearchIteratorOption(name, entity.FloatVector{7, 0}).WithBatchSize(1).WithConsistencyLevel(entity.ClStrong)
				if field != "" {
					option.WithANNSField(field)
				}
				iter, err := mc.SearchIterator(ctx, option)
				checkRejected(t, err, "iterator", field)
				require.Nil(t, iter)
			})
			t.Run(stage+"/hybrid_"+field, func(t *testing.T) {
				ann := client.NewAnnRequest(field, 1, entity.FloatVector{7, 0})
				_, err := mc.HybridSearch(ctx, client.NewHybridSearchOption(name, 1, ann).
					WithReranker(client.NewRRFReranker()).WithConsistencyLevel(entity.ClStrong))
				checkRejected(t, err, "hybrid", field)
			})
		}
	}
	probeIDs := append(append([]int64(nil), ids...), int64(rowCount))
	collect := func(result client.ResultSet, actual map[int64]any) {
		t.Helper()
		require.NoError(t, result.Err)
		if result.ResultCount == 0 {
			for _, field := range result.Fields {
				require.Zero(t, field.Len(), field.Name())
			}
			return
		}
		keys := requireVectorlessColumn(t, result.GetColumn("id"), entity.FieldTypeInt64, result.ResultCount)
		values := requireVectorlessColumn(t, result.GetColumn("score"), entity.FieldTypeInt32, result.ResultCount)
		for row := 0; row < result.ResultCount; row++ {
			id := requireVectorlessInt(t, keys, row)
			_, duplicate := actual[id]
			require.False(t, duplicate, "duplicate primary key %d", id)
			missing, err := values.IsNull(row)
			require.NoError(t, err)
			if missing {
				actual[id] = nil
			} else {
				value, err := values.GetAsInt64(row)
				require.NoError(t, err)
				actual[id] = value
			}
		}
	}
	checkRows := func(expected map[int64]any) {
		t.Helper()
		checkVectorlessCount(t, ctx, mc.Client, name, len(expected))
		get := func(probes []int64) map[int64]any {
			t.Helper()
			rows, err := mc.Get(ctx, client.NewQueryOption(name).WithIDs(column.NewColumnInt64("id", probes)).
				WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			actual := make(map[int64]any)
			collect(rows, actual)
			return actual
		}
		require.Equal(t, expected, get(probeIDs))
		if len(expected) > 0 {
			// A full-range Get cannot distinguish IN from a range scan.
			subset := []int64{0, 7, int64(rowCount), int64(rowCount) + 1}
			want := make(map[int64]any)
			for _, id := range subset {
				if score, exists := expected[id]; exists {
					want[id] = score
				}
			}
			require.Equal(t, want, get(subset))
		}
		// The preceding Get includes the database resolved from the connection URI.
		require.NotNil(t, query)
		database := query.GetDbName()
		query = nil
		iterator, err := mc.QueryIterator(ctx, client.NewQueryIteratorOption(name).
			WithOutputFields("id", "score").WithBatchSize(512).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkPage := func(expr string, timestamp uint64) {
			t.Helper()
			require.NotNil(t, query)
			require.Equal(t, name, query.GetCollectionName())
			require.Equal(t, database, query.GetDbName())
			require.Empty(t, query.GetPartitionNames())
			require.Equal(t, []string{"id", "score"}, query.GetOutputFields())
			require.Equal(t, expr, query.GetExpr())
			require.False(t, query.GetUseDefaultConsistency())
			require.Equal(t, commonpb.ConsistencyLevel_Strong, query.GetConsistencyLevel())
			require.Equal(t, timestamp, query.GetGuaranteeTimestamp())
			params := entity.KvPairsMap(query.GetQueryParams())
			require.Len(t, params, len(query.GetQueryParams()))
			require.Equal(t, "true", params[client.IteratorKey])
			require.Equal(t, "512", params["limit"])
		}
		checkPage("", 0)
		snapshot := queryReply.GetSessionTs()
		require.Positive(t, snapshot)
		ordered := slices.Sorted(maps.Keys(expected))
		seen := make(map[int64]any)
		for {
			query = nil
			page, err := iterator.Next(ctx)
			if err != nil && !errors.Is(err, io.EOF) {
				require.NoError(t, err)
			}
			if query != nil || errors.Is(err, io.EOF) {
				expr := ""
				if len(seen) > 0 {
					expr = "id > " + strconv.FormatInt(ordered[len(seen)-1], 10)
				}
				checkPage(expr, snapshot)
			}
			if errors.Is(err, io.EOF) {
				break
			}
			require.Positive(t, page.ResultCount)
			require.LessOrEqual(t, page.ResultCount, 512)
			require.LessOrEqual(t, len(seen)+page.ResultCount, len(expected))
			requireVectorlessIDs(t, page.GetColumn("id"), ordered[len(seen):len(seen)+page.ResultCount])
			collect(page, seen)
		}
		require.Equal(t, expected, seen)
	}
	loadVectorlessCollection(t, ctx, mc, name)
	expected := make(map[int64]any)
	checkRows(expected)
	if !withVector {
		checkSearch("empty")
		checkRows(expected)
	}
	insert, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(name, columns...), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.EqualValues(t, rowCount, insert.InsertCount)
	requireVectorlessIDs(t, insert.IDs, ids)
	for _, id := range ids {
		expected[id] = 100 + id
	}
	checkRows(expected)
	insertNull := func(id int64) {
		t.Helper()
		nullScores, err := column.NewNullableColumnInt32("score", []int32{}, []bool{false})
		require.NoError(t, err)
		fields := []column.Column{column.NewColumnInt64("id", []int64{id}), nullScores}
		if withVector {
			fields = append(fields, column.NewColumnFloatVector("emb", 2, [][]float32{{20 + float32(id), 0}}))
		}
		result, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(name, fields...), client.WithRetryTransportDisabled())
		require.NoError(t, err)
		require.EqualValues(t, 1, result.InsertCount)
		requireVectorlessIDs(t, result.IDs, []int64{id})
		expected[id] = nil
	}
	insertNull(int64(rowCount))
	// The ordinary ledger below must see this unflushed row; a sealed-only read must exclude it.
	growing, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == "+strconv.Itoa(rowCount)).
		WithOutputFields("id", "score").WithIgnoreGrowing(true).WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	sealedWitness := make(map[int64]any)
	collect(growing, sealedWitness)
	require.Empty(t, sealedWitness, "sealed query included the unflushed witness")
	verifyRows := func() {
		t.Helper()
		checkRows(expected)
		rows, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("score >= 105 && score < 110").
			WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 5, rows.ResultCount)
		keys := requireVectorlessColumn(t, rows.GetColumn("id"), entity.FieldTypeInt64, rows.ResultCount)
		values := requireVectorlessColumn(t, rows.GetColumn("score"), entity.FieldTypeInt32, rows.ResultCount)
		var got []int64
		for i := 0; i < rows.ResultCount; i++ {
			id := requireVectorlessInt(t, keys, i)
			score := requireVectorlessInt(t, values, i)
			require.Equal(t, 100+id, score)
			got = append(got, id)
		}
		require.ElementsMatch(t, []int64{5, 6, 7, 8, 9}, got)
		point, err := mc.Get(ctx, client.NewQueryOption(name).WithIDs(column.NewColumnInt64("id", []int64{7})).WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 1, point.ResultCount)
		requireVectorlessIDs(t, point.GetColumn("id"), []int64{7})
		score := requireVectorlessInt(t, requireVectorlessColumn(t, point.GetColumn("score"), entity.FieldTypeInt32, 1), 0)
		require.EqualValues(t, 107, score)
	}
	verifyRows()
	var previousSealed map[int64]any
	flushSealed := func() {
		t.Helper()
		flush, err := mc.Flush(ctx, client.NewFlushOption(name), client.WithRetryTransportDisabled())
		require.NoError(t, err)
		require.NoError(t, flush.Await(ctx))
		sealedCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		for {
			query = nil
			rows, err := mc.Query(sealedCtx, client.NewQueryOption(name).WithLimit(rowCount+2).WithOutputFields("id", "score").WithIgnoreGrowing(true).WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			require.NoError(t, vectorlessContextErr(sealedCtx), "sealed query exceeded the handoff deadline")
			require.NoError(t, rows.Err)
			require.NotNil(t, query)
			require.Equal(t, name, query.GetCollectionName())
			require.Empty(t, query.GetPartitionNames())
			require.Empty(t, query.GetExpr())
			require.Equal(t, []string{"id", "score"}, query.GetOutputFields())
			require.False(t, query.GetUseDefaultConsistency())
			require.Equal(t, commonpb.ConsistencyLevel_Strong, query.GetConsistencyLevel())
			require.Zero(t, query.GetGuaranteeTimestamp())
			params := entity.KvPairsMap(query.GetQueryParams())
			require.Len(t, params, len(query.GetQueryParams()))
			require.Equal(t, "true", params["ignore_growing"])
			require.Equal(t, strconv.Itoa(rowCount+2), params["limit"])
			actual := make(map[int64]any)
			collect(rows, actual)
			if maps.Equal(expected, actual) {
				previousSealed = maps.Clone(expected)
				return
			}
			// Handoff can expose a subset or the preceding sealed value, but never an unrelated row.
			for id, value := range actual {
				if want, ok := expected[id]; ok && value == want {
					continue
				}
				prior, ok := previousSealed[id]
				require.True(t, ok && value == prior, "unexpected sealed row id=%d score=%v", id, value)
			}
			select {
			case <-sealedCtx.Done():
				if len(actual) == len(expected) {
					require.Equal(t, expected, actual)
				}
				t.Fatalf("sealed rows: got %d, want %d: %v", rows.ResultCount, len(expected), vectorlessContextErr(sealedCtx))
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	search := func(limit int, x float32) ([]client.ResultSet, error) {
		return mc.Search(ctx, client.NewSearchOption(name, limit, []entity.Vector{entity.FloatVector{x, 0}}).
			WithOutputFields("score").WithConsistencyLevel(entity.ClStrong))
	}
	if withVector {
		// Three distinct distances distinguish rank order from either primary-key order.
		rankedIDs := []int64{7, 8, 6}
		for _, stage := range []string{"growing", "sealed", "reloaded"} {
			if stage == "sealed" {
				flushSealed()
			}
			if stage == "reloaded" {
				releaseVectorlessCollection(t, ctx, mc, name)
				loadVectorlessCollection(t, ctx, mc, name)
			}
			if stage != "growing" {
				requireVectorlessIndex(t, ctx, mc.Client, name, "emb", index.NewFlatIndex(entity.L2), vectorIndexID)
				verifyRows()
			}
			hits, err := search(3, 27.25)
			require.NoError(t, err, stage)
			checkCalls(t, err, "projected", "")
			require.Len(t, hits, 1)
			require.NoError(t, hits[0].Err)
			require.Equal(t, 3, hits[0].ResultCount)
			requireVectorlessIDs(t, hits[0].IDs, rankedIDs)
			require.Equal(t, []float32{0.0625, 0.5625, 1.5625}, hits[0].Scores)
			require.Len(t, hits[0].Fields, 1, "Search must return only the requested score column")
			scores := requireVectorlessColumn(t, hits[0].GetColumn("score"), entity.FieldTypeInt32, 3)
			for i, want := range []int64{107, 108, 106} {
				score := requireVectorlessInt(t, scores, i)
				require.Equal(t, want, score)
			}
		}
		// An ID echo alone cannot prove retrieval. Both equidistant neighbors must follow.
		hits, err := mc.Search(ctx, client.NewSearchByIDsOption(name, 3, column.NewColumnInt64("id", []int64{7})).WithANNSField("emb").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkCalls(t, err, "ids", "emb")
		require.Len(t, hits, 1)
		require.NoError(t, hits[0].Err)
		require.Equal(t, 3, hits[0].ResultCount)
		neighbors := requireVectorlessColumn(t, hits[0].IDs, entity.FieldTypeInt64, 3)
		require.Equal(t, int64(7), requireVectorlessInt(t, neighbors, 0))
		require.ElementsMatch(t, []int64{6, 8}, []int64{requireVectorlessInt(t, neighbors, 1), requireVectorlessInt(t, neighbors, 2)})
		require.Equal(t, []float32{0, 1, 1}, hits[0].Scores)
		probe := entity.FloatVector{27.25, 0}
		vectorID := strconv.FormatInt(collectionID(), 10)
		checkIteratorCall := func(timestamp uint64, token, cursor, bound string) {
			t.Helper()
			calls := sent
			checkCalls(t, nil, "iterator", "emb")
			for _, rpc := range calls {
				request := rpc.(*milvuspb.SearchRequest)
				require.Equal(t, timestamp, request.GetGuaranteeTimestamp())
				params := entity.KvPairsMap(request.GetSearchParams())
				require.Equal(t, vectorID, params[client.CollectionIDKey])
				require.Equal(t, token, params[client.IteratorSearchIDKey])
				require.Equal(t, cursor, params[client.IteratorSearchCursorKey])
				require.Equal(t, bound, params[client.IteratorSearchLastBoundKey])
			}
		}
		searchRequest = nil
		iterator, err := mc.SearchIterator(ctx, client.NewSearchIteratorOption(name, probe).WithANNSField("emb").WithBatchSize(1).WithIteratorLimit(3).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkIteratorCall(0, "", "", "")
		snapshot := searchReply.GetSessionTs()
		require.Positive(t, snapshot)
		var token, cursor, bound string
		for i, score := range []float32{0.0625, 0.5625, 1.5625} {
			searchRequest = nil
			page, err := iterator.Next(ctx)
			require.NoError(t, err)
			checkIteratorCall(snapshot, token, cursor, bound)
			info := searchReply.GetResults().GetSearchIteratorV2Results()
			require.NotEmpty(t, info.GetToken())
			require.NotEmpty(t, info.GetCursor())
			require.Equal(t, score, info.GetLastBound())
			if i > 0 {
				require.Equal(t, token, info.GetToken())
			}
			token, cursor = info.GetToken(), info.GetCursor()
			bound = strconv.FormatFloat(float64(score), 'g', -1, 32)
			require.NoError(t, page.Err)
			require.Equal(t, 1, page.ResultCount)
			requireVectorlessIDs(t, page.IDs, rankedIDs[i:i+1])
			require.Equal(t, []float32{score}, page.Scores)
		}
		searchRequest = nil
		_, err = iterator.Next(ctx)
		require.Nil(t, searchRequest, "iterator limit must stop locally")
		require.ErrorIs(t, err, io.EOF)
		ann := client.NewAnnRequest("emb", 3, probe)
		hits, err = mc.HybridSearch(ctx, client.NewHybridSearchOption(name, 3, ann).WithReranker(client.NewRRFReranker().WithK(10)).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkCalls(t, err, "hybrid", "emb")
		require.Len(t, hits, 1)
		require.NoError(t, hits[0].Err)
		require.Equal(t, 3, hits[0].ResultCount)
		requireVectorlessIDs(t, hits[0].IDs, rankedIDs)
		require.InDeltaSlice(t, []float32{1.0 / 11, 1.0 / 12, 1.0 / 13}, hits[0].Scores, 1e-6)
		return
	}
	_, err = search(1, 7)
	checkRejected(t, err, "projected", "")
	checkSearch("growing")
	checkRows(expected)
	flushSealed()
	checkSearch("sealed")
	verifyRows()
	releaseVectorlessCollection(t, ctx, mc, name)
	loadVectorlessCollection(t, ctx, mc, name)
	checkSearch("reloaded")
	verifyRows()
	releaseVectorlessCollection(t, ctx, mc, name)
	build, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "score", index.NewInvertedIndex()), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.NoError(t, build.Await(ctx))
	// The SDK omits the build version. A skipped small segment can report full row coverage.
	indexReply = nil
	desc, err := mc.DescribeIndex(ctx, client.NewDescribeIndexOption(name, "score"))
	require.NoError(t, err)
	require.Equal(t, common.IndexStateFinished, desc.State)
	require.EqualValues(t, len(expected), desc.TotalRows)
	require.Equal(t, desc.TotalRows, desc.IndexedRows)
	require.Zero(t, desc.PendingIndexRows)
	definitions := indexReply.GetIndexDescriptions()
	require.Len(t, definitions, 1)
	require.Equal(t, "score", definitions[0].GetFieldName())
	require.Equal(t, "score", definitions[0].GetIndexName())
	require.Positive(t, definitions[0].GetMaxIndexVersion())
	require.Equal(t, index.Inverted, desc.IndexType())
	require.Positive(t, definitions[0].GetIndexID())
	require.Equal(t, scalarID, collectionID())
	t.Logf("VECTORLESS_INDEX collectionID=%d indexID=%d rows=%d", scalarID, definitions[0].GetIndexID(), desc.TotalRows)
	loadVectorlessCollection(t, ctx, mc, name)
	verifyRows()
	checkSearch("indexed")
	checkRows(expected)
	upsert, err := mc.Upsert(ctx, client.NewColumnBasedInsertOption(name, column.NewColumnInt64("id", []int64{7}), column.NewColumnInt32("score", []int32{42})), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.EqualValues(t, 1, upsert.UpsertCount)
	requireVectorlessIDs(t, upsert.IDs, []int64{7})
	updated, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 7 && score == 42").WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	require.NoError(t, updated.Err)
	require.Equal(t, 1, updated.ResultCount)
	requireVectorlessIDs(t, updated.GetColumn("id"), []int64{7})
	scoreIndexID := definitions[0].GetIndexID()
	verifyMutation := func() {
		t.Helper()
		checkRows(expected)
		flushSealed()
		releaseVectorlessCollection(t, ctx, mc, name)
		loadVectorlessCollection(t, ctx, mc, name)
		requireVectorlessIndex(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), scoreIndexID)
		checkRows(expected)
		checkScoreFilter := func(filter string, wantIDs []int64) {
			t.Helper()
			res, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter(filter).WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			require.NoError(t, res.Err)
			require.Equal(t, len(wantIDs), res.ResultCount, "filter %s", filter)
			if len(wantIDs) == 0 {
				return
			}
			col := requireVectorlessColumn(t, res.GetColumn("id"), entity.FieldTypeInt64, len(wantIDs))
			got := make([]int64, len(wantIDs))
			for i := range wantIDs {
				got[i] = requireVectorlessInt(t, col, i)
			}
			require.ElementsMatch(t, wantIDs, got, "filter %s", filter)
		}
		checkScoreFilter("score >= 105 && score < 110", []int64{5, 6, 8, 9})
		if val, ok := expected[7]; ok && val == int64(42) {
			checkScoreFilter("score == 42", []int64{7})
		} else {
			checkScoreFilter("score == 42", nil)
		}
		if val, ok := expected[7]; ok && val == nil {
			checkScoreFilter("score is null", []int64{7, int64(rowCount)})
		} else {
			checkScoreFilter("score is null", []int64{int64(rowCount)})
		}
	}
	expected[7] = int64(42)
	verifyMutation()
	removed, err := mc.Delete(ctx, client.NewDeleteOption(name).WithExpr("id == 7"), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.EqualValues(t, 1, removed.DeleteCount)
	deleted, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 7").WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	require.NoError(t, deleted.Err)
	require.Zero(t, deleted.ResultCount)
	delete(expected, 7)
	verifyMutation()
	insertNull(7)
	verifyMutation()
	// A rejected search must not leave an active request on any proxy.
	active, err := mc.ListRunningRequests(ctx, client.NewListRunningRequestsOption().WithCollectionName(name))
	require.NoError(t, err)
	require.NotEmpty(t, active.NodeResults)
	for _, node := range active.NodeResults {
		require.NoError(t, node.Err)
		require.False(t, node.Unimplemented)
	}
	require.Empty(t, active.Requests)

	t.Run("cancel_scalar_query", func(t *testing.T) {
		workerCfg := hp.GetDefaultClientConfig()
		require.NoError(t, checkVectorlessEndpoint(workerCfg.Address))
		worker, err := client.New(ctx, workerCfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, worker.Close(ctx)) }()
		db, user := workerCfg.DBName, workerCfg.Username
		if db == "" {
			db = "default"
		}
		if workerCfg.APIKey != "" {
			var ok bool
			user, _, ok = strings.Cut(workerCfg.APIKey, ":")
			if !ok {
				user = os.Getenv("VECTORLESS_EXPECTED_USER")
				require.NotEmpty(t, user, "set VECTORLESS_EXPECTED_USER for opaque API keys")
			}
		}
		// Both rounds use the same registry. Fresh traces must not reuse earlier identities.
		history := vectorlessCancelHistory{requests: make(map[string]bool), tasks: make(map[[2]int64]bool)}
		for _, tc := range []struct {
			name      string
			loseReply bool
		}{{"running", false}, {"reply_timeout", true}} {
			if !t.Run(tc.name, func(t *testing.T) {
				history.requireScalarQueryCancel(t, ctx, mc.Client, worker.GetService(), db, name, user, tc.loseReply)
			}) {
				return
			}
		}
	})
	require.Equal(t, scalarID, collectionID())
	checkRows(expected)
}

// Count transport sends inside SDK retries, not just calls to the outer interceptor.
type (
	vectorlessCancelKey   struct{}
	vectorlessCancelFault struct {
		sends atomic.Int32
		reply *milvuspb.CancelRequestsResponse
	}
)
type vectorlessCancelStats struct{}

func (vectorlessCancelStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (vectorlessCancelStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (vectorlessCancelStats) HandleConn(context.Context, stats.ConnStats) {}
func (vectorlessCancelStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if payload, ok := event.(*stats.OutPayload); ok {
		if _, ok := payload.Payload.(*milvuspb.CancelRequestsRequest); ok {
			if fault, ok := ctx.Value(vectorlessCancelKey{}).(*vectorlessCancelFault); ok {
				fault.sends.Add(1)
			}
		}
	}
}

type vectorlessCancelHistory struct {
	requests map[string]bool
	tasks    map[[2]int64]bool
}

// TC-L1-11. A future MVCC barrier holds only these two reads. Use the raw
// Query RPC because the high-level SDK replaces the guarantee timestamp.
func (seenIDs vectorlessCancelHistory) requireScalarQueryCancel(t *testing.T, parent context.Context, manager *client.Client, worker milvuspb.MilvusServiceClient, db, name, user string, loseReply bool) {
	t.Helper()
	ctx, stop := context.WithTimeout(parent, 25*time.Second)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	clock, err := worker.AllocTimestamp(ctx, &milvuspb.AllocTimestampRequest{}, client.WithRetryDisabled())
	require.NoError(t, merr.CheckRPCCall(clock, err))
	require.Positive(t, clock.GetTimestamp())
	barrier := tsoutil.AddPhysicalDurationOnTs(clock.GetTimestamp(), 8*time.Second)
	traces := [2]string{client.NewClientRequestID(), client.NewClientRequestID()}
	require.NotEmpty(t, traces[0])
	require.NotEmpty(t, traces[1])
	require.NotEqual(t, traces[0], traces[1])
	exprs := [2]string{"id == 1", "id == 2"}
	type outcome struct {
		rows *milvuspb.QueryResults
		err  error
	}
	var results [2]outcome
	finished := make(chan int, 2)
	for i, expr := range exprs {
		wg.Go(func() {
			req := &milvuspb.QueryRequest{
				DbName: db, CollectionName: name, Expr: expr, OutputFields: []string{"id", "score"},
				ConsistencyLevel: commonpb.ConsistencyLevel_Customized, GuaranteeTimestamp: barrier,
			}
			results[i].rows, results[i].err = worker.Query(client.WithClientRequestID(ctx, traces[i]), req, client.WithRetryDisabled())
			finished <- i
		})
	}
	requirePending := func() {
		t.Helper()
		select {
		case i := <-finished:
			t.Fatalf("Query %s finished before cancellation: %v", exprs[i], merr.CheckRPCCall(results[i].rows, results[i].err))
		default:
		}
	}
	proxies := func(nodes []entity.RequestNodeResult) map[int64]bool {
		t.Helper()
		require.NotEmpty(t, nodes)
		seen := make(map[int64]bool)
		for _, n := range nodes {
			require.NoError(t, n.Err)
			require.False(t, n.Unimplemented)
			require.Positive(t, n.NodeID)
			require.False(t, seen[n.NodeID])
			seen[n.NodeID] = true
		}
		return seen
	}
	filter := client.NewListRunningRequestsOption().WithDBName(db).WithCollectionName(name).WithUser(user)
	list := func(parent context.Context) *client.ListRunningRequestsResult {
		t.Helper()
		call, cancel := context.WithTimeout(parent, 3*time.Second)
		defer cancel()
		snapshot, err := manager.ListRunningRequests(call, filter, client.WithRetryDisabled())
		require.NoError(t, err)
		require.NoError(t, vectorlessContextErr(call))
		return snapshot
	}
	// Server retries append tasks to the same registered request.
	var history [2][]int64
	checkTasks := func(i int, proxy int64, ids []int64) {
		t.Helper()
		prev := history[i]
		require.GreaterOrEqual(t, len(ids), len(prev))
		require.True(t, slices.Equal(prev, ids[:len(prev)]), "task history changed for %s", traces[i])
		for _, id := range ids[len(prev):] {
			require.Positive(t, id)
			key := [2]int64{proxy, id}
			require.False(t, seenIDs.tasks[key])
			seenIDs.tasks[key] = true
		}
		history[i] = ids
	}
	var previous, pair [2]*entity.RunningRequest
	// Never combine observations from different snapshots or select by position.
	deadline := time.Now().Add(6 * time.Second)
	observe, cancelObservation := context.WithDeadline(ctx, deadline)
	defer cancelObservation()
	for {
		snapshot := list(observe)
		requirePending()
		answered := proxies(snapshot.NodeResults)
		require.LessOrEqual(t, len(snapshot.Requests), 2)
		pair = [2]*entity.RunningRequest{}
		for _, r := range snapshot.Requests {
			i := slices.Index(traces[:], r.TraceID)
			require.GreaterOrEqual(t, i, 0, "unexpected Query trace")
			require.Nil(t, pair[i])
			require.Equal(t, []string{db, name, user, "Query", exprs[i]}, []string{r.DBName, r.CollectionName, r.User, r.Type, r.Expr})
			require.True(t, answered[r.ProxyID])
			require.True(t, r.Cancellable)
			require.Positive(t, r.StartTime.UnixMilli())
			require.Contains(t, []string{"Queued", "Running"}, r.State)
			if prev := previous[i]; prev == nil {
				require.False(t, seenIDs.requests[r.ID], "reused request ID %s", r.ID)
				seenIDs.requests[r.ID] = true
			} else {
				require.Equal(t, prev.ID, r.ID)
				require.Equal(t, prev.ProxyID, r.ProxyID)
				require.Equal(t, prev.StartTime, r.StartTime)
				require.Equal(t, prev.ClientAddr, r.ClientAddr)
				if prev.State == "Running" {
					require.Equal(t, "Running", r.State)
				}
			}
			if r.State == "Running" {
				require.NotEmpty(t, r.TaskIDs)
			}
			checkTasks(i, r.ProxyID, r.TaskIDs)
			previous[i] = r
			pair[i] = r
		}
		require.True(t, time.Now().Before(deadline), "both scalar queries must be running in one snapshot")
		if pair[0] != nil && pair[1] != nil && pair[0].State == "Running" && pair[1].State == "Running" {
			break
		}
		select {
		case <-observe.Done():
			t.Fatal(observe.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	target, control := pair[0], pair[1]
	require.NotEqual(t, target.ID, control.ID)
	// A proxy process issues one ID prefix for its lifetime.
	starts := make(map[int64]string)
	for _, r := range pair {
		parts := strings.Split(r.ID, "-")
		require.Len(t, parts, 3)
		require.Equal(t, strconv.FormatInt(r.ProxyID, 10), parts[0])
		// Unix seconds are signed, while the request sequence is unsigned.
		for i, bits := range []int{63, 64} {
			part := parts[i+1]
			value, err := strconv.ParseUint(part, 36, bits)
			require.NoError(t, err)
			require.Positive(t, value)
			require.Equal(t, strconv.FormatUint(value, 36), part)
		}
		if start, ok := starts[r.ProxyID]; ok {
			require.Equal(t, start, parts[1])
		}
		starts[r.ProxyID] = parts[1]
	}
	reason := "vectorless-" + rand.Text()
	// A different user must never see or cancel this query. Restricted
	// callers get an explicit privilege error before registry filtering.
	other := "other_" + strings.ToLower(rand.Text()[:8])
	require.NotEqual(t, user, other)
	denied := func(err error, op string) {
		t.Helper()
		require.NotEmpty(t, user)
		require.EqualValues(t, 1401, client.ErrorCode(err))
		message, _, _ := strings.Cut(err.Error(), ":")
		require.Equal(t, "Privilege"+op+" is needed to act on requests of user "+other, message)
	}
	probe, finish := context.WithTimeout(ctx, 3*time.Second)
	defer finish()
	foreign, err := manager.ListRunningRequests(probe, client.NewListRunningRequestsOption().WithDBName(db).WithCollectionName(name).WithUser(other), client.WithRetryDisabled())
	if err != nil {
		denied(err, "ListRunningRequests")
	} else {
		require.True(t, proxies(foreign.NodeResults)[target.ProxyID])
		require.Empty(t, foreign.Requests)
	}
	requirePending()
	require.NoError(t, vectorlessContextErr(probe))
	rejected, err := manager.CancelRequests(probe, client.NewCancelRequestsOption(target.ID).WithUser(other).WithReason(reason+"_wrong_user"), client.WithRetryDisabled())
	require.NoError(t, vectorlessContextErr(probe))
	if err != nil {
		denied(err, "CancelRequests")
	} else {
		require.True(t, proxies(rejected.NodeResults)[target.ProxyID])
		require.Empty(t, rejected.Canceled)
		require.Empty(t, rejected.Undetermined)
		require.Equal(t, []string{target.ID}, rejected.NotFound)
	}
	// Reconfirm both original identities after the negative calls.
	current := list(ctx)
	answered := proxies(current.NodeResults)
	require.Len(t, current.Requests, 2)
	seen := map[string]bool{}
	for _, r := range current.Requests {
		require.False(t, seen[r.ID])
		seen[r.ID] = true
		i := slices.Index(traces[:], r.TraceID)
		require.GreaterOrEqual(t, i, 0)
		require.True(t, answered[r.ProxyID] && r.Cancellable)
		require.Equal(t, pair[i].ProxyID, r.ProxyID)
		require.Equal(t, pair[i].StartTime, r.StartTime)
		require.Equal(t, pair[i].ClientAddr, r.ClientAddr)
		checkTasks(i, r.ProxyID, r.TaskIDs)
		require.Equal(t, []string{pair[i].ID, db, name, user, "Query", exprs[i], "Running"}, []string{r.ID, r.DBName, r.CollectionName, r.User, r.Type, r.Expr, r.State})
	}
	cancelOnce := func(r *entity.RunningRequest) *client.CancelRequestsResult {
		t.Helper()
		call, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		result, err := manager.CancelRequests(call, client.NewCancelRequestsOption(r.ID).WithUser(user).WithReason(reason), client.WithRetryDisabled())
		require.NoError(t, err)
		require.NoError(t, vectorlessContextErr(call))
		require.True(t, proxies(result.NodeResults)[r.ProxyID])
		require.Empty(t, result.Undetermined)
		return result
	}
	requirePending()
	if loseReply {
		fault := &vectorlessCancelFault{}
		call, cancel := context.WithTimeout(context.WithValue(ctx, vectorlessCancelKey{}, fault), 3*time.Second)
		defer cancel()
		result, err := manager.CancelRequests(call, client.NewCancelRequestsOption(target.ID).WithUser(user).WithReason(reason), client.WithRetryDisabled())
		require.NoError(t, vectorlessContextErr(call))
		require.Nil(t, result)
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))
		require.EqualValues(t, 1, fault.sends.Load())
		reply := fault.reply
		require.NotNil(t, reply.GetStatus())
		require.NoError(t, merr.Error(reply.Status))
		require.Empty(t, reply.NotFound)
		require.Empty(t, reply.Undetermined)
		require.Len(t, reply.Canceled, 1)
		got := reply.Canceled[0]
		require.Equal(t, []string{target.ID, db, name, user, "Query", exprs[0], traces[0], "Running"}, []string{got.RequestId, got.DbName, got.CollectionName, got.User, got.Type, got.Expr, got.TraceId, got.State})
		require.True(t, got.Cancellable)
		require.Equal(t, target.ProxyID, got.ProxyId)
		require.Equal(t, target.StartTime.UnixMilli(), got.StartTimeMs)
		require.Equal(t, target.ClientAddr, got.ClientAddr)
		checkTasks(0, got.ProxyId, got.TaskIds)
		nodes := make([]entity.RequestNodeResult, 0, len(reply.NodeResults))
		for _, n := range reply.NodeResults {
			nodes = append(nodes, entity.RequestNodeResult{NodeID: n.GetNodeId(), Err: merr.Error(n.GetStatus()), Unimplemented: n.GetUnimplemented()})
		}
		require.True(t, proxies(nodes)[target.ProxyID])
		t.Logf("Cancel reply withheld after %d send", fault.sends.Load())
	} else {
		live := cancelOnce(target)
		require.Empty(t, live.NotFound)
		require.Len(t, live.Canceled, 1)
		got := live.Canceled[0]
		require.Equal(t, []string{target.ID, db, name, user, "Query", exprs[0], traces[0], "Running"}, []string{got.ID, got.DBName, got.CollectionName, got.User, got.Type, got.Expr, got.TraceID, got.State})
		require.True(t, got.Cancellable)
		require.Equal(t, target.ProxyID, got.ProxyID)
		require.Equal(t, target.StartTime, got.StartTime)
		require.Equal(t, target.ClientAddr, got.ClientAddr)
		checkTasks(0, got.ProxyID, got.TaskIDs)
	}
	wg.Wait()
	require.NoError(t, vectorlessContextErr(ctx))
	require.NoError(t, results[0].err)
	canceled := results[0].rows.GetStatus()
	require.EqualValues(t, 3002, canceled.GetCode())
	prefix, _, _ := strings.Cut(canceled.GetReason(), ": ")
	require.Equal(t, reason, prefix)
	require.Empty(t, results[0].rows.GetFieldsData())
	rows := results[1].rows
	require.NoError(t, merr.CheckRPCCall(rows, results[1].err))
	require.Len(t, rows.FieldsData, 2)
	for _, field := range rows.FieldsData {
		if len(field.ValidData) > 0 {
			require.Equal(t, []bool{true}, field.ValidData)
		}
		switch field.FieldName {
		case "id":
			require.Equal(t, entity.FieldTypeInt64, entity.FieldType(field.GetType()))
			require.Equal(t, []int64{2}, field.GetScalars().GetLongData().GetData())
		case "score":
			require.Equal(t, entity.FieldTypeInt32, entity.FieldType(field.GetType()))
			require.Equal(t, []int32{102}, field.GetScalars().GetIntData().GetData())
		default:
			t.Fatalf("unexpected field %q", field.FieldName)
		}
	}
	require.NotEqual(t, rows.FieldsData[0].FieldName, rows.FieldsData[1].FieldName)
	terminal := list(ctx)
	owners := proxies(terminal.NodeResults)
	require.Empty(t, terminal.Requests)
	require.True(t, owners[target.ProxyID] && owners[control.ProxyID])
	if loseReply {
		return
	}
	for _, r := range pair {
		// A new contract check only after confirmed completion, never a retry on lost acknowledgement.
		late := cancelOnce(r)
		require.Empty(t, late.Canceled)
		require.Equal(t, []string{r.ID}, late.NotFound)
	}
}

type vectorlessL0 string

func (name vectorlessL0) Request() *milvuspb.ManualCompactionRequest {
	return &milvuspb.ManualCompactionRequest{CollectionName: string(name), L0Compaction: true}
}

type vectorlessSource struct {
	partition, rows, version int64
	sorted                   bool
}

// Local to one collection. L0 processing can overlap the PK observation window.
type vectorlessObservation struct {
	inputs map[int64]vectorlessSource
	since  time.Time
}

type vectorlessMergeHistory struct {
	jobs, plans map[int64]bool
}

func (history vectorlessMergeHistory) requireVectorlessMerge(t *testing.T, parent context.Context, mc *client.Client, name string, cid int64, l0 bool, observation *vectorlessObservation, ready func(context.Context)) {
	t.Helper()
	// Budget one PK publication window per Mix, even if sorting replaces an input.
	const pkWindow = 20 * time.Second
	budget := 90 * time.Second
	if !l0 {
		budget += pkWindow
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	servingIDs := func(partition int64) []int64 {
		t.Helper()
		loaded, err := mc.ListQuerySegments(ctx, client.NewListQuerySegmentsOption(name))
		require.NoError(t, err)
		require.NoError(t, vectorlessContextErr(ctx), "serving segment read exceeded the deadline")
		var serving []int64
		for _, s := range loaded {
			if s.State == commonpb.SegmentState_Sealed {
				require.Equal(t, cid, s.CollectionID)
				require.Equal(t, partition, s.PartitionID)
				serving = append(serving, s.SegmentID)
			}
		}
		slices.Sort(serving)
		return serving
	}
	segments := func(selecting bool) []*milvuspb.PersistentSegmentInfo {
		var previous map[int64]vectorlessSource
		var stableSince time.Time
		for {
			pause := 200 * time.Millisecond
			resp, err := mc.GetService().GetPersistentSegmentInfo(ctx, client.NewGetPersistentSegmentInfoOption(name).Request())
			require.NoError(t, err)
			require.NoError(t, vectorlessContextErr(ctx), "persistent segment read exceeded the deadline")
			require.NotNil(t, resp.GetStatus())
			// Proxy resolves IDs and reads metadata separately. Sorting can retire an ID between reads.
			missing := selecting && resp.GetStatus().GetCode() == merr.Code(merr.ErrSegmentNotFound)
			if !missing {
				require.Zero(t, resp.GetStatus().GetCode())
				require.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
				current := make(map[int64]vectorlessSource)
				flushed, sorted := true, true
				for _, s := range resp.GetInfos() {
					require.Equal(t, cid, s.GetCollectionID())
					require.Positive(t, s.GetSegmentID())
					require.NotContains(t, current, s.GetSegmentID())
					current[s.GetSegmentID()] = vectorlessSource{s.GetPartitionID(), s.GetNumRows(), s.GetStorageVersion(), s.GetIsSorted()}
					flushed = flushed && s.GetLevel() == commonpb.SegmentLevel_L1 && s.GetState() == commonpb.SegmentState_Flushed
					sorted = sorted && s.GetIsSorted()
				}
				if l0 && observation != nil {
					for _, s := range resp.GetInfos() {
						if s.GetLevel() != commonpb.SegmentLevel_L1 || s.GetState() != commonpb.SegmentState_Flushed {
							delete(current, s.GetSegmentID())
						}
					}
					observation.inputs, observation.since = current, time.Now()
				}
				if !selecting || l0 {
					return resp.GetInfos()
				}
				// Sort can replace an input while serving or index publication lags.
				// Bind IDs only after the same pair survives both checks.
				if !flushed || len(current) != 2 {
					previous = nil
				} else {
					ids := slices.Sorted(maps.Keys(current))
					pid := current[ids[0]].partition
					require.Positive(t, pid)
					require.Equal(t, pid, current[ids[1]].partition)
					if !maps.Equal(previous, current) {
						previous = nil
						if slices.Equal(servingIDs(pid), ids) {
							stableSince = time.Now()
							if observation != nil && maps.Equal(observation.inputs, current) {
								stableSince = observation.since
							}
							ready(ctx)
							previous = current
						}
					} else if sorted || time.Since(stableSince) >= pkWindow {
						// Only the plan proves admission of unsorted inputs via the private PK index.
						if slices.Equal(servingIDs(pid), ids) {
							return resp.GetInfos()
						}
						previous = nil
					} else {
						pause = min(time.Second, time.Until(stableSince.Add(pkWindow)))
					}
				}
			} else {
				previous = nil
			}
			// Only the first selection may reuse the L0 snapshot.
			observation = nil
			select {
			case <-ctx.Done():
				t.Fatalf("source segments not ready for %s: %v", name, ctx.Err())
			case <-time.After(pause):
			}
		}
	}
	var option client.CompactOption = client.NewCompactOption(name)
	kind := commonpb.CompactionType_CompactionTypeMix
	level := "L1"
	if l0 {
		option = vectorlessL0(name)
		kind = commonpb.CompactionType_CompactionTypeLevel0Delete
		level = "L0"
	}
	var sources []int64
	var partition int64
	var channel string
	for _, s := range segments(true) {
		if s.GetLevel().String() != level {
			continue
		}
		if len(sources) == 0 {
			partition = s.GetPartitionID()
			channel = s.GetInsertChannel()
			require.NotEmpty(t, channel)
		}
		require.Equal(t, channel, s.GetInsertChannel())
		require.Equal(t, partition, s.GetPartitionID())
		sources = append(sources, s.GetSegmentID())
	}
	if l0 {
		require.NotEmpty(t, sources)
		require.EqualValues(t, -1, partition)
	} else {
		require.Len(t, sources, 2)
		require.Positive(t, partition)
	}
	waitServing := func(ids []int64) {
		t.Helper()
		slices.Sort(ids)
		for {
			serving := servingIDs(partition)
			if slices.Equal(serving, ids) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("sealed segments %v, want %v: %v", serving, ids, ctx.Err())
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	job, err := mc.Compact(ctx, option, client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.NoError(t, vectorlessContextErr(ctx), "compaction submission exceeded the deadline")
	require.Positive(t, job)
	require.NotContains(t, history.jobs, job)
	history.jobs[job] = true
	for {
		state, err := mc.GetCompactionState(ctx, client.NewGetCompactionStateOption(job))
		require.NoError(t, err)
		require.NoError(t, vectorlessContextErr(ctx), "compaction state read exceeded the deadline")
		if state == entity.CompactionStateCompleted {
			break
		}
		require.Equal(t, entity.CompactionStateRunning, state)
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	result, err := mc.GetCompactionPlans(ctx, client.NewGetCompactionPlansOption(job))
	require.NoError(t, err)
	require.NoError(t, vectorlessContextErr(ctx), "compaction plan read exceeded the deadline")
	require.Equal(t, entity.CompactionStateCompleted, result.State)
	require.Len(t, result.Plans, 1)
	p := result.Plans[0]
	require.Positive(t, p.PlanID)
	require.NotContains(t, history.plans, p.PlanID)
	history.plans[p.PlanID] = true
	require.Equal(t, channel, p.Channel)
	require.Equal(t, job, p.TriggerID)
	require.Equal(t, cid, p.CollectionID)
	require.Equal(t, partition, p.PartitionID)
	require.Empty(t, p.FailureReason)
	require.Contains(t, []commonpb.CompactionTaskState{commonpb.CompactionTaskState_CompactionTaskStateCleaned, commonpb.CompactionTaskState_CompactionTaskStateCompleted}, commonpb.CompactionTaskState(p.State))
	require.Equal(t, kind, commonpb.CompactionType(p.Type))
	require.ElementsMatch(t, sources, p.Sources)
	if l0 {
		// L0 applies deletes to existing segments without producing new segments.
		require.Empty(t, p.Targets)
		require.EqualValues(t, -1, p.Target)
	} else {
		require.Len(t, p.Targets, 1)
		require.Equal(t, p.Targets[0], p.Target)
		require.NotContains(t, sources, p.Targets[0])
		waitServing(p.Targets)
		after := segments(false)
		require.Len(t, after, 1)
		target := after[0]
		require.Equal(t, p.Targets[0], target.GetSegmentID())
		require.Equal(t, partition, target.GetPartitionID())
		require.Equal(t, channel, target.GetInsertChannel())
		require.Equal(t, "L1", target.GetLevel().String())
		require.Equal(t, "Flushed", target.GetState().String())
		require.EqualValues(t, 2, target.GetNumRows())
		require.ElementsMatch(t, sources, target.GetCompactionFrom())
	}
}

func TestVectorlessFirstVector(t *testing.T) {
	// Sequential rejection subtests share only a fully verified scalar baseline.
	// Create lazily so an individual -run selection works in any position.
	parent := t
	var sharedClient *base.MilvusClient
	var sharedBefore *entity.Collection
	sparse, err := entity.NewSliceSparseEmbedding([]uint32{1}, []float32{1})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, field string
		kind        entity.FieldType
		dim         int64
		reason      string
		idx         index.Index
		values      column.Column
		probe       entity.Vector
	}{
		{name: "duplicate", field: "score", kind: entity.FieldTypeFloatVector, dim: 4, reason: `duplicated field name score\b`},
		{name: "missing", field: "emb", kind: entity.FieldTypeFloatVector, dim: 0, reason: `vector field must have dimension specified, field name = emb\b`},
		{name: "small", field: "emb", kind: entity.FieldTypeFloatVector, dim: 1, reason: `invalid dimension: 1\. should be in range 2 ~`},
		{name: "unaligned", field: "emb", kind: entity.FieldTypeBinaryVector, dim: 7, reason: `invalid dimension: 7 of field emb\. binary vector dimension should be multiple of 8\b`},
		{name: "sparse_dim", field: "emb", kind: entity.FieldTypeSparseVector, dim: 8, reason: `dim should not be specified for sparse vector field emb\b`},
		{
			name: "online_round_trip", field: "emb", kind: entity.FieldTypeFloatVector, dim: 4,
			idx:    index.NewFlatIndex(entity.L2),
			values: column.NewColumnFloatVector("emb", 4, [][]float32{{1, 0, 0, 0}}),
			probe:  entity.FloatVector{1, 0, 0, 0},
		},
		{
			name: "FLAT", field: "emb", kind: entity.FieldTypeFloatVector, dim: 4,
			idx:    index.NewFlatIndex(entity.L2),
			values: column.NewColumnFloatVector("emb", 4, [][]float32{{1, 0, 0, 0}}),
			probe:  entity.FloatVector{1, 0, 0, 0},
		},
		{
			name: "IVF_FLAT", field: "emb", kind: entity.FieldTypeFloatVector, dim: 4,
			idx:    index.NewIvfFlatIndex(entity.L2, 1),
			values: column.NewColumnFloatVector("emb", 4, [][]float32{{1, 0, 0, 0}}),
			probe:  entity.FloatVector{1, 0, 0, 0},
		},
		{
			name: "BIN_FLAT", field: "emb", kind: entity.FieldTypeBinaryVector, dim: 8,
			idx:    index.NewBinFlatIndex(entity.HAMMING),
			values: column.NewColumnBinaryVector("emb", 8, [][]byte{{1}}),
			probe:  entity.BinaryVector{1},
		},
		{
			name: "SPARSE_INVERTED_INDEX", field: "emb", kind: entity.FieldTypeSparseVector, dim: 0,
			idx:    index.NewSparseInvertedIndex(entity.IP, 0),
			values: column.NewColumnSparseVectors("emb", []entity.SparseEmbedding{sparse}),
			probe:  sparse,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
			require.NoError(t, checkVectorlessEndpoint(hp.GetURI()))
			rejection := tc.reason != ""
			online := tc.name == "online_round_trip"
			scope := t
			var mc *base.MilvusClient
			var before *entity.Collection
			if rejection {
				scope = parent
				mc, before = sharedClient, sharedBefore
				// A failed setup, mutation or assertion must retire the table.
				sharedClient, sharedBefore = nil, nil
			}
			if mc == nil {
				conn, err := base.NewMilvusClient(ctx, hp.GetDefaultClientConfig())
				require.NoError(t, err)
				scope.Cleanup(func() { conn.Close(context.WithoutCancel(ctx)) })
				mc = conn
			}
			var name string
			var scoreIndexID int64
			insert := func(id int64, score int32, extra ...column.Column) {
				cols := []column.Column{column.NewColumnInt64("id", []int64{id}), column.NewColumnInt32("score", []int32{score})}
				ack, e := mc.Insert(ctx, client.NewColumnBasedInsertOption(name, append(cols, extra...)...), client.WithRetryTransportDisabled())
				require.NoError(t, e)
				require.EqualValues(t, 1, ack.InsertCount)
				requireVectorlessIDs(t, ack.IDs, []int64{id})
			}
			if before == nil {
				name = common.GenRandomString("first_vector", 8)
				schema := entity.NewSchema().WithName(name).
					WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
					WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt32))
				var initialIndexes []client.CreateIndexOption
				if online {
					initialIndexes = append(initialIndexes, client.NewCreateIndexOption(name, "score", index.NewInvertedIndex()))
				}
				createVectorlessCollectionInScope(t, scope, ctx, mc.Client, schema, initialIndexes...)
				if online {
					scoreIndexID = requireVectorlessIndex(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), 0)
				}
				requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
				loadVectorlessCollection(t, ctx, mc, name)
				insert(1, 42)
				checkVectorlessCount(t, ctx, mc.Client, name, 1)
				initial, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
				require.NoError(t, err)
				require.Equal(t, name, initial.Name)
				before = initial
			} else {
				name = before.Name
			}
			rejectSearch := func(field string, code int32, message string) {
				t.Helper()
				option := client.NewSearchOption(name, 1, []entity.Vector{tc.probe}).WithConsistencyLevel(entity.ClStrong)
				if field != "" {
					option.WithANNSField(field)
				}
				_, err := mc.Search(ctx, option)
				require.ErrorContains(t, err, message)
				requireVectorlessCode(t, err, code)
			}
			noVector := "collection " + name + " has no vector field, search is not supported"
			if online {
				rejectSearch("", 1100, noVector)
			}
			field := entity.NewField().WithName(tc.field).WithDataType(tc.kind).WithNullable(true)
			if tc.dim > 0 {
				field.WithDim(tc.dim)
			}
			e := mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(name, field), client.WithRetryTransportDisabled())
			if rejection {
				require.Error(t, e)
				require.Regexp(t, tc.reason, e.Error())
				requireVectorlessCode(t, e, 1100)
			} else {
				require.NoError(t, e)
			}
			after, e := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
			require.NoError(t, e)
			require.Equal(t, before.ID, after.ID)
			if rejection {
				require.Equal(t, before.Schema.Fields, after.Schema.Fields)
			} else {
				require.Len(t, after.Schema.Fields, 3)
				require.Equal(t, before.Schema.Fields, after.Schema.Fields[:2])
				added := after.Schema.Fields[2]
				require.Positive(t, added.ID)
				for _, original := range before.Schema.Fields {
					require.NotEqual(t, original.ID, added.ID)
				}
				if tc.dim > 0 {
					dim, err := added.GetDim()
					require.NoError(t, err)
					require.Equal(t, tc.dim, dim)
				} else {
					require.NotContains(t, added.TypeParams, entity.TypeParamDim)
				}
				require.Equal(t, "emb", added.Name)
				require.Equal(t, tc.kind, added.DataType)
				require.True(t, added.Nullable)
			}
			output := []string{"id", "score"}
			if !rejection {
				output = append(output, "emb")
			}
			checkOld := func() {
				result, e := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 1 && score == 42").WithOutputFields(output...).WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, e)
				require.NoError(t, result.Err)
				require.Equal(t, 1, result.ResultCount)
				requireVectorlessIDs(t, result.GetColumn("id"), []int64{1})
				score := requireVectorlessInt(t, requireVectorlessColumn(t, result.GetColumn("score"), entity.FieldTypeInt32, result.ResultCount), 0)
				require.Equal(t, int64(42), score)
				if !rejection {
					col := requireVectorlessColumn(t, result.GetColumn("emb"), tc.kind, result.ResultCount)
					null, e := col.IsNull(0)
					require.NoError(t, e)
					require.True(t, null)
				}
			}
			checkOld()
			if rejection {
				requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateLoaded)
				checkVectorlessCount(t, ctx, mc.Client, name, 1)
				sharedClient, sharedBefore = mc, before
				return
			}
			var nextFlush time.Time
			flush := func() {
				t.Helper()
				if delay := time.Until(nextFlush); delay > 0 {
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(delay):
					}
				}
				nextFlush = time.Now().Add(time.Second)
				task, err := mc.Flush(ctx, client.NewFlushOption(name), client.WithRetryTransportDisabled())
				require.NoError(t, err)
				require.NoError(t, task.Await(ctx))
			}
			if online {
				requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateLoaded)
				rejectSearch("emb", 2027, "field index of the field: emb is not loaded")
				require.NoError(t, mc.AlterCollectionProperties(ctx, client.NewAlterCollectionPropertiesOption(name).WithProperty("collection.autocompaction.enabled", false), client.WithRetryTransportDisabled()))
				flush()
				job, err := mc.Compact(ctx, client.NewCompactOption(name), client.WithRetryTransportDisabled())
				require.NoError(t, err)
				require.EqualValues(t, -1, job)
			}
			build, e := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "emb", tc.idx), client.WithRetryTransportDisabled())
			require.NoError(t, e)
			require.NoError(t, build.Await(ctx))
			vectorIndexID := requireVectorlessIndex(t, ctx, mc.Client, name, "emb", tc.idx, 0)
			insert(2, 43, tc.values)
			// Both probes hit the only non-null row. Their scores distinguish the metric and query order.
			probes := []entity.Vector{tc.probe, nil}
			wantScores := []float32{0, 0}
			switch tc.kind {
			case entity.FieldTypeFloatVector:
				probes[1], wantScores[1] = entity.FloatVector{3, 0, 0, 0}, 4
			case entity.FieldTypeBinaryVector:
				probes[1], wantScores[1] = entity.BinaryVector{3}, 1
			case entity.FieldTypeSparseVector:
				probes[1], e = entity.NewSliceSparseEmbedding([]uint32{1}, []float32{0.5})
				require.NoError(t, e)
				wantScores[0], wantScores[1] = 1, 0.5
			}
			history := vectorlessMergeHistory{jobs: map[int64]bool{}, plans: map[int64]bool{}}
			for _, secondPass := range []bool{false, true} {
				if secondPass && online {
					flush()
					history.requireVectorlessMerge(t, ctx, mc.Client, name, before.ID, false, nil, func(ctx context.Context) {
						requireVectorlessIndexRows(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), scoreIndexID, 2)
						requireVectorlessIndexRows(t, ctx, mc.Client, name, "emb", tc.idx, vectorIndexID, 2)
					})
				} else if secondPass {
					releaseVectorlessCollection(t, ctx, mc, name)
					loadVectorlessCollection(t, ctx, mc, name)
					reloaded, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
					require.NoError(t, err)
					require.Equal(t, after.ID, reloaded.ID)
					require.Equal(t, after.Schema.Fields, reloaded.Schema.Fields)
					requireVectorlessIndex(t, ctx, mc.Client, name, "emb", tc.idx, vectorIndexID)
					slices.Reverse(probes)
					slices.Reverse(wantScores)
				}
				checkVectorlessCount(t, ctx, mc.Client, name, 2)
				option := client.NewSearchOption(name, 2, probes).
					WithANNSField("emb").WithOutputFields("score").WithConsistencyLevel(entity.ClStrong)
				ready, cancel := context.WithTimeout(ctx, 120*time.Second)
				defer cancel()
				hits, e := mc.Search(ready, option)
				var pending interface{ Code() int32 }
				for !secondPass && errors.As(e, &pending) && pending.Code() == 2027 && vectorlessContextErr(ready) == nil {
					require.ErrorContains(t, e, "field index of the field: emb is not loaded")
					select {
					case <-ready.Done():
						t.Fatalf("search readiness expired: %v", vectorlessContextErr(ready))
					case <-time.After(200 * time.Millisecond):
					}
					hits, e = mc.Search(ready, option)
				}
				require.NoError(t, e)
				require.NoError(t, vectorlessContextErr(ready), "search observation exceeded the deadline")
				require.Len(t, hits, len(wantScores))
				for i, hit := range hits {
					require.NoError(t, hit.Err)
					require.Equal(t, 1, hit.ResultCount, "secondPass=%t query=%d", secondPass, i)
					requireVectorlessIDs(t, hit.IDs, []int64{2})
					scores := requireVectorlessColumn(t, hit.GetColumn("score"), entity.FieldTypeInt32, 1)
					require.Equal(t, int64(43), requireVectorlessInt(t, scores, 0))
					require.Equal(t, []float32{wantScores[i]}, hit.Scores, "secondPass=%t query=%d", secondPass, i)
				}
				if tc.kind == entity.FieldTypeSparseVector {
					// Both IP probes ignore any unexpected coordinates other than coordinate 1.
					row, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 2").
						WithOutputFields("id", "emb").WithConsistencyLevel(entity.ClStrong))
					require.NoError(t, err)
					require.NoError(t, row.Err)
					require.Equal(t, 1, row.ResultCount)
					requireVectorlessIDs(t, row.GetColumn("id"), []int64{2})
					col := requireVectorlessColumn(t, row.GetColumn("emb"), tc.kind, 1)
					value, err := col.Get(0)
					require.NoError(t, err)
					embedding, ok := value.(entity.SparseEmbedding)
					require.True(t, ok)
					require.Equal(t, 1, embedding.Len())
					pos, weight, ok := embedding.Get(0)
					require.True(t, ok)
					require.Equal(t, uint32(1), pos)
					require.Equal(t, float32(1), weight)
				}
				checkOld()
			}
			if !online {
				return
			}
			require.NoError(t, mc.DropCollectionField(ctx, client.NewDropCollectionFieldOption(name, "emb"), client.WithRetryTransportDisabled()))
			verifyDropped := func() {
				t.Helper()
				current, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
				require.NoError(t, err)
				require.Equal(t, before.ID, current.ID)
				require.Equal(t, before.Schema.Fields, current.Schema.Fields)
				indexes, err := mc.ListIndexes(ctx, client.NewListIndexOption(name))
				require.NoError(t, err)
				require.Equal(t, []string{"score"}, indexes)
				requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateLoaded)
				requireVectorlessIndex(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), scoreIndexID)
				rejectSearch("", 1100, noVector)
				rows, err := mc.Query(ctx, client.NewQueryOption(name).WithLimit(3).WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, err)
				require.NoError(t, rows.Err)
				require.Equal(t, 2, rows.ResultCount)
				ids := requireVectorlessColumn(t, rows.GetColumn("id"), entity.FieldTypeInt64, rows.ResultCount)
				scores := requireVectorlessColumn(t, rows.GetColumn("score"), entity.FieldTypeInt32, rows.ResultCount)
				actual := map[int64]int64{}
				for i := 0; i < rows.ResultCount; i++ {
					id := requireVectorlessInt(t, ids, i)
					value := requireVectorlessInt(t, scores, i)
					actual[id] = value
				}
				require.Equal(t, map[int64]int64{1: 42, 2: 43}, actual)
			}
			verifyDropped()
			releaseVectorlessCollection(t, ctx, mc, name)
			loadVectorlessCollection(t, ctx, mc, name)
			verifyDropped()
			insert(3, 44)
			flush()
			removed, err := mc.Delete(ctx, client.NewDeleteOption(name).WithExpr("id == 3"), client.WithRetryTransportDisabled())
			require.NoError(t, err)
			require.EqualValues(t, 1, removed.DeleteCount)
			flush()
			var observed vectorlessObservation
			history.requireVectorlessMerge(t, ctx, mc.Client, name, before.ID, true, &observed, nil)
			history.requireVectorlessMerge(t, ctx, mc.Client, name, before.ID, false, &observed, func(ctx context.Context) {
				requireVectorlessIndexRows(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), scoreIndexID, 3)
			})
			verifyDropped()
			releaseVectorlessCollection(t, ctx, mc, name)
			loadVectorlessCollection(t, ctx, mc, name)
			verifyDropped()
		})
	}
}

func TestVectorlessGeneratedBM25(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	// The SDK keeps function and binding IDs private. Capture them before schema conversion.
	var described *milvuspb.DescribeCollectionResponse
	var sent []*milvuspb.SearchRequest
	cfg := hp.GetDefaultClientConfig()
	require.NoError(t, checkVectorlessEndpoint(cfg.Address))
	cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if search, ok := req.(*milvuspb.SearchRequest); ok {
			sent = append(sent, search)
		}
		if response, ok := reply.(*milvuspb.DescribeCollectionResponse); ok {
			described = response
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}))
	mc := hp.CreateMilvusClient(ctx, t, cfg)
	name := common.GenRandomString("generated", 8)
	schema := entity.NewSchema().WithName(name).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("doc").WithDataType(entity.FieldTypeVarChar).WithMaxLength(512).WithEnableAnalyzer(true)).
		WithField(entity.NewField().WithName("generated").WithDataType(entity.FieldTypeSparseVector)).
		WithFunction(entity.NewFunction().WithName("embed").WithType(entity.FunctionTypeBM25).WithInputFields("doc").WithOutputFields("generated"))
	createVectorlessCollectionInScope(t, t, ctx, mc.Client, schema)
	checkSchema := func() []int64 {
		t.Helper()
		described = nil
		coll, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
		require.NoError(t, err)
		require.Equal(t, name, coll.Name)
		require.Equal(t, schema.Description, coll.Schema.Description)
		require.Positive(t, coll.ID)
		require.Equal(t, entity.ClStrong, coll.ConsistencyLevel)
		require.False(t, coll.Schema.EnableDynamicField)
		require.Len(t, coll.Schema.Fields, 3)
		ids := make(map[string]int64)
		types := map[string]entity.FieldType{"id": entity.FieldTypeInt64, "doc": entity.FieldTypeVarChar, "generated": entity.FieldTypeSparseVector}
		for _, f := range coll.Schema.Fields {
			require.Contains(t, types, f.Name)
			require.Equal(t, types[f.Name], f.DataType)
			require.Equal(t, f.Name == "id", f.PrimaryKey)
			require.False(t, f.AutoID || f.Nullable)
			require.Positive(t, f.ID)
			require.NotContains(t, ids, f.Name)
			require.NotContains(t, slices.Collect(maps.Values(ids)), f.ID)
			ids[f.Name] = f.ID
			if f.Name == "doc" {
				require.Equal(t, "512", f.TypeParams["max_length"])
				require.Equal(t, "true", f.TypeParams["enable_analyzer"])
			}
		}
		for _, f := range described.GetSchema().GetFields() {
			require.Equal(t, f.GetName() == "generated", f.GetIsFunctionOutput())
		}
		require.Len(t, described.GetSchema().GetFunctions(), 1)
		fn := described.GetSchema().GetFunctions()[0]
		require.Positive(t, fn.GetId())
		require.Equal(t, "embed", fn.GetName())
		require.Equal(t, entity.FunctionTypeBM25, fn.GetType())
		require.Equal(t, []string{"doc"}, fn.GetInputFieldNames())
		require.Equal(t, []string{"generated"}, fn.GetOutputFieldNames())
		require.Equal(t, []int64{ids["doc"]}, fn.GetInputFieldIds())
		require.Equal(t, []int64{ids["generated"]}, fn.GetOutputFieldIds())
		return []int64{coll.ID, ids["id"], ids["doc"], ids["generated"], fn.GetId()}
	}
	identity := checkSchema()
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
	_, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(name), client.WithRetryTransportDisabled())
	require.ErrorContains(t, err, "index not found[collection="+name+"]")
	requireVectorlessCode(t, err, 700)
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
	scalar, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "id", index.NewInvertedIndex()), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.NoError(t, scalar.Await(ctx))
	scalarIndexID := requireVectorlessIndex(t, ctx, mc.Client, name, "id", index.NewInvertedIndex(), 0)
	_, err = mc.LoadCollection(ctx, client.NewLoadCollectionOption(name), client.WithRetryTransportDisabled())
	require.ErrorContains(t, err, "there is no vector index on field: [generated], please create index firstly")
	requireVectorlessCode(t, err, 1100)
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
	build, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "generated", index.NewSparseInvertedIndex(entity.BM25, 0)), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.NoError(t, build.Await(ctx))
	generatedIndexID := requireVectorlessIndex(t, ctx, mc.Client, name, "generated", index.NewSparseInvertedIndex(entity.BM25, 0), 0)
	docs := []string{"snowy mountain landscape", "software database engineering"}
	ack, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(name, column.NewColumnInt64("id", []int64{1, 2}), column.NewColumnVarChar("doc", slices.Clone(docs))), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.EqualValues(t, 2, ack.InsertCount)
	requireVectorlessIDs(t, ack.IDs, []int64{1, 2})
	for round, order := range [][]int{{1, 0}, {0, 1}} {
		if round > 0 {
			releaseVectorlessCollection(t, ctx, mc, name)
		}
		loadVectorlessCollection(t, ctx, mc, name)
		require.Equal(t, identity, checkSchema())
		requireVectorlessIndex(t, ctx, mc.Client, name, "generated", index.NewSparseInvertedIndex(entity.BM25, 0), generatedIndexID)
		requireVectorlessIndex(t, ctx, mc.Client, name, "id", index.NewInvertedIndex(), scalarIndexID)
		checkVectorlessCount(t, ctx, mc.Client, name, len(docs))
		probes := []entity.Vector{entity.Text(docs[order[0]]), entity.Text(docs[order[1]])}
		sent = nil
		groups, err := mc.Search(ctx, client.NewSearchOption(name, 1, probes).WithANNSField("generated").
			WithOutputFields("doc").WithConsistencyLevel(entity.ClStrong).WithSearchParam("metric_type", "BM25"))
		require.NoError(t, err)
		require.NotEmpty(t, sent)
		for _, rpc := range sent {
			require.Equal(t, name, rpc.GetCollectionName())
			require.Empty(t, rpc.GetPartitionNames())
			require.Empty(t, rpc.GetDsl())
			require.False(t, rpc.GetUseDefaultConsistency())
			require.Equal(t, commonpb.ConsistencyLevel_Strong, rpc.GetConsistencyLevel())
			require.Zero(t, rpc.GetGuaranteeTimestamp())
			require.Equal(t, []string{"doc"}, rpc.GetOutputFields())
			require.EqualValues(t, len(order), rpc.GetNq())
			params := entity.KvPairsMap(rpc.GetSearchParams())
			require.Len(t, params, len(rpc.GetSearchParams()))
			require.Equal(t, "generated", params["anns_field"])
			require.Equal(t, "BM25", params["metric_type"])
			require.Equal(t, "1", params["topk"])
			require.Equal(t, "0", params["offset"])
			require.JSONEq(t, "{}", params["params"])
			var group commonpb.PlaceholderGroup
			require.NoError(t, proto.Unmarshal(rpc.GetPlaceholderGroup(), &group))
			require.Len(t, group.Placeholders, 1)
			probe := group.Placeholders[0]
			require.Equal(t, "$0", probe.GetTag())
			require.Equal(t, commonpb.PlaceholderType_VarChar, probe.GetType())
			require.Equal(t, [][]byte{[]byte(docs[order[0]]), []byte(docs[order[1]])}, probe.GetValues())
		}
		require.Len(t, groups, len(order))
		for i, want := range order {
			group := groups[i]
			require.NoError(t, group.Err)
			require.Equal(t, 1, group.ResultCount)
			require.Len(t, group.Scores, 1)
			score := float64(group.Scores[0])
			require.False(t, math.IsNaN(score) || math.IsInf(score, 0), "round %d query %d score %v", round, i, score)
			require.Positive(t, score, "round %d query %d must match its own document", round, i)
			requireVectorlessIDs(t, group.IDs, []int64{int64(want + 1)})
			col := requireVectorlessColumn(t, group.GetColumn("doc"), entity.FieldTypeVarChar, 1)
			null, err := col.IsNull(0)
			require.NoError(t, err)
			require.False(t, null)
			doc, err := col.GetAsString(0)
			require.NoError(t, err)
			require.Equal(t, docs[want], doc)
		}
	}
}
