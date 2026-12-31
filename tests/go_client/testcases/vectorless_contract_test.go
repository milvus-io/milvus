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
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/url"
	"os"
	"reflect"
	"regexp"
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
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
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
	// The Go SDK treats other URI prefixes as part of a bare host name.
	if strings.Contains(address, "://") && !strings.HasPrefix(address, "http://") && !strings.HasPrefix(address, "https://") {
		return errors.New("use host:port or a lowercase http:// or https:// Milvus endpoint")
	}
	if strings.ContainsAny(address, "@?#\\\r\n\t") {
		return errors.New("Milvus endpoint must not include credentials, query, fragment, backslash or control characters")
	}
	if !strings.Contains(address, "://") {
		address = "tcp://" + address
	}
	endpoint, err := url.Parse(address)
	if err != nil || endpoint.Hostname() == "" {
		return errors.New("Milvus endpoint requires a host")
	}
	if port := endpoint.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return errors.New("invalid Milvus endpoint port")
		}
	}
	return nil
}

// Proxy can wrap a reason with context. Match complete words, not a
// different field or error whose text merely shares a prefix.
func vectorlessReason(message, expected string) bool {
	return regexp.MustCompile(`(^|[^[:alnum:]_])` + regexp.QuoteMeta(expected) + `([^[:alnum:]_]|$)`).MatchString(message)
}

func requireVectorlessCode(t *testing.T, err error, want int32) {
	t.Helper()
	var coded interface{ Code() int32 }
	require.True(t, errors.As(err, &coded), "expected an error with a server code")
	require.Equal(t, want, coded.Code())
}

// Observe only the targeted RPC, not an earlier schema lookup or a sibling call on
// a shared client. The SDK maps legacy-only errors to modern codes 700 and 1100.
type vectorlessRejection struct {
	grpc.EmptyCallOption
	operation, collection, database string
	request                         any
	raw                             *commonpb.Status
}

func (r *vectorlessRejection) record(req, reply any) {
	r.request = req
	switch q := req.(type) {
	case *milvuspb.DescribeCollectionRequest:
		r.operation, r.collection, r.raw = "DescribeCollection", q.GetCollectionName(), reply.(*milvuspb.DescribeCollectionResponse).GetStatus()
	case *milvuspb.AlterCollectionSchemaRequest:
		r.operation, r.collection, r.raw = "AddCollectionField", q.GetCollectionName(), reply.(*milvuspb.AlterCollectionSchemaResponse).GetAlterStatus()
	case *milvuspb.AddCollectionFieldRequest:
		r.operation, r.collection, r.raw = "AddCollectionField", q.GetCollectionName(), reply.(*commonpb.Status)
	case *milvuspb.LoadCollectionRequest:
		r.operation, r.collection, r.raw = "LoadCollection", q.GetCollectionName(), reply.(*commonpb.Status)
	case *milvuspb.DescribeIndexRequest:
		r.operation, r.collection, r.raw = "DescribeIndex", q.GetCollectionName(), reply.(*milvuspb.DescribeIndexResponse).GetStatus()
	case *milvuspb.SearchRequest:
		r.operation, r.collection, r.raw = "Search", q.GetCollectionName(), reply.(*milvuspb.SearchResults).GetStatus()
	case *milvuspb.QueryRequest:
		r.operation, r.collection, r.raw = "Query", q.GetCollectionName(), reply.(*milvuspb.QueryResults).GetStatus()
	}
}

func (r *vectorlessRejection) check(t *testing.T, err error, operation, name string, code int32) {
	t.Helper()
	require.Equal(t, operation, r.operation, "missing or unexpected rejection RPC")
	require.True(t, r.collection == name, "%s rejection collection mismatch", operation)
	require.NotNil(t, r.raw, "%s missing server status", operation)
	require.Equal(t, code, r.raw.GetCode(), "%s server code", operation)
	requireVectorlessCode(t, err, code)
	require.True(t, err.Error() == r.raw.GetReason(), "%s rejection reason mismatch", operation)
	switch q := r.request.(type) {
	case *milvuspb.LoadCollectionRequest:
		require.Empty(t, q.GetLoadFields(), "expected a full collection load")
		require.False(t, q.GetRefresh())
	case *milvuspb.DescribeIndexRequest:
		require.Empty(t, q.GetFieldName())
		require.Empty(t, q.GetIndexName())
	}
}

func (r *vectorlessRejection) checkAddedField(t *testing.T, name string, kind entity.FieldType, dim int64) {
	t.Helper()
	var field *schemapb.FieldSchema
	switch q := r.request.(type) {
	case *milvuspb.AlterCollectionSchemaRequest:
		add := q.GetAction().GetAddRequest()
		require.Len(t, add.GetFieldInfos(), 1)
		require.Empty(t, add.GetFuncSchema())
		field = add.GetFieldInfos()[0].GetFieldSchema()
	case *milvuspb.AddCollectionFieldRequest:
		field = &schemapb.FieldSchema{}
		require.NoError(t, proto.Unmarshal(q.GetSchema(), field))
	}
	require.NotNil(t, field)
	require.Equal(t, name, field.GetName())
	require.Equal(t, schemapb.DataType(kind), field.GetDataType())
	require.True(t, field.GetNullable())
	if dim == 0 {
		require.Empty(t, field.GetTypeParams())
	} else {
		require.Len(t, field.GetTypeParams(), 1)
		require.Equal(t, strconv.FormatInt(dim, 10), entity.KvPairsMap(field.GetTypeParams())["dim"])
	}
}

func requireVectorlessUnindexed(t *testing.T, ctx context.Context, mc *client.Client, name string) {
	t.Helper()
	var observed vectorlessRejection
	indexes, err := mc.ListIndexes(ctx, client.NewListIndexOption(name), &observed)
	observed.check(t, err, "DescribeIndex", name, 700)
	require.True(t, vectorlessReason(err.Error(), "index not found[collection="+name+"]"), "unexpected index rejection")
	require.Empty(t, indexes)
}

func requireVectorlessEmpty(t *testing.T, result client.ResultSet, fields ...string) {
	t.Helper()
	// Empty queries can omit columns. Any returned columns must still match the projection.
	seen := make(map[string]bool)
	for _, field := range result.Fields {
		require.Contains(t, fields, field.Name())
		require.False(t, seen[field.Name()], "duplicate column %s", field.Name())
		seen[field.Name()] = true
		require.Zero(t, field.Len(), field.Name())
	}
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

func requireVectorlessStoredVector(t *testing.T, col column.Column, row int, want entity.Vector) {
	t.Helper()
	missing, err := col.IsNull(row)
	require.NoError(t, err)
	require.False(t, missing, "unexpected NULL vector at row %d", row)
	value, err := col.Get(row)
	require.NoError(t, err)
	require.Equal(t, want, value, "stored vector at row %d", row)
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
		require.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		require.Zero(t, resp.GetStatus().GetCode())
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
			require.Equal(t, commonpb.IndexState_Finished, desc.GetState())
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
	require.NoError(t, vectorlessContextErr(ctx), "late load state for %s", name)
}

func checkVectorlessCount(t *testing.T, ctx context.Context, mc *client.Client, name string, expected int) {
	t.Helper()
	count, err := mc.Query(ctx, client.NewQueryOption(name).WithOutputFields("count(*)").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	require.NoError(t, count.Err)
	require.Equal(t, 1, count.ResultCount)
	require.Len(t, count.Fields, 1)
	values := requireVectorlessColumn(t, count.GetColumn("count(*)"), entity.FieldTypeInt64, 1)
	total := requireVectorlessInt(t, values, 0)
	require.EqualValues(t, expected, total, "collection %s", name)
}

type vectorlessOwnerKey struct{}

func createVectorlessCollectionInScope(t, scope *testing.T, ctx context.Context, mc *client.Client, schema *entity.Schema, indexes ...client.CreateIndexOption) {
	t.Helper()
	name := schema.CollectionName
	owner := rand.Text()
	option := client.NewCreateCollectionOption(name, schema.WithDescription(owner)).WithShardNum(1).WithConsistencyLevel(entity.ClStrong).WithIndexOptions(indexes...)
	var id int64
	var createErr error
	// Keep the original error for retry decisions without echoing server text in test reports.
	diagnostic := func(err error) string {
		var rpc *client.RPCError
		if errors.As(err, &rpc) {
			return fmt.Sprintf("milvus=%d retryable=%t", rpc.Code(), rpc.Retriable())
		}
		if st, ok := status.FromError(err); ok {
			return "grpc=" + st.Code().String()
		}
		return fmt.Sprintf("sdk=%d type=%T", client.ErrorCode(err), err)
	}
	checkRPC := func(t *testing.T, phase string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s failed for %s: %s", phase, name, diagnostic(err))
		}
	}
	owned := func(t *testing.T, parent context.Context) bool {
		budget, stop := context.WithTimeout(parent, 30*time.Second)
		defer stop()
		var retryAt time.Time
		describe := func() (*entity.Collection, error) {
			retryAt = time.Now().Add(250 * time.Millisecond)
			verifyCtx, cancel := context.WithTimeout(context.WithValue(budget, vectorlessOwnerKey{}, name), 10*time.Second)
			defer cancel()
			// Let the ownership loop see the first transport error before any retry.
			var observed vectorlessRejection
			coll, err := mc.DescribeCollection(verifyCtx, client.NewDescribeCollectionOption(name), client.WithRetryTransportDisabled(), &observed)
			// A late response cannot establish ownership or absence. Preserve definitive errors.
			if deadlineErr := vectorlessContextErr(verifyCtx); deadlineErr != nil && (err == nil || client.ErrorCode(err) == 100) {
				return nil, deadlineErr
			}
			if err != nil && client.ErrorCode(err) == 100 {
				observed.check(t, err, "DescribeCollection", name, 100)
				expected := "can't find collection[database=" + observed.database + "][collection=" + name + "]"
				require.True(t, err.Error() == expected, "unconfirmed collection absence for %s", name)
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
				t.Fatalf("ownership unconfirmed for %s: %s", name, diagnostic(err))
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
		checkRPC(t, "DescribeCollection ownership", err)
		require.Equal(t, name, coll.Name)
		require.True(t, owner == coll.Schema.Description, "foreign collection %s", name)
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
			dropCtx, cancel := context.WithDeadline(context.WithValue(parent, vectorlessOwnerKey{}, name), dropDeadline)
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
				checkRPC(t, "DropCollection", err)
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
		require.False(t, owned(t, parent), "cleanup unconfirmed for %s after %s", name, diagnostic(lostReply))
	})
	createErr = mc.CreateCollection(ctx, option, client.WithRetryTransportDisabled())
	checkRPC(t, "CreateCollection including initial indexes", createErr)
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
		// A truncated unary frame can end before gRPC reports the missing trailers.
		if st.Code() == codes.Internal {
			switch st.Message() {
			case "server closed the stream without sending trailers", io.ErrUnexpectedEOF.Error():
				return true
			}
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

func vectorlessDatabase(t *testing.T, address, database string) string {
	t.Helper()
	// The helper clones cfg before the SDK resolves the database from the URI.
	if database != "" {
		return database
	}
	if !strings.Contains(address, "://") {
		address = "tcp://" + address
	}
	endpoint, err := url.Parse(address)
	require.True(t, err == nil, "invalid Milvus endpoint")
	return strings.TrimLeft(endpoint.Path, "/")
}

// Get, Query and iterator pages share Query RPCs. Check every attempt before a
// later successful request can overwrite the captured request.
func vectorlessQueryGuard(database string) grpc.DialOption {
	return grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ownerName, _ := ctx.Value(vectorlessOwnerKey{}).(string)
		if ownerName != "" {
			target, ok := req.(interface {
				GetCollectionName() string
				GetDbName() string
			})
			if !ok || target.GetCollectionName() != ownerName || (target.GetDbName() != "" && target.GetDbName() != cmp.Or(database, "default")) {
				return status.Error(codes.InvalidArgument, "unexpected vectorless cleanup target")
			}
		}
		switch req.(type) {
		case *milvuspb.ManualCompactionRequest, *milvuspb.DropCollectionRequest:
			// Only the caller can recheck segment lineage or ownership before retrying.
			if !slices.Contains(opts, client.WithRetryDisabled()) {
				return status.Error(codes.InvalidArgument, "manual compaction and drop require SDK retries disabled")
			}
		case *milvuspb.QueryRequest, *milvuspb.SearchRequest, *milvuspb.HybridSearchRequest,
			*milvuspb.InsertRequest, *milvuspb.UpsertRequest, *milvuspb.DeleteRequest:
			if req.(interface{ GetDbName() string }).GetDbName() != database {
				return status.Error(codes.InvalidArgument, "unexpected vectorless request database")
			}
		}
		// The SDK appends its database after this interceptor. An inherited
		// header must not select another database ahead of it.
		md, _ := metadata.FromOutgoingContext(ctx)
		for _, db := range md.Get("dbname") {
			if cmp.Or(db, "default") != cmp.Or(database, "default") {
				return status.Error(codes.InvalidArgument, "conflicting vectorless database metadata")
			}
		}
		if query, ok := req.(*milvuspb.QueryRequest); ok {
			seenOffset := false
			for _, param := range query.GetQueryParams() {
				if param.GetKey() == "offset" {
					if seenOffset || param.GetValue() != "0" {
						return status.Error(codes.InvalidArgument, "unexpected vectorless query offset")
					}
					seenOffset = true
				}
			}
		}
		err := invoke(ctx, method, req, reply, cc, opts...)
		// DescribeCollection maps Schema.Name to the SDK name and discards the response database.
		if desc, ok := reply.(*milvuspb.DescribeCollectionResponse); ok && ownerName != "" && err == nil {
			expectedDB := cmp.Or(database, "default")
			db, name := desc.GetDbName(), desc.GetCollectionName()
			missing := desc.GetStatus().GetCode() == 100
			// A not-found response can omit the database or name but cannot contradict the reason.
			if missing {
				db, name = cmp.Or(db, expectedDB), cmp.Or(name, ownerName)
			}
			if (missing || merr.Ok(desc.GetStatus())) && (desc.GetStatus() == nil || name != ownerName || db != expectedDB) {
				return status.Error(codes.FailedPrecondition, "unexpected vectorless ownership response")
			}
		}
		for _, opt := range opts {
			if rejection, ok := opt.(*vectorlessRejection); ok {
				rejection.raw = nil
				if err == nil && vectorlessContextErr(ctx) == nil {
					rejection.database = cmp.Or(database, "default")
					rejection.record(req, reply)
				}
			}
		}
		return err
	})
}

func testVectorlessQueryAndSearchContract(t *testing.T, withVector bool) {
	t.Helper()
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	// Query captures have a single reader, including when an Upsert runs alongside it.
	cfg := hp.GetDefaultClientConfig()
	require.NoError(t, checkVectorlessEndpoint(cfg.Address))
	expectedDB := vectorlessDatabase(t, cfg.Address, cfg.DBName)
	cfg.DialOptions = append(cfg.DialOptions, vectorlessQueryGuard(expectedDB))
	var sent []any
	var indexReply *milvuspb.DescribeIndexResponse
	var query *milvuspb.QueryRequest
	var queryReply *milvuspb.QueryResults
	var searchRequest *milvuspb.SearchRequest
	var searchReply *milvuspb.SearchResults
	capture := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := vectorlessPairBarrier(ctx, req, opts); err != nil {
			return err
		}
		switch req.(type) {
		case *milvuspb.CancelRequestsRequest:
			if !slices.Contains(opts, client.WithRetryDisabled()) {
				return errors.New("CancelRequests requires SDK retries disabled")
			}
		case *milvuspb.DescribeIndexRequest:
			if !withVector {
				indexReply, _ = reply.(*milvuspb.DescribeIndexResponse)
			}
		case *milvuspb.SearchRequest, *milvuspb.HybridSearchRequest:
			sent = append(sent, req)
			// Keep the final response across SDK retries, including HybridSearch.
			searchReply = reply.(*milvuspb.SearchResults)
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
			searchRequest = r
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
	checkCalls := func(t *testing.T, err error, entry, field string, keys ...int64) {
		if entry == "ids" && len(keys) == 0 {
			keys = []int64{7}
		}
		t.Helper()
		calls := sent
		sent = nil
		require.NotEmpty(t, calls, "%s: missing RPC", entry)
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
				require.Equal(t, expectedDB, hybrid.GetDbName())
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
				if decimals, ok := rank["round_decimal"]; ok {
					require.Equal(t, "-1", decimals)
				}
				if offset, ok := rank["offset"]; ok {
					require.Equal(t, "0", offset)
				}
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
				require.Equal(t, expectedDB, search.GetDbName())
				if withVector {
					require.Equal(t, query.GetDbName(), search.GetDbName())
				}
			}
			require.Empty(t, req.GetPartitionNames())
			if entry == "filtered" {
				require.Equal(t, "score != 107", req.GetDsl())
			} else {
				require.Empty(t, req.GetDsl())
			}
			require.EqualValues(t, max(1, len(keys)), req.GetNq())
			if entry == "projected" {
				require.Equal(t, []string{"score"}, req.GetOutputFields())
			} else {
				require.Empty(t, req.GetOutputFields())
			}
			if entry == "filtered" || entry == "iterator" || entry == "projected" || (withVector && entry == "ids") {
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
				require.Equal(t, keys, req.GetIds().GetIntId().GetData())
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
		require.NoError(t, vectorlessContextErr(ctx), "late search rejection")
		require.Error(t, err)
		requireVectorlessCode(t, err, 1100)
		// The SDK also maps a legacy-only IllegalArgument to 1100.
		message := "collection " + name + " has no vector field, search is not supported"
		require.True(t, err != nil && vectorlessReason(err.Error(), message), "unexpected rejection")
		require.EqualValues(t, 1100, searchReply.GetStatus().GetCode())
		require.True(t, vectorlessReason(searchReply.GetStatus().GetReason(), message), "unexpected server rejection")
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
	collect := func(result client.ResultSet, actual map[int64]any, fields ...string) {
		t.Helper()
		require.NoError(t, result.Err)
		if len(fields) == 0 {
			fields = []string{"id", "score"}
		}
		if result.ResultCount == 0 {
			requireVectorlessEmpty(t, result, fields...)
			return
		}
		require.Len(t, result.Fields, len(fields))
		var vectors column.Column
		if slices.Contains(fields, "emb") {
			vectors = requireVectorlessColumn(t, result.GetColumn("emb"), entity.FieldTypeFloatVector, result.ResultCount)
		}
		keys := requireVectorlessColumn(t, result.GetColumn("id"), entity.FieldTypeInt64, result.ResultCount)
		values := requireVectorlessColumn(t, result.GetColumn("score"), entity.FieldTypeInt32, result.ResultCount)
		for row := 0; row < result.ResultCount; row++ {
			id := requireVectorlessInt(t, keys, row)
			_, duplicate := actual[id]
			require.False(t, duplicate, "duplicate primary key %d", id)
			if vectors != nil {
				requireVectorlessStoredVector(t, vectors, row, entity.FloatVector{float32(20 + id), 0})
			}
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
	// An empty result alone cannot distinguish a missing row from a misdirected read.
	checkQuery := func(expr string, timestamp uint64, sealedOnly bool, fields ...string) map[string]string {
		t.Helper()
		require.NotNil(t, query)
		require.Equal(t, name, query.GetCollectionName())
		require.Equal(t, expectedDB, query.GetDbName())
		require.Empty(t, query.GetPartitionNames())
		require.Equal(t, fields, query.GetOutputFields())
		require.Equal(t, expr, query.GetExpr())
		require.False(t, query.GetUseDefaultConsistency())
		require.Equal(t, commonpb.ConsistencyLevel_Strong, query.GetConsistencyLevel())
		require.Equal(t, timestamp, query.GetGuaranteeTimestamp())
		params := entity.KvPairsMap(query.GetQueryParams())
		require.Len(t, params, len(query.GetQueryParams()))
		if offset, ok := params["offset"]; ok {
			require.Equal(t, "0", offset)
		}

		if value, ok := params["ignore_growing"]; ok || sealedOnly {
			require.Equal(t, strconv.FormatBool(sealedOnly), value)
		}
		return params
	}
	checkRows := func(expected map[int64]any) {
		t.Helper()
		checkVectorlessCount(t, ctx, mc.Client, name, len(expected))
		get := func(probes []int64) map[int64]any {
			t.Helper()
			query = nil
			fields := []string{"id", "score"}
			if withVector && len(expected) > 0 {
				fields = append(fields, "emb")
			}
			rows, err := mc.Get(ctx, client.NewQueryOption(name).WithIDs(column.NewColumnInt64("id", probes)).
				WithOutputFields(fields...).WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			require.NotNil(t, query)
			require.Equal(t, name, query.GetCollectionName())
			require.Equal(t, fields, query.GetOutputFields())
			actual := make(map[int64]any)
			collect(rows, actual, fields...)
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
		query = nil
		iterator, err := mc.QueryIterator(ctx, client.NewQueryIteratorOption(name).
			WithOutputFields("id", "score").WithBatchSize(512).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkPage := func(expr string, timestamp uint64) {
			t.Helper()
			params := checkQuery(expr, timestamp, false, "id", "score")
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
	query = nil
	growing, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == "+strconv.Itoa(rowCount)).
		WithOutputFields("id", "score").WithIgnoreGrowing(true).WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	checkQuery("id == "+strconv.Itoa(rowCount), 0, true, "id", "score")
	sealedWitness := make(map[int64]any)
	collect(growing, sealedWitness)
	require.Empty(t, sealedWitness, "sealed query included the unflushed witness")
	verifyRows := func() {
		t.Helper()
		checkRows(expected)
		query = nil
		rows, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("score >= 105 && score < 110").
			WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkQuery("score >= 105 && score < 110", 0, false, "id", "score")
		require.NoError(t, rows.Err)
		require.Equal(t, 5, rows.ResultCount)
		require.Len(t, rows.Fields, 2)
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
		require.Len(t, point.Fields, 2)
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
			params := checkQuery("", 0, true, "id", "score")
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
	rejectIDs := func(keys []int64, field, reason string) {
		t.Helper()
		limit := 1
		if withVector {
			limit = 3
		}
		opt := client.NewSearchByIDsOption(name, limit, column.NewColumnInt64("id", slices.Clone(keys)))
		if withVector {
			opt.WithConsistencyLevel(entity.ClStrong)
		}
		if field != "" {
			opt.WithANNSField(field)
		}
		_, err := mc.Search(ctx, opt)
		checkCalls(t, err, "ids", field, keys...)
		require.NoError(t, vectorlessContextErr(ctx), "late SearchByIDs rejection")
		requireVectorlessCode(t, err, 1100)
		require.True(t, err != nil && vectorlessReason(err.Error(), reason), "unexpected rejection")
		require.EqualValues(t, 1100, searchReply.GetStatus().GetCode())
		require.True(t, vectorlessReason(searchReply.GetStatus().GetReason(), reason), "unexpected server rejection")
	}
	const duplicateIDs = "duplicate IDs found in search request"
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
			filtered, err := mc.Search(ctx, client.NewSearchOption(name, 1, []entity.Vector{entity.FloatVector{27.25, 0}}).WithFilter("score != 107").WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err, stage)
			checkCalls(t, err, "filtered", "")
			require.Len(t, filtered, 1)
			require.NoError(t, filtered[0].Err)
			require.Equal(t, 1, filtered[0].ResultCount)
			requireVectorlessIDs(t, filtered[0].IDs, []int64{8})
			require.Equal(t, []float32{0.5625}, filtered[0].Scores)
		}
		checkIDs := func(field string) {
			t.Helper()
			// An ID echo alone cannot prove retrieval. Both equidistant neighbors must follow.
			hits, err := mc.Search(ctx, client.NewSearchByIDsOption(name, 3, column.NewColumnInt64("id", []int64{7})).WithANNSField(field).WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			checkCalls(t, err, "ids", field)
			require.Len(t, hits, 1)
			require.NoError(t, hits[0].Err)
			require.Equal(t, 3, hits[0].ResultCount)
			neighbors := requireVectorlessColumn(t, hits[0].IDs, entity.FieldTypeInt64, 3)
			require.Equal(t, int64(7), requireVectorlessInt(t, neighbors, 0))
			require.ElementsMatch(t, []int64{6, 8}, []int64{requireVectorlessInt(t, neighbors, 1), requireVectorlessInt(t, neighbors, 2)})
			require.Equal(t, []float32{0, 1, 1}, hits[0].Scores)
		}
		checkIDs("")
		checkIDs("emb")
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
		hits, err := mc.HybridSearch(ctx, client.NewHybridSearchOption(name, 3, ann).WithReranker(client.NewRRFReranker().WithK(10)).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkCalls(t, err, "hybrid", "emb")
		require.Len(t, hits, 1)
		require.NoError(t, hits[0].Err)
		require.Equal(t, 3, hits[0].ResultCount)
		requireVectorlessIDs(t, hits[0].IDs, rankedIDs)
		require.InDeltaSlice(t, []float32{1.0 / 11, 1.0 / 12, 1.0 / 13}, hits[0].Scores, 1e-8)
		// Search groups must follow the input IDs even when the internal query sorts its rows.
		groups, err := mc.Search(ctx, client.NewSearchByIDsOption(name, 3, column.NewColumnInt64("id", []int64{7, 0})).WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		checkCalls(t, err, "ids", "", 7, 0)
		require.Len(t, groups, 2)
		for _, group := range groups {
			require.NoError(t, group.Err)
			require.Equal(t, 3, group.ResultCount)
		}
		first := requireVectorlessColumn(t, groups[0].IDs, entity.FieldTypeInt64, 3)
		require.Equal(t, int64(7), requireVectorlessInt(t, first, 0))
		require.ElementsMatch(t, []int64{6, 8}, []int64{requireVectorlessInt(t, first, 1), requireVectorlessInt(t, first, 2)})
		require.Equal(t, []float32{0, 1, 1}, groups[0].Scores)
		requireVectorlessIDs(t, groups[1].IDs, []int64{0, 1, 2})
		require.Equal(t, []float32{0, 1, 4}, groups[1].Scores)

		rejectIDs([]int64{7, 7}, "", duplicateIDs)
		rejectIDs([]int64{7}, "score", "field (score) to search is not of vector data type")
		rejectIDs([]int64{7, 99999}, "score", "field (score) to search is not of vector data type")
		rejectIDs([]int64{7, 99999}, "", "missing IDs = [99999]")
		second := entity.NewField().WithName("alternate").WithDataType(entity.FieldTypeFloatVector).WithDim(2).WithNullable(true)
		require.NoError(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(name, second), client.WithRetryTransportDisabled()))
		after, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
		require.NoError(t, err)
		require.Equal(t, vectorID, strconv.FormatInt(after.ID, 10))
		require.Len(t, after.Schema.Fields, 4)
		require.Equal(t, "alternate", after.Schema.Fields[3].Name)
		require.Equal(t, entity.FieldTypeFloatVector, after.Schema.Fields[3].DataType)
		rejectIDs([]int64{7}, "", "multiple vector fields exist, please specify anns_field in search_params")
		// Duplicate IDs take precedence over both ambiguous and absent vector fields.
		rejectIDs([]int64{7, 7}, "", duplicateIDs)
		checkRows(expected)
		current, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
		require.NoError(t, err)
		require.Equal(t, after.ID, current.ID)
		require.True(t, reflect.DeepEqual(after.Schema, current.Schema), "rejected searches changed collection schema")
		return
	}
	rejectIDs([]int64{7, 7}, "", duplicateIDs)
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
	query = nil
	snapshot := vectorlessConcurrentUpsert(t, ctx, mc.Client, name, len(expected)+1)
	snapshotParams := checkQuery("id >= 0", 0, false, "id", "score")
	require.Equal(t, strconv.Itoa(len(expected)+1), snapshotParams["limit"])
	concurrent := make(map[int64]any)
	collect(snapshot, concurrent)
	after := maps.Clone(expected)
	after[7] = int64(42)
	if !maps.Equal(expected, concurrent) {
		require.Equal(t, after, concurrent, "Strong Query must return one complete snapshot")
	}
	query = nil
	updated, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 7 && score == 42").WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	checkQuery("id == 7 && score == 42", 0, false, "id")
	require.NoError(t, updated.Err)
	require.Equal(t, 1, updated.ResultCount)
	require.Len(t, updated.Fields, 1)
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
			query = nil
			res, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter(filter).WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
			require.NoError(t, err)
			checkQuery(filter, 0, false, "id")
			require.NoError(t, res.Err)
			require.Equal(t, len(wantIDs), res.ResultCount, "filter %s", filter)
			if len(wantIDs) == 0 {
				requireVectorlessEmpty(t, res, "id")
				return
			}
			require.Len(t, res.Fields, 1)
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
	query = nil
	deleted, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 7").WithOutputFields("id").WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err)
	checkQuery("id == 7", 0, false, "id")
	require.NoError(t, deleted.Err)
	require.Zero(t, deleted.ResultCount)
	requireVectorlessEmpty(t, deleted, "id")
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
		// Raw Query explicitly names the default database even when the SDK configuration is empty.
		db := cmp.Or(expectedDB, "default")
		workerCfg.DialOptions = append(workerCfg.DialOptions, vectorlessQueryGuard(db))
		worker, err := client.New(ctx, workerCfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, worker.Close(ctx)) }()
		require.Equal(t, db, cmp.Or(workerCfg.DBName, "default"))
		user := workerCfg.Username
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
	vectorlessPairKey struct{}
	vectorlessPairRPC struct {
		barrier        chan struct{}
		started        atomic.Bool
		sends          atomic.Int32
		sent, received time.Time
	}
)

// Rendezvous after schema lookup and request construction. A schema retry
// must not reissue the mutation, even if transport retries are disabled.
func vectorlessPairBarrier(ctx context.Context, req any, opts []grpc.CallOption) error {
	switch req.(type) {
	case *milvuspb.QueryRequest, *milvuspb.UpsertRequest:
		if call, ok := ctx.Value(vectorlessPairKey{}).(*vectorlessPairRPC); ok {
			if !slices.Contains(opts, client.WithRetryDisabled()) {
				return errors.New("concurrent Upsert and Query require SDK retries disabled")
			}
			if call.started.Swap(true) {
				return errors.New("unexpected retry during concurrent Upsert and Query")
			}
			select {
			case call.barrier <- struct{}{}:
			case <-call.barrier:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func vectorlessConcurrentUpsert(t *testing.T, parent context.Context, mc *client.Client, name string, limit int) client.ResultSet {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	barrier := make(chan struct{})
	read, write := &vectorlessPairRPC{barrier: barrier}, &vectorlessPairRPC{barrier: barrier}
	var rows client.ResultSet
	var readErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		rows, readErr = mc.Query(context.WithValue(ctx, vectorlessPairKey{}, read), client.NewQueryOption(name).WithFilter("id >= 0").WithLimit(limit).WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong), client.WithRetryDisabled())
		if readErr != nil {
			cancel()
		}
	})
	upsert, err := mc.Upsert(context.WithValue(ctx, vectorlessPairKey{}, write), client.NewColumnBasedInsertOption(name, column.NewColumnInt64("id", []int64{7}), column.NewColumnInt32("score", []int32{42})), client.WithRetryDisabled())
	if err != nil {
		cancel()
	}
	wg.Wait()
	require.NoError(t, errors.Join(err, readErr))
	require.NoError(t, vectorlessContextErr(ctx))
	require.EqualValues(t, 1, upsert.UpsertCount)
	requireVectorlessIDs(t, upsert.IDs, []int64{7})
	for _, call := range []*vectorlessPairRPC{read, write} {
		require.EqualValues(t, 1, call.sends.Load())
		require.False(t, call.sent.IsZero())
		require.True(t, call.sent.Before(call.received))
	}
	require.True(t, read.sent.Before(write.received) && write.sent.Before(read.received), "Upsert and Query RPCs did not overlap")
	return rows
}

type vectorlessCancelStats struct{}

func (vectorlessCancelStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (vectorlessCancelStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (vectorlessCancelStats) HandleConn(context.Context, stats.ConnStats) {}
func (vectorlessCancelStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if call, ok := ctx.Value(vectorlessPairKey{}).(*vectorlessPairRPC); ok {
		switch e := event.(type) {
		case *stats.OutPayload:
			switch e.Payload.(type) {
			case *milvuspb.UpsertRequest, *milvuspb.QueryRequest:
				call.sends.Add(1)
				call.sent = e.SentTime
			}
		case *stats.InPayload:
			switch e.Payload.(type) {
			case *milvuspb.MutationResult, *milvuspb.QueryResults:
				call.received = e.RecvTime
			}
		}
	}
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

func cancelVectorlessOnce(ctx context.Context, mc *client.Client, option client.CancelRequestsOption) (*client.CancelRequestsResult, error) {
	return mc.CancelRequests(ctx, option, client.WithRetryDisabled())
}

func requireVectorlessCancelRetryBoundary(t *testing.T, parent context.Context) {
	t.Helper()
	var sends atomic.Int32
	listener := bufconn.Listen(64 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(_ context.Context, req any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		if info.FullMethod != milvuspb.MilvusService_CancelRequests_FullMethodName {
			return nil, status.Error(codes.Unimplemented, "unexpected RPC")
		}
		if sends.Add(1) == 1 {
			if req.(*milvuspb.CancelRequestsRequest).GetRequestIds()[0] == "cancel-rate-probe" {
				return &milvuspb.CancelRequestsResponse{Status: &commonpb.Status{Code: 8, ErrorCode: commonpb.ErrorCode_RateLimit, Reason: "cancel probe limited"}}, nil
			}
			return nil, status.Error(codes.Unavailable, "first cancellation reply lost")
		}
		return &milvuspb.CancelRequestsResponse{Status: &commonpb.Status{}}, nil
	}))
	milvuspb.RegisterMilvusServiceServer(server, &milvuspb.UnimplementedMilvusServiceServer{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	defer func() {
		server.Stop()
		_ = listener.Close()
		<-done
	}()
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	mc, err := client.New(ctx, &client.ClientConfig{
		Address:         "localhost:19530",
		DisableConn:     true,
		TelemetryConfig: &client.TelemetryConfig{Enabled: false},
		RetryRateLimit:  &client.RetryRateLimitOption{MaxRetry: 2},
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		})},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, mc.Close(ctx)) }()

	for _, id := range []string{"cancel-replay-probe", "cancel-rate-probe"} {
		option := client.NewCancelRequestsOption(id)
		sends.Store(0)
		result, err := cancelVectorlessOnce(ctx, mc, option)
		require.EqualValues(t, 1, sends.Load(), id)
		require.Nil(t, result)
		if id == "cancel-rate-probe" {
			require.ErrorContains(t, err, "cancel probe limited")
		} else {
			require.Equal(t, codes.Unavailable, status.Code(err))
		}
		sends.Store(0)
		result, err = mc.CancelRequests(ctx, option)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.EqualValues(t, 2, sends.Load(), id)
	}
}

// TC-L1-11. A future MVCC barrier holds only these two reads. Use the raw
// Query RPC because the high-level SDK replaces the guarantee timestamp.
func (seenIDs vectorlessCancelHistory) requireScalarQueryCancel(t *testing.T, parent context.Context, manager *client.Client, worker milvuspb.MilvusServiceClient, db, name, user string, loseReply bool) {
	t.Helper()
	if loseReply {
		requireVectorlessCancelRetryBoundary(t, parent)
	}
	ctx, stop := context.WithTimeout(parent, 25*time.Second)
	// Query has no NQ and these requests omit limit, so TopK must also be zero.
	exprs := [2]string{"id == 1", "id == 2"}
	type outcome struct {
		rows *milvuspb.QueryResults
		err  error
	}
	var results [2]outcome
	finished := make(chan int, 2)
	var wg sync.WaitGroup
	defer func() {
		// An assertion in List or Cancel can abort before requirePending reads
		// both results. Join before inspecting any remaining worker errors.
		stop()
		wg.Wait()
		if t.Failed() {
			close(finished)
			for i := range finished {
				err := merr.CheckRPCCall(results[i].rows, results[i].err)
				if status.Code(err) == codes.Canceled {
					t.Logf("Query %s canceled (possibly by teardown): grpc=%s code=%d", exprs[i], status.Code(err), merr.Code(err))
				} else if err != nil {
					t.Logf("Query %s returned during failed cancellation test: grpc=%s code=%d", exprs[i], status.Code(err), merr.Code(err))
				}
			}
		}
	}()
	clock, err := worker.AllocTimestamp(ctx, &milvuspb.AllocTimestampRequest{}, client.WithRetryDisabled())
	require.NoError(t, merr.CheckRPCCall(clock, err))
	require.Positive(t, clock.GetTimestamp())
	barrier := tsoutil.AddPhysicalDurationOnTs(clock.GetTimestamp(), 8*time.Second)
	traces := [2]string{client.NewClientRequestID(), client.NewClientRequestID()}
	require.NotEmpty(t, traces[0])
	require.NotEmpty(t, traces[1])
	require.NotEqual(t, traces[0], traces[1])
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
		// A normal completion must not hide a sibling RPC error already queued.
		completed := false
		for {
			select {
			case i := <-finished:
				completed = true
				if err := merr.CheckRPCCall(results[i].rows, results[i].err); err != nil {
					t.Errorf("Query %s failed before cancellation: grpc=%s code=%d", exprs[i], status.Code(err), merr.Code(err))
				} else {
					t.Errorf("Query %s completed before cancellation", exprs[i])
				}
			default:
				if completed {
					t.FailNow()
				}
				return
			}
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
			require.Zero(t, r.NQ)
			require.Zero(t, r.TopK)
			require.Nil(t, pair[i])
			require.True(t, slices.Equal([]string{db, name, user, "Query", exprs[i]}, []string{r.DBName, r.CollectionName, r.User, r.Type, r.Expr}), "request identity mismatch")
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
				require.True(t, prev.ClientAddr == r.ClientAddr, "client address mismatch")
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
		// A pending request must stay visible once its owning proxy has reported it.
		for i, prev := range previous {
			if prev != nil && answered[prev.ProxyID] {
				require.NotNil(t, pair[i], "pending query %s disappeared from proxy %d", prev.ID, prev.ProxyID)
			}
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
	// WithUser tests the owner filter on this connection. Restricted callers
	// can be denied before the registry applies the filter.
	other := "other_" + strings.ToLower(rand.Text()[:8])
	require.NotEqual(t, user, other)
	denied := func(err error, op string) {
		t.Helper()
		require.NotEmpty(t, user)
		require.EqualValues(t, 1401, client.ErrorCode(err))
		message, _, _ := strings.Cut(err.Error(), ":")
		require.True(t, message == "Privilege"+op+" is needed to act on requests of user "+other, "%s denial message mismatch", op)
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
	rejected, err := cancelVectorlessOnce(probe, manager, client.NewCancelRequestsOption(target.ID).WithUser(other).WithReason(reason+"_wrong_user"))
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
	requirePending()
	answered := proxies(current.NodeResults)
	require.Len(t, current.Requests, 2)
	seen := map[string]bool{}
	for _, r := range current.Requests {
		require.False(t, seen[r.ID])
		seen[r.ID] = true
		i := slices.Index(traces[:], r.TraceID)
		require.GreaterOrEqual(t, i, 0)
		require.True(t, answered[r.ProxyID] && r.Cancellable)
		require.Zero(t, r.NQ)
		require.Zero(t, r.TopK)
		require.Equal(t, pair[i].ProxyID, r.ProxyID)
		require.Equal(t, pair[i].StartTime, r.StartTime)
		require.True(t, pair[i].ClientAddr == r.ClientAddr, "client address mismatch")
		checkTasks(i, r.ProxyID, r.TaskIDs)
		require.True(t, slices.Equal([]string{pair[i].ID, db, name, user, "Query", exprs[i], "Running"}, []string{r.ID, r.DBName, r.CollectionName, r.User, r.Type, r.Expr, r.State}), "request identity mismatch")
	}
	cancelOnce := func(r *entity.RunningRequest) *client.CancelRequestsResult {
		t.Helper()
		call, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		result, err := cancelVectorlessOnce(call, manager, client.NewCancelRequestsOption(r.ID).WithUser(user).WithReason(reason))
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
		result, err := cancelVectorlessOnce(call, manager, client.NewCancelRequestsOption(target.ID).WithUser(user).WithReason(reason))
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
		require.Zero(t, got.Nq)
		require.Zero(t, got.Topk)
		require.True(t, slices.Equal([]string{target.ID, db, name, user, "Query", exprs[0], traces[0], "Running"}, []string{got.RequestId, got.DbName, got.CollectionName, got.User, got.Type, got.Expr, got.TraceId, got.State}), "request identity mismatch")
		require.True(t, got.Cancellable)
		require.Equal(t, target.ProxyID, got.ProxyId)
		require.Equal(t, target.StartTime.UnixMilli(), got.StartTimeMs)
		require.True(t, target.ClientAddr == got.ClientAddr, "client address mismatch")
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
		require.Zero(t, got.NQ)
		require.Zero(t, got.TopK)
		require.True(t, slices.Equal([]string{target.ID, db, name, user, "Query", exprs[0], traces[0], "Running"}, []string{got.ID, got.DBName, got.CollectionName, got.User, got.Type, got.Expr, got.TraceID, got.State}), "request identity mismatch")
		require.True(t, got.Cancellable)
		require.Equal(t, target.ProxyID, got.ProxyID)
		require.Equal(t, target.StartTime, got.StartTime)
		require.True(t, target.ClientAddr == got.ClientAddr, "client address mismatch")
		checkTasks(0, got.ProxyID, got.TaskIDs)
	}
	wg.Wait()
	require.NoError(t, vectorlessContextErr(ctx))
	require.NoError(t, results[0].err)
	canceled := results[0].rows.GetStatus()
	require.EqualValues(t, 3002, canceled.GetCode())
	prefix, _, _ := strings.Cut(canceled.GetReason(), ": ")
	require.True(t, reason == prefix, "cancellation reason mismatch")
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

type vectorlessManual struct {
	name    string
	l0      bool
	sources []int64
}

func (opt vectorlessManual) Request() *milvuspb.ManualCompactionRequest {
	return &milvuspb.ManualCompactionRequest{CollectionName: opt.name, L0Compaction: opt.l0, SegmentIds: opt.sources}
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
	pinMixInputs bool
	jobs, plans  map[int64]bool
}

func (history vectorlessMergeHistory) requireVectorlessMerge(t *testing.T, parent context.Context, mc *client.Client, name string, cid int64, l0 bool, observation *vectorlessObservation, ready func(context.Context), expectedRows ...int64) func() {
	t.Helper()
	// Budget one PK publication window per Mix, even if sorting replaces an input.
	const pkWindow = 20 * time.Second
	budget := 90 * time.Second
	if !l0 {
		budget += pkWindow
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	servingSegments := func(ctx context.Context, partition int64) map[int64]*entity.QuerySegmentInfo {
		t.Helper()
		loaded, err := mc.ListQuerySegments(ctx, client.NewListQuerySegmentsOption(name))
		require.NoError(t, err)
		require.NoError(t, vectorlessContextErr(ctx), "serving segment read exceeded the deadline")
		serving := make(map[int64]*entity.QuerySegmentInfo)
		for _, s := range loaded {
			if s.State == commonpb.SegmentState_Sealed {
				require.Equal(t, cid, s.CollectionID)
				require.Equal(t, partition, s.PartitionID)
				require.NotContains(t, serving, s.SegmentID)
				serving[s.SegmentID] = s
			}
		}
		return serving
	}
	sourcesServed := func(ctx context.Context, partition int64, current map[int64]vectorlessSource) bool {
		serving := servingSegments(ctx, partition)
		if len(serving) != len(current) {
			return false
		}
		for id, input := range current {
			rows, ok := serving[id]
			if !ok {
				return false
			}
			require.Equal(t, input.rows, rows.NumRows, "serving segment %d", id)
			require.Equal(t, input.sorted, rows.IsSorted, "serving segment %d", id)
		}
		return true
	}
	retryingMix := false
	segments := func(ctx context.Context, selecting bool) []*milvuspb.PersistentSegmentInfo {
		var previous map[int64]vectorlessSource
		var stableSince time.Time
		for {
			pause := 200 * time.Millisecond
			resp, err := mc.GetService().GetPersistentSegmentInfo(ctx, client.NewGetPersistentSegmentInfoOption(name).Request())
			require.NoError(t, err)
			require.NoError(t, vectorlessContextErr(ctx), "persistent segment read exceeded the deadline")
			require.NotNil(t, resp.GetStatus())
			// Proxy resolves IDs and reads metadata separately. Sorting can retire an ID between reads.
			missing := resp.GetStatus().GetCode() == merr.Code(merr.ErrSegmentNotFound)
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
						if sourcesServed(ctx, pid, current) {
							stableSince = time.Now()
							if observation != nil && maps.Equal(observation.inputs, current) {
								stableSince = observation.since
							}
							ready(ctx)
							previous = current
						}
					} else if sorted || retryingMix || time.Since(stableSince) >= pkWindow {
						// Only the plan proves admission of unsorted inputs via the private PK index.
						if sourcesServed(ctx, pid, current) {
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
		option = vectorlessManual{name: name, l0: true}
		kind = commonpb.CompactionType_CompactionTypeLevel0Delete
		level = "L0"
	}
	var sources []int64
	var partition int64
	var channel string
	afterDelete := observation != nil && !l0
	inputs := segments(ctx, true)
	unsorted := false
	for _, s := range inputs {
		unsorted = unsorted || !s.GetIsSorted()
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
	// Explicit IDs prevent a partial Mix when only one private PK index is ready.
	// After field drop even sorted segments can be replaced by a schema rewrite.
	pin := history.pinMixInputs && !l0 && (unsorted || afterDelete)
	retryDelay := time.Second
	var job int64
	for {
		if pin {
			option = vectorlessManual{name: name, sources: slices.Clone(sources)}
		}
		require.NoError(t, vectorlessContextErr(ctx))
		var err error
		job, err = mc.Compact(ctx, option, client.WithRetryDisabled())
		require.NoError(t, vectorlessContextErr(ctx), "compaction submission exceeded the deadline")
		if err == nil {
			break
		}
		// Only this exact candidate rejection precedes all plan creation.
		if !pin || job != 0 || client.ErrorCode(err) != merr.Code(merr.ErrServiceInternal) ||
			err.Error() != "not all segment ids provided could be compacted: service internal error" {
			require.NoError(t, err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err(), err)
		case <-time.After(retryDelay):
		}
		retryDelay = min(5*time.Second, 2*retryDelay)
		retryingMix = true
		prior := vectorlessParents{
			ids: slices.Sorted(slices.Values(sources)), partition: partition, channel: channel,
			segments: make(map[int64]*milvuspb.PersistentSegmentInfo),
		}
		for _, input := range inputs {
			prior.segments[input.GetSegmentID()] = input
		}
		next := segments(ctx, true)
		// The observed generation can skip intermediate Bump or Sort outputs.
		// Resolve the entire history before issuing another mutation.
		rewriteCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		observed := make(map[int64]entity.CompactionPlan)
		for {
			current := make(map[int64]*milvuspb.PersistentSegmentInfo)
			for _, seg := range next {
				current[seg.GetSegmentID()] = seg
			}
			if len(observed) > 0 || !slices.Equal(prior.ids, slices.Sorted(maps.Keys(current))) {
				tasks, err := mc.ListCompactionTasks(rewriteCtx, client.NewListCompactionTasksOption(name))
				require.NoError(t, err)
				require.NoError(t, vectorlessContextErr(rewriteCtx))
				require.True(t, vectorlessObservePlans(observed, tasks.Plans))
			}
			plans := vectorlessPlanHistory(observed)
			plans = slices.DeleteFunc(plans, func(p *entity.CompactionPlan) bool {
				kind := commonpb.CompactionType(p.Type)
				return kind != commonpb.CompactionType_CompactionTypeSort && kind != commonpb.CompactionType_CompactionTypeBumpSchemaVersion
			})
			if _, roots := prior.mixLineage(cid, plans, current); roots != nil {
				stop()
				for i, seg := range next {
					id := seg.GetSegmentID()
					require.Len(t, roots[id], 1)
					parent := prior.segments[roots[id][0]]
					require.Equal(t, parent.GetNumRows(), seg.GetNumRows())
					if id == parent.GetSegmentID() {
						require.Equal(t, parent.GetIsSorted(), seg.GetIsSorted())
						require.ElementsMatch(t, parent.GetCompactionFrom(), seg.GetCompactionFrom())
					}
					sources[i] = id
				}
				inputs = next
				break
			}
			select {
			case <-rewriteCtx.Done():
				t.Fatalf("unconfirmed input rewrite from %v: %v", prior.ids, rewriteCtx.Err())
			case <-time.After(200 * time.Millisecond):
			}
			next = segments(rewriteCtx, true)
		}
	}
	require.Positive(t, job)
	require.NotContains(t, history.jobs, job)
	history.jobs[job] = true
	for {
		// The SDK enum alone treats failed and timed-out plans as Completed.
		resp, err := mc.GetService().GetCompactionState(ctx, client.NewGetCompactionStateOption(job).Request())
		require.NoError(t, err)
		require.NoError(t, vectorlessContextErr(ctx), "compaction state read exceeded the deadline")
		require.NotNil(t, resp.GetStatus())
		require.Zero(t, resp.GetStatus().GetCode())
		require.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
		require.Zero(t, resp.GetFailedPlanNo(), "job %d", job)
		require.Zero(t, resp.GetTimeoutPlanNo(), "job %d", job)
		if resp.GetState() == commonpb.CompactionState_Completed {
			require.Zero(t, resp.GetExecutingPlanNo(), "job %d", job)
			require.EqualValues(t, 1, resp.GetCompletedPlanNo(), "job %d", job)
			break
		}
		require.Equal(t, commonpb.CompactionState_Executing, resp.GetState())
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
	require.True(t, p.FailureReason == "", "unexpected compaction failure reason")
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
		var published *milvuspb.PersistentSegmentInfo
		verify := func() {
			ctx, cancel := context.WithTimeout(parent, 60*time.Second)
			defer cancel()
			var target *milvuspb.PersistentSegmentInfo
			observed := make(map[int64]entity.CompactionPlan)
			for {
				serving := servingSegments(ctx, partition)
				if len(serving) == 1 {
					for id, rows := range serving {
						if slices.Contains(sources, id) {
							continue
						}
						after := segments(ctx, false)
						if len(after) == 1 && after[0].GetSegmentID() == id {
							target = after[0]
							require.Equal(t, target.GetNumRows(), rows.NumRows, "serving segment %d", id)
							require.Equal(t, target.GetIsSorted(), rows.IsSorted, "serving segment %d", id)
						}
					}
					if target != nil {
						if published == nil {
							break
						}
						// A second rewrite can retire the just-sampled output before the plan read.
						// Keep successful plans, but refresh both segment views on the next poll.
						tasks, err := mc.ListCompactionTasks(ctx, client.NewListCompactionTasksOption(name))
						require.NoError(t, err)
						require.NoError(t, vectorlessContextErr(ctx))
						var rewrites []*entity.CompactionPlan
						for _, task := range tasks.Plans {
							switch commonpb.CompactionType(task.Type) {
							case commonpb.CompactionType_CompactionTypeSort, commonpb.CompactionType_CompactionTypeBumpSchemaVersion:
								rewrites = append(rewrites, task)
							}
						}
						require.True(t, vectorlessObservePlans(observed, rewrites))
						previous := published.GetSegmentID()
						prior := vectorlessParents{ids: []int64{previous}, channel: channel, partition: partition, segments: map[int64]*milvuspb.PersistentSegmentInfo{previous: published}}
						if _, roots := prior.mixLineage(cid, vectorlessPlanHistory(observed), map[int64]*milvuspb.PersistentSegmentInfo{target.GetSegmentID(): target}); roots != nil {
							break
						}
						target = nil
					}
				}
				select {
				case <-ctx.Done():
					t.Fatalf("sealed segments %v, want Mix target %d or a verified successor: %v", serving, p.Target, ctx.Err())
				case <-time.After(200 * time.Millisecond):
				}
			}
			require.Equal(t, partition, target.GetPartitionID())
			require.Equal(t, channel, target.GetInsertChannel())
			require.Equal(t, "L1", target.GetLevel().String())
			require.Equal(t, "Flushed", target.GetState().String())
			rows := int64(2)
			if len(expectedRows) > 0 {
				rows = expectedRows[0]
			}
			require.Equal(t, rows, target.GetNumRows())
			id := target.GetSegmentID()
			if published != nil {
				if id == published.GetSegmentID() {
					require.ElementsMatch(t, published.GetCompactionFrom(), target.GetCompactionFrom())
					require.Equal(t, published.GetIsSorted(), target.GetIsSorted())
				}
				return
			}
			published = target
			direct := id == p.Target && len(target.GetCompactionFrom()) == len(sources)
			if direct {
				require.ElementsMatch(t, sources, target.GetCompactionFrom())
				// mergeSplit cannot label unsorted input as sorted without a separate Sort.
				for _, input := range inputs {
					if !input.GetIsSorted() {
						require.False(t, target.GetIsSorted())
					}
				}
			} else {
				require.True(t, target.GetIsSorted())
				require.Len(t, target.GetCompactionFrom(), 1)
				if id != p.Target {
					require.Equal(t, p.Target, target.GetCompactionFrom()[0])
				}
			}
			// A grouped Sort shares the Mix target. Its immediate parent must not be flattened.
			parents := vectorlessParents{ids: slices.Sorted(slices.Values(sources)), channel: channel, partition: partition}
			current := map[int64]*milvuspb.PersistentSegmentInfo{id: target}
			sortCtx, stop := context.WithTimeout(ctx, 10*time.Second)
			defer stop()
			for {
				tasks, err := mc.ListCompactionTasks(sortCtx, client.NewListCompactionTasksOption(name))
				require.NoError(t, err)
				require.NoError(t, vectorlessContextErr(sortCtx))
				var sorts []*entity.CompactionPlan
				owners := make(map[int64]int64)
				for _, source := range sources {
					owners[source] = p.PlanID
				}
				for _, task := range tasks.Plans {
					if task.FailureReason == "" &&
						(task.State == entity.CompactionTaskState(commonpb.CompactionTaskState_CompactionTaskStateCompleted) ||
							task.State == entity.CompactionTaskState(commonpb.CompactionTaskState_CompactionTaskStateCleaned)) {
						for _, source := range task.Sources {
							if !slices.Contains(task.Targets, source) && len(task.Targets) > 0 {
								if owner, found := owners[source]; found {
									require.Equal(t, owner, task.PlanID, "segment %d retired twice", source)
								}
								owners[source] = task.PlanID
							}
						}
					}
					if commonpb.CompactionType(task.Type) == commonpb.CompactionType_CompactionTypeSort && slices.Contains(task.Targets, id) {
						sorts = append(sorts, task)
					}
				}
				if direct {
					require.Empty(t, sorts, "a sorted successor must identify its immediate parent")
					return
				}
				require.LessOrEqual(t, len(sorts), 1)
				if len(sorts) == 1 && (commonpb.CompactionTaskState(sorts[0].State) != commonpb.CompactionTaskState_CompactionTaskStateMetaSaved || sorts[0].FailureReason != "") {
					lineage, _ := parents.mixLineage(cid, append(sorts, p), current)
					require.Equal(t, []*entity.CompactionPlan{p}, lineage)
					break
				}
				select {
				case <-sortCtx.Done():
					t.Fatalf("missing completed Sort %d -> %d: %v", target.GetCompactionFrom()[0], id, sortCtx.Err())
				case <-time.After(200 * time.Millisecond):
				}
			}
		}
		verify()
		return verify
	}
	return nil
}

func requireDroppedVectorProjection(t *testing.T, ctx context.Context, mc *client.Client, name string, id int64) {
	t.Helper()
	expr := fmt.Sprintf("id == %d", id)
	var projection vectorlessRejection
	_, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter(expr).WithOutputFields("emb").WithConsistencyLevel(entity.ClStrong), &projection)
	projection.check(t, err, "Query", name, 1100)
	query := projection.request.(*milvuspb.QueryRequest)
	require.Equal(t, expr, query.GetExpr())
	require.Equal(t, []string{"emb"}, query.GetOutputFields())
	require.False(t, query.GetUseDefaultConsistency())
	require.Equal(t, commonpb.ConsistencyLevel_Strong, query.GetConsistencyLevel())
	require.Zero(t, query.GetGuaranteeTimestamp())
	require.True(t, regexp.MustCompile(`\bfield emb not exist\b`).MatchString(err.Error()), "expected dropped-field rejection")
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
		{name: "duplicate_bad_dim", field: "score", kind: entity.FieldTypeFloatVector, dim: 1, reason: `duplicated field name score\b`},
		{name: "missing", field: "emb", kind: entity.FieldTypeFloatVector, dim: 0, reason: `vector field must have dimension specified, field name = emb\b`},
		{name: "small", field: "emb", kind: entity.FieldTypeFloatVector, dim: 1, reason: `invalid dimension: 1\. should be in range 2 ~ [1-9][0-9]*\b`},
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
			var rejectedRequest *milvuspb.SearchRequest
			var rejectedReply *milvuspb.SearchResults
			var searchDB string
			if mc == nil {
				cfg := hp.GetDefaultClientConfig()
				searchDB = vectorlessDatabase(t, cfg.Address, cfg.DBName)
				cfg.DialOptions = append(cfg.DialOptions, vectorlessQueryGuard(searchDB))
				if online {
					capture := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
						if search, ok := req.(*milvuspb.SearchRequest); ok {
							rejectedRequest, rejectedReply = search, reply.(*milvuspb.SearchResults)
						}
						return invoke(ctx, method, req, reply, cc, opts...)
					}
					cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainUnaryInterceptor(capture))
				}
				conn, err := base.NewMilvusClient(ctx, cfg)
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
			checkSearchRequest := func(req *milvuspb.SearchRequest, field string, topK int, vectors [][]byte, outputs ...string) {
				t.Helper()
				require.Equal(t, name, req.GetCollectionName())
				require.Equal(t, searchDB, req.GetDbName())
				require.False(t, req.GetUseDefaultConsistency())
				require.Equal(t, commonpb.ConsistencyLevel_Strong, req.GetConsistencyLevel())
				require.Zero(t, req.GetGuaranteeTimestamp())
				require.EqualValues(t, len(vectors), req.GetNq())
				require.True(t, slices.Equal(outputs, req.GetOutputFields()), "unexpected search projection")
				require.Empty(t, req.GetDsl())
				require.Empty(t, req.GetPartitionNames())
				var group commonpb.PlaceholderGroup
				require.NoError(t, proto.Unmarshal(req.GetPlaceholderGroup(), &group))
				require.Len(t, group.Placeholders, 1)
				probe := group.Placeholders[0]
				require.Equal(t, "$0", probe.GetTag())
				switch tc.kind {
				case entity.FieldTypeFloatVector:
					require.Equal(t, commonpb.PlaceholderType_FloatVector, probe.GetType())
				case entity.FieldTypeBinaryVector:
					require.Equal(t, commonpb.PlaceholderType_BinaryVector, probe.GetType())
				case entity.FieldTypeSparseVector:
					require.Equal(t, commonpb.PlaceholderType_SparseFloatVector, probe.GetType())
				}
				require.Equal(t, vectors, probe.GetValues())
				params := entity.KvPairsMap(req.GetSearchParams())
				require.Len(t, params, len(req.GetSearchParams()))
				require.Equal(t, field, params["anns_field"])
				require.Equal(t, strconv.Itoa(topK), params["topk"])
				require.Equal(t, "0", params["offset"])
				require.Equal(t, "false", params["ignore_growing"])
				require.Empty(t, params["metric_type"])
				require.JSONEq(t, "{}", params["params"])
			}
			rejectSearch := func(field string, code int32, message string) {
				t.Helper()
				expected := [][]byte{slices.Clone(tc.probe.Serialize())}
				option := client.NewSearchOption(name, 1, []entity.Vector{tc.probe}).WithConsistencyLevel(entity.ClStrong)
				if field != "" {
					option.WithANNSField(field)
				}
				rejectedRequest, rejectedReply = nil, nil
				_, err := mc.Search(ctx, option)
				require.NoError(t, vectorlessContextErr(ctx), "late search rejection")
				require.True(t, err != nil && vectorlessReason(err.Error(), message), "unexpected rejection")
				requireVectorlessCode(t, err, code)
				checkSearchRequest(rejectedRequest, field, 1, expected)
				require.Equal(t, code, rejectedReply.GetStatus().GetCode())
				require.True(t, vectorlessReason(rejectedReply.GetStatus().GetReason(), message), "unexpected server rejection")
			}
			noVector := "collection " + name + " has no vector field, search is not supported"
			if online {
				rejectSearch("", 1100, noVector)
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
			history := vectorlessMergeHistory{pinMixInputs: true, jobs: map[int64]bool{}, plans: map[int64]bool{}}
			if online {
				require.NoError(t, mc.AlterCollectionProperties(ctx, client.NewAlterCollectionPropertiesOption(name).WithProperty("collection.autocompaction.enabled", false), client.WithRetryTransportDisabled()))
				flush()
				insert(0, 41)
				flush()
			}
			field := entity.NewField().WithName(tc.field).WithDataType(tc.kind).WithNullable(true)
			if tc.dim > 0 {
				field.WithDim(tc.dim)
			}
			var addReply vectorlessRejection
			e := mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(name, field), client.WithRetryTransportDisabled(), &addReply)
			if rejection {
				addReply.check(t, e, "AddCollectionField", name, 1100)
				addReply.checkAddedField(t, tc.field, tc.kind, tc.dim)
				require.True(t, regexp.MustCompile(`\b`+tc.reason).MatchString(e.Error()), "unexpected rejection")
			} else {
				require.NoError(t, e)
			}
			after, e := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
			require.NoError(t, e)
			require.Equal(t, before.ID, after.ID)
			if rejection {
				require.Equal(t, name, after.Name)
				require.Equal(t, before.ConsistencyLevel, after.ConsistencyLevel)
				require.True(t, reflect.DeepEqual(before.Schema, after.Schema), "rejected field changed collection schema")
				requireVectorlessUnindexed(t, ctx, mc.Client, name)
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
				if online {
					old, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 0").WithOutputFields(output...).WithConsistencyLevel(entity.ClStrong))
					require.NoError(t, err)
					require.NoError(t, old.Err)
					require.Equal(t, 1, old.ResultCount)
					require.Len(t, old.Fields, len(output))
					requireVectorlessIDs(t, old.GetColumn("id"), []int64{0})
					require.EqualValues(t, 41, requireVectorlessInt(t, requireVectorlessColumn(t, old.GetColumn("score"), entity.FieldTypeInt32, 1), 0))
					null, err := requireVectorlessColumn(t, old.GetColumn("emb"), tc.kind, 1).IsNull(0)
					require.NoError(t, err)
					require.True(t, null)
				}
				result, e := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 1 && score == 42").WithOutputFields(output...).WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, e)
				require.NoError(t, result.Err)
				require.Equal(t, 1, result.ResultCount)
				require.Len(t, result.Fields, len(output))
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
			if online {
				requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateLoaded)
				rejectSearch("emb", 2027, "field index of the field: emb is not loaded")
				// No definition on emb means no physical vector build to wait for.
				history.requireVectorlessMerge(t, ctx, mc.Client, name, before.ID, false, nil, func(ctx context.Context) {
					requireVectorlessIndexRows(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), scoreIndexID, 2)
				})
				checkVectorlessCount(t, ctx, mc.Client, name, 2)
				checkOld()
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
			// BinaryVector.Serialize returns its backing slice. Freeze both probes before the SDK sees them.
			expectedProbes := [][]byte{slices.Clone(probes[0].Serialize()), slices.Clone(probes[1].Serialize())}
			total := 2
			if online {
				total++
			}
			var verifyVectorMix func()
			for _, secondPass := range []bool{false, true} {
				if secondPass && online {
					flush()
					verifyVectorMix = history.requireVectorlessMerge(t, ctx, mc.Client, name, before.ID, false, nil, func(ctx context.Context) {
						requireVectorlessIndexRows(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), scoreIndexID, 3)
						requireVectorlessIndexRows(t, ctx, mc.Client, name, "emb", tc.idx, vectorIndexID, 3)
					}, 3)
				} else if secondPass {
					releaseVectorlessCollection(t, ctx, mc, name)
					loadVectorlessCollection(t, ctx, mc, name)
					reloaded, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(name))
					require.NoError(t, err)
					require.Equal(t, after.ID, reloaded.ID)
					require.Equal(t, after.Schema.Fields, reloaded.Schema.Fields)
					requireVectorlessIndex(t, ctx, mc.Client, name, "emb", tc.idx, vectorIndexID)
					slices.Reverse(probes)
					slices.Reverse(expectedProbes)
					slices.Reverse(wantScores)
				}
				checkVectorlessCount(t, ctx, mc.Client, name, total)
				option := client.NewSearchOption(name, 2, probes).
					WithANNSField("emb").WithOutputFields("score").WithConsistencyLevel(entity.ClStrong)
				ready, cancel := context.WithTimeout(ctx, 120*time.Second)
				defer cancel()
				var attempt vectorlessRejection
				hits, e := mc.Search(ready, option, &attempt)
				var pending interface{ Code() int32 }
				for !secondPass && errors.As(e, &pending) && pending.Code() == 2027 && vectorlessContextErr(ready) == nil {
					attempt.check(t, e, "Search", name, 2027)
					checkSearchRequest(attempt.request.(*milvuspb.SearchRequest), "emb", 2, expectedProbes, "score")
					require.True(t, e != nil && vectorlessReason(e.Error(), "field index of the field: emb is not loaded"), "unexpected rejection")
					select {
					case <-ready.Done():
						t.Fatalf("search readiness expired: %v", vectorlessContextErr(ready))
					case <-time.After(200 * time.Millisecond):
					}
					require.NoError(t, vectorlessContextErr(ready), "search readiness expired before retry")
					attempt = vectorlessRejection{}
					hits, e = mc.Search(ready, option, &attempt)
				}
				require.NoError(t, e)
				require.NoError(t, vectorlessContextErr(ready), "search observation exceeded the deadline")
				require.Equal(t, "Search", attempt.operation)
				checkSearchRequest(attempt.request.(*milvuspb.SearchRequest), "emb", 2, expectedProbes, "score")
				require.Len(t, hits, len(wantScores))
				for i, hit := range hits {
					require.NoError(t, hit.Err)
					require.Equal(t, 1, hit.ResultCount, "secondPass=%t query=%d", secondPass, i)
					requireVectorlessIDs(t, hit.IDs, []int64{2})
					require.Len(t, hit.Fields, 1)
					scores := requireVectorlessColumn(t, hit.GetColumn("score"), entity.FieldTypeInt32, 1)
					require.Equal(t, int64(43), requireVectorlessInt(t, scores, 0))
					require.Equal(t, []float32{wantScores[i]}, hit.Scores, "secondPass=%t query=%d", secondPass, i)
				}
				// Scores alone cannot prove that Query returns the vector that was written.
				row, err := mc.Query(ctx, client.NewQueryOption(name).WithFilter("id == 2").
					WithOutputFields("id", "emb").WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, err)
				require.NoError(t, row.Err)
				require.Equal(t, 1, row.ResultCount)
				require.Len(t, row.Fields, 2)
				requireVectorlessIDs(t, row.GetColumn("id"), []int64{2})
				col := requireVectorlessColumn(t, row.GetColumn("emb"), tc.kind, 1)
				switch tc.kind {
				case entity.FieldTypeFloatVector:
					requireVectorlessStoredVector(t, col, 0, entity.FloatVector{1, 0, 0, 0})
				case entity.FieldTypeBinaryVector:
					requireVectorlessStoredVector(t, col, 0, entity.BinaryVector{1})
				case entity.FieldTypeSparseVector:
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
				rows, err := mc.Query(ctx, client.NewQueryOption(name).WithLimit(4).WithOutputFields("id", "score").WithConsistencyLevel(entity.ClStrong))
				require.NoError(t, err)
				require.NoError(t, rows.Err)
				require.Equal(t, 3, rows.ResultCount)
				require.Len(t, rows.Fields, 2)
				ids := requireVectorlessColumn(t, rows.GetColumn("id"), entity.FieldTypeInt64, rows.ResultCount)
				scores := requireVectorlessColumn(t, rows.GetColumn("score"), entity.FieldTypeInt32, rows.ResultCount)
				actual := map[int64]int64{}
				for i := 0; i < rows.ResultCount; i++ {
					id := requireVectorlessInt(t, ids, i)
					value := requireVectorlessInt(t, scores, i)
					actual[id] = value
				}
				require.Equal(t, map[int64]int64{0: 41, 1: 42, 2: 43}, actual)
				requireDroppedVectorProjection(t, ctx, mc.Client, name, 2)
			}
			verifyDropped()
			releaseVectorlessCollection(t, ctx, mc, name)
			loadVectorlessCollection(t, ctx, mc, name)
			verifyDropped()
			verifyVectorMix()
			insert(3, 44)
			flush()
			removed, err := mc.Delete(ctx, client.NewDeleteOption(name).WithExpr("id == 3"), client.WithRetryTransportDisabled())
			require.NoError(t, err)
			require.EqualValues(t, 1, removed.DeleteCount)
			flush()
			var observed vectorlessObservation
			history.requireVectorlessMerge(t, ctx, mc.Client, name, before.ID, true, &observed, nil)
			verifyMix := history.requireVectorlessMerge(t, ctx, mc.Client, name, before.ID, false, &observed, func(ctx context.Context) {
				requireVectorlessIndexRows(t, ctx, mc.Client, name, "score", index.NewInvertedIndex(), scoreIndexID, 4)
			}, 3)
			verifyDropped()
			releaseVectorlessCollection(t, ctx, mc, name)
			loadVectorlessCollection(t, ctx, mc, name)
			verifyDropped()
			verifyMix()
		})
	}
}

// Generate BM25 on insert. Historical backfill requires an existing populated table.
func TestVectorlessGeneratedBM25(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	// The SDK keeps function and binding IDs private. Capture them before schema conversion.
	var described *milvuspb.DescribeCollectionResponse
	var sent []*milvuspb.SearchRequest
	cfg := hp.GetDefaultClientConfig()
	require.NoError(t, checkVectorlessEndpoint(cfg.Address))
	expectedDB := vectorlessDatabase(t, cfg.Address, cfg.DBName)
	cfg.DialOptions = append(cfg.DialOptions, vectorlessQueryGuard(expectedDB))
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
		require.True(t, schema.Description == coll.Schema.Description, "foreign collection %s", name)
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
	var unindexed vectorlessRejection
	_, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(name), client.WithRetryTransportDisabled(), &unindexed)
	unindexed.check(t, err, "LoadCollection", name, 700)
	require.True(t, err != nil && vectorlessReason(err.Error(), "index not found[collection="+name+"]"), "unexpected rejection")
	require.Equal(t, identity, checkSchema())
	requireVectorlessUnindexed(t, ctx, mc.Client, name)
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
	scalar, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "id", index.NewInvertedIndex()), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.NoError(t, scalar.Await(ctx))
	scalarIndexID := requireVectorlessIndex(t, ctx, mc.Client, name, "id", index.NewInvertedIndex(), 0)
	var scalarOnly vectorlessRejection
	_, err = mc.LoadCollection(ctx, client.NewLoadCollectionOption(name), client.WithRetryTransportDisabled(), &scalarOnly)
	scalarOnly.check(t, err, "LoadCollection", name, 1100)
	require.True(t, err != nil && vectorlessReason(err.Error(), "there is no vector index on field: [generated], please create index firstly"), "unexpected rejection")
	require.Equal(t, identity, checkSchema())
	indexes, err := mc.ListIndexes(ctx, client.NewListIndexOption(name))
	require.NoError(t, err)
	require.Equal(t, []string{"id"}, indexes)
	requireVectorlessIndex(t, ctx, mc.Client, name, "id", index.NewInvertedIndex(), scalarIndexID)
	requireVectorlessLoadState(t, ctx, mc.Client, name, entity.LoadStateNotLoad)
	build, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(name, "generated", index.NewSparseInvertedIndex(entity.BM25, 0)), client.WithRetryTransportDisabled())
	require.NoError(t, err)
	require.NoError(t, build.Await(ctx))
	generatedIndexID := requireVectorlessIndex(t, ctx, mc.Client, name, "generated", index.NewSparseInvertedIndex(entity.BM25, 0), 0)
	docs := []string{"snow snow code", "code code snow"}
	terms := []string{"snow", "code"}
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
		probes := []entity.Vector{entity.Text(terms[order[0]]), entity.Text(terms[order[1]])}
		sent = nil
		groups, err := mc.Search(ctx, client.NewSearchOption(name, 2, probes).WithANNSField("generated").
			WithOutputFields("doc").WithConsistencyLevel(entity.ClStrong).WithSearchParam("metric_type", "BM25"))
		require.NoError(t, err)
		require.NotEmpty(t, sent)
		for _, rpc := range sent {
			require.Equal(t, name, rpc.GetCollectionName())
			require.Equal(t, expectedDB, rpc.GetDbName())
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
			require.Equal(t, "false", params["ignore_growing"])
			require.Equal(t, "2", params["topk"])
			require.Equal(t, "0", params["offset"])
			require.JSONEq(t, "{}", params["params"])
			var group commonpb.PlaceholderGroup
			require.NoError(t, proto.Unmarshal(rpc.GetPlaceholderGroup(), &group))
			require.Len(t, group.Placeholders, 1)
			probe := group.Placeholders[0]
			require.Equal(t, "$0", probe.GetTag())
			require.Equal(t, commonpb.PlaceholderType_VarChar, probe.GetType())
			require.Equal(t, [][]byte{[]byte(terms[order[0]]), []byte(terms[order[1]])}, probe.GetValues())
		}
		require.Len(t, groups, len(order))
		for i, want := range order {
			group := groups[i]
			require.NoError(t, group.Err)
			require.Equal(t, 2, group.ResultCount)
			require.Len(t, group.Fields, 1)
			require.Len(t, group.Scores, 2)
			require.Greater(t, group.Scores[0], group.Scores[1])
			requireVectorlessIDs(t, group.IDs, []int64{int64(want + 1), int64(2 - want)})
			col := requireVectorlessColumn(t, group.GetColumn("doc"), entity.FieldTypeVarChar, 2)
			for rank, idx := range []int{want, 1 - want} {
				score := float64(group.Scores[rank])
				require.False(t, math.IsNaN(score) || math.IsInf(score, 0))
				require.Positive(t, score)
				null, err := col.IsNull(rank)
				require.NoError(t, err)
				require.False(t, null)
				doc, err := col.GetAsString(rank)
				require.NoError(t, err)
				require.Equal(t, docs[idx], doc)
			}
		}
	}
}

type vectorlessParents struct {
	segments  map[int64]*milvuspb.PersistentSegmentInfo
	ids       []int64
	channel   string
	partition int64
}

func vectorlessObservePlans(history map[int64]entity.CompactionPlan, plans []*entity.CompactionPlan) bool {
	seen := make(map[int64]bool, len(plans))
	const completed = entity.CompactionTaskState(commonpb.CompactionTaskState_CompactionTaskStateCompleted)
	const cleaned = entity.CompactionTaskState(commonpb.CompactionTaskState_CompactionTaskStateCleaned)
	for _, p := range plans {
		if p == nil || seen[p.PlanID] {
			return false
		}
		seen[p.PlanID] = true
		next := *p
		next.Sources = slices.Clone(p.Sources)
		next.Targets = slices.Clone(p.Targets)
		slices.Sort(next.Sources)
		slices.Sort(next.Targets)
		if old, ok := history[p.PlanID]; ok {
			if old.TriggerID != p.TriggerID || old.CollectionID != p.CollectionID || old.PartitionID != p.PartitionID || old.Channel != p.Channel || old.Type != p.Type || !slices.Equal(old.Sources, next.Sources) {
				return false
			}
			if old.FailureReason == "" && (old.State == completed || old.State == cleaned) {
				if (p.State != old.State && p.State != cleaned) || p.FailureReason != "" || old.Target != p.Target || !slices.Equal(old.Targets, next.Targets) {
					return false
				}
			}
		}
		history[p.PlanID] = next
	}
	return true
}

func vectorlessPlanHistory(history map[int64]entity.CompactionPlan) []*entity.CompactionPlan {
	observed := make([]*entity.CompactionPlan, 0, len(history))
	for _, id := range slices.Sorted(maps.Keys(history)) {
		plan := history[id]
		observed = append(observed, &plan)
	}
	return observed
}

func (g vectorlessParents) mixLineage(cid int64, plans []*entity.CompactionPlan, current map[int64]*milvuspb.PersistentSegmentInfo) ([]*entity.CompactionPlan, map[int64][]int64) {
	seen := make(map[int64]bool, len(plans))
	sortedFrom := make(map[int64]int64)
	retired := make(map[int64]bool)
	completed := make([]*entity.CompactionPlan, 0, len(plans))
	for _, p := range plans {
		if seen[p.PlanID] {
			return nil, nil
		}
		seen[p.PlanID] = true
		state := commonpb.CompactionTaskState(p.State)
		if p.CollectionID != cid || p.PartitionID != g.partition || p.Channel != g.channel ||
			p.PlanID <= 0 || p.TriggerID <= 0 || p.FailureReason != "" ||
			(state != commonpb.CompactionTaskState_CompactionTaskStateCompleted && state != commonpb.CompactionTaskState_CompactionTaskStateCleaned) ||
			len(p.Targets) != 1 || p.Target != p.Targets[0] || p.Target <= 0 || len(p.Sources) == 0 {
			continue
		}
		switch commonpb.CompactionType(p.Type) {
		case commonpb.CompactionType_CompactionTypeSort:
			if len(p.Sources) != 1 || p.Sources[0] <= 0 || p.Sources[0] == p.Target || sortedFrom[p.Target] != 0 {
				return nil, nil
			}
			sortedFrom[p.Target] = p.Sources[0]
		case commonpb.CompactionType_CompactionTypeBumpSchemaVersion:
			if len(p.Sources) != 1 || p.Sources[0] <= 0 {
				return nil, nil
			}
			if p.Sources[0] == p.Target {
				continue
			}
		case commonpb.CompactionType_CompactionTypeMix:
		default:
			continue
		}
		// Both views may still contain a previous Mix output after its successor completed.
		for _, source := range p.Sources {
			if source != p.Target {
				if current[source] != nil || retired[source] {
					return nil, nil
				}
				retired[source] = true
			}
		}
		completed = append(completed, p)
	}
	producers := map[int64]*entity.CompactionPlan{}
	roots := map[int64][]int64{}
	ordering := make(map[int64]bool)
	for _, id := range g.ids {
		roots[id] = []int64{id}
		if seg := g.segments[id]; seg != nil {
			ordering[id] = seg.GetIsSorted()
		}
	}
	for {
		before := len(roots)
		for _, p := range completed {
			if roots[p.Target] != nil {
				continue
			}
			var ancestors []int64
			for _, id := range p.Sources {
				if roots[id] == nil {
					ancestors = nil
					break
				}
				ancestors = append(ancestors, roots[id]...)
			}
			if len(ancestors) == 0 {
				continue
			}
			if source, sorted := sortedFrom[p.Target]; sorted {
				if ordering[source] {
					return nil, nil
				}
				ordering[p.Target] = true
			} else if commonpb.CompactionType(p.Type) == commonpb.CompactionType_CompactionTypeBumpSchemaVersion {
				if value, ok := ordering[p.Sources[0]]; ok {
					ordering[p.Target] = value
				}
			} else {
				for _, source := range p.Sources {
					if value, known := ordering[source]; known && !value {
						ordering[p.Target] = false
					}
				}
			}
			if s := current[p.Target]; s != nil {
				if value, ok := ordering[p.Target]; ok && s.GetIsSorted() != value {
					return nil, nil
				}
				// Group publication reports the final Sort ID on Mix too. The segment
				// itself records only its immediate input.
				direct := p.Sources
				if source, sorted := sortedFrom[p.Target]; sorted {
					if commonpb.CompactionType(p.Type) == commonpb.CompactionType_CompactionTypeMix && roots[source] != nil {
						return nil, nil
					}
					direct = []int64{source}
				}
				if !slices.Equal(slices.Sorted(slices.Values(direct)), slices.Sorted(slices.Values(s.GetCompactionFrom()))) {
					return nil, nil
				}
			}
			roots[p.Target] = ancestors
			producers[p.Target] = p
		}
		if len(roots) == before {
			break
		}
	}
	var covered []int64
	for id, segment := range current {
		if len(roots[id]) == 0 || segment.GetInsertChannel() != g.channel || segment.GetPartitionID() != g.partition {
			return nil, nil
		}
		covered = append(covered, roots[id]...)
	}
	slices.Sort(covered)
	if !slices.Equal(covered, g.ids) {
		return nil, nil
	}
	// Only require traces for the Mix plans that produced this serving generation.
	// A valid unchanged or Sort-only reload has an empty lineage. Invalid snapshots return nil.
	lineage := make([]*entity.CompactionPlan, 0)
	pending := slices.Collect(maps.Keys(current))
	for len(pending) > 0 {
		id := pending[0]
		pending = pending[1:]
		if p := producers[id]; p != nil {
			if commonpb.CompactionType(p.Type) == commonpb.CompactionType_CompactionTypeMix {
				lineage = append(lineage, p)
			}
			pending = append(pending, p.Sources...)
		}
	}
	return lineage, roots
}
