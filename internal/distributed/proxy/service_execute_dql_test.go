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

package grpcproxy

import (
	"context"
	"crypto/rand"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type executeDQLTestProxy struct {
	types.ProxyComponent
	cache       proxy.Cache
	limiter     types.Limiter
	search      proxy.ExecuteDQLExecute
	run         func(context.Context, proxy.ExecuteDQLOptions, []proxy.ExecuteDQLPrepare, proxy.ExecuteDQLExecute) ([]*milvuspb.DQLResult, error)
	batchCalls  atomic.Int32
	searchCalls atomic.Int32
}

func (p *executeDQLTestProxy) GetMetaCache() proxy.Cache {
	return p.cache
}

func (p *executeDQLTestProxy) GetRateLimiter() (types.Limiter, error) {
	return p.limiter, nil
}

func (p *executeDQLTestProxy) Search(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
	p.searchCalls.Add(1)
	if p.search != nil {
		return p.search(ctx, req)
	}
	return &milvuspb.SearchResults{Status: merr.Success()}, nil
}

func (p *executeDQLTestProxy) RunExecuteDQL(ctx context.Context, options proxy.ExecuteDQLOptions, items []proxy.ExecuteDQLPrepare, execute proxy.ExecuteDQLExecute) ([]*milvuspb.DQLResult, error) {
	p.batchCalls.Add(1)
	if p.run == nil {
		return nil, merr.WrapErrServiceInternalMsg("unexpected batch admission")
	}
	return p.run(ctx, options, items, execute)
}

type executeDQLTestLimiter struct {
	types.Limiter
	check func(int64, map[int64][]int64, internalpb.RateType, int) error
}

func (l executeDQLTestLimiter) Check(dbID int64, collections map[int64][]int64, kind internalpb.RateType, nq int) error {
	return l.check(dbID, collections, kind, nq)
}

type executeDQLTestHook struct {
	hookutil.DefaultHook
	apiKey      string
	username    string
	authCalls   chan time.Time
	searchCalls chan string
	before      func(any)
	after       func(context.Context, any, error) error
}

func (h *executeDQLTestHook) VerifyAPIKey(key string) (string, error) {
	h.authCalls <- time.Now()
	if key != h.apiKey {
		return "", merr.ErrNeedAuthenticate
	}
	return h.username, nil
}

func (h *executeDQLTestHook) Before(ctx context.Context, req any, method string) (context.Context, error) {
	h.searchCalls <- method
	if h.before != nil {
		h.before(req)
	}
	return ctx, nil
}

func (h *executeDQLTestHook) After(ctx context.Context, resp any, err error, _ string) error {
	if h.after != nil {
		return h.after(ctx, resp, err)
	}
	return nil
}

func newExecuteDQLTestClient(t *testing.T, server *grpc.Server) milvuspb.MilvusServiceClient {
	t.Helper()
	accesslog.InitAccessLogger(paramtable.Get())
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return milvuspb.NewMilvusServiceClient(conn)
}

func startExecuteDQLTestProxy(t *testing.T, component types.ProxyComponent) milvuspb.MilvusServiceClient {
	t.Helper()
	server := &Server{
		ctx:             t.Context(),
		proxy:           component,
		listenerManager: &listenerManager{portShareMode: true},
	}
	started := make(chan error, 1)
	server.wg.Add(1)
	server.startExternalGrpc(started)
	require.NoError(t, <-started)
	return newExecuteDQLTestClient(t, server.grpcExternalServer)
}

func executeDQLSearchRequest(search *milvuspb.SearchRequest) *milvuspb.DQLRequest {
	return &milvuspb.DQLRequest{Request: &milvuspb.DQLRequest_Search{Search: search}}
}

func executeDQLSearchRequests(searches ...*milvuspb.SearchRequest) []*milvuspb.DQLRequest {
	requests := make([]*milvuspb.DQLRequest, len(searches))
	for i, search := range searches {
		requests[i] = executeDQLSearchRequest(search)
	}
	return requests
}

func TestExecuteDQLGRPCRejectsInvalidBatch(t *testing.T) {
	proxy.Params.Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "false")
	t.Cleanup(func() { proxy.Params.Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key) })
	component := &executeDQLTestProxy{cache: proxy.InitEmptyMetaCacheForTest()}
	client := startExecuteDQLTestProxy(t, component)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	response, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(response.GetStatus()), merr.ErrParameterMissing)
	require.Empty(t, response.GetResults())

	response, err = client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		Requests:  executeDQLSearchRequests(&milvuspb.SearchRequest{CollectionName: "papers"}),
		TimeoutMs: proto.Int64(-1),
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(response.GetStatus()), merr.ErrParameterInvalid)
	require.Empty(t, response.GetResults())
	future := &milvuspb.DQLRequest{}
	require.NoError(t, proto.Unmarshal([]byte{0x12, 0x00}, future)) // An unknown length-delimited operation in field 2.
	valid := executeDQLSearchRequest(&milvuspb.SearchRequest{CollectionName: "papers"})
	for _, tc := range []struct {
		name string
		item *milvuspb.DQLRequest
	}{
		{"nil", nil},
		{"unset", &milvuspb.DQLRequest{}},
		{"unknown", future},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &milvuspb.ExecuteDQLRequest{Requests: []*milvuspb.DQLRequest{valid, tc.item}}
			// Exercise both a nil pointer at the server boundary and the wire
			// form, where gRPC decodes nil repeated messages as empty messages.
			server := &Server{proxy: component, executeDQLExecute: component.Search}
			for _, execute := range []func(context.Context, *milvuspb.ExecuteDQLRequest) (*milvuspb.ExecuteDQLResponse, error){
				server.ExecuteDQL,
				func(ctx context.Context, req *milvuspb.ExecuteDQLRequest) (*milvuspb.ExecuteDQLResponse, error) {
					return client.ExecuteDQL(ctx, req)
				},
			} {
				response, err := execute(ctx, req)
				require.NoError(t, err)
				require.ErrorIs(t, merr.Error(response.GetStatus()), merr.ErrParameterInvalid)
				require.Contains(t, response.GetStatus().GetReason(), "requests[1]")
				require.Empty(t, response.GetResults())
			}
		})
	}
	require.Zero(t, component.batchCalls.Load())
	require.Zero(t, component.searchCalls.Load())
}

func TestExecuteDQLGRPCRejectsBatchLimits(t *testing.T) {
	params := paramtable.Get()
	for _, key := range []string{params.CommonCfg.AuthorizationEnabled.Key, params.QuotaConfig.QuotaAndLimitsEnabled.Key} {
		require.NoError(t, params.Save(key, "false"))
		t.Cleanup(func() { require.NoError(t, params.Reset(key)) })
	}
	cache := proxy.InitEmptyMetaCacheForTest()
	cache.SeedDBInfoForTest(util.DefaultDBName, &metacache.DatabaseInfo{DBID: 1})
	cache.SeedCollectionForTest(util.DefaultDBName, "papers", 2)
	runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
	result := &milvuspb.SearchResults{Status: merr.Success(), CollectionName: strings.Repeat("x", 128)}
	component := &executeDQLTestProxy{
		cache:   cache,
		run:     runner.RunExecuteDQL,
		limiter: executeDQLTestLimiter{check: func(int64, map[int64][]int64, internalpb.RateType, int) error { return nil }},
		search: func(context.Context, *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			return result, nil
		},
	}
	client := startExecuteDQLTestProxy(t, component)
	request := &milvuspb.SearchRequest{
		CollectionName: "papers",
		SearchInput: &milvuspb.SearchRequest_Ids{
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
		},
	}
	batchKey, previous := params.ProxyCfg.MaxTaskNum.Key, params.ProxyCfg.MaxTaskNum.GetValue()
	require.NoError(t, params.Save(batchKey, "2"))
	t.Cleanup(func() { require.NoError(t, params.Save(batchKey, previous)) })
	requests := make([]*milvuspb.DQLRequest, 3)
	for i := range requests {
		requests[i] = executeDQLSearchRequest(request)
	}
	checkLimit := func(requests []*milvuspb.DQLRequest, setting string) {
		t.Helper()
		response, err := client.ExecuteDQL(t.Context(), &milvuspb.ExecuteDQLRequest{Requests: requests})
		require.NoError(t, err)
		require.EqualValues(t, 1102, response.GetStatus().GetCode())
		require.False(t, response.GetStatus().GetRetriable())
		require.Equal(t, "true", response.GetStatus().GetExtraInfo()[merr.InputErrorFlagKey])
		require.Contains(t, response.GetStatus().GetReason(), setting)
		require.Empty(t, response.GetResults())
	}
	checkLimit(requests, "proxy.maxTaskNum")
	require.Zero(t, component.batchCalls.Load())
	require.Zero(t, component.searchCalls.Load())

	size := proto.Size(&milvuspb.ExecuteDQLResponse{Status: merr.Success(), Results: []*milvuspb.DQLResult{
		{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: result}},
	}})
	outputKey := params.QuotaConfig.MaxOutputSize.Key
	require.NoError(t, params.Save(outputKey, strconv.Itoa(size-1)))
	t.Cleanup(func() { require.NoError(t, params.Reset(outputKey)) })
	checkLimit(requests[:1], outputKey)
	require.EqualValues(t, 1, component.searchCalls.Load())

	require.NoError(t, params.Reset(outputKey))
	sendKey := params.ProxyGrpcServerCfg.ServerMaxSendSize.Key
	require.NoError(t, params.Save(sendKey, strconv.Itoa(size-1)))
	t.Cleanup(func() { require.NoError(t, params.Reset(sendKey)) })
	checkLimit(requests[:1], sendKey)
	require.EqualValues(t, 2, component.searchCalls.Load())
}

func TestExecuteDQLGRPCRejectsInvalidIdentity(t *testing.T) {
	proxy.Params.Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true")
	t.Cleanup(func() { proxy.Params.Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key) })
	component := &executeDQLTestProxy{cache: proxy.InitEmptyMetaCacheForTest()}
	client := startExecuteDQLTestProxy(t, component)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(util.HeaderAuthorize, "!"))

	response, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		Requests: executeDQLSearchRequests(&milvuspb.SearchRequest{CollectionName: "papers"}),
	})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Nil(t, response)
	require.Zero(t, component.batchCalls.Load())
	require.Zero(t, component.searchCalls.Load())
}

func TestExecuteDQLGRPCSearchEntry(t *testing.T) {
	require.NoError(t, proxy.Params.Save(proxy.Params.CommonCfg.AuthorizationEnabled.Key, "true"))
	t.Cleanup(func() { require.NoError(t, proxy.Params.Reset(proxy.Params.CommonCfg.AuthorizationEnabled.Key)) })
	regexpKey := proxy.Params.ProxyCfg.PartitionNameRegexp.Key
	require.NoError(t, proxy.Params.Save(regexpKey, "true"))
	t.Cleanup(func() { require.NoError(t, proxy.Params.Reset(regexpKey)) })
	quotaKey := proxy.Params.QuotaConfig.QuotaAndLimitsEnabled.Key
	require.NoError(t, proxy.Params.Save(quotaKey, "true"))
	t.Cleanup(func() { require.NoError(t, proxy.Params.Reset(quotaKey)) })
	const username = "grpc_execute_dql_reader"
	const role = "grpc_execute_dql_role"
	const collection = "papers"
	apiKey := rand.Text()
	cache := proxy.InitEmptyMetaCacheForTest()
	policy := privilege.GetPrivilegeCache()
	require.NoError(t, policy.RefreshPolicyInfo(t.Context(), typeutil.CacheOp{
		OpType: typeutil.CacheAddUserToRole,
		OpKey:  funcutil.EncodeUserRoleCache(username, role),
	}))
	for i, db := range []string{"header_db", "explicit_db", "denied_db"} {
		cache.SeedDBInfoForTest(db, &metacache.DatabaseInfo{DBID: int64(i + 11)})
		cache.SeedCollectionForTest(db, collection, int64(i+101))
		cache.SeedPartitionCacheForTest(int64(i+101), []*metacache.PartitionInfo{
			{Name: "part_a", PartitionID: int64(i + 1001)},
			{Name: "other", PartitionID: int64(i + 2001)},
		}, false)
		if db != "denied_db" {
			require.NoError(t, policy.RefreshPolicyInfo(t.Context(), typeutil.CacheOp{
				OpType: typeutil.CacheGrantPrivilege,
				OpKey:  funcutil.PolicyForPrivilege(role, commonpb.ObjectType_Collection.String(), collection, commonpb.ObjectPrivilege_PrivilegeSearch.String(), db),
			}))
		}
	}
	previousHook := hookutil.GetHook()
	hook := &executeDQLTestHook{apiKey: apiKey, username: username, authCalls: make(chan time.Time, 8), searchCalls: make(chan string, 8)}
	hookutil.SetTestHook(hook)
	t.Cleanup(func() { hookutil.SetTestHook(previousHook) })

	type charge struct {
		db          int64
		collections map[int64][]int64
		nq          int
	}
	charges := make(chan charge, 4)
	searchAccess := make(chan any, 4)
	batchOptions := make(chan proxy.ExecuteDQLOptions, 1)
	component := &executeDQLTestProxy{
		cache: cache,
		limiter: executeDQLTestLimiter{check: func(db int64, collections map[int64][]int64, kind internalpb.RateType, nq int) error {
			assert.Equal(t, internalpb.RateType_DQLSearch, kind)
			charges <- charge{db, collections, nq}
			return nil
		}},
		search: func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			assert.Equal(t, []string{req.GetDbName()}, metadata.ValueFromIncomingContext(ctx, util.HeaderDBName))
			assert.Equal(t, []string{apiKey}, metadata.ValueFromIncomingContext(ctx, util.HeaderToken))
			assert.Equal(t, username, proxy.GetCurUserFromContextOrDefault(ctx))
			assert.ElementsMatch(t, []string{role, util.RolePublic}, ctx.Value(proxy.RBACRoleContextKey))
			searchAccess <- ctx.Value(accesslog.AccessKey{})
			return &milvuspb.SearchResults{
				Status: merr.Success(), CollectionName: req.GetCollectionName(), SessionTs: 1234,
				Results: &schemapb.SearchResultData{NumQueries: req.GetNq(), Topks: make([]int64, req.GetNq())},
			}, nil
		},
		run: func(ctx context.Context, options proxy.ExecuteDQLOptions, items []proxy.ExecuteDQLPrepare, execute proxy.ExecuteDQLExecute) ([]*milvuspb.DQLResult, error) {
			batchOptions <- options
			results := make([]*milvuspb.DQLResult, len(items))
			for i, prepare := range items {
				itemCtx := metrics.WithIndependentRPCStats(ctx)
				request, err := prepare(itemCtx)
				if err != nil {
					results[i] = &milvuspb.DQLResult{Status: merr.Status(err)}
					continue
				}
				result, err := execute(itemCtx, request)
				if err != nil {
					if request.GetDbName() != "denied_db" || status.Code(err) != codes.PermissionDenied {
						return nil, err
					}
					results[i] = &milvuspb.DQLResult{Status: merr.Status(merr.ErrPrivilegeNotPermitted)}
					continue
				}
				results[i] = &milvuspb.DQLResult{Status: result.GetStatus()}
				if merr.Ok(result.GetStatus()) {
					results[i].Result = &milvuspb.DQLResult_Search{Search: result}
				}
			}
			assert.Equal(t, []string{"header_db"}, metadata.ValueFromIncomingContext(ctx, util.HeaderDBName))
			return results, nil
		},
	}
	client := startExecuteDQLTestProxy(t, component)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(util.HeaderAuthorize, crypto.Base64Encode(apiKey), util.HeaderDBName, "header_db"))
	placeholder, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{{0, 0, 0, 0}, {0, 0, 0, 0}},
	}}})
	require.NoError(t, err)
	vectorInput := &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder}
	const budget = 500 * time.Millisecond
	batchMetric := metrics.ProxyFunctionCall.WithLabelValues(
		paramtable.GetStringNodeID(), "ExecuteDQL", metrics.SuccessLabel, metrics.CauseNA, "", "", "",
	)
	beforeBatchMetric := testutil.ToFloat64(batchMetric)
	beforeCall := time.Now()
	response, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		MaxConcurrency: 2,
		TimeoutMs:      proto.Int64(budget.Milliseconds()),
		Requests: executeDQLSearchRequests([]*milvuspb.SearchRequest{
			{CollectionName: collection, PartitionNames: []string{"part_.*"}, SearchInput: vectorInput},
			// The three IDs determine quota even if the client declares a stale NQ.
			{DbName: "explicit_db", CollectionName: collection, PartitionNames: []string{"part_.*"}, Nq: 9, SearchInput: &milvuspb.SearchRequest_Ids{
				Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
			}},
			{DbName: "denied_db", CollectionName: collection, Nq: 2, SearchInput: vectorInput},
			{CollectionName: collection, Nq: 2, SearchInput: vectorInput, SubReqs: []*milvuspb.SubSearchRequest{{Nq: 2}}},
			{CollectionName: collection, Nq: 1, SearchInput: vectorInput},
			{CollectionName: collection, Nq: -1, SearchInput: vectorInput},
			{CollectionName: collection, Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: []byte{0xff}}},
			{CollectionName: collection, SearchInput: &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}},
			}}},
			{CollectionName: collection, PartitionNames: []string{"["}, Nq: 2, SearchInput: vectorInput},
			{CollectionName: collection, Nq: 2, SearchInput: vectorInput},
			{},
			nil,
			{CollectionName: collection, SearchInput: &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{}}},
		}...),
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(response.GetStatus()))
	require.Len(t, response.GetResults(), 13)
	require.Equal(t, beforeBatchMetric+1, testutil.ToFloat64(batchMetric))
	for i, nq := range map[int]int64{0: 2, 1: 3, 9: 2} {
		result := response.GetResults()[i]
		require.NotNil(t, result.GetStatus())
		require.NoError(t, merr.Error(result.GetStatus()))
		require.NotNil(t, result.GetSearch().GetStatus())
		require.NoError(t, merr.Error(result.GetSearch().GetStatus()))
		require.Equal(t, collection, result.GetSearch().GetCollectionName())
		require.Equal(t, uint64(1234), result.GetSearch().GetSessionTs())
		require.Equal(t, nq, result.GetSearch().GetResults().GetNumQueries())
		require.Len(t, result.GetSearch().GetResults().GetTopks(), int(nq))
	}
	require.ErrorIs(t, merr.Error(response.GetResults()[2].GetStatus()), merr.ErrPrivilegeNotPermitted)
	require.Nil(t, response.GetResults()[2].GetResult())
	for _, i := range []int{3, 4, 5, 6, 7, 8, 10, 11, 12} {
		require.ErrorIs(t, merr.Error(response.GetResults()[i].GetStatus()), merr.ErrParameterInvalid, "item %d", i)
		require.Nil(t, response.GetResults()[i].GetResult())
	}
	// Both an empty int array and an unset ID field must take the primary-key path.
	for _, i := range []int{7, 12} {
		require.Contains(t, response.GetResults()[i].GetStatus().GetReason(), "at least one ID", "item %d", i)
	}
	require.Len(t, charges, 3)
	require.Equal(t, charge{11, map[int64][]int64{101: {1001}}, 2}, <-charges)
	require.Equal(t, charge{12, map[int64][]int64{102: {1002}}, 3}, <-charges)
	require.Equal(t, charge{11, map[int64][]int64{101: {}}, 2}, <-charges)
	require.Len(t, searchAccess, 3)
	firstAccess, secondAccess := <-searchAccess, <-searchAccess
	require.NotNil(t, firstAccess)
	require.NotNil(t, secondAccess)
	require.NotSame(t, firstAccess, secondAccess)
	require.Len(t, hook.searchCalls, 4)
	for range 4 {
		require.Equal(t, milvuspb.MilvusService_Search_FullMethodName, <-hook.searchCalls)
	}
	require.Len(t, hook.authCalls, 1)
	require.Len(t, batchOptions, 1)
	options := <-batchOptions
	require.Equal(t, uint32(2), options.MaxConcurrency)
	require.False(t, options.ExecutionDeadline.Add(-budget).Before(beforeCall))
	require.False(t, options.ExecutionDeadline.Add(-budget).After(<-hook.authCalls))
}

func TestExecuteDQLGRPCUnimplementedOnOldService(t *testing.T) {
	server := grpc.NewServer()
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "milvus.proto.milvus.MilvusService",
		HandlerType: (*milvuspb.MilvusServiceServer)(nil),
	}, &milvuspb.UnimplementedMilvusServiceServer{})
	client := newExecuteDQLTestClient(t, server)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	response, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		Requests: executeDQLSearchRequests(&milvuspb.SearchRequest{CollectionName: "papers"}),
	})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Nil(t, response)
}

func TestExecuteDQLGRPCPreservesSearchHookFields(t *testing.T) {
	key := proxy.Params.CommonCfg.AuthorizationEnabled.Key
	require.NoError(t, proxy.Params.Save(key, "false"))
	t.Cleanup(func() { require.NoError(t, proxy.Params.Reset(key)) })
	type hookFields struct {
		principal string
		skip      bool
	}
	seen := make(chan hookFields, 2)
	previousHook := hookutil.GetHook()
	hookutil.SetTestHook(&executeDQLTestHook{
		searchCalls: make(chan string, 2),
		before: func(req any) {
			if search, ok := req.(*milvuspb.SearchRequest); ok {
				seen <- hookFields{search.GetRlsPrincipal(), search.GetSkipRls()}
			}
		},
	})
	t.Cleanup(func() { hookutil.SetTestHook(previousHook) })

	runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
	cache := proxy.InitEmptyMetaCacheForTest()
	cache.SeedDBInfoForTest(util.DefaultDBName, &metacache.DatabaseInfo{DBID: 1})
	cache.SeedCollectionForTest(util.DefaultDBName, "papers", 2)
	client := startExecuteDQLTestProxy(t, &executeDQLTestProxy{
		cache: cache,
		limiter: executeDQLTestLimiter{check: func(int64, map[int64][]int64, internalpb.RateType, int) error {
			return nil
		}},
		run: runner.RunExecuteDQL,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ids := &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}}
	response, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		MaxConcurrency: 1,
		Requests: executeDQLSearchRequests([]*milvuspb.SearchRequest{
			{CollectionName: "papers", SearchInput: ids, RlsPrincipal: "paper-reader"},
			{CollectionName: "papers", SearchInput: ids, RlsPrincipal: "paper-owner", SkipRls: true},
		}...),
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(response.GetStatus()))
	require.Len(t, response.GetResults(), 2)
	for _, result := range response.GetResults() {
		require.NotNil(t, result.GetStatus())
		require.NoError(t, merr.Error(result.GetStatus()))
		require.NotNil(t, result.GetSearch().GetStatus())
		require.NoError(t, merr.Error(result.GetSearch().GetStatus()))
	}
	require.Len(t, seen, 2)
	require.Equal(t, hookFields{"paper-reader", false}, <-seen)
	require.Equal(t, hookFields{"paper-owner", true}, <-seen)
}

func TestExecuteDQLGRPCDeliversPartialResultsAfterExecutionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, key := range []string{
			proxy.Params.CommonCfg.AuthorizationEnabled.Key,
			proxy.Params.QuotaConfig.QuotaAndLimitsEnabled.Key,
		} {
			require.NoError(t, proxy.Params.Save(key, "false"))
			t.Cleanup(func() { require.NoError(t, proxy.Params.Reset(key)) })
		}
		runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
		cache := proxy.InitEmptyMetaCacheForTest()
		cache.SeedDBInfoForTest(util.DefaultDBName, &metacache.DatabaseInfo{DBID: 1})
		for i, collection := range []string{"ready", "panic", "active", "undispatched"} {
			cache.SeedCollectionForTest(util.DefaultDBName, collection, int64(i+2))
		}
		started := make(chan string, 3)
		deadlines := make(chan time.Time, 3)
		canceled := make(chan error, 1)
		batchDeadlines := make(chan [2]time.Time, 1)
		client := startExecuteDQLTestProxy(t, &executeDQLTestProxy{
			cache: cache,
			limiter: executeDQLTestLimiter{check: func(int64, map[int64][]int64, internalpb.RateType, int) error {
				return nil
			}},
			run: func(ctx context.Context, options proxy.ExecuteDQLOptions, items []proxy.ExecuteDQLPrepare, execute proxy.ExecuteDQLExecute) ([]*milvuspb.DQLResult, error) {
				parentDeadline, _ := ctx.Deadline()
				batchDeadlines <- [2]time.Time{parentDeadline, options.ExecutionDeadline}
				return runner.RunExecuteDQL(ctx, options, items, execute)
			},
			search: func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
				started <- req.GetCollectionName()
				deadline, _ := ctx.Deadline()
				deadlines <- deadline
				if req.GetCollectionName() == "panic" {
					panic("Search panicked")
				}
				if req.GetCollectionName() == "active" {
					<-ctx.Done()
					canceled <- ctx.Err()
					return nil, ctx.Err()
				}
				return &milvuspb.SearchResults{
					Status: merr.Success(), CollectionName: req.GetCollectionName(), SessionTs: 42,
					Results: &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{0}},
				}, nil
			},
		})
		parent, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		input := &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}}
		budget := 250 * time.Millisecond
		response, err := client.ExecuteDQL(parent, &milvuspb.ExecuteDQLRequest{
			MaxConcurrency: 1,
			TimeoutMs:      proto.Int64(budget.Milliseconds()),
			Requests: executeDQLSearchRequests([]*milvuspb.SearchRequest{
				{CollectionName: "ready", SearchInput: input},
				{CollectionName: "panic", SearchInput: input},
				{CollectionName: "active", SearchInput: input},
				{CollectionName: "undispatched", SearchInput: input},
			}...),
		})
		require.NoError(t, err)
		require.NoError(t, parent.Err())
		require.NoError(t, merr.Error(response.GetStatus()))
		require.Len(t, response.GetResults(), 4)
		ready := response.GetResults()[0]
		require.NotNil(t, ready.GetStatus())
		require.NoError(t, merr.Error(ready.GetStatus()))
		require.NotNil(t, ready.GetSearch().GetStatus())
		require.NoError(t, merr.Error(ready.GetSearch().GetStatus()))
		require.Equal(t, "ready", ready.GetSearch().GetCollectionName())
		require.Equal(t, uint64(42), ready.GetSearch().GetSessionTs())
		require.Equal(t, []int64{0}, ready.GetSearch().GetResults().GetTopks())
		panicked := response.GetResults()[1]
		require.ErrorIs(t, merr.Error(panicked.GetStatus()), merr.ErrServiceInternal)
		require.Nil(t, panicked.GetResult())
		for _, item := range response.GetResults()[2:] {
			require.Equal(t, merr.TimeoutCode, item.GetStatus().GetCode())
			require.Nil(t, item.GetResult())
		}
		synctest.Wait()
		require.Len(t, started, 3)
		require.Equal(t, "ready", <-started)
		require.Equal(t, "panic", <-started)
		require.Equal(t, "active", <-started)
		require.Len(t, canceled, 1)
		require.ErrorIs(t, <-canceled, context.DeadlineExceeded)
		require.Len(t, batchDeadlines, 1)
		pair := <-batchDeadlines
		require.True(t, pair[0].After(pair[1]))
		require.Len(t, deadlines, 3)
		for range 3 {
			require.Equal(t, pair[1], <-deadlines)
		}
	})
}

type executeDQLQuotaErrorCache struct {
	proxy.Cache
	err error
}

func (c executeDQLQuotaErrorCache) GetDatabaseInfo(context.Context, string) (*metacache.DatabaseInfo, error) {
	return nil, c.err
}

func TestExecuteDQLGRPCNormalizesQuotaLookupErrors(t *testing.T) {
	for _, tc := range []struct {
		code codes.Code
		want error
	}{
		{codes.DeadlineExceeded, context.DeadlineExceeded},
		{codes.InvalidArgument, merr.ErrParameterInvalid},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			params := paramtable.Get()
			for key, value := range map[string]string{
				params.CommonCfg.AuthorizationEnabled.Key:    "false",
				params.QuotaConfig.QuotaAndLimitsEnabled.Key: "true",
			} {
				previous := params.GetWithDefault(key, "")
				require.NoError(t, params.Save(key, value))
				t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
			}
			runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
			component := &executeDQLTestProxy{
				cache: executeDQLQuotaErrorCache{err: status.Error(tc.code, "quota metadata lookup failed")},
				limiter: executeDQLTestLimiter{check: func(int64, map[int64][]int64, internalpb.RateType, int) error {
					t.Error("quota lookup failure must not charge quota")
					return nil
				}},
				run: runner.RunExecuteDQL,
			}
			client := startExecuteDQLTestProxy(t, component)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			response, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
				Requests: executeDQLSearchRequests(&milvuspb.SearchRequest{
					CollectionName: "papers", SearchInput: &milvuspb.SearchRequest_Ids{
						Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
					},
				}),
			})
			require.NoError(t, err)
			require.NoError(t, merr.Error(response.GetStatus()))
			require.Len(t, response.GetResults(), 1)
			result := response.GetResults()[0]
			require.Equal(t, merr.Code(tc.want), result.GetStatus().GetCode())
			require.Equal(t, tc.code == codes.InvalidArgument, result.GetStatus().GetExtraInfo()[merr.InputErrorFlagKey] == "true")
			require.Nil(t, result.GetResult())
			require.Zero(t, component.searchCalls.Load())
		})
	}
}

func TestExecuteDQLGRPCRecordsOuterPayloadBytesOnce(t *testing.T) {
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.CommonCfg.AuthorizationEnabled.Key:    "false",
		params.QuotaConfig.QuotaAndLimitsEnabled.Key: "true",
	} {
		previous := params.GetWithDefault(key, "")
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	}
	previousNode := paramtable.GetNodeID()
	paramtable.SetNodeID(42)
	t.Cleanup(func() { paramtable.SetNodeID(previousNode) })
	metrics.ProxyReceiveBytes.Reset()
	metrics.ProxyReadReqSendBytes.Reset()
	t.Cleanup(metrics.ProxyReceiveBytes.Reset)
	t.Cleanup(metrics.ProxyReadReqSendBytes.Reset)

	runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
	cache := proxy.InitEmptyMetaCacheForTest()
	cache.SeedDBInfoForTest("catalog", &metacache.DatabaseInfo{DBID: 1})
	cache.SeedCollectionForTest("catalog", "papers", 11)
	cache.SeedDBInfoForTest("archive", &metacache.DatabaseInfo{DBID: 2})
	cache.SeedCollectionForTest("archive", "reports", 22)
	var checks atomic.Int32
	component := &executeDQLTestProxy{
		cache: cache, run: runner.RunExecuteDQL,
		limiter: executeDQLTestLimiter{check: func(int64, map[int64][]int64, internalpb.RateType, int) error {
			if checks.Add(1) == 1 {
				return merr.ErrServiceRateLimit
			}
			return nil
		}},
		search: func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			// Ordinary Proxy.Search labels its own request using these setters.
			metrics.GetStats(ctx).SetNodeID(paramtable.GetNodeID()).SetInboundLabel(metrics.SearchLabel).
				SetDatabaseName(req.GetDbName()).SetCollectionName(req.GetCollectionName())
			return &milvuspb.SearchResults{Status: merr.Success(), CollectionName: req.GetCollectionName()}, nil
		},
	}
	client := startExecuteDQLTestProxy(t, component)
	input := &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}}
	req := &milvuspb.ExecuteDQLRequest{
		MaxConcurrency: 1,
		Requests: executeDQLSearchRequests(
			&milvuspb.SearchRequest{DbName: "catalog", CollectionName: "papers", SearchInput: input},
			&milvuspb.SearchRequest{DbName: "archive", CollectionName: "reports", SearchInput: input}),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resp, err := client.ExecuteDQL(ctx, req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.GetResults(), 2)
	for _, item := range resp.GetResults() {
		require.NoError(t, merr.Error(item.GetStatus()))
	}
	require.EqualValues(t, 3, checks.Load())
	require.EqualValues(t, 2, component.searchCalls.Load())
	in := metrics.ProxyReceiveBytes.WithLabelValues(paramtable.GetStringNodeID(), "ExecuteDQL", "", "")
	out := metrics.ProxyReadReqSendBytes.WithLabelValues(paramtable.GetStringNodeID())
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.EqualValues(c, proto.Size(req), testutil.ToFloat64(in))
		assert.EqualValues(c, proto.Size(resp), testutil.ToFloat64(out))
	}, time.Second, time.Millisecond)
	require.Equal(t, 1, testutil.CollectAndCount(metrics.ProxyReceiveBytes))
	require.Equal(t, 1, testutil.CollectAndCount(metrics.ProxyReadReqSendBytes))
}

func TestExecuteDQLGRPCSearchPanicRunsAfterAndRecordsFailure(t *testing.T) {
	t.Run("component Search", func(t *testing.T) { testExecuteDQLGRPCSearchPanic(t, false) })
	t.Run("quota limiter", func(t *testing.T) { testExecuteDQLGRPCSearchPanic(t, true) })
}

func testExecuteDQLGRPCSearchPanic(t *testing.T, panicInQuota bool) {
	t.Helper()
	const filename = "execute-dql-panic-access.log"
	logDir := t.TempDir()
	params := paramtable.Get()
	cfg := &params.ProxyCfg.AccessLog
	for key, value := range map[string]string{
		params.CommonCfg.AuthorizationEnabled.Key:    "false",
		params.QuotaConfig.QuotaAndLimitsEnabled.Key: strconv.FormatBool(panicInQuota),
		cfg.LocalPath.Key:                            logDir,
		cfg.Filename.Key:                             filename,
		cfg.Enable.Key:                               "true",
		"proxy.accessLog.formatters.search.format":   "$method_name [status: $method_status] [collection: $collection_name] [error: $error_code]",
	} {
		previous := params.GetWithDefault(key, "")
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	}
	metrics.ProxyFunctionCall.Reset()
	t.Cleanup(metrics.ProxyFunctionCall.Reset)
	var allocated, released atomic.Int32
	previousHook := hookutil.GetHook()
	hookutil.SetTestHook(&executeDQLTestHook{
		searchCalls: make(chan string, 2),
		before: func(req any) {
			if req.(*milvuspb.SearchRequest).GetCollectionName() == "panic" {
				allocated.Add(1)
			}
		},
		after: func(_ context.Context, resp any, err error) error {
			assert.NoError(t, err)
			result, ok := resp.(*milvuspb.SearchResults)
			if assert.True(t, ok) && assert.NotNil(t, result) && !merr.Ok(result.GetStatus()) {
				released.Add(1)
				assert.ErrorIs(t, merr.Error(result.GetStatus()), merr.ErrServiceInternal)
			}
			return nil
		},
	})
	t.Cleanup(func() { hookutil.SetTestHook(previousHook) })
	runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
	cache := proxy.InitEmptyMetaCacheForTest()
	cache.SeedDBInfoForTest(util.DefaultDBName, &metacache.DatabaseInfo{DBID: 1})
	cache.SeedCollectionForTest(util.DefaultDBName, "panic", 2)
	cache.SeedCollectionForTest(util.DefaultDBName, "ready", 3)
	component := &executeDQLTestProxy{
		cache: cache,
		limiter: executeDQLTestLimiter{check: func(_ int64, collections map[int64][]int64, _ internalpb.RateType, _ int) error {
			if _, isPanicItem := collections[2]; panicInQuota && isPanicItem {
				panic("quota limiter panicked")
			}
			return nil
		}},
		run: runner.RunExecuteDQL,
		search: func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			if req.GetCollectionName() == "panic" {
				panic("Search panicked")
			}
			return &milvuspb.SearchResults{Status: merr.Success()}, nil
		},
	}
	client := startExecuteDQLTestProxy(t, component)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	input := &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}}
	response, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		Requests: executeDQLSearchRequests(
			&milvuspb.SearchRequest{CollectionName: "panic", SearchInput: input},
			&milvuspb.SearchRequest{CollectionName: "ready", SearchInput: input},
		),
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(response.GetStatus()))
	require.Len(t, response.GetResults(), 2)
	require.ErrorIs(t, merr.Error(response.GetResults()[0].GetStatus()), merr.ErrServiceInternal)
	require.Nil(t, response.GetResults()[0].GetResult())
	require.NoError(t, merr.Error(response.GetResults()[1].GetStatus()))
	require.NotNil(t, response.GetResults()[1].GetSearch())
	require.EqualValues(t, 1, allocated.Load())
	require.EqualValues(t, 1, released.Load())
	if panicInQuota {
		require.EqualValues(t, 1, component.searchCalls.Load(), "only the sibling reached Search")
	} else {
		require.EqualValues(t, 2, component.searchCalls.Load())
	}
	for _, labels := range [][2]string{{metrics.TotalLabel, metrics.CauseNA}, {metrics.FailLabel, metrics.CauseSystem}} {
		require.EqualValues(t, 1, testutil.ToFloat64(metrics.ProxyFunctionCall.WithLabelValues(
			paramtable.GetStringNodeID(), "Search", labels[0], labels[1], util.DefaultDBName, "panic", "")))
	}
	data, err := os.ReadFile(filepath.Join(logDir, filename))
	require.NoError(t, err)
	require.Contains(t, string(data), "Search [status: Failed] [collection: panic] [error: 5]")
	require.Contains(t, string(data), "Search [status: Successful] [collection: ready] [error: 0]")
}

func grpcLatencySampleCount(t *testing.T, method, label, cause string) uint64 {
	t.Helper()
	observer := metrics.ProxyGRPCLatency.WithLabelValues(paramtable.GetStringNodeID(), method, label, cause)
	var m dto.Metric
	require.NoError(t, observer.(prometheus.Metric).Write(&m))
	return m.GetHistogram().GetSampleCount()
}

func TestServerExecuteDQLDoesNotRecordChildSearchGRPCLatency(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.CommonCfg.AuthorizationEnabled.Key:    "false",
		params.QuotaConfig.QuotaAndLimitsEnabled.Key: "false",
	} {
		previous := params.GetWithDefault(key, "")
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
	}

	runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
	cache := proxy.InitEmptyMetaCacheForTest()
	cache.SeedDBInfoForTest(util.DefaultDBName, &metacache.DatabaseInfo{DBID: 1})
	cache.SeedCollectionForTest(util.DefaultDBName, "books", 11)
	component := &executeDQLTestProxy{
		cache:   cache,
		limiter: executeDQLTestLimiter{check: func(int64, map[int64][]int64, internalpb.RateType, int) error { return nil }},
		run:     runner.RunExecuteDQL,
		search: func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			return &milvuspb.SearchResults{Status: merr.Success(), CollectionName: req.GetCollectionName()}, nil
		},
	}
	client := startExecuteDQLTestProxy(t, component)
	nodeID := paramtable.GetStringNodeID()

	beforeBatchLatency := grpcLatencySampleCount(t, "ExecuteDQL", metrics.SuccessLabel, metrics.CauseNA)
	beforeSearchLatency := grpcLatencySampleCount(t, "Search", metrics.SuccessLabel, metrics.CauseNA)
	searchSuccess := metrics.ProxyFunctionCall.WithLabelValues(nodeID, "Search", metrics.SuccessLabel, metrics.CauseNA, util.DefaultDBName, "books", "")
	beforeSearchCount := testutil.ToFloat64(searchSuccess)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	input := &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}}
	resp, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		Requests: executeDQLSearchRequests(
			&milvuspb.SearchRequest{CollectionName: "books", SearchInput: input},
			&milvuspb.SearchRequest{CollectionName: "books", SearchInput: input},
		),
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.GetResults(), 2)
	for _, item := range resp.GetResults() {
		require.NoError(t, merr.Error(item.GetStatus()))
	}
	require.Equal(t, beforeBatchLatency+1, grpcLatencySampleCount(t, "ExecuteDQL", metrics.SuccessLabel, metrics.CauseNA))
	require.Equal(t, beforeSearchLatency, grpcLatencySampleCount(t, "Search", metrics.SuccessLabel, metrics.CauseNA))
	require.Equal(t, beforeSearchCount+2, testutil.ToFloat64(searchSuccess))
}

// Observe the cost delivered to the limiter, including rejected attempts.
// Search metrics are recorded later and cannot establish the cost of a refusal.
func TestExecuteDQLGRPCChargesNormalizedNQOnRetry(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	auth := &params.CommonCfg.AuthorizationEnabled
	quota := &params.QuotaConfig.QuotaAndLimitsEnabled
	previousAuth := auth.SwapTempValue("false")
	previousQuota := quota.SwapTempValue("true")
	t.Cleanup(func() {
		quota.SwapTempValue(previousQuota)
		auth.SwapTempValue(previousAuth)
	})

	runner := proxy.NewExecuteDQLTestProxy(t, 1, 1)
	cache := proxy.InitEmptyMetaCacheForTest()
	cache.SeedDBInfoForTest(util.DefaultDBName, &metacache.DatabaseInfo{DBID: 1})
	cache.SeedCollectionForTest(util.DefaultDBName, "vectors", 11)
	cache.SeedCollectionForTest(util.DefaultDBName, "keys", 12)
	type charge struct {
		collection int64
		nq         int
	}
	// One worker makes the item and retry sequence deterministic.
	charges := make(chan charge, 4)
	type admission struct {
		collection string
		nq         int64
		ids        []int64
		pkAttempts int32
	}
	admitted := make(chan admission, 2)
	var pkAttempts atomic.Int32
	component := &executeDQLTestProxy{
		cache: cache,
		run:   runner.RunExecuteDQL,
		search: func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			select {
			case admitted <- admission{
				collection: req.GetCollectionName(),
				nq:         req.GetNq(),
				ids:        req.GetIds().GetIntId().GetData(),
				pkAttempts: pkAttempts.Load(),
			}:
			default:
				t.Error("unexpected additional Search")
			}
			return &milvuspb.SearchResults{Status: merr.Success()}, nil
		},
		limiter: executeDQLTestLimiter{check: func(db int64, targets map[int64][]int64, kind internalpb.RateType, nq int) error {
			assert.Equal(t, int64(1), db)
			assert.Equal(t, internalpb.RateType_DQLSearch, kind)
			assert.Len(t, targets, 1)
			for id := range targets {
				select {
				case charges <- charge{id, nq}:
				default:
					t.Error("unexpected additional quota check")
				}
				if id == 12 && pkAttempts.Add(1) <= 2 {
					return merr.WrapErrServiceRateLimit(10)
				}
			}
			return nil
		}},
	}
	client := startExecuteDQLTestProxy(t, component)
	vectors, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{{0, 0, 0, 0}, {0, 0, 0, 0}, {0, 0, 0, 0}},
	}}})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resp, err := client.ExecuteDQL(ctx, &milvuspb.ExecuteDQLRequest{
		MaxConcurrency: 1,
		Requests: executeDQLSearchRequests(
			&milvuspb.SearchRequest{CollectionName: "vectors", SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: vectors}},
			&milvuspb.SearchRequest{CollectionName: "keys", Nq: 9, SearchInput: &milvuspb.SearchRequest_Ids{
				Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 1}}}},
			}},
		),
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.GetResults(), 2)
	for _, item := range resp.GetResults() {
		require.NoError(t, merr.Error(item.GetStatus()))
		require.NotNil(t, item.GetSearch())
	}
	require.Len(t, admitted, 2)
	require.Equal(t, admission{collection: "vectors", nq: 3}, <-admitted)
	require.Equal(t, admission{collection: "keys", nq: 2, ids: []int64{7, 1}, pkAttempts: 3}, <-admitted)
	require.Len(t, charges, 4)
	for _, want := range []charge{{11, 3}, {12, 2}, {12, 2}, {12, 2}} {
		require.Equal(t, want, <-charges)
	}
}
