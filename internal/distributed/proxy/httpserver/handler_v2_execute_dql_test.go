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

package httpserver

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/gzip"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/proxy/httpserver/httpcompress"
	mhttp "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/accesslog/info"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/privilege"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type executeDQLAdmissionProxy struct {
	mockProxyComponent
	precheckErr error
	enqueueErr  error
	results     []*milvuspb.DQLResult
	runCalls    atomic.Int32
}

func (p *executeDQLAdmissionProxy) CheckExecuteDQLAdmission() error { return p.precheckErr }

func (p *executeDQLAdmissionProxy) RunExecuteDQL(context.Context, proxy.ExecuteDQLOptions, []proxy.ExecuteDQLPrepare, proxy.ExecuteDQLExecute) ([]*milvuspb.DQLResult, error) {
	p.runCalls.Add(1)
	return p.results, p.enqueueErr
}

func TestExecuteDQLRejectsBeforeDecode(t *testing.T) {
	server := initHTTPServerV2(&executeDQLAdmissionProxy{precheckErr: merr.ErrServiceTooManyRequests}, false)
	response := postJSONBody(server, versionalV2(EntityCategory, ExecuteDQLAction), "{")
	require.Equal(t, http.StatusTooManyRequests, response.Code)
	require.Equal(t, "1", response.Header().Get("Retry-After"))
	var body ReturnErrMsg
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Equal(t, merr.Code(merr.ErrServiceTooManyRequests), body.Code)
}

func TestDQLAdmissionRespondsDuringHTTP1Upload(t *testing.T) {
	p := &executeDQLRESTProxy{executeDQLAdmissionProxy: executeDQLAdmissionProxy{precheckErr: merr.ErrServiceTooManyRequests}}
	server := httptest.NewServer(initHTTPServerV2(p, false))
	defer server.Close()
	for _, action := range []string{ExecuteDQLAction, SearchAction} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			body, upload := io.Pipe()
			defer upload.Close()
			stop := context.AfterFunc(ctx, func() { _ = upload.CloseWithError(ctx.Err()) })
			defer stop()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+versionalV2(EntityCategory, action), body)
			require.NoError(t, err)
			req.ContentLength = 1024
			resp, err := server.Client().Do(req)
			require.NoError(t, err, "admission must reply while the upload is still open")
			defer resp.Body.Close()
			require.Equal(t, "HTTP/1.1", resp.Proto)
			require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
			require.Equal(t, "1", resp.Header.Get("Retry-After"))
			require.True(t, resp.Close, "net/http exposes Connection: close in Response.Close")
		})
	}
}

func TestExecuteDQLRejectsAtEnqueue(t *testing.T) {
	server := initHTTPServerV2(&executeDQLAdmissionProxy{enqueueErr: merr.ErrServiceTooManyRequests}, false)
	response := postJSONBody(server, versionalV2(EntityCategory, ExecuteDQLAction), `{"requests":[{"search":{}}]}`)
	require.Equal(t, http.StatusTooManyRequests, response.Code)
	require.Empty(t, response.Header().Get("Connection"))
	var body ReturnErrMsg
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Equal(t, merr.Code(merr.ErrServiceTooManyRequests), body.Code)
}

type blockedExecuteDQLJSON struct {
	started chan<- struct{}
	release <-chan struct{}
}

func (v blockedExecuteDQLJSON) MarshalJSON() ([]byte, error) {
	close(v.started)
	<-v.release
	return []byte("null"), nil
}

func TestExecuteDQLTransportDeadlineInterruptsEncoding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		releaseEncoding := sync.OnceFunc(func() { close(release) })
		defer releaseEncoding()
		respond := newDQLResponseMiddleware(dqlExplicitTransportTimeout)
		router := gin.New()
		router.POST("/", func(c *gin.Context) {
			state := c.Request.Context().Value(dqlStreamKey{}).(*dqlStreamState)
			respond(c, func(c *gin.Context) {
				HTTPReturnStream(c, http.StatusOK, gin.H{
					HTTPReturnCode: int32(0),
					HTTPReturnData: blockedExecuteDQLJSON{started, release},
				})
			}, state.receivedAt.Add(time.Second))
		})
		recorder := httptest.NewRecorder()
		start := time.Now()
		DQLStreamingHTTPHandler(router).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/", nil))
		require.Equal(t, time.Second, time.Since(start))
		select {
		case <-started:
		default:
			t.Fatal("response encoding did not start")
		}
		require.Equal(t, http.StatusRequestTimeout, recorder.Code)
		var body map[string]any
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.EqualValues(t, merr.TimeoutCode, body[HTTPReturnCode])
		require.NotContains(t, body, HTTPReturnData)
		releaseEncoding()
		synctest.Wait()
	})
}

type executeDQLRESTProxy struct {
	executeDQLAdmissionProxy
	cache   proxy.Cache
	runner  *proxy.Proxy
	limiter types.Limiter
	search  func(context.Context, *milvuspb.SearchRequest) (*milvuspb.SearchResults, error)
}

func (*executeDQLRESTProxy) IsDQLQueueFull() bool { return true }

func (p *executeDQLRESTProxy) GetMetaCache() proxy.Cache { return p.cache }

func (p *executeDQLRESTProxy) GetRateLimiter() (types.Limiter, error) { return p.limiter, nil }

func (p *executeDQLRESTProxy) RunExecuteDQL(ctx context.Context, options proxy.ExecuteDQLOptions, items []proxy.ExecuteDQLPrepare, execute proxy.ExecuteDQLExecute) ([]*milvuspb.DQLResult, error) {
	if p.runner != nil {
		return p.runner.RunExecuteDQL(ctx, options, items, execute)
	}
	results := make([]*milvuspb.DQLResult, len(items))
	for i, prepare := range items {
		req, err := prepare(ctx)
		var search *milvuspb.SearchResults
		if err == nil {
			search, err = execute(ctx, req)
		}
		if err != nil {
			// The Proxy converts unary permission failures to item statuses.
			if grpcStatus := status.Convert(err); grpcStatus.Code() == codes.PermissionDenied {
				err = merr.WrapErrPrivilegeNotPermitted("%s", grpcStatus.Message())
			}
			results[i] = &milvuspb.DQLResult{Status: merr.Status(err)}
			continue
		}
		results[i] = &milvuspb.DQLResult{Status: search.GetStatus()}
		if merr.Ok(search.GetStatus()) {
			results[i].Result = &milvuspb.DQLResult_Search{Search: search}
		}
	}
	return results, nil
}

func (p *executeDQLRESTProxy) Search(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
	return p.search(ctx, req)
}

type executeDQLRESTCache struct {
	proxy.Cache
	schema *metacache.SchemaInfo
}

func (m *executeDQLRESTCache) GetCollectionSchema(_ context.Context, db, collection string) (*metacache.SchemaInfo, error) {
	if db == DefaultDbName && (collection == "papers" || collection == "guidelines") {
		return m.schema, nil
	}
	return nil, merr.WrapErrCollectionNotFound(collection)
}

func (*executeDQLRESTCache) GetDatabaseInfo(context.Context, string) (*metacache.DatabaseInfo, error) {
	return &metacache.DatabaseInfo{DBID: 4}, nil
}

func (*executeDQLRESTCache) GetCollectionID(_ context.Context, _, collection string) (int64, error) {
	if collection == "guidelines" {
		return 5, nil
	}
	return 6, nil
}

func (*executeDQLRESTCache) GetPartitionInfo(context.Context, string, string, string) (*metacache.PartitionInfo, error) {
	return &metacache.PartitionInfo{PartitionID: 7}, nil
}

type executeDQLRESTLimiter struct {
	types.Limiter
	check func(int64, map[int64][]int64, internalpb.RateType, int) error
}

func (m executeDQLRESTLimiter) Check(db int64, collections map[int64][]int64, kind internalpb.RateType, n int) error {
	return m.check(db, collections, kind, n)
}

type executeDQLRESTResponse struct {
	Code int32
	Data []struct {
		Code    int32
		Message string
		Search  *struct {
			Code    int32
			Message string
			Data    []map[string]any
			Topks   []int64
		}
	}
}

func TestExecuteDQLRendersOrderedSearchResults(t *testing.T) {
	params := paramtable.Get()
	quota := params.QuotaConfig.QuotaAndLimitsEnabled.Key
	require.NoError(t, params.Save(quota, "true"))
	t.Cleanup(func() { require.NoError(t, params.Reset(quota)) })

	schema, err := metacache.NewSchemaInfo(&schemapb.CollectionSchema{
		Name: "papers",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
			},
		},
	})
	require.NoError(t, err)
	checked := make([]int, 0, 2)
	mock := &executeDQLRESTProxy{
		cache: &executeDQLRESTCache{schema: schema},
		limiter: executeDQLRESTLimiter{check: func(db int64, collections map[int64][]int64, kind internalpb.RateType, nq int) error {
			require.Equal(t, int64(4), db)
			require.Equal(t, internalpb.RateType_DQLSearch, kind)
			checked = append(checked, nq)
			if partitions, ok := collections[6]; ok {
				require.Equal(t, []int64{7}, partitions)
				return nil
			}
			require.Contains(t, collections, int64(5))
			return merr.ErrServiceRateLimit
		}},
		search: func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			require.Equal(t, DefaultDbName, req.GetDbName())
			require.Equal(t, "root", proxy.GetCurUserFromContextOrDefault(ctx))
			require.Equal(t, "papers", req.GetCollectionName())
			require.Equal(t, "id > 0", req.GetDsl())
			_, hasTopK := funcutil.TryGetAttrByKeyFromRepeatedKV("topk", req.GetSearchParams())
			require.False(t, hasTopK)
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					TopK: 1, NumQueries: 2, Topks: []int64{1, 1}, Scores: []float32{0.1, 0.2},
					Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{9007199254740993, 9}},
					}},
				},
			}, nil
		},
	}
	server := initHTTPServerV2(mock, false)
	recorder := recordActions(t)
	response := postJSONBody(server, versionalV2(EntityCategory, ExecuteDQLAction), `{"requests":[
		{"search":{}},
		{"search":{"collectionName":"papers","filter":"id > 0","partitionNames":["test"],"data":[[1,0],[0,1]]}},
		{"search":{"collectionName":"guidelines","ids":[7]}},
		{"search":{"collectionName":"missing","data":[[1,0]]}}
	]}`)
	require.Equal(t, http.StatusOK, response.Code)
	var body executeDQLRESTResponse
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Zero(t, body.Code)
	require.Len(t, body.Data, 4)
	require.Equal(t, merr.Code(merr.ErrMissingRequiredParameters), body.Data[0].Code)
	require.NotEmpty(t, body.Data[0].Message)
	require.Nil(t, body.Data[0].Search)
	require.Zero(t, body.Data[1].Code)
	require.NotNil(t, body.Data[1].Search)
	require.Zero(t, body.Data[1].Search.Code)
	require.Equal(t, []int64{1, 1}, body.Data[1].Search.Topks)
	require.Len(t, body.Data[1].Search.Data, 2)
	require.Equal(t, "9007199254740993", body.Data[1].Search.Data[0]["id"])
	require.Equal(t, "9", body.Data[1].Search.Data[1]["id"])
	require.Equal(t, merr.Code(merr.ErrServiceRateLimit), body.Data[2].Code)
	require.NotEmpty(t, body.Data[2].Message)
	require.Nil(t, body.Data[2].Search)
	require.Empty(t, recorder.authorizeActions(), "quota refusal must not emit an authorization report")
	require.Equal(t, merr.Code(merr.ErrCollectionNotFound), body.Data[3].Code)
	require.NotEmpty(t, body.Data[3].Message)
	require.Nil(t, body.Data[3].Search)
	require.Equal(t, []int{2, 1}, checked)
}

func TestExecuteDQLSearchWithoutVectorField(t *testing.T) {
	schema, err := metacache.NewSchemaInfo(&schemapb.CollectionSchema{
		Name:   "papers",
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
	})
	require.NoError(t, err)
	server := initHTTPServerV2(&executeDQLRESTProxy{cache: &executeDQLRESTCache{schema: schema}}, false)
	response := postJSONBody(server, versionalV2(EntityCategory, ExecuteDQLAction), `{"requests":[
		{"search":{"collectionName":"papers","data":[[1,0]]}},
		{"search":{"collectionName":"papers","ids":[1]}}
	]}`)
	require.Equal(t, http.StatusOK, response.Code)
	var body executeDQLRESTResponse
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Zero(t, body.Code)
	require.Len(t, body.Data, 2)
	for _, item := range body.Data {
		require.Equal(t, merr.Code(merr.ErrParameterInvalid), item.Code)
		require.Contains(t, item.Message, "collection papers has no vector field, search is not supported")
		require.Nil(t, item.Search)
	}
}

type executeDQLSchemaReads struct {
	proxy.Cache
	databases []string
}

func (c *executeDQLSchemaReads) GetCollectionSchema(ctx context.Context, db, collection string) (*metacache.SchemaInfo, error) {
	c.databases = append(c.databases, db)
	return c.Cache.GetCollectionSchema(ctx, db, collection)
}

func TestExecuteDQLRoutesAndAuthorizesEachDatabase(t *testing.T) {
	metrics.ProxyFunctionCall.Reset()
	t.Cleanup(metrics.ProxyFunctionCall.Reset)
	params := paramtable.Get()
	for _, key := range []string{
		params.CommonCfg.AuthorizationEnabled.Key,
		params.ProxyCfg.ResolveAliasForPrivilege.Key,
		params.QuotaConfig.QuotaAndLimitsEnabled.Key,
	} {
		require.NoError(t, params.Save(key, "true"))
		t.Cleanup(func() { require.NoError(t, params.Reset(key)) })
	}

	const username = "execute_dql_reader"
	cache := proxy.InitEmptyMetaCacheForTest()
	policy := privilege.GetPrivilegeCache()
	for _, target := range []struct {
		db, collection, dim, role  string
		dbID, collectionID, partID int64
	}{
		{DefaultDbName, "papers", "2", "default_reader", 11, 101, 201},
		{"catalog", "catalog_papers", "3", "catalog_reader", 12, 102, 202},
		{"archive", "papers", "2", "", 13, 103, 203},
	} {
		schema, err := metacache.NewSchemaInfo(&schemapb.CollectionSchema{
			Name: target.collection,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: target.dim}},
				},
			},
		})
		require.NoError(t, err)
		cache.SeedDBInfoForTest(target.db, &metacache.DatabaseInfo{DBID: target.dbID})
		collection := cache.SeedCollectionForTest(target.db, target.collection, target.collectionID, "current")
		collection.Schema = schema
		cache.SeedPartitionCacheForTest(target.collectionID, []*metacache.PartitionInfo{
			{Name: "ready", PartitionID: target.partID},
		}, false)
		if target.role != "" {
			require.NoError(t, policy.RefreshPolicyInfo(t.Context(), typeutil.CacheOp{
				OpType: typeutil.CacheGrantPrivilege,
				OpKey:  funcutil.PolicyForPrivilege(target.role, commonpb.ObjectType_Collection.String(), target.collection, commonpb.ObjectPrivilege_PrivilegeSearch.String(), target.db),
			}))
			require.NoError(t, policy.RefreshPolicyInfo(t.Context(), typeutil.CacheOp{
				OpType: typeutil.CacheAddUserToRole,
				OpKey:  funcutil.EncodeUserRoleCache(username, target.role),
			}))
		}
	}

	span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}})
	type quotaCharge struct {
		db          int64
		collections map[int64][]int64
		nq          int
	}
	var charges []quotaCharge
	schemaReads := &executeDQLSchemaReads{Cache: cache}
	var deniedLogs []string
	logWrite := mockey.Mock(accesslog.Write).To(func(entry info.AccessInfo) {
		if entry.MethodName() == "Search" && entry.MethodStatus() == "GrpcPermissionDenied" {
			deniedLogs = append(deniedLogs, entry.DbName()+"/"+entry.CollectionName())
		}
	}).Build()
	defer logWrite.UnPatch()
	component := &executeDQLRESTProxy{
		cache: schemaReads,
		limiter: executeDQLRESTLimiter{check: func(db int64, collections map[int64][]int64, kind internalpb.RateType, nq int) error {
			require.Equal(t, internalpb.RateType_DQLSearch, kind)
			charges = append(charges, quotaCharge{db, collections, nq})
			return nil
		}},
		search: func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			require.Equal(t, []string{req.GetDbName()}, metadata.ValueFromIncomingContext(ctx, util.HeaderDBName))
			require.Equal(t, []string{"batch"}, metadata.ValueFromIncomingContext(ctx, "request-marker"))
			require.Equal(t, span.TraceID(), trace.SpanContextFromContext(ctx).TraceID())
			require.Equal(t, username, proxy.GetCurUserFromContextOrDefault(ctx))
			require.ElementsMatch(t, []string{"default_reader", "catalog_reader", util.RolePublic}, ctx.Value(proxy.RBACRoleContextKey))
			id := map[string]int64{DefaultDbName: 101, "catalog": 102}[req.GetDbName()]
			require.NotZero(t, id)
			topks := make([]int64, req.GetNq())
			topks[0] = 1
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					TopK: 1, NumQueries: req.GetNq(), Topks: topks, Scores: []float32{1},
					Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{id}}}},
				},
			}, nil
		},
	}
	server := newRESTV2ServerForRBACTest(t, component)
	recorder := recordActions(t)
	post := func(t *testing.T, headerDB, bodyDB, items string) executeDQLRESTResponse {
		t.Helper()
		parent := metadata.NewIncomingContext(trace.ContextWithSpanContext(t.Context(), span), metadata.Pairs(
			util.HeaderDBName, "upstream_db", "request-marker", "batch",
		))
		dbField := ""
		if bodyDB != "" {
			dbField = `"dbName":"` + bodyDB + `",`
		}
		req := httptest.NewRequestWithContext(parent, http.MethodPost, versionalV2(EntityCategory, ExecuteDQLAction), strings.NewReader(`{`+dbField+`"requests":[`+items+`]}`))
		req.SetBasicAuth(username, "pwd")
		if headerDB != "" {
			req.Header.Set(HTTPHeaderDBName, headerDB)
		}
		response := httptest.NewRecorder()
		server.ServeHTTP(response, req)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		var body executeDQLRESTResponse
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
		require.Zero(t, body.Code, response.Body.String())
		require.Equal(t, []string{"upstream_db"}, metadata.ValueFromIncomingContext(parent, util.HeaderDBName))
		return body
	}

	body := post(t, "catalog", "", `
		{"search":{"dbName":"default","collectionName":"current","partitionNames":["ready"],"data":[[1,0],[0,1]]}},
		{"search":{"collectionName":"current","partitionNames":["ready"],"data":[[1,0,0]]}},
		{"search":{"dbName":"","collectionName":"current","partitionNames":["ready"],"data":[[1,0,0]]}},
		{"search":{"dbName":"archive","collectionName":"papers","data":[[1,2,3,4]]}},
		{"search":{"dbName":"archive","collectionName":"current","data":[[1,0]]}}`)
	require.Len(t, body.Data, 5)
	for i, id := range []string{"101", "102", "102"} {
		require.Zero(t, body.Data[i].Search.Code, body.Data[i].Search.Message)
		require.Len(t, body.Data[i].Search.Data, 1)
		require.Equal(t, id, body.Data[i].Search.Data[0]["id"])
	}
	for _, item := range body.Data[3:] {
		require.Equal(t, merr.Code(merr.ErrPrivilegeNotPermitted), item.Code, item.Message)
		require.Contains(t, item.Message, "`archive` database")
		require.Nil(t, item.Search)
	}
	require.Equal(t, []string{DefaultDbName, "catalog", "catalog"}, schemaReads.databases)
	require.ElementsMatch(t, []string{"archive/papers", "archive/current"}, deniedLogs)
	reports := recorder.authorizeActions()
	require.Len(t, reports, 2)
	for _, report := range reports {
		caller, ok := report.ctx.Value(hook.GinParamsKey).(*gin.Context)
		require.True(t, ok)
		require.Equal(t, username, caller.GetString(ContextUsername))
		require.Equal(t, []string{"archive"}, metadata.ValueFromIncomingContext(report.ctx, util.HeaderDBName))
		require.Equal(t, versionalV2(EntityCategory, ExecuteDQLAction), caller.Request.URL.Path)
		require.Equal(t, milvuspb.MilvusService_Search_FullMethodName, report.fullMethod)
	}
	require.NotSame(t, reports[0].ctx.Value(hook.GinParamsKey), reports[1].ctx.Value(hook.GinParamsKey))
	require.ElementsMatch(t, []quotaCharge{
		{11, map[int64][]int64{101: {201}}, 2},
		{12, map[int64][]int64{102: {202}}, 1},
		{12, map[int64][]int64{102: {202}}, 1},
	}, charges)

	body = post(t, "unused_header_database", "unused_body_database", `
		{"search":{"dbName":"default","collectionName":"current","data":[[1,0]]}},
		{"search":{"dbName":"catalog","collectionName":"current","data":[[1,0,0]]}}`)
	require.Len(t, body.Data, 2)
	require.Zero(t, body.Data[0].Search.Code, body.Data[0].Search.Message)
	require.Zero(t, body.Data[1].Search.Code, body.Data[1].Search.Message)
	body = post(t, "", "", `{"search":{"collectionName":"current","data":[[1,0]]}}`)
	require.Len(t, body.Data, 1)
	require.Zero(t, body.Data[0].Search.Code, body.Data[0].Search.Message)
	body = post(t, "", "catalog", `{"search":{"collectionName":"current","data":[[1,0,0]]}}`)
	require.Len(t, body.Data, 1)
	require.Equal(t, "102", body.Data[0].Search.Data[0]["id"])
	body = post(t, "default", "catalog", `
		{"search":{"collectionName":"current","data":[[1,0,0]]}},
		{"search":{"dbName":"default","collectionName":"current","data":[[1,0]]}}`)
	require.Len(t, body.Data, 2)
	require.Equal(t, "102", body.Data[0].Search.Data[0]["id"])
	require.Equal(t, "101", body.Data[1].Search.Data[0]["id"])
	for _, expected := range []struct {
		method, db, collection, outcome, cause string
		count                                  float64
	}{
		{"Search", "default", "current", metrics.SuccessLabel, metrics.CauseNA, 4},
		{"Search", "catalog", "current", metrics.SuccessLabel, metrics.CauseNA, 5},
		{"Search", "archive", "papers", metrics.RejectedLabel, metrics.CauseUser, 1},
		{"Search", "archive", "current", metrics.RejectedLabel, metrics.CauseUser, 1},
		{"ExecuteDQL", "", "", metrics.SuccessLabel, metrics.CauseNA, 5},
	} {
		for _, labels := range [][2]string{{metrics.TotalLabel, metrics.CauseNA}, {expected.outcome, expected.cause}} {
			require.Equal(t, expected.count, testutil.ToFloat64(metrics.ProxyFunctionCall.WithLabelValues(
				paramtable.GetStringNodeID(), expected.method, labels[0], labels[1], expected.db, expected.collection, "")), "%+v", expected)
		}
	}
	require.Equal(t, 10, testutil.CollectAndCount(metrics.ProxyFunctionCall))

	t.Run("retry rechecks a revoked grant", func(t *testing.T) {
		component.runner = proxy.NewExecuteDQLTestProxy(t, 1, 1)
		var searches atomic.Int32
		component.search = func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			searches.Add(1)
			err := policy.RefreshPolicyInfo(ctx, typeutil.CacheOp{
				OpType: typeutil.CacheRevokePrivilege,
				OpKey:  funcutil.PolicyForPrivilege("default_reader", commonpb.ObjectType_Collection.String(), "papers", commonpb.ObjectPrivilege_PrivilegeSearch.String(), DefaultDbName),
			})
			if err != nil {
				return nil, err
			}
			return &milvuspb.SearchResults{Status: merr.Status(merr.ErrServiceRateLimit)}, nil
		}
		result := post(t, "", "", `{"search":{"collectionName":"papers","data":[[1,0]]}}`)
		require.Len(t, result.Data, 1)
		require.Equal(t, merr.Code(merr.ErrPrivilegeNotPermitted), result.Data[0].Code, result.Data[0].Message)
		require.EqualValues(t, 1, searches.Load())
		reports := recorder.authorizeActions()
		require.Len(t, reports, 3)
		require.Equal(t, milvuspb.MilvusService_Search_FullMethodName, reports[2].fullMethod)
		require.Equal(t, username, reports[2].ctx.Value(hook.GinParamsKey).(*gin.Context).GetString(ContextUsername))
		require.Len(t, deniedLogs, 3)
		require.Equal(t, "default/papers", deniedLogs[2])
	})
}

func TestExecuteDQLStructuralFailureStopsWholeBatch(t *testing.T) {
	mock := &executeDQLRESTProxy{}
	path := versionalV2(EntityCategory, ExecuteDQLAction)
	server := initHTTPServerV2(mock, false)
	for _, request := range []string{
		`{"requests":[]}`,
		`{"requests":[{"search":{"collectionName":"papers","data":[[1,0]]}},{"query":{}}]}`,
		`{"requests":[{}]}`,
		`{"requests":[{"search":null}]}`,
		`{"requests":[{"search":{}}]}invalid trailing bytes`,
		`{"requests":[{"search":{}}],"timeoutMs":-1}`,
		`{"requests":[{"search":{}}],"timeoutMs":9223372036855}`,
		`{"requests":[{"search":{}}],"timeoutMs":9223372036854775808}`,
		`{"requests":[{"search":{}}],"timeoutMs":0.5}`,
	} {
		response := postJSONBody(server, path, request)
		require.Equal(t, http.StatusOK, response.Code, request)
		var body executeDQLRESTResponse
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
		require.NotZero(t, body.Code, request)
		require.Empty(t, body.Data, request)
	}

	// A recognized Search whose required fields are missing fails at its position.
	response := postJSONBody(server, path, `{"requests":[{"search":{}},{"search":{"collectionName":0}}]}`)
	var body executeDQLRESTResponse
	require.Equal(t, http.StatusOK, response.Code)
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Zero(t, body.Code)
	require.Len(t, body.Data, 2)
	require.Equal(t, merr.Code(merr.ErrMissingRequiredParameters), body.Data[0].Code)
	require.NotEmpty(t, body.Data[0].Message)
	require.Nil(t, body.Data[0].Search)
	require.Equal(t, merr.Code(merr.ErrIncorrectParameterFormat), body.Data[1].Code)
	require.NotEmpty(t, body.Data[1].Message)
	require.Nil(t, body.Data[1].Search)

	unauthenticated := initHTTPServerV2(mock, true)
	response = postJSONBody(unauthenticated, path, `{"requests":[{"search":{"collectionName":"papers","data":[[1,0]]}}]}`)
	require.Equal(t, http.StatusUnauthorized, response.Code)
}

func TestExecuteDQLRejectsUnsupportedBatchOptions(t *testing.T) {
	mock := &executeDQLAdmissionProxy{}
	server := initHTTPServerV2(mock, false)
	path := versionalV2(EntityCategory, ExecuteDQLAction)
	for _, tc := range []struct {
		field string
		value string
	}{
		{"union", "true"},
		{"rerank", "{}"},
		{"limit", "1"},
		{"offset", "9"},
		{"union", "false"},
		{"rerank", "null"},
		{"limit", "0"},
		{"offset", "0"},
	} {
		t.Run(tc.field+"/"+tc.value, func(t *testing.T) {
			request := fmt.Sprintf(`{"requests":[{"search":{"collectionName":"papers","data":[[1,0]]}}],%q:%s}`, tc.field, tc.value)
			response := postJSONBody(server, path, request)
			require.Equal(t, http.StatusOK, response.Code)
			var body struct {
				ReturnErrMsg
				Data any
			}
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
			require.Equal(t, int32(1100), body.Code)
			require.Contains(t, body.Message, fmt.Sprintf("batch %q option", tc.field))
			require.Nil(t, body.Data)
			require.Zero(t, mock.runCalls.Load())
		})
	}
}

func newExecuteDQLOptionsTestProxy(t *testing.T, search func(context.Context, *milvuspb.SearchRequest) (*milvuspb.SearchResults, error)) *executeDQLRESTProxy {
	t.Helper()
	quota := &paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled
	old := quota.SwapTempValue("false")
	t.Cleanup(func() { quota.SwapTempValue(old) })

	schema, err := metacache.NewSchemaInfo(&schemapb.CollectionSchema{
		Name: "papers",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
			},
		},
	})
	require.NoError(t, err)
	return &executeDQLRESTProxy{cache: &executeDQLRESTCache{schema: schema}, search: search}
}

func TestExecuteDQLRejectsUnsupportedSearchOptions(t *testing.T) {
	for _, tc := range []struct {
		field string
		value string
	}{
		{"timeoutMs", "0"},
		{"timeoutMs", "null"},
		{"dependsOn", "1"},
		{"dependsOn", "null"},
	} {
		t.Run(tc.field+"/"+tc.value, func(t *testing.T) {
			var searches atomic.Int32
			mock := newExecuteDQLOptionsTestProxy(t, func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
				searches.Add(1)
				id := int64(1)
				if req.GetCollectionName() == "guidelines" {
					id = 2
				}
				return &milvuspb.SearchResults{
					Status: merr.Success(),
					Results: &schemapb.SearchResultData{
						TopK: 1, NumQueries: 1, Topks: []int64{1}, Scores: []float32{0.1},
						Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: []int64{id}},
						}},
					},
				}, nil
			})
			server := initHTTPServerV2(mock, false)
			request := fmt.Sprintf(`{"requests":[
				{"search":{"collectionName":"papers","data":[[1,0]]}},
				{"search":{"collectionName":"papers","data":[[1,0]],%q:%s}},
				{"search":{"collectionName":"guidelines","data":[[0,1]]}}
			]}`, tc.field, tc.value)
			response := postJSONBody(server, versionalV2(EntityCategory, ExecuteDQLAction), request)
			require.Equal(t, http.StatusOK, response.Code)
			var body executeDQLRESTResponse
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
			require.Zero(t, body.Code)
			require.Len(t, body.Data, 3)
			require.Equal(t, int32(1100), body.Data[1].Code)
			require.Contains(t, body.Data[1].Message, fmt.Sprintf("search does not support %q option", tc.field))
			require.Nil(t, body.Data[1].Search)
			for i, id := range map[int]string{0: "1", 2: "2"} {
				require.Zero(t, body.Data[i].Code)
				require.NotNil(t, body.Data[i].Search)
				require.Zero(t, body.Data[i].Search.Code)
				require.Len(t, body.Data[i].Search.Data, 1)
				require.Equal(t, id, body.Data[i].Search.Data[0]["id"])
			}
			require.EqualValues(t, 2, searches.Load())
		})
	}
}

func TestExecuteDQLPreservesSupportedAndExtensionOptions(t *testing.T) {
	searches := make(chan *milvuspb.SearchRequest, 1)
	mock := newExecuteDQLOptionsTestProxy(t, func(_ context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		searches <- req
		return &milvuspb.SearchResults{Status: merr.Success(), Results: &schemapb.SearchResultData{}}, nil
	})
	server := initHTTPServerV2(mock, false)
	response := postJSONBody(server, versionalV2(EntityCategory, ExecuteDQLAction), `{
		"timeoutMs":30000,"maxConcurrency":2,"batchExtension":true,
		"requests":[{"search":{
			"collectionName":"papers","data":[[1,0]],"filter":"id > {timeoutMs} and id != {dependsOn}",
			"limit":3,"offset":2,
			"searchParams":{"metric_type":"L2","params":{"timeoutMs":0,"dependsOn":1}},
			"exprParams":{"timeoutMs":0,"dependsOn":1},"searchExtension":{}
		}}]
	}`)
	require.Equal(t, http.StatusOK, response.Code)
	var body executeDQLRESTResponse
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Zero(t, body.Code)
	require.Len(t, body.Data, 1)
	require.Zero(t, body.Data[0].Code, body.Data[0].Message)
	require.NotNil(t, body.Data[0].Search)
	require.Zero(t, body.Data[0].Search.Code)
	require.Len(t, searches, 1)
	req := <-searches
	require.Equal(t, "papers", req.GetCollectionName())
	require.EqualValues(t, 1, req.GetNq())
	for k, want := range map[string]string{"topk": "3", "offset": "2", "metric_type": "L2"} {
		value, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(k, req.GetSearchParams())
		require.True(t, ok, k)
		require.Equal(t, want, value)
	}
	params, ok := funcutil.TryGetAttrByKeyFromRepeatedKV("params", req.GetSearchParams())
	require.True(t, ok)
	require.JSONEq(t, `{"metric_type":"L2","timeoutMs":0,"dependsOn":1}`, params)
	require.Contains(t, req.GetExprTemplateValues(), "timeoutMs")
	require.EqualValues(t, 0, req.GetExprTemplateValues()["timeoutMs"].GetInt64Val())
	require.Contains(t, req.GetExprTemplateValues(), "dependsOn")
	require.EqualValues(t, 1, req.GetExprTemplateValues()["dependsOn"].GetInt64Val())
}

func TestExecuteDQLUnsupportedOptionPrecedence(t *testing.T) {
	mock := &executeDQLAdmissionProxy{}
	server := initHTTPServerV2(mock, false)
	path := versionalV2(EntityCategory, ExecuteDQLAction)
	for _, tc := range []struct {
		options string
		field   string
	}{
		{`"offset":0,"limit":0,"rerank":null,"union":false`, "union"},
		{`"offset":0,"limit":0,"rerank":null`, "rerank"},
		{`"offset":0,"limit":0`, "limit"},
	} {
		response := postJSONBody(server, path, `{"requests":[{"search":{}}],`+tc.options+"}")
		require.Equal(t, http.StatusOK, response.Code)
		var body ReturnErrMsg
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
		require.Equal(t, int32(1100), body.Code)
		require.Contains(t, body.Message, fmt.Sprintf("batch %q option", tc.field))
		require.Zero(t, mock.runCalls.Load())
	}

	server = initHTTPServerV2(&executeDQLRESTProxy{}, false)
	for _, options := range []string{`"dependsOn":null,"timeoutMs":0`, `"timeoutMs":null,"dependsOn":1`} {
		response := postJSONBody(server, path, `{"requests":[{"search":{`+options+"}}]}")
		require.Equal(t, http.StatusOK, response.Code)
		var body executeDQLRESTResponse
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
		require.Zero(t, body.Code)
		require.Len(t, body.Data, 1)
		require.Equal(t, int32(1100), body.Data[0].Code)
		require.Contains(t, body.Data[0].Message, `search does not support "timeoutMs" option`)
		require.Nil(t, body.Data[0].Search)
	}
}

func TestExecuteDQLRejectsMissingSearchResult(t *testing.T) {
	proxy := &executeDQLAdmissionProxy{results: []*milvuspb.DQLResult{{Status: merr.Success()}}}
	server := initHTTPServerV2(proxy, false)
	response := postJSONBody(server, versionalV2(EntityCategory, ExecuteDQLAction), `{"requests":[{"search":{}}]}`)
	require.Equal(t, http.StatusOK, response.Code)
	var body struct {
		Code int32
		Data []map[string]json.RawMessage
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Zero(t, body.Code)
	require.Len(t, body.Data, 1)
	require.JSONEq(t, strconv.Itoa(int(merr.Code(merr.ErrServiceInternal))), string(body.Data[0]["code"]))
	require.Contains(t, string(body.Data[0]["message"]), "without a Search result")
	require.NotContains(t, body.Data[0], "search")
}

func TestExecuteDQLIsolatesSearchEncodingErrors(t *testing.T) {
	result := func(value float32) *milvuspb.DQLResult {
		search := &milvuspb.SearchResults{Status: merr.Success(), Results: &schemapb.SearchResultData{
			TopK: 1, NumQueries: 1, Topks: []int64{1},
			FieldsData: []*schemapb.FieldData{testutils.NewFloatVectorFieldDataWithValue("v", []float32{value}, 1)},
		}}
		return &milvuspb.DQLResult{Status: merr.Success(), Result: &milvuspb.DQLResult_Search{Search: search}}
	}
	path := versionalV2(EntityCategory, ExecuteDQLAction)
	const requests = `"requests":[{"search":{}},{"search":{}},{"search":{}}]`
	for _, encoding := range []struct{ name, first, last string }{
		{"array", "[1]", "[3]"},
		{"base64", `"AACAPw=="`, `"AABAQA=="`},
	} {
		for _, transport := range []string{"default", "explicit timeout", "stream encoder"} {
			t.Run(encoding.name+"/"+transport, func(t *testing.T) {
				p := &executeDQLAdmissionProxy{results: []*milvuspb.DQLResult{result(1), result(float32(math.NaN())), result(3)}}
				var handler http.Handler
				if transport == "stream encoder" {
					// Exercise HTTPReturnStream's encoder without the ExecuteDQL transport recorder.
					router := gin.New()
					router.POST(path, genAuthMiddleWare(false), wrapperPost(func() any { return &ExecuteDQLReqV2{} }, NewHandlersV2(p).executeDQL))
					handler = router
				} else {
					handler = initHTTPServerV2(p, false)
				}
				body := "{" + requests + "}"
				if transport == "explicit timeout" {
					body = `{"timeoutMs":5000,` + requests + "}"
				}
				req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set(HTTPHeaderFloatVectorEncoding, encoding.name)
				if transport == "explicit timeout" {
					req.Header.Set(mhttp.HTTPHeaderRequestTimeout, "5")
				}
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, req)
				require.Equal(t, http.StatusOK, w.Code)
				var response struct {
					Code int32
					Data []json.RawMessage
				}
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
				require.Zero(t, response.Code)
				require.Len(t, response.Data, 3)
				for i, vector := range map[int]string{0: encoding.first, 2: encoding.last} {
					require.JSONEq(t, `{"code":0,"search":{"code":0,"cost":0,"topks":[1],"data":[{"v":`+vector+`}]}}`, string(response.Data[i]))
				}
				var failure map[string]any
				require.NoError(t, json.Unmarshal(response.Data[1], &failure))
				require.EqualValues(t, merr.Code(merr.ErrInvalidSearchResult), failure[HTTPReturnCode])
				require.NotEmpty(t, failure[HTTPReturnMessage])
				require.NotContains(t, failure, "search")
			})
		}
	}
}

type executeDQLFlushRecorder struct {
	*httptest.ResponseRecorder
	t           *testing.T
	interrupted chan struct{}
	flushes     int
	flushErr    error
}

func (w *executeDQLFlushRecorder) SetWriteDeadline(time.Time) error {
	if w.interrupted != nil {
		close(w.interrupted)
	}
	return nil
}

func (w *executeDQLFlushRecorder) FlushError() error {
	w.flushes++
	if w.interrupted == nil {
		return w.flushErr
	}
	select {
	case <-w.interrupted:
	case <-time.After(5 * time.Second):
		w.t.Error("transport did not set a write deadline on the blocked flush")
	}
	return context.DeadlineExceeded
}

func TestExecuteDQLCompressionAdmissionBeforeDecompress(t *testing.T) {
	paramtable.Init()
	engine := gin.New()
	engine.Use(IdempotencyKeyHandlerFunc, genAuthMiddleWare(true))
	NewHandlersV2(&executeDQLAdmissionProxy{precheckErr: merr.ErrServiceTooManyRequests}).RegisterRoutesToV2(
		engine.Group("/v2/vectordb"),
		httpcompress.RequestBodyMiddleware(AbortHTTPResponse),
	)
	server := httpcompress.Handler(DQLStreamingHTTPHandler(engine))

	nodeID := strconv.FormatInt(paramtable.GetNodeID(), 10)
	total := metrics.ProxyFunctionCall.WithLabelValues(nodeID, "ExecuteDQL", metrics.TotalLabel, metrics.CauseNA, "", "", "")
	rejected := metrics.ProxyFunctionCall.WithLabelValues(nodeID, "ExecuteDQL", metrics.RejectedLabel, metrics.CauseSystem, "", "", "")
	receiveBytes := metrics.ProxyReceiveBytes.WithLabelValues("0", "", "", "")

	payload := []byte(`{"requests":[{"search":{"collectionName":"papers","data":[[1,0]]}}]}`)
	for _, tc := range []struct {
		name   string
		coding string
		body   []byte
	}{
		{name: "gzip", coding: httpcompress.ContentEncodingGzip, body: gzipEncode(t, payload)},
		{name: "zstd", coding: httpcompress.ContentEncodingZstd, body: zstdEncode(t, payload)},
		{name: "corrupt-gzip", coding: httpcompress.ContentEncodingGzip, body: []byte("not-gzip")},
		{name: "unsupported-br", coding: "br", body: payload},
	} {
		t.Run(tc.name, func(t *testing.T) {
			totalBefore := testutil.ToFloat64(total)
			rejectedBefore := testutil.ToFloat64(rejected)
			receiveBefore := testutil.ToFloat64(receiveBytes)

			req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, ExecuteDQLAction), bytes.NewReader(tc.body))
			req.SetBasicAuth(util.UserRoot, getDefaultRootPassword())
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", tc.coding)
			// Invalid Request-Timeout header must not take precedence over admission.
			req.Header.Set(mhttp.HTTPHeaderRequestTimeout, "-1")
			var reads atomic.Int64
			req.Body = &countingBody{ReadCloser: req.Body, reads: &reads}
			w := httptest.NewRecorder()

			server.ServeHTTP(w, req)

			require.Equal(t, http.StatusTooManyRequests, w.Code)
			require.Equal(t, "1", w.Header().Get("Retry-After"))
			require.Equal(t, "Retry-After", w.Header().Get("Access-Control-Expose-Headers"))
			require.Equal(t, httpcompress.SupportedRequestEncodings, w.Header().Get("Accept-Encoding"))
			var body ReturnErrMsg
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
			require.Equal(t, merr.Code(merr.ErrServiceTooManyRequests), body.Code)
			require.Zero(t, reads.Load(), "a full ExecuteDQL queue must reject before reading or decompressing the body")
			require.Equal(t, totalBefore+1, testutil.ToFloat64(total))
			require.Equal(t, rejectedBefore+1, testutil.ToFloat64(rejected))
			require.Equal(t, receiveBefore, testutil.ToFloat64(receiveBytes))
		})
	}
}

func TestExecuteDQLReadDeadlineInterruptsStalledUploads(t *testing.T) {
	engine := gin.New()
	NewHandlersV2(&executeDQLAdmissionProxy{}).RegisterRoutesToV2(
		engine.Group("/v2/vectordb"), httpcompress.RequestBodyMiddleware(AbortHTTPResponse))
	handler := httpcompress.Handler(DQLStreamingHTTPHandler(engine))
	payload := []byte(`{"timeoutMs":5000,"requests":[{"search":{}}]}`)
	for _, tc := range []struct {
		name, encoding, header string
		body                   []byte
		serverReadTimeout      time.Duration
	}{
		{"plain", "identity", "1", payload, 0},
		{"gzip", "gzip", "1", gzipEncode(t, payload), 0},
		{"zstd", "zstd", "1", zstdEncode(t, payload), 0},
		{"shorter server deadline", "identity", "10", payload, 100 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(handler)
			server.Config.ReadTimeout = tc.serverReadTimeout
			server.Start()
			defer server.Close()
			conn, err := net.Dial("tcp", server.Listener.Addr().String())
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.SetDeadline(time.Now().Add(4*time.Second)))
			// Leave the final byte outstanding while reading the server's response.
			_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nContent-Encoding: %s\r\nRequest-Timeout: %s\r\nContent-Length: %d\r\n\r\n",
				versionalV2(EntityCategory, ExecuteDQLAction), server.Listener.Addr(), tc.encoding, tc.header, len(tc.body))
			require.NoError(t, err)
			_, err = conn.Write(tc.body[:len(tc.body)-1])
			require.NoError(t, err)
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusRequestTimeout, resp.StatusCode)
			require.True(t, resp.Close, "timed-out HTTP/1.1 upload must close the connection")
			var body ReturnErrMsg
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
			require.Equal(t, merr.TimeoutCode, body.Code)
			require.Equal(t, "request timeout", body.Message)
		})
	}
}

func TestExecuteDQLReadDeadlineEarlyCompressedRejectDoesNotStallOnUnreadBody(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	maxRecvKey := params.ProxyGrpcServerCfg.ServerMaxRecvSize.Key
	require.NoError(t, params.Save(maxRecvKey, "64"))
	t.Cleanup(func() { require.NoError(t, params.Reset(maxRecvKey)) })

	engine := gin.New()
	NewHandlersV2(&executeDQLAdmissionProxy{}).RegisterRoutesToV2(
		engine.Group("/v2/vectordb"), httpcompress.RequestBodyMiddleware(AbortHTTPResponse))
	server := httptest.NewServer(httpcompress.Handler(DQLStreamingHTTPHandler(engine)))
	defer server.Close()

	oversized := zstdEncode(t, []byte(`{"requests":[{"search":{"filter":"`+strings.Repeat("a", 256)+`"}}]}`))
	for _, tc := range []struct {
		name       string
		encoding   string
		body       []byte
		extraBytes int
		wantStatus int
	}{
		{name: "unsupported encoding with stalled upload", encoding: "br", body: []byte("abc"), extraBytes: 1024, wantStatus: http.StatusUnsupportedMediaType},
		{name: "oversized zstd with trailing unread bytes", encoding: httpcompress.ContentEncodingZstd, body: oversized, extraBytes: 1024, wantStatus: http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := net.Dial("tcp", server.Listener.Addr().String())
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
			_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nContent-Encoding: %s\r\nRequest-Timeout: 10\r\nContent-Length: %d\r\n\r\n",
				versionalV2(EntityCategory, ExecuteDQLAction), server.Listener.Addr(), tc.encoding, len(tc.body)+tc.extraBytes)
			require.NoError(t, err)
			_, err = conn.Write(tc.body)
			require.NoError(t, err)
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, tc.wantStatus, resp.StatusCode)
			require.True(t, resp.Close, "early rejected HTTP/1.1 compressed upload must close the connection")
		})
	}
}

func TestExecuteDQLRejectsTimeoutHeaderBeforeDecompression(t *testing.T) {
	engine := gin.New()
	NewHandlersV2(&executeDQLAdmissionProxy{}).RegisterRoutesToV2(
		engine.Group("/v2/vectordb"), httpcompress.RequestBodyMiddleware(AbortHTTPResponse))
	for _, tc := range []struct {
		header string
		status int
		code   int32
	}{
		{"-1", http.StatusOK, merr.Code(merr.ErrParameterInvalid)},
		{"0", http.StatusRequestTimeout, merr.TimeoutCode},
	} {
		req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, ExecuteDQLAction), strings.NewReader("corrupt gzip"))
		req.Header.Set("Content-Encoding", "gzip")
		req.Header.Set(mhttp.HTTPHeaderRequestTimeout, tc.header)
		var reads atomic.Int64
		req.Body = &countingBody{ReadCloser: req.Body, reads: &reads}
		rec := httptest.NewRecorder()
		DQLStreamingHTTPHandler(engine).ServeHTTP(rec, req)
		require.Equal(t, tc.status, rec.Code)
		var body ReturnErrMsg
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
		require.Equal(t, tc.code, body.Code)
		require.Zero(t, reads.Load())
	}
}

func TestExecuteDQLCompressionEndToEnd(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QuotaConfig.QuotaAndLimitsEnabled.Key, "false"))
	require.NoError(t, params.Save(params.HTTPCfg.CompressionEnabled.Key, "true"))
	t.Cleanup(func() {
		require.NoError(t, params.Reset(params.QuotaConfig.QuotaAndLimitsEnabled.Key))
		require.NoError(t, params.Reset(params.HTTPCfg.CompressionEnabled.Key))
	})

	schema, err := metacache.NewSchemaInfo(&schemapb.CollectionSchema{
		Name: "papers",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
			},
		},
	})
	require.NoError(t, err)

	// executeDQLRESTProxy reports IsDQLQueueFull() == true while ExecuteDQLQueue
	// is open, also exercising admission isolation between dql and executeDQL groups.
	var blockSearch atomic.Bool
	mockProxy := &executeDQLRESTProxy{
		cache: &executeDQLRESTCache{schema: schema},
		search: func(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
			if blockSearch.Load() {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &milvuspb.SearchResults{
				Status: merr.Success(),
				Results: &schemapb.SearchResultData{
					TopK: 1, NumQueries: 1, Topks: []int64{1}, Scores: []float32{0.25},
					Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{42}},
					}},
				},
			}, nil
		},
	}

	engine := gin.New()
	engine.Use(IdempotencyKeyHandlerFunc, genAuthMiddleWare(false))
	var decodedBodyReads atomic.Int64
	countDecodedReads := func(c *gin.Context) {
		if _, decoded := c.Get(gin.BodyBytesKey); decoded {
			c.Request.Body = &countingBody{ReadCloser: c.Request.Body, reads: &decodedBodyReads}
		}
	}
	NewHandlersV2(mockProxy).RegisterRoutesToV2(
		engine.Group("/v2/vectordb"),
		httpcompress.RequestBodyMiddleware(AbortHTTPResponse),
		countDecodedReads,
	)
	handler := h2c.NewHandler(httpcompress.Handler(DQLStreamingHTTPHandler(engine)), &http2.Server{})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	plainClient := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	url := srv.URL + versionalV2(EntityCategory, ExecuteDQLAction)
	const search = `{"search":{"collectionName":"papers","data":[[1,0]]}}`
	reqBody := []byte(`{"requests":[` + search + `]}`)
	largeBatch := []byte(`{"requests":[` + strings.Repeat(search+",", 15) + search + `]}`)

	for _, tc := range []struct {
		name, coding, accept, wantEncoding string
		body                               []byte
		items                              int
	}{
		{"gzip request plain response", "gzip", "", "", gzipEncode(t, reqBody), 1},
		{"zstd request plain response", "zstd", "", "", zstdEncode(t, reqBody), 1},
		{"small response accepting gzip", "gzip", "gzip", "", gzipEncode(t, reqBody), 1},
		{"small response accepting zstd", "zstd", "zstd", "", zstdEncode(t, reqBody), 1},
		{"large gzip response", "gzip", "gzip", "gzip", gzipEncode(t, largeBatch), 16},
		{"large zstd response", "zstd", "zstd", "zstd", zstdEncode(t, largeBatch), 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := http.Header{}
			header.Set("Content-Encoding", tc.coding)
			if tc.accept != "" {
				header.Set("Accept-Encoding", tc.accept)
			}
			res := doREST(t, plainClient, url, header, tc.body)
			require.Equal(t, http.StatusOK, res.status)
			require.Equal(t, httpcompress.SupportedRequestEncodings, res.acceptEncoding)
			require.Equal(t, tc.wantEncoding, res.contentEncoding)
			require.EqualValues(t, 0, res.body[HTTPReturnCode], res.body[HTTPReturnMessage])
			items, ok := res.body[HTTPReturnData].([]any)
			require.True(t, ok)
			require.Len(t, items, tc.items)
			item := items[0].(map[string]any)
			require.EqualValues(t, 0, item[HTTPReturnCode])
			search := item["search"].(map[string]any)
			require.EqualValues(t, 0, search[HTTPReturnCode])
			rows := search[HTTPReturnData].([]any)
			require.Len(t, rows, 1)
			require.Equal(t, "42", rows[0].(map[string]any)["id"])
		})
	}
	require.Zero(t, decodedBodyReads.Load(),
		"execute_dql must bind the cached gin.BodyBytesKey without re-reading the decoded request body")

	t.Run("ordinary search stays rejected when only DQL queue is full", func(t *testing.T) {
		header := http.Header{}
		header.Set("Content-Encoding", httpcompress.ContentEncodingGzip)
		res := doREST(t, plainClient, srv.URL+versionalV2(EntityCategory, SearchAction), header, gzipEncode(t, []byte(`{"collectionName":"papers","data":[[1,0]]}`)))
		require.Equal(t, http.StatusTooManyRequests, res.status)
	})

	t.Run("request decompression errors", func(t *testing.T) {
		maxRecvKey := params.ProxyGrpcServerCfg.ServerMaxRecvSize.Key
		require.NoError(t, params.Save(maxRecvKey, "256"))
		t.Cleanup(func() { require.NoError(t, params.Reset(maxRecvKey)) })

		hUnsupported := http.Header{"Content-Encoding": {"br"}}
		res := doREST(t, plainClient, url, hUnsupported, reqBody)
		require.Equal(t, http.StatusUnsupportedMediaType, res.status)

		hCorrupt := http.Header{"Content-Encoding": {httpcompress.ContentEncodingGzip}}
		res = doREST(t, plainClient, url, hCorrupt, []byte("not-gzip"))
		require.Equal(t, http.StatusBadRequest, res.status)
		require.EqualValues(t, merr.Code(merr.ErrParameterInvalid), res.body[HTTPReturnCode])

		oversized := []byte(`{"requests":[{"search":{"collectionName":"papers","filter":"` + strings.Repeat("a", 512) + `","data":[[1,0]]}}]}`)
		hBomb := http.Header{"Content-Encoding": {httpcompress.ContentEncodingZstd}}
		res = doREST(t, plainClient, url, hBomb, zstdEncode(t, oversized))
		require.Equal(t, http.StatusRequestEntityTooLarge, res.status)
		require.EqualValues(t, merr.Code(merr.ErrParameterTooLarge), res.body[HTTPReturnCode])
	})

	// Use the real clock because the zstd pool shares codec channels across requests.
	for _, tc := range []struct {
		name, accept, wantEncoding string
		blockFlush                 bool
		flushErr                   error
	}{
		{"flush identity once", "zstd", "", false, nil},
		{"flush compressed response once", "zstd, identity;q=0", "zstd", false, nil},
		{"identity flush reports transport error", "zstd", "", false, io.ErrClosedPipe},
		{"compressed flush reports transport error", "zstd, identity;q=0", "zstd", false, io.ErrClosedPipe},
		{"deadline interrupts identity flush", "zstd", "", true, nil},
		{"deadline interrupts compressed flush", "zstd, identity;q=0", "zstd", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := httpcompress.Handler(DQLStreamingHTTPHandler(engine))
			req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, ExecuteDQLAction),
				bytes.NewReader(zstdEncode(t, []byte(`{"requests":[{"search":{}}],"timeoutMs":0}`))))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", httpcompress.ContentEncodingZstd)
			req.Header.Set("Accept-Encoding", tc.accept)
			req.Header.Set(mhttp.HTTPHeaderRequestTimeout, "1")

			rec := &executeDQLFlushRecorder{ResponseRecorder: httptest.NewRecorder(), t: t, flushErr: tc.flushErr}
			if tc.blockFlush {
				rec.interrupted = make(chan struct{})
			}
			if tc.blockFlush || tc.flushErr != nil {
				require.PanicsWithValue(t, http.ErrAbortHandler, func() { stack.ServeHTTP(rec, req) })
			} else {
				stack.ServeHTTP(rec, req)
			}
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, tc.wantEncoding, rec.Header().Get("Content-Encoding"))
			require.Equal(t, 1, rec.flushes)
		})
	}

	t.Run("compressed pre-commit transport timeout returns 408", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			blockSearch.Store(true)
			defer blockSearch.Store(false)
			stack := httpcompress.Handler(DQLStreamingHTTPHandler(engine))
			req := httptest.NewRequest(http.MethodPost, versionalV2(EntityCategory, ExecuteDQLAction),
				bytes.NewReader(gzipEncode(t, []byte(`{"requests":[{"search":{"collectionName":"papers","data":[[1,0]]}}],"timeoutMs":5000}`))))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", httpcompress.ContentEncodingGzip)
			req.Header.Set("Accept-Encoding", httpcompress.ContentEncodingGzip+", identity;q=0")
			req.Header.Set(mhttp.HTTPHeaderRequestTimeout, "1")

			rec := httptest.NewRecorder()
			stack.ServeHTTP(rec, req)
			require.Equal(t, http.StatusRequestTimeout, rec.Code)
			require.Equal(t, httpcompress.ContentEncodingGzip, rec.Header().Get("Content-Encoding"))
			gr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
			require.NoError(t, err)
			plain, err := io.ReadAll(gr)
			require.NoError(t, err)
			var body ReturnErrMsg
			require.NoError(t, json.Unmarshal(plain, &body))
			require.Equal(t, merr.TimeoutCode, body.Code)
		})
	})
}
