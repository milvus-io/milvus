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
	"bytes"
	"context"
	stdjson "encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/proxy/httpserver/httpcompress"
	mhttp "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/accesslog/info"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type ExecuteDQLReqV2 struct {
	DbName         string               `json:"dbName"`
	Requests       []stdjson.RawMessage `json:"requests"`
	MaxConcurrency uint32               `json:"maxConcurrency"`
	TimeoutMs      *int64               `json:"timeoutMs"`
	Union          stdjson.RawMessage   `json:"union,omitempty"`
	Rerank         stdjson.RawMessage   `json:"rerank,omitempty"`
	Limit          stdjson.RawMessage   `json:"limit,omitempty"`
	Offset         stdjson.RawMessage   `json:"offset,omitempty"`

	headerTimeout *time.Duration
}

func (req *ExecuteDQLReqV2) GetDbName() string { return req.DbName }

func validateExecuteDQLBatchOptions(req *ExecuteDQLReqV2) error {
	for _, option := range []struct {
		name  string
		value stdjson.RawMessage
	}{
		{"union", req.Union},
		{"rerank", req.Rerank},
		{"limit", req.Limit},
		{"offset", req.Offset},
	} {
		if len(option.value) > 0 {
			return merr.WrapErrParameterInvalidMsg("ExecuteDQL does not support batch %q option", option.name)
		}
	}
	return nil
}

func validateExecuteDQLSearchOptions(timeoutMs, dependsOn stdjson.RawMessage) error {
	if len(timeoutMs) > 0 {
		return merr.WrapErrParameterInvalidMsg("ExecuteDQL search does not support %q option", "timeoutMs")
	}
	if len(dependsOn) > 0 {
		return merr.WrapErrParameterInvalidMsg("ExecuteDQL search does not support %q option", "dependsOn")
	}
	return nil
}

type executeDQLProxy interface {
	CheckExecuteDQLAdmission() error
	RunExecuteDQL(context.Context, proxy.ExecuteDQLOptions, []proxy.ExecuteDQLPrepare, proxy.ExecuteDQLExecute) ([]*milvuspb.DQLResult, error)
}

var _ executeDQLProxy = (*proxy.Proxy)(nil)

func bindExecuteDQLRequest(c *gin.Context, req *ExecuteDQLReqV2) error {
	// Reuse bytes already decoded by middleware (such as httpcompress) so the
	// request body is not read and copied a second time.
	var body []byte
	if cached, ok := c.Get(gin.BodyBytesKey); ok {
		body, _ = cached.([]byte)
	}
	if body == nil {
		var err error
		if body, err = io.ReadAll(c.Request.Body); err != nil {
			return err
		}
		c.Set(gin.BodyBytesKey, body)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return io.EOF
	}
	return stdjson.Unmarshal(body, req)
}

// executeDQLAdmission rejects an ExecuteDQL request with 429 before reading or
// decompressing its body when the ExecuteDQL queue is full. RunExecuteDQL still
// makes the authoritative admission decision on enqueue.
func (h *HandlersV2) executeDQLAdmission(c *gin.Context) {
	if p, ok := h.proxy.(executeDQLProxy); ok {
		if err := p.CheckExecuteDQLAdmission(); err != nil {
			rejectQueueFullBeforeDecode(c, err)
		}
	}
}

const executeDQLReadTimeoutKey = "executeDQLReadTimeout"

type executeDQLBodyDeadline struct {
	timeout  *time.Duration
	deadline time.Time
	disarm   func() bool // reports whether the read deadline expired
}

func abortExecuteDQLRead(c *gin.Context, status int, code int32, message string) {
	// Otherwise net/http tries to drain an unread HTTP/1 upload before
	// writing the response, which can block on a stalled client.
	if c.Request.ProtoMajor == 1 {
		c.Header("Connection", "close")
	}
	HTTPAbortReturn(c, status, gin.H{HTTPReturnCode: code, HTTPReturnMessage: message})
}

func executeDQLReceivedAt(ctx context.Context) time.Time {
	if state, ok := ctx.Value(dqlStreamKey{}).(*dqlStreamState); ok && state != nil && !state.receivedAt.IsZero() {
		return state.receivedAt
	}
	return time.Now()
}

func (h *HandlersV2) executeDQLReadTimeout(c *gin.Context) {
	timeout, err := executeDQLHeaderTimeout(c.Request.Header)
	if err != nil {
		abortExecuteDQLRead(c, http.StatusOK, merr.Code(err), err.Error())
		return
	}
	if timeout == nil {
		return
	}
	ctx := c.Request.Context()
	deadline := executeDQLReceivedAt(ctx).Add(*timeout)
	if !time.Now().Before(deadline) {
		abortExecuteDQLRead(c, http.StatusRequestTimeout, merr.TimeoutCode, "request timeout")
		return
	}

	// Leave the server's own read deadline in place until this one fires.
	// Capture the transport here, while the handler owns its Gin writer.
	var transport http.ResponseWriter = c.Writer
	if unwrapper, ok := transport.(interface{ Unwrap() http.ResponseWriter }); ok {
		transport = unwrapper.Unwrap()
	}
	controller := http.NewResponseController(transport)
	readCtx, cancel := context.WithDeadline(ctx, deadline)
	interrupted := make(chan struct{})
	stop := context.AfterFunc(readCtx, func() {
		defer close(interrupted)
		if readCtx.Err() == context.DeadlineExceeded {
			_ = controller.SetReadDeadline(time.Unix(1, 0))
		}
	})
	disarm := sync.OnceValue(func() bool {
		if !stop() {
			<-interrupted
		}
		expired := contextutil.ErrOrDeadlineExceeded(readCtx) == context.DeadlineExceeded
		cancel()
		return expired
	})
	defer disarm()
	c.Request = c.Request.WithContext(httpcompress.WithRequestBodyReadHook(ctx, readCtx, func(c *gin.Context, rejected bool) bool {
		// Disarm before RequestBodyMiddleware writes any rejection response so
		// SetReadDeadline cannot race with an HTTP/1.1 background read, and
		// close HTTP/1.1 connections so net/http does not stall draining unread bytes.
		if disarm() {
			abortExecuteDQLRead(c, http.StatusRequestTimeout, merr.TimeoutCode, "request timeout")
			return true
		}
		if rejected && c.Request.ProtoMajor == 1 {
			c.Header("Connection", "close")
		}
		return false
	}))
	c.Set(executeDQLReadTimeoutKey, &executeDQLBodyDeadline{timeout: timeout, deadline: deadline, disarm: disarm})
	c.Next()
}

func (h *HandlersV2) executeDQLRoute() gin.HandlerFunc {
	respond := newDQLResponseMiddleware(dqlExplicitTransportTimeout)
	handle := wrapperTraceLog(h.executeDQL)
	return restfulSizeMiddleware(func(c *gin.Context) {
		metrics.GetStats(c.Request.Context()).SetNodeID(paramtable.GetNodeID()).SetInboundLabel("ExecuteDQL")
		value, _ := c.Get(executeDQLReadTimeoutKey)
		readDeadline, _ := value.(*executeDQLBodyDeadline)
		req := &ExecuteDQLReqV2{}
		bindErr := bindExecuteDQLRequest(c, req)
		expired := readDeadline != nil && (readDeadline.disarm() || !time.Now().Before(readDeadline.deadline))
		var netErr net.Error
		if expired || errors.Is(bindErr, os.ErrDeadlineExceeded) || errors.Is(bindErr, context.DeadlineExceeded) || (errors.As(bindErr, &netErr) && netErr.Timeout()) {
			abortExecuteDQLRead(c, http.StatusRequestTimeout, merr.TimeoutCode, "request timeout")
			return
		}
		var transportDeadline time.Time
		if readDeadline != nil {
			req.headerTimeout = readDeadline.timeout
			if req.TimeoutMs != nil {
				transportDeadline = readDeadline.deadline
			}
		}
		respond(c, func(c *gin.Context) {
			if bindErr != nil {
				abortRESTPostBinding(c, bindErr)
				return
			}
			handleBoundRESTPost(c, req, handle)
		}, transportDeadline)
	}, true)
}

func executeDQLHeaderTimeout(header http.Header) (*time.Duration, error) {
	values := header.Values(mhttp.HTTPHeaderRequestTimeout)
	if len(values) == 0 {
		return nil, nil
	}
	const maxSeconds = math.MaxInt64 / int64(time.Second)
	seconds, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil || seconds < 0 || seconds > maxSeconds {
		return nil, merr.WrapErrParameterInvalidMsg("%s must be an integer between 0 and %d seconds, got %q",
			mhttp.HTTPHeaderRequestTimeout, maxSeconds, values[0])
	}
	timeout := time.Duration(seconds) * time.Second
	return &timeout, nil
}

func (h *HandlersV2) executeDQL(ctx context.Context, c *gin.Context, anyReq any, dbName string) (any, error) {
	fail := func(err error) (any, error) {
		if errors.Is(err, merr.ErrServiceTooManyRequests) {
			rejectQueueFull(c, err)
		} else {
			status := http.StatusOK
			if errors.Is(err, merr.ErrNeedAuthenticate) {
				status = http.StatusUnauthorized
			}
			HTTPAbortReturn(c, status, gin.H{
				HTTPReturnCode:    merr.Code(err),
				HTTPReturnMessage: err.Error(),
			})
		}
		return nil, err
	}

	username := c.GetString(ContextUsername)
	if h.checkAuth && username == "" {
		return fail(merr.ErrNeedAuthenticate)
	}
	p, ok := h.proxy.(executeDQLProxy)
	if !ok {
		return fail(merr.Wrap(merr.ErrServiceUnimplemented, "ExecuteDQL is unavailable"))
	}
	req := anyReq.(*ExecuteDQLReqV2)
	if len(req.Requests) == 0 {
		return fail(merr.WrapErrParameterMissingMsg("ExecuteDQL requires at least one operation"))
	}
	if err := proxy.CheckExecuteDQLBatchSize(len(req.Requests)); err != nil {
		return fail(err)
	}
	if err := validateExecuteDQLBatchOptions(req); err != nil {
		return fail(err)
	}
	receivedAt := executeDQLReceivedAt(ctx)
	deadline, err := proxy.ExecuteDQLExecutionDeadline(receivedAt, req.TimeoutMs)
	if err != nil {
		return fail(err)
	}
	if req.TimeoutMs == nil {
		timeout := paramtable.Get().HTTPCfg.RequestTimeoutMs.GetAsDuration(time.Millisecond)
		if req.headerTimeout != nil {
			timeout = *req.headerTimeout
		}
		deadline = receivedAt.Add(timeout)
	}
	vectorEncoding, err := parseFloatVectorEncoding(c.Request.Header)
	if err != nil {
		return fail(err)
	}
	allowJS, _ := strconv.ParseBool(c.Request.Header.Get(HTTPHeaderAllowInt64))

	// Preparers and attempts can outlive the response. Copy the caller before
	// starting workers and give every authorization hook its own Gin context.
	caller := c.Copy()
	preparers := make([]proxy.ExecuteDQLPrepare, len(req.Requests))
	schemas := make([]*schemapb.CollectionSchema, len(req.Requests))
	for i, item := range req.Requests {
		var operation map[string]stdjson.RawMessage
		if err := stdjson.Unmarshal(item, &operation); err != nil {
			return fail(merr.WrapErrParameterInvalidMsg("requests[%d] must contain a search object", i))
		}
		search := bytes.TrimSpace(operation["search"])
		if len(operation) != 1 || len(search) == 0 || search[0] != '{' {
			return fail(merr.WrapErrParameterInvalidMsg("requests[%d] must contain a search object", i))
		}
		preparers[i] = func(ctx context.Context) (*milvuspb.SearchRequest, error) {
			request, schema, err := h.prepareExecuteDQLItem(ContextWithGin(ctx, caller.Copy()), search, dbName)
			schemas[i] = schema
			return request, err
		}
	}

	options := proxy.ExecuteDQLOptions{MaxConcurrency: req.MaxConcurrency, ExecutionDeadline: deadline}
	results, err := p.RunExecuteDQL(ctx, options, preparers, func(ctx context.Context, search *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
		db, collection := search.GetDbName(), search.GetCollectionName()
		ctx = ContextWithGin(ctx, caller.Copy())
		ctx, requestMetrics := proxy.WithRequestMetrics(ctx)
		result, err := h.executeExecuteDQLItem(ctx, search, username)
		requestMetrics.Record("Search", db, collection, result, err)
		return result, err
	})
	if err != nil {
		return fail(err)
	}
	data := make([]gin.H, len(results))
	for i, result := range results {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Publishing a successful result also publishes its preparer's
		// schema. Failed slots may still have a preparer unwinding.
		if merr.Ok(result.GetStatus()) && result.GetSearch() != nil {
			data[i] = renderExecuteDQLSearch(ctx, i, result.GetSearch(), allowJS, schemas[i], vectorEncoding)
		} else {
			data[i] = renderExecuteDQLItemFailure(result.GetStatus())
		}
		results[i] = nil
	}
	HTTPReturnStream(c, http.StatusOK, gin.H{HTTPReturnCode: merr.Code(nil), HTTPReturnData: data})
	return merr.Success(), nil
}

func renderExecuteDQLSearch(ctx context.Context, index int, result *milvuspb.SearchResults, allowJS bool, schema *schemapb.CollectionSchema, encoding floatVectorEncoding) (item gin.H) {
	defer func() {
		if r := recover(); r != nil {
			mlog.Error(ctx, "ExecuteDQL Search result formatting panicked", mlog.Int("itemIndex", index),
				mlog.Err(merr.ErrServiceInternal), mlog.Any("panic", r), mlog.ByteString("stack", debug.Stack()))
			item = renderExecuteDQLItemFailure(merr.Status(merr.ErrServiceInternal))
		}
	}()
	search, _ := buildRESTSearchResponse(ctx, result, allowJS, schema, encoding)
	if search[HTTPReturnCode] != merr.Code(nil) {
		return gin.H{HTTPReturnCode: search[HTTPReturnCode], HTTPReturnMessage: search[HTTPReturnMessage]}
	}
	// Encoding can still fail on a projected field, such as a non-finite vector.
	// Finish it here while the failure belongs to this item.
	encoded, err := json.Marshal(search)
	if err != nil {
		mlog.RatedWarn(ctx, 1, "failed to encode ExecuteDQL Search result", mlog.Int("itemIndex", index), mlog.Err(err))
		return gin.H{HTTPReturnCode: merr.Code(merr.ErrInvalidSearchResult), HTTPReturnMessage: resultErrMessage(err)}
	}
	return gin.H{HTTPReturnCode: merr.Code(nil), "search": stdjson.RawMessage(encoded)}
}

func renderExecuteDQLItemFailure(status *commonpb.Status) gin.H {
	if merr.Ok(status) {
		status = merr.Status(merr.WrapErrServiceInternalMsg("ExecuteDQL succeeded without a Search result"))
	}
	return gin.H{HTTPReturnCode: merr.Code(merr.Error(status)), HTTPReturnMessage: status.GetReason()}
}

func (h *HandlersV2) prepareExecuteDQLItem(ctx context.Context, body []byte, fallbackDB string) (*milvuspb.SearchRequest, *schemapb.CollectionSchema, error) {
	type executeDQLSearchReq struct {
		SearchReqV2
		TimeoutMs stdjson.RawMessage `json:"timeoutMs,omitempty"`
		DependsOn stdjson.RawMessage `json:"dependsOn,omitempty"`
	}
	var httpReq executeDQLSearchReq
	if err := stdjson.Unmarshal(body, &httpReq); err != nil {
		return nil, nil, restSearchError{
			responseError: merr.ErrIncorrectParameterFormat,
			message:       merr.ErrIncorrectParameterFormat.Error() + ", error: " + err.Error(),
			cause:         err,
		}
	}
	if err := validateExecuteDQLSearchOptions(httpReq.TimeoutMs, httpReq.DependsOn); err != nil {
		return nil, nil, err
	}
	if err := binding.Validator.ValidateStruct(&httpReq.SearchReqV2); err != nil {
		return nil, nil, restSearchError{
			responseError: merr.ErrMissingRequiredParameters,
			message:       merr.ErrMissingRequiredParameters.Error() + ", error: " + err.Error(),
			cause:         err,
		}
	}
	dbName := httpReq.GetDbName()
	if dbName == "" {
		dbName = fallbackDB
	}
	ctx = contextutil.SetToIncomingContext(ctx, util.HeaderDBName, dbName)
	req, err := newRESTSearchRequest(ctx, &httpReq.SearchReqV2, dbName)
	if err != nil {
		return nil, nil, err
	}
	if h.checkAuth {
		authCtx, requestMetrics := proxy.WithRequestMetrics(ctx)
		accessInfo := info.NewGrpcAccessInfo(authCtx, &grpc.UnaryServerInfo{FullMethod: milvuspb.MilvusService_Search_FullMethodName}, req)
		authCtx = context.WithValue(authCtx, accesslog.AccessKey{}, accessInfo)
		if _, err := h.authorizeExecuteDQLSearch(authCtx, req); err != nil {
			accessInfo.SetResult(nil, err)
			accesslog.Write(accessInfo)
			requestMetrics.Record("Search", dbName, req.GetCollectionName(), nil, err)
			return nil, nil, err
		}
	}
	schema, err := proxy.GetCachedCollectionSchema(ctx, h.metaCache(), dbName, httpReq.CollectionName)
	if err != nil {
		return nil, nil, err
	}
	if schema == nil || schema.CollectionSchema == nil {
		return nil, nil, merr.WrapErrServiceInternalMsg("Search collection metadata has no schema")
	}
	if err := prepareRESTSearch(ctx, req, &httpReq.SearchReqV2, schema.CollectionSchema, string(body)); err != nil {
		return nil, nil, err
	}
	if err := dql.NormalizeExecuteDQLNQ(req); err != nil {
		return nil, nil, err
	}
	return req, schema.CollectionSchema, nil
}

func (h *HandlersV2) executeExecuteDQLItem(ctx context.Context, req *milvuspb.SearchRequest, username string) (result *milvuspb.SearchResults, err error) {
	const searchMethod = milvuspb.MilvusService_Search_FullMethodName
	ctx = contextutil.SetToIncomingContext(ctx, util.HeaderDBName, req.GetDbName())
	// Each attempt owns the consistency, request, and outcome of its Search log.
	// Start before authorization and quota so their rejections are logged too.
	accessInfo := info.NewGrpcAccessInfo(ctx, &grpc.UnaryServerInfo{FullMethod: searchMethod}, req)
	ctx = context.WithValue(ctx, accesslog.AccessKey{}, accessInfo)
	defer func() {
		logErr := err
		if result == nil && logErr == nil {
			// The item goroutine handles the panic after this defer.
			logErr = merr.ErrServiceInternal
		}
		accessInfo.SetResult(result, logErr)
		accesslog.Write(accessInfo)
	}()
	if h.checkAuth {
		ctx, err = h.authorizeExecuteDQLSearch(ctx, req)
		if err != nil {
			return nil, err
		}
		accessInfo.UpdateCtx(ctx)
	}
	response, err := proxy.HookInterceptor(ctx, req, username, searchMethod, func(reqCtx context.Context, req any) (resp any, err error) {
		accessInfo.UpdateCtx(reqCtx)
		defer func() {
			if r := recover(); r != nil {
				panicErr := merr.WrapErrServiceInternalMsg("ExecuteDQL Search panicked")
				mlog.Error(reqCtx, "ExecuteDQL Search panicked", mlog.Err(panicErr), mlog.Any("panic", r), mlog.ByteString("stack", debug.Stack()))
				resp, err = &milvuspb.SearchResults{Status: merr.Status(panicErr)}, nil
			}
		}()
		if err := h.checkExecuteDQLQuota(reqCtx, req.(*milvuspb.SearchRequest)); err != nil {
			// After must see the native failure status to release resources
			// allocated by Before, including on attempts that will be retried.
			return &milvuspb.SearchResults{Status: proxy.ExecuteDQLErrorStatus(err)}, nil
		}
		return h.proxy.Search(reqCtx, req.(*milvuspb.SearchRequest))
	})
	if err != nil {
		return nil, err
	}
	result, ok := response.(*milvuspb.SearchResults)
	if !ok || result == nil {
		return nil, merr.WrapErrServiceInternalMsg("Search returned an invalid response")
	}
	return result, nil
}

func (h *HandlersV2) authorizeExecuteDQLSearch(ctx context.Context, req *milvuspb.SearchRequest) (context.Context, error) {
	ctx, err := proxy.PrivilegeInterceptorWithMetaCache(h.metaCache)(ctx, req)
	if err != nil {
		hookutil.GetExtension().ReportAction(ctx, req, WrapErrorToResponse(err), nil, milvuspb.MilvusService_Search_FullMethodName, hookutil.ActionAuthorize)
	}
	return ctx, err
}

func (h *HandlersV2) checkExecuteDQLQuota(ctx context.Context, req *milvuspb.SearchRequest) error {
	if !paramtable.Get().QuotaConfig.QuotaAndLimitsEnabled.GetAsBool() {
		return nil
	}
	dbID, parts, rateType, nq, err := proxy.GetExecuteDQLQuotaInfo(ctx, h.metaCache(), req)
	if err != nil {
		return err
	}
	_, err = checkQuota(ctx, req, h.proxy, dbID, parts, rateType, nq)
	return err
}
