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

package proxy

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/failpoint"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/peer"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/proxy/faultevidence"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// registerRequest records a DQL request at the top of its RPC method and
// returns the ctx the request must run under. The returned entry may be nil
// (registration is best effort: the request still executes, it is only not
// listable) and every helper here accepts a nil entry.
//
// This must be called from the public RPC method itself, not from the inner
// search/query helpers: those are re-entered by the retry wrapper, by the
// requery and by the search-by-primary-key vector fetch, and would register
// one request several times.
func (node *Proxy) registerRequest(ctx context.Context, info reqregistry.Info) (context.Context, *reqregistry.Entry) {
	if node.requests == nil {
		return ctx, nil
	}
	if parent := reqregistry.FromContext(ctx); parent != nil &&
		parent.Type() == reqregistry.TypeExecuteDQL && info.Type == reqregistry.TypeSearch {
		// A batch's Search attempts share its identity and task linkage. Return
		// no owned entry: finishing or unregistering a child must not end the
		// batch, including when that child is about to be retried.
		return ctx, nil
	}
	// The registry names the request itself, from the proxy id, the process
	// start and a local sequence: registration takes no lock and no call to
	// the coordinator, so it cannot fail.
	info.ProxyID = paramtable.GetNodeID()
	info.User = GetCurUserFromContextOrDefault(ctx)
	info.ClientAddr = clientAddrFromContext(ctx)
	if info.TraceID == "" {
		if sc := trace.SpanFromContext(ctx).SpanContext(); sc.HasTraceID() {
			info.TraceID = sc.TraceID().String()
		}
	}
	failpoint.Inject("rrTrace", func(enabled failpoint.Value) {
		if enabled == true {
			ctx = faultevidence.WithCounter(ctx)
		}
	})
	return node.requests.Register(ctx, info)
}

// unregisterRequest removes the entry when the RPC method returns.
func (node *Proxy) unregisterRequest(entry *reqregistry.Entry) {
	if node.requests == nil || entry == nil {
		return
	}
	node.requests.Unregister(entry)
}

// statusIfCanceled replaces status with merr.ErrRequestCanceled when the
// request ctx was ended by an operator cancel. Inner layers only ever see the
// plain ctx error; this single conversion at the outermost RPC layer is what
// lets the client tell an operator cancel from its own timeout.
func statusIfCanceled(ctx context.Context, status *commonpb.Status) *commonpb.Status {
	if cause := reqregistry.CancelCause(ctx); cause != nil {
		return merr.Status(cause)
	}
	return status
}

// finishRequest fixes the answer of a registered request. It must be the last
// thing the RPC method does before returning, on every path: after it an
// operator cancel no longer applies to the request and is reported as not
// found, and a cancel that came before it turns status into
// merr.ErrRequestCanceled, so the operator and the client never disagree
// about whether the request was canceled.
func finishRequest(ctx context.Context, entry *reqregistry.Entry, status *commonpb.Status) *commonpb.Status {
	entry.Finish()
	status = statusIfCanceled(ctx, status)
	failpoint.Inject("rrTrace", func(enabled failpoint.Value) {
		if enabled == true {
			if entry != nil && trace.SpanFromContext(ctx).IsRecording() {
				_, evidence := otel.Tracer("milvus.request-evidence").Start(ctx, "Proxy request terminal")
				evidence.AddEvent("milvus.proxy.request.terminal", trace.WithAttributes(
					attribute.Int64("application_code", int64(status.GetCode())),
					attribute.Int64("attempt_count", faultevidence.Count(ctx)),
					attribute.Bool("operator_canceled", reqregistry.CancelCause(ctx) != nil),
					attribute.Int64("operator_cancel_effective_ns", faultevidence.CancelEffectiveUnixNano(ctx)),
				))
				evidence.End()
			}
		}
	})
	return status
}

// listRunningRequests returns the requests registered on this proxy.
func (node *Proxy) listRunningRequests(filter reqregistry.Filter) []reqregistry.Info {
	if node.requests == nil {
		return nil
	}
	return node.requests.List(filter, time.Now())
}

// cancelRequests cancels the given requests on this proxy on behalf of
// operator, writes one audit line per request this call stopped and counts
// it. A request an earlier call already stopped is returned too, in state
// Canceling, but is neither logged nor counted again. A non-empty owner
// limits the call to requests that user issued.
func (node *Proxy) cancelRequests(ctx context.Context, requestIDs []string, owner, operator, reason string) (canceled []reqregistry.Info, notFound []string) {
	if node.requests == nil {
		return nil, requestIDs
	}
	canceled, repeated, notFound := node.requests.Cancel(requestIDs, owner, operator, reason, time.Now())
	nodeID := strconv.FormatInt(paramtable.GetNodeID(), 10)
	for _, info := range canceled {
		mlog.Info(ctx, "request canceled by operator",
			mlog.String("operator", operator),
			mlog.String("reason", reason),
			mlog.String("requestID", info.RequestID),
			mlog.String("type", info.Type),
			mlog.String("db", info.DBName),
			mlog.String("collection", info.CollectionName),
			mlog.String("user", info.User),
			mlog.String("clientAddr", info.ClientAddr),
			mlog.Int64("nq", info.NQ),
			mlog.Int64("topk", info.TopK),
			mlog.Int64("elapsedMs", info.ElapsedMS),
			mlog.Int64s("taskIDs", info.TaskIDs),
			mlog.String("traceID", info.TraceID))
		metrics.ProxyRequestCanceledTotal.WithLabelValues(nodeID, info.Type).Inc()
	}
	return append(canceled, repeated...), notFound
}

func clientAddrFromContext(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return ""
	}
	return p.Addr.String()
}

// kvInt64 returns the first of keys present in kvs as an int64, or 0.
func kvInt64(kvs []*commonpb.KeyValuePair, keys ...string) int64 {
	for _, key := range keys {
		if raw, err := funcutil.GetAttrByKeyFromRepeatedKV(key, kvs); err == nil {
			if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
				return v
			}
		}
	}
	return 0
}

func searchRequestInfo(request *milvuspb.SearchRequest) reqregistry.Info {
	return reqregistry.Info{
		Type:           reqregistry.TypeSearch,
		DBName:         request.GetDbName(),
		CollectionName: request.GetCollectionName(),
		NQ:             searchRequestNq(request),
		TopK:           kvInt64(request.GetSearchParams(), common.TopKKey, LimitKey),
		Expr:           request.GetDsl(),
	}
}

func hybridSearchRequestInfo(request *milvuspb.HybridSearchRequest) reqregistry.Info {
	var nq, topk int64
	expr := ""
	for _, sub := range request.GetRequests() {
		nq += searchRequestNq(sub)
		if k := kvInt64(sub.GetSearchParams(), common.TopKKey, LimitKey); k > topk {
			topk = k
		}
		if expr == "" {
			expr = sub.GetDsl()
		}
	}
	if k := kvInt64(request.GetRankParams(), LimitKey, common.TopKKey); k > 0 {
		topk = k
	}
	return reqregistry.Info{
		Type:           reqregistry.TypeHybridSearch,
		DBName:         request.GetDbName(),
		CollectionName: request.GetCollectionName(),
		NQ:             nq,
		TopK:           topk,
		Expr:           expr,
	}
}

func queryRequestInfo(request *milvuspb.QueryRequest) reqregistry.Info {
	return reqregistry.Info{
		Type:           reqregistry.TypeQuery,
		DBName:         request.GetDbName(),
		CollectionName: request.GetCollectionName(),
		TopK:           kvInt64(request.GetQueryParams(), LimitKey),
		Expr:           request.GetExpr(),
	}
}

// toRunningRequestInfo converts a registry snapshot to its wire form.
func toRunningRequestInfo(info reqregistry.Info) *milvuspb.RunningRequestInfo {
	return &milvuspb.RunningRequestInfo{
		RequestId:      info.RequestID,
		ProxyId:        info.ProxyID,
		Type:           info.Type,
		DbName:         info.DBName,
		CollectionName: info.CollectionName,
		User:           info.User,
		ClientAddr:     info.ClientAddr,
		Nq:             info.NQ,
		Topk:           info.TopK,
		Expr:           info.Expr,
		StartTimeMs:    info.StartTime.UnixMilli(),
		QueuedMs:       info.QueuedMS,
		ElapsedMs:      info.ElapsedMS,
		State:          info.State,
		TaskIds:        info.TaskIDs,
		TraceId:        info.TraceID,
		Cancellable:    info.Cancellable,
	}
}

func toRunningRequestInfos(infos []reqregistry.Info) []*milvuspb.RunningRequestInfo {
	out := make([]*milvuspb.RunningRequestInfo, 0, len(infos))
	for _, info := range infos {
		out = append(out, toRunningRequestInfo(info))
	}
	return out
}

// ListRunningRequests reports the requests the whole cluster is serving.
//
// The call is answered by the coordinator, which asks every proxy, because a
// client is connected to one proxy but asks about the cluster. This proxy does
// not add its own registry on top of that answer: it is part of the fan-out,
// and querying it twice would list its requests twice.
func (node *Proxy) ListRunningRequests(ctx context.Context, request *milvuspb.ListRunningRequestsRequest) (*milvuspb.ListRunningRequestsResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &milvuspb.ListRunningRequestsResponse{Status: merr.Status(err)}, nil
	}
	featureusage.Hit(featureusage.FeatureRunningRequestsList)

	if ownRequestsOnly(ctx) {
		user, err := restrictToCaller(ctx, request.GetUser(), commonpb.ObjectPrivilege_PrivilegeListRunningRequests)
		if err != nil {
			return &milvuspb.ListRunningRequestsResponse{Status: merr.Status(err)}, nil
		}
		request.User = user
	}

	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-ListRunningRequests")
	defer sp.End()

	request.Base = commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_ListRunningRequests))
	resp, err := node.mixCoord.ListRunningRequests(ctx, request)
	if err != nil {
		return &milvuspb.ListRunningRequestsResponse{Status: merr.Status(err)}, nil
	}
	return resp, nil
}

// ownRequestsOnlyKey marks a running-request call whose caller lacks the
// privilege for other users' requests.
type ownRequestsOnlyKey struct{}

func withOwnRequestsOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, ownRequestsOnlyKey{}, true)
}

func ownRequestsOnly(ctx context.Context) bool {
	held, _ := ctx.Value(ownRequestsOnlyKey{}).(bool)
	return held
}

// restrictToCaller resolves the user a running-request call may act on when
// the caller is held to their own requests: no user named means the caller,
// and naming anyone else needs the privilege the caller does not have.
func restrictToCaller(ctx context.Context, user string, privilege commonpb.ObjectPrivilege) (string, error) {
	caller := GetCurUserFromContextOrDefault(ctx)
	if user == "" || user == caller {
		return caller, nil
	}
	return "", merr.WrapErrPrivilegeNotPermitted("%s is needed to act on requests of user %s", privilege.String(), user)
}

// CancelRequests stops the given requests wherever in the cluster they run.
func (node *Proxy) CancelRequests(ctx context.Context, request *milvuspb.CancelRequestsRequest) (*milvuspb.CancelRequestsResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &milvuspb.CancelRequestsResponse{Status: merr.Status(err)}, nil
	}
	featureusage.Hit(featureusage.FeatureRunningRequestsCancel)
	if len(request.GetRequestIds()) == 0 {
		return &milvuspb.CancelRequestsResponse{
			Status: merr.Status(merr.WrapErrParameterMissingMsg("request_ids cannot be empty")),
		}, nil
	}

	if ownRequestsOnly(ctx) {
		user, err := restrictToCaller(ctx, request.GetUser(), commonpb.ObjectPrivilege_PrivilegeCancelRequests)
		if err != nil {
			return &milvuspb.CancelRequestsResponse{Status: merr.Status(err)}, nil
		}
		request.User = user
	}

	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-CancelRequests")
	defer sp.End()

	// The operator is known here, where the caller authenticated, and nowhere
	// downstream: the internal calls are new connections that carry no user.
	// So the audit trail is written here, once, over the whole cluster's
	// answer. The answer also carries requests that were already on their way
	// out (state Canceling, canceled by an earlier call): those are not this
	// operator's doing and get no audit line, so the log keeps naming the
	// operator who actually stopped each request.
	operator := GetCurUserFromContextOrDefault(ctx)
	request.Base = commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_CancelRequests))
	resp, err := node.mixCoord.CancelRequests(ctx, request)
	if err != nil {
		return &milvuspb.CancelRequestsResponse{Status: merr.Status(err)}, nil
	}
	for _, info := range resp.GetCanceled() {
		if info.GetState() == reqregistry.StateCanceling {
			continue
		}
		mlog.Info(ctx, "request canceled by operator",
			mlog.String("operator", operator),
			mlog.String("reason", request.GetReason()),
			mlog.String("requestID", info.GetRequestId()),
			mlog.Int64("servedByProxyID", info.GetProxyId()),
			mlog.String("type", info.GetType()),
			mlog.String("db", info.GetDbName()),
			mlog.String("collection", info.GetCollectionName()),
			mlog.String("user", info.GetUser()),
			mlog.String("clientAddr", info.GetClientAddr()),
			mlog.Int64("nq", info.GetNq()),
			mlog.Int64("topk", info.GetTopk()),
			mlog.Int64("elapsedMs", info.GetElapsedMs()),
			mlog.Int64s("taskIDs", info.GetTaskIds()),
			mlog.String("traceID", info.GetTraceId()))
	}
	return resp, nil
}

// ListLocalRunningRequests answers for this proxy alone. The coordinator calls
// it on every proxy and merges the answers.
func (node *Proxy) ListLocalRunningRequests(ctx context.Context, request *milvuspb.ListRunningRequestsRequest) (*milvuspb.ListRunningRequestsResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &milvuspb.ListRunningRequestsResponse{Status: merr.Status(err)}, nil
	}

	infos := node.listRunningRequests(reqregistry.Filter{
		DBName:         request.GetDbName(),
		CollectionName: request.GetCollectionName(),
		User:           request.GetUser(),
		MinElapsedMs:   request.GetMinElapsedMs(),
	})
	return &milvuspb.ListRunningRequestsResponse{
		Status:   merr.Success(),
		Requests: toRunningRequestInfos(infos),
	}, nil
}

// CancelLocalRequests cancels, on this proxy alone, those of the given ids it
// holds. Ids it does not hold are reported as not found: another proxy may
// hold them, and only the coordinator sees every answer.
func (node *Proxy) CancelLocalRequests(ctx context.Context, request *milvuspb.CancelRequestsRequest) (*milvuspb.CancelRequestsResponse, error) {
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return &milvuspb.CancelRequestsResponse{Status: merr.Status(err)}, nil
	}

	// The operator authenticated against the proxy that received the public
	// call, not against this one, so the canceled client is told the reason
	// rather than a name this node cannot vouch for. The audit line naming the
	// operator is written there.
	canceled, notFound := node.cancelRequests(ctx, request.GetRequestIds(), request.GetUser(), "", request.GetReason())
	failpoint.Inject("dropCancelReplyAfterApply", func(enabled failpoint.Value) {
		if enabled == true {
			if len(canceled) > 0 && strings.HasPrefix(request.GetReason(), "lost-cancel-reply-") {
				if _, bounded := ctx.Deadline(); bounded {
					<-ctx.Done()
					failpoint.Return(nil, ctx.Err())
				}
			}
		}
	})
	return &milvuspb.CancelRequestsResponse{
		Status:   merr.Success(),
		Canceled: toRunningRequestInfos(canceled),
		NotFound: notFound,
	}, nil
}
