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
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (node *Proxy) readCapacity() int64 { return Params.ProxyCfg.MaxTaskNum.GetAsInt64() }

// admitRead takes one slot for a public RPC, including its retries and nested reads.
func (node *Proxy) admitRead(ctx context.Context) (queryclient.ViewQueryClient, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if err := merr.CheckHealthy(node.GetStateCode()); err != nil {
		return nil, err
	}
	limit := node.readCapacity()
	for {
		active := node.publicReads.Load()
		if active >= limit {
			scheduler.MarkDQLAdmissionRejected(ctx)
			return nil, merr.WrapErrTooManyRequests(int32(limit))
		}
		if node.publicReads.CAS(active, active+1) {
			break
		}
	}
	client := node.viewQueryClient
	if client == nil {
		node.publicReads.Dec()
		return nil, merr.WrapErrServiceInternalMsg("view query client is not initialized")
	}
	return client, nil
}

type readResult interface {
	proto.Message
	GetStatus() *commonpb.Status
}
type readOperation struct {
	info      reqregistry.Info
	label, op string
	request   proto.Message
}

func runPublicRead[T readResult](ctx context.Context, node *Proxy, op readOperation, run func(context.Context, queryclient.ViewQueryClient, queryclient.RequestOptions) (T, queryclient.ExecutionMeta, error)) (result T, status *commonpb.Status) {
	ctx, entry := node.registerRequest(ctx, op.info)
	defer node.unregisterRequest(entry)
	ctx, timing := startDQL(ctx, op.info.Type)
	defer func() { timing.End(status, nil) }()
	ctx, span := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-"+op.info.Type)
	defer span.End()
	accesslog.SetColdSearch(ctx, false)
	metrics.GetStats(ctx).SetNodeID(paramtable.GetNodeID()).SetInboundLabel(op.label).SetDatabaseName(op.info.DBName).SetCollectionName(op.info.CollectionName)
	if op.info.NQ > 0 {
		metrics.ProxyReceivedNQ.WithLabelValues(paramtable.GetStringNodeID(), op.label, op.info.DBName, op.info.CollectionName).Add(float64(op.info.NQ))
	}
	client, err := node.admitRead(ctx)
	if err != nil {
		return result, finishRequest(ctx, entry, merr.Status(err))
	}
	defer node.publicReads.Dec()
	if entry != nil {
		entry.MarkRunning(0)
	}
	reporter := extension.RequestUsageReporter()
	username, _ := GetCurUserFromContext(ctx)
	options := queryclient.RequestOptions{QueryLabel: op.label, Username: username, CollectReadUsage: reporter != nil}
	var reports legacyReadReports
	if op.label == metrics.QueryLabel {
		options.MustUsePartitionKey = Params.ProxyCfg.MustUsePartitionKey.GetAsBool()
	} else {
		options.OnSearchPass = func(result *milvuspb.SearchResults, related int64, cost segcore.StorageCost, groundTruth bool) {
			op.observeScan(cost)
			if reporter == nil {
				reports.collectSearch(result, related, cost, groundTruth)
			}
		}
	}
	started := time.Now()
	result, meta, err := run(ctx, client, options)
	wait := time.Since(started)
	if err == nil {
		err = merr.CheckRPCCall(result, nil)
	}
	if ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	status = result.GetStatus()
	if err != nil {
		status = merr.Status(err)
	}
	status = finishRequest(ctx, entry, status)
	if !merr.Ok(status) {
		return result, status
	}
	metrics.ProxyWaitForSearchResultLatency.WithLabelValues(paramtable.GetStringNodeID(), op.label).Observe(float64(wait.Milliseconds()))
	node.observeRead(ctx, op, meta, time.Since(timing.started))
	SetStorageCost(status, meta.StorageCost)
	if reporter != nil {
		reportReadUsage(ctx, status, reporter, op.op, op.info.DBName, meta.Usage)
	} else {
		if op.label == metrics.QueryLabel {
			reports = append(reports, legacyReadPass{resultSize: proto.Size(result), relatedDataSize: meta.RelatedDataSize, allCount: meta.AllCount})
		}
		reports.report(ctx, status, op.op, op.info.DBName)
	}
	return result, status
}

// Search passes complete independently of final RPC reporting and billing.
func (op *readOperation) observeScan(cost segcore.StorageCost) {
	if !Params.QueryNodeCfg.StorageUsageTrackingEnabled.GetAsBool() {
		return
	}
	id, db, collection := paramtable.GetStringNodeID(), op.info.DBName, op.info.CollectionName
	metrics.ProxyScannedRemoteMB.WithLabelValues(id, op.label, db, collection).Add(float64(cost.ScannedRemoteBytes) / (1024 * 1024))
	metrics.ProxyScannedTotalMB.WithLabelValues(id, op.label, db, collection).Add(float64(cost.ScannedTotalBytes) / (1024 * 1024))
}

func (node *Proxy) observeRead(ctx context.Context, op readOperation, meta queryclient.ExecutionMeta, elapsed time.Duration) {
	id, db, collection := paramtable.GetStringNodeID(), op.info.DBName, op.info.CollectionName
	rg := extension.QueryResourceGroupFromContext(ctx)
	metrics.ProxySQLatency.WithLabelValues(id, op.label, db, collection, rg).Observe(float64(elapsed.Milliseconds()))
	if op.label != metrics.QueryLabel {
		vectors := float64(meta.NumQueries)
		if hybrid, ok := op.request.(*milvuspb.HybridSearchRequest); ok {
			vectors *= float64(len(hybrid.GetRequests()))
		}
		metrics.ProxySearchVectors.WithLabelValues(id, db, collection, rg).Add(vectors)
	}
	if meta.FallbackSearchCount > 0 {
		metrics.ProxyRetrySearchCount.WithLabelValues(id, op.label, db, collection).Add(float64(meta.FallbackSearchCount))
	}
	if meta.FallbackStillInsufficient {
		metrics.ProxyRetrySearchResultInsufficientCount.WithLabelValues(id, op.label, db, collection).Inc()
	}
	if meta.RecallSearchCount > 0 {
		metrics.ProxyRecallSearchCount.WithLabelValues(id, op.label, db, collection).Add(float64(meta.RecallSearchCount))
	}
	if op.label == metrics.QueryLabel {
		op.observeScan(meta.StorageCost)
	}
	if elapsed/time.Duration(max(1, op.info.NQ)) < Params.ProxyCfg.SlowQuerySpanInSeconds.GetAsDuration(time.Second) {
		return
	}
	user := GetCurUserFromContextOrDefault(ctx)
	traceID := trace.SpanContextFromContext(ctx).TraceID().String()
	expr := op.info.Expr
	if hybrid, ok := op.request.(*milvuspb.HybridSearchRequest); ok {
		expr = (&hybridSearchRequestExprLogger{req: hybrid}).String()
	}
	mlog.Info(ctx, rpcSlow(op.info.Type), mlog.Duration("duration", elapsed), mlog.Uint64("guarantee_timestamp", meta.GuaranteeTimestamp), mlog.Int64("nq", op.info.NQ), mlog.String("expr", expr))
	metrics.ProxySlowQueryCount.WithLabelValues(id, op.label).Inc()
	if node.slowQueries == nil {
		return
	}
	var record *metricsinfo.SlowQuery
	switch req := op.request.(type) {
	case *milvuspb.QueryRequest:
		record = metricsinfo.NewSlowQueryWithQueryRequest(req, user, elapsed, traceID)
	case *milvuspb.SearchRequest:
		record = metricsinfo.NewSlowQueryWithSearchRequest(req, user, elapsed, traceID)
	case *milvuspb.HybridSearchRequest:
		display := frontend.ConvertHybridSearchToSearch(req)
		record = metricsinfo.NewSlowQueryWithSearchRequest(display, user, elapsed, traceID)
	}
	node.slowQueries.Add(node.slowQueryID.Inc(), record)
}

func (node *Proxy) Search(ctx context.Context, req *milvuspb.SearchRequest) (*milvuspb.SearchResults, error) {
	op := readOperation{searchRequestInfo(req), metrics.SearchLabel, hookutil.OpTypeSearch, req}
	result, status := runPublicRead(ctx, node, op, func(ctx context.Context, client queryclient.ViewQueryClient, opts queryclient.RequestOptions) (*milvuspb.SearchResults, queryclient.ExecutionMeta, error) {
		r, err := client.Search(ctx, &queryclient.SearchRequest{Req: req, Options: opts})
		if err != nil {
			return nil, queryclient.ExecutionMeta{}, err
		}
		return r.Results, r.Meta, nil
	})
	if !merr.Ok(status) {
		return &milvuspb.SearchResults{Status: status}, nil
	}
	return result, nil
}

func (node *Proxy) HybridSearch(ctx context.Context, req *milvuspb.HybridSearchRequest) (*milvuspb.SearchResults, error) {
	op := readOperation{hybridSearchRequestInfo(req), metrics.HybridSearchLabel, hookutil.OpTypeHybridSearch, req}
	result, status := runPublicRead(ctx, node, op, func(ctx context.Context, client queryclient.ViewQueryClient, opts queryclient.RequestOptions) (*milvuspb.SearchResults, queryclient.ExecutionMeta, error) {
		r, err := client.HybridSearch(ctx, &queryclient.HybridSearchRequest{Req: req, Options: opts})
		if err != nil {
			return nil, queryclient.ExecutionMeta{}, err
		}
		return r.Results, r.Meta, nil
	})
	if !merr.Ok(status) {
		return &milvuspb.SearchResults{Status: status}, nil
	}
	return result, nil
}

func (node *Proxy) Query(ctx context.Context, req *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
	info := queryRequestInfo(req)
	info.NQ = 1
	rateCol.Add(internalpb.RateType_DQLQuery.String(), 1, GetCollectionRateSubLabel(req))
	op := readOperation{info, metrics.QueryLabel, hookutil.OpTypeQuery, req}
	result, status := runPublicRead(ctx, node, op, func(ctx context.Context, client queryclient.ViewQueryClient, opts queryclient.RequestOptions) (*milvuspb.QueryResults, queryclient.ExecutionMeta, error) {
		r, err := client.Query(ctx, &queryclient.QueryRequest{Req: req, Options: opts})
		if err != nil {
			return nil, queryclient.ExecutionMeta{}, err
		}
		return r.Results, r.Meta, nil
	})
	if !merr.Ok(status) {
		return &milvuspb.QueryResults{Status: status}, nil
	}
	return result, nil
}

type hybridSearchRequestExprLogger struct {
	req *milvuspb.HybridSearchRequest
}

// String implements Stringer interface for lazy logging.
func (l *hybridSearchRequestExprLogger) String() string {
	builder := &strings.Builder{}

	for idx, subReq := range l.req.Requests {
		fmt.Fprintf(builder, "[No.%d req, expr: %s]", idx, subReq.GetDsl())
	}

	return builder.String()
}
