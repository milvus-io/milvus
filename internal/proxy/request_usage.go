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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	readUsageQuery  = "query"
	readUsageReturn = "return"
)

func reportReadUsage(ctx context.Context, status *commonpb.Status, reporter hook.Extension, op, db string, usage querymeter.ReadBytes) {
	user := GetCurUserFromContextOrDefault(ctx)
	value := reporter.Report(map[string]any{
		hookutil.OpTypeKey:   op,
		hookutil.DatabaseKey: db,
		hookutil.UsernameKey: user,
		hookutil.BytesKey:    usage.Total(),
	})
	SetReportValue(status, value)

	nodeID := paramtable.GetStringNodeID()
	metrics.ProxyReportValue.WithLabelValues(nodeID, op, db, user).Add(float64(value))
	metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, readUsageQuery).Add(float64(usage.Queried))
	metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, readUsageReturn).Add(float64(usage.Returned))
}

// Keep only the numbers until finishRequest confirms the entire RPC succeeded.
type legacyReadPass struct {
	resultSize      int
	relatedDataSize int64
	allCount        int64
	groundTruth     bool
}

type legacyReadReports []legacyReadPass

func (reports *legacyReadReports) collectSearch(result *milvuspb.SearchResults, related int64, cost segcore.StorageCost, groundTruth bool) {
	// Size the pass with its own storage cost without mutating or copying the hits.
	size := proto.Size(result)
	if cost.ScannedTotalBytes > 0 {
		header := &milvuspb.SearchResults{Status: result.GetStatus()}
		size -= proto.Size(header)
		header.Status = proto.CloneOf(header.Status)
		SetStorageCost(header.Status, cost)
		size += proto.Size(header)
	}
	*reports = append(*reports, legacyReadPass{
		resultSize:      size,
		relatedDataSize: related,
		allCount:        result.GetResults().GetAllSearchCount(),
		groundTruth:     groundTruth,
	})
}

func (reports legacyReadReports) report(ctx context.Context, status *commonpb.Status, op, db string) {
	user := GetCurUserFromContextOrDefault(ctx)
	var value int
	for _, pass := range reports {
		v := hookutil.GetExtension().Report(map[string]any{
			hookutil.OpTypeKey:          op,
			hookutil.DatabaseKey:        db,
			hookutil.UsernameKey:        user,
			hookutil.ResultDataSizeKey:  pass.resultSize,
			hookutil.RelatedDataSizeKey: pass.relatedDataSize,
			hookutil.RelatedCntKey:      pass.allCount,
		})
		if v > 0 {
			metrics.ProxyReportValue.WithLabelValues(paramtable.GetStringNodeID(), op, db, user).Add(float64(v))
		}
		if !pass.groundTruth {
			value = v
		}
	}
	SetReportValue(status, value)
}

type mutationUsage struct {
	writeBytes int64
	queryBytes int64
	hasQuery   bool
}

func reportMutationUsage(ctx context.Context, status *commonpb.Status, reporter hook.Extension, op, db string, report map[string]any, usage mutationUsage) {
	success := merr.Ok(status)
	metered := reporter != nil
	if metered {
		if !success || ctx.Err() != nil {
			return
		}
		report[hookutil.WriteBytesKey] = usage.writeBytes
		if usage.hasQuery {
			report[hookutil.BytesKey] = usage.queryBytes
		}
	} else {
		reporter = hookutil.GetExtension()
	}
	user := GetCurUserFromContextOrDefault(ctx)
	report[hookutil.OpTypeKey] = op
	report[hookutil.DatabaseKey] = db
	report[hookutil.UsernameKey] = user
	value := reporter.Report(report)
	SetReportValue(status, value)
	if !success {
		return
	}

	nodeID := paramtable.GetStringNodeID()
	metrics.ProxyReportValue.WithLabelValues(nodeID, op, db, user).Add(float64(value))
	if metered {
		metrics.ProxyWriteUsageBytes.WithLabelValues(nodeID, op, db).Add(float64(usage.writeBytes))
		if usage.hasQuery {
			metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, readUsageQuery).Add(float64(usage.queryBytes))
		}
	}
}
