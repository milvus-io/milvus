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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	readUsageQuery  = "query"
	readUsageReturn = "return"
)

// Capture both decisions once per RPC. A dedicated reporter implies metering,
// while enabling counters alone leaves the ordinary hook in charge of cost.
type requestUsage struct {
	reporter     hook.Extension
	collectRead  bool
	collectWrite bool
}

func (node *Proxy) requestUsage() requestUsage {
	reporter := extension.RequestUsageReporter()
	enabled := reporter != nil || Params.ProxyCfg.EnableByteUsageMetrics.GetAsBool()
	return requestUsage{
		reporter:     reporter,
		collectRead:  enabled && node.viewQueryClient != nil,
		collectWrite: enabled,
	}
}

func reportReadUsage(ctx context.Context, status *commonpb.Status, reporter hook.Extension, op, db string, usage querymeter.ReadBytes) {
	nodeID := paramtable.GetStringNodeID()
	if reporter != nil {
		user := GetCurUserFromContextOrDefault(ctx)
		value := reporter.Report(map[string]any{
			hookutil.OpTypeKey:   op,
			hookutil.DatabaseKey: db,
			hookutil.UsernameKey: user,
			hookutil.BytesKey:    usage.Total(),
		})
		SetReportValue(status, value)
		metrics.ProxyReportValue.WithLabelValues(nodeID, op, db, user).Add(float64(value))
	}
	metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, readUsageQuery).Add(float64(usage.Queried))
	metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, readUsageReturn).Add(float64(usage.Returned))
}

type mutationUsage struct {
	writeBytes int64
	queryBytes int64
	hasQuery   bool
}

func (u requestUsage) reportMutation(ctx context.Context, status *commonpb.Status, op, db string, report map[string]any, usage mutationUsage) {
	success := merr.Ok(status)
	publish := u.collectWrite && success && ctx.Err() == nil
	reporter := u.reporter
	if reporter != nil {
		if !publish {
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
	if publish {
		metrics.ProxyWriteUsageBytes.WithLabelValues(nodeID, op, db).Add(float64(usage.writeBytes))
		if usage.hasQuery {
			metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, readUsageQuery).Add(float64(usage.queryBytes))
		}
	}
}
