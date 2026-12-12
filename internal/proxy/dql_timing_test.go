// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

func requestStageSum(t *testing.T, op, path, cohort, name, result string) float64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, metrics.QueryRequestStageDuration.WithLabelValues(op, path, cohort, name, result).(prometheus.Metric).Write(m))
	return m.GetHistogram().GetSampleSum()
}

func TestDQLTimingAccumulatesRetryAttempts(t *testing.T) {
	_, timer := startDQL(context.Background(), "Search")
	timer.path = "unloaded"
	timer.switchStage(dqlStageExecution, timer.started.Add(10*time.Millisecond))
	timer.switchStage(dqlStageRetryWait, timer.started.Add(1010*time.Millisecond))
	timer.switchStage(dqlStageReadiness, timer.started.Add(1210*time.Millisecond))
	timer.switchStage(dqlStageExecution, timer.started.Add(1230*time.Millisecond))
	before := [4]float64{}
	for i, s := range []string{"total", "readiness", "execution", "retry_wait"} {
		before[i] = requestStageSum(t, "Search", "unloaded", "gt1s", s, "success")
	}
	timer.finish(timer.started.Add(1260*time.Millisecond), stage.Success)
	got := [4]float64{}
	for i, s := range []string{"total", "readiness", "execution", "retry_wait"} {
		got[i] = requestStageSum(t, "Search", "unloaded", "gt1s", s, "success") - before[i]
	}
	require.InDelta(t, 1.26, got[0], 1e-9)
	require.InDelta(t, 0.03, got[1], 1e-9)
	require.InDelta(t, 1.03, got[2], 1e-9)
	require.InDelta(t, 0.2, got[3], 1e-9)
	require.InDelta(t, got[0], got[1]+got[2]+got[3], 1e-9)
}

func TestDQLTimingCountsEmbeddedErrorBeforeExecution(t *testing.T) {
	_, timer := startDQL(context.Background(), "Query")
	timer.path = "loading"
	before := requestStageSum(t, "Query", "loading", "le1s", "execution", "error")
	metric := metrics.QueryRequestStageDuration.WithLabelValues("Query", "loading", "le1s", "execution", "error").(prometheus.Metric)
	beforeMetric := &dto.Metric{}
	require.NoError(t, metric.Write(beforeMetric))
	timer.End(merr.Status(merr.WrapErrCollectionNotLoaded(1)), nil)
	afterMetric := &dto.Metric{}
	require.NoError(t, metric.Write(afterMetric))
	require.Equal(t, beforeMetric.GetHistogram().GetSampleCount()+1, afterMetric.GetHistogram().GetSampleCount())
	require.Equal(t, before, requestStageSum(t, "Query", "loading", "le1s", "execution", "error"))
}

func TestDQLPathKeepsColdestKnownObservation(t *testing.T) {
	ctx, timer := startDQL(context.Background(), "Search")
	setDQLPath(ctx, stage.PathLoading)
	setDQLPath(ctx, stage.PathUnloaded)
	setDQLPath(ctx, stage.PathReady)
	setDQLPath(ctx, "")
	setDQLPath(ctx, "unexpected")
	require.Equal(t, stage.PathUnloaded, timer.path)
	timer.finish(time.Now(), stage.Success)
}

func TestDQLAutoLoadRetryAccumulatesAttemptTiming(t *testing.T) {
	node, client := newDQLRetryProxy(t, "unloaded")
	mockRetryReadiness(t, 2, func(checks int) (*commonpb.Status, error) {
		time.Sleep(5 * time.Millisecond)
		client.publishReplica()
		path := stage.PathUnloaded
		if checks > 1 {
			path = stage.PathReady
		}
		return &commonpb.Status{ExtraInfo: map[string]string{stage.ReadinessPathKey: path}}, nil
	})
	var calls int
	mockRetryQuery(t, client, func(context.Context, *queryclient.LegacyQueryRequest) error {
		calls++
		time.Sleep(10 * time.Millisecond)
		if calls == 1 {
			return merr.ErrCollectionNotLoaded
		}
		return nil
	})
	sum := func(name string) float64 {
		return requestStageSum(t, "Query", stage.PathUnloaded, "le1s", name, "success") + requestStageSum(t, "Query", stage.PathUnloaded, "gt1s", name, "success")
	}
	readiness, execution, retryWait := sum("readiness"), sum("execution"), sum("retry_wait")
	out, err := node.Query(node.ctx, retryQueryRequest())
	require.NoError(t, err)
	require.NoError(t, merr.Error(out.GetStatus()))
	require.Equal(t, 2, calls)
	require.GreaterOrEqual(t, sum("readiness")-readiness, 0.01)
	require.GreaterOrEqual(t, sum("execution")-execution, 0.02)
	require.GreaterOrEqual(t, sum("retry_wait")-retryWait, 0.2)
}
