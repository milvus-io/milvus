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

package loadscheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func metricCount(t *testing.T, name, result string) uint64 {
	t.Helper()
	observer := metrics.QueryStageDuration.WithLabelValues("queryNode", "physical_load_scheduler", name, result)
	sample := &dto.Metric{}
	require.NoError(t, observer.(prometheus.Metric).Write(sample))
	return sample.GetHistogram().GetSampleCount()
}

func metricInflight(name string) float64 {
	return testutil.ToFloat64(metrics.QueryStageInflight.WithLabelValues("queryNode", "physical_load_scheduler", name))
}

func requireDrainedMetrics(t *testing.T) {
	t.Helper()
	for _, name := range []string{"total", "queued", "admission", "worker", "cleanup", "pool_blocked"} {
		require.Zero(t, metricInflight(name), name)
	}
}

func TestMetricsPriorityCancelAndPoolBlocking(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 2)
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	high := metricCount(t, "queue_high", "canceled")
	total := metricCount(t, "total", "canceled")
	h, done := submit(t, s, -10, &testPrepared{close: func() {
		assert.Zero(t, metricInflight("queued"))
		assert.Zero(t, metricInflight("worker"))
		assert.Equal(t, float64(1), metricInflight("cleanup"))
	}})
	require.Eventually(t, func() bool { return metricInflight("pool_blocked") == 1 }, time.Second, time.Millisecond)
	require.Equal(t, float64(1), metricInflight("queued"))
	h.UpdatePriority(10)
	h.Cancel()
	require.ErrorIs(t, receive(t, done), context.Canceled)
	s.Close()
	slot.Release()
	require.Equal(t, high+1, metricCount(t, "queue_high", "canceled"))
	require.Equal(t, total+1, metricCount(t, "total", "canceled"))
	requireDrainedMetrics(t)
}

func TestMetricsRetryAndWorkerCleanup(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	low := metricCount(t, "queue_low", "success")
	retries := metricCount(t, "admission", "not_ready")
	worker := metricCount(t, "worker", "success")
	var calls atomic.Int32
	releasing, allowRelease := make(chan struct{}), make(chan struct{})
	_, done := submit(t, s, -1, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
		if calls.Add(1) == 1 {
			return nil, true, merr.WrapErrServiceMemoryLimitExceeded(2, 1)
		}
		return &testAdmission{release: func() { close(releasing); <-allowRelease }}, false, nil
	}})
	require.NoError(t, receive(t, done))
	receive(t, releasing)
	require.Equal(t, float64(1), metricInflight("worker"))
	require.Equal(t, float64(1), metricInflight("cleanup"))
	require.Equal(t, float64(1), metricInflight("total"))
	require.Zero(t, metricInflight("queued"))
	close(allowRelease)
	s.Close()
	require.Equal(t, retries+1, metricCount(t, "admission", "not_ready"))
	require.Equal(t, low+1, metricCount(t, "queue_low", "success"))
	require.Equal(t, worker+1, metricCount(t, "worker", "success"))
	requireDrainedMetrics(t)
}

func TestMetricsStartupFailureAndClose(t *testing.T) {
	pool := conc.NewPool[any](1, conc.WithReservation(true), conc.WithConcealPanic(true), conc.WithPreHandler(func() { panic("startup") }))
	defer pool.Release()
	s := New(pool, func() int { return 2 })
	worker := metricCount(t, "worker", "success") + metricCount(t, "worker", "error")
	queued := metricCount(t, "queue_high", "error")
	_, done := submit(t, s, 0, &testPrepared{})
	require.Error(t, receive(t, done))
	s.Close()
	require.Equal(t, queued+1, metricCount(t, "queue_high", "error"))
	require.Equal(t, worker, metricCount(t, "worker", "success")+metricCount(t, "worker", "error"))
	requireDrainedMetrics(t)
}

func TestMetricsRejectedHandoffDoesNotStartTimers(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	permit, ok := s.TryPrepare(ctx)
	require.True(t, ok)
	cancel()
	_, err := permit.Submit(1, &testPrepared{}, nil)
	require.ErrorIs(t, err, context.Canceled)
	permit.Release()
	s.Close()
	requireDrainedMetrics(t)
}

func TestMetricsCloseCancelsPoolBlockedQueue(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 1)
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	defer slot.Release()
	queued := metricCount(t, "queue_low", "canceled")
	_, done := submit(t, s, -1, &testPrepared{})
	require.Eventually(t, func() bool { return metricInflight("pool_blocked") == 1 }, time.Second, time.Millisecond)
	s.Close()
	require.ErrorIs(t, receive(t, done), context.Canceled)
	require.Equal(t, queued+1, metricCount(t, "queue_low", "canceled"))
	requireDrainedMetrics(t)
}

func TestMetricsAdmissionCancellationOverridesRefusal(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	entered := make(chan struct{})
	canceled := metricCount(t, "admission", "canceled")
	h, done := submit(t, s, 0, &testPrepared{admit: func(ctx context.Context) (Admission, bool, error) {
		close(entered)
		<-ctx.Done()
		return nil, true, merr.WrapErrServiceMemoryLimitExceeded(2, 1)
	}})
	receive(t, entered)
	h.Cancel()
	require.ErrorIs(t, receive(t, done), context.Canceled)
	s.Close()
	require.Equal(t, canceled+1, metricCount(t, "admission", "canceled"))
	requireDrainedMetrics(t)
}
