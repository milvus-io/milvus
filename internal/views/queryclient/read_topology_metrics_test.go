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

package queryclient

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type stubSplitShardResolver struct {
	initial   []string
	refreshes [][]string
	calls     atomic.Int32
}

func (r *stubSplitShardResolver) ResolveVChannels(context.Context, int64) ([]string, error) {
	return r.initial, nil
}

func (r *stubSplitShardResolver) RefreshVChannels(context.Context, int64) ([]string, error) {
	idx := int(r.calls.Add(1)) - 1
	if idx < len(r.refreshes) {
		return r.refreshes[idx], nil
	}
	return r.initial, nil
}

func readHistogramCount(t *testing.T, vec *prometheus.HistogramVec, labels ...string) uint64 {
	t.Helper()
	obs, err := vec.GetMetricWithLabelValues(labels...)
	require.NoError(t, err)
	m, ok := obs.(prometheus.Metric)
	require.True(t, ok)
	var out dto.Metric
	require.NoError(t, m.Write(&out))
	return out.GetHistogram().GetSampleCount()
}

func TestWithReadTopologyEmitsSplitReadMetrics(t *testing.T) {
	origBase, origMax := splitReadTopologyBaseDelay, splitReadTopologyMaxDelay
	splitReadTopologyBaseDelay, splitReadTopologyMaxDelay = time.Millisecond, 2*time.Millisecond
	t.Cleanup(func() {
		splitReadTopologyBaseDelay, splitReadTopologyMaxDelay = origBase, origMax
	})

	nodeID := paramtable.GetStringNodeID()

	// 1. No split retry emits zero read retry / unavailable observations.
	retryBefore := testutil.ToFloat64(metrics.ProxyShardSplitReadRetryTotal.WithLabelValues(nodeID, readOpQuery))
	latBefore := readHistogramCount(t, metrics.ProxyShardSplitReadUnavailableLatency, nodeID, readOpQuery)
	resNoSplit := &stubSplitShardResolver{initial: []string{"p0_1v0"}}
	out, err := withReadTopology(t.Context(), readOpQuery, resNoSplit, 1, func(ctx context.Context, channels []string) (string, error) {
		// Refresh returning unchanged channels must NOT emit split read retry metrics.
		require.NoError(t, refreshReadTopology(ctx))
		return channels[0], nil
	})
	require.NoError(t, err)
	require.Equal(t, "p0_1v0", out)
	require.Equal(t, retryBefore, testutil.ToFloat64(metrics.ProxyShardSplitReadRetryTotal.WithLabelValues(nodeID, readOpQuery)))
	require.Equal(t, latBefore, readHistogramCount(t, metrics.ProxyShardSplitReadUnavailableLatency, nodeID, readOpQuery))

	// 2. Read hitting RetireReadFence waits for topology change and records both retry counter and unavailable latency.
	searchRetryBefore := testutil.ToFloat64(metrics.ProxyShardSplitReadRetryTotal.WithLabelValues(nodeID, readOpSearch))
	searchLatBefore := readHistogramCount(t, metrics.ProxyShardSplitReadUnavailableLatency, nodeID, readOpSearch)
	resSplit := &stubSplitShardResolver{
		initial: []string{"p0_1v0"},
		refreshes: [][]string{
			{"p0_1v0"},           // still old topology on first poll
			{"p1_1v1", "p2_1v2"}, // new split targets published on second poll
		},
	}
	attempts := 0
	gotChannels, err := withReadTopology(t.Context(), readOpSearch, resSplit, 1, func(ctx context.Context, channels []string) ([]string, error) {
		attempts++
		if attempts == 1 {
			return nil, waitReadTopologyChange(ctx)
		}
		return channels, nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"p1_1v1", "p2_1v2"}, gotChannels)
	require.Equal(t, searchRetryBefore+1, testutil.ToFloat64(metrics.ProxyShardSplitReadRetryTotal.WithLabelValues(nodeID, readOpSearch)))
	require.Equal(t, searchLatBefore+1, readHistogramCount(t, metrics.ProxyShardSplitReadUnavailableLatency, nodeID, readOpSearch))
}
